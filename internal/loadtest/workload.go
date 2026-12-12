package loadtest

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// priceRule is a rule comparing price with a level, together with the
// state an independent reference keeps for it.
type priceRule struct {
	user, symbol int
	op           string
	level        float64
	active       bool
	fired        int
	verified     int // fired count at the last verify, for per-scenario totals
}

// workload is a set of users, symbols and price rules plus the reference
// that says how many alerts each rule must produce for the ticks sent.
type workload struct {
	r        *Runner
	tag      string
	users    int
	symbols  []string
	rules    []*priceRule
	bySymbol [][]*priceRule
	last     []float64
	seen     []bool
	clock    time.Time
}

type tick struct {
	symbol int
	price  float64
	at     time.Time
}

// batch is one POST /eval/ticks request.
type batch struct {
	body  []byte
	n     int
	ticks []tick // kept only when the scenario needs to resend parts
}

func (r *Runner) newWorkload(tag string, users, symbols int) *workload {
	w := &workload{
		r: r, tag: tag, users: users,
		symbols:  make([]string, symbols),
		bySymbol: make([][]*priceRule, symbols),
		last:     make([]float64, symbols),
		seen:     make([]bool, symbols),
		clock:    time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC),
	}
	for i := range w.symbols {
		w.symbols[i] = fmt.Sprintf("EVAL:%s%s%d", r.id, tag, i)
	}
	return w
}

func (w *workload) user(i int) string { return fmt.Sprintf("lt-%s-%s-%d", w.r.id, w.tag, i) }

func (w *workload) add(user, symbol int, op string, level float64) {
	rl := &priceRule{user: user, symbol: symbol, op: op, level: round4(level)}
	w.rules = append(w.rules, rl)
	w.bySymbol[symbol] = append(w.bySymbol[symbol], rl)
}

// create posts every rule and records how long each request took.
func (w *workload) create(workers int, lat *samples) error {
	return parallel(len(w.rules), workers, func(i int) error {
		rl := w.rules[i]
		cond := fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":%s}}`, rl.op, strconv.FormatFloat(rl.level, 'f', 4, 64))
		_, took, err := w.r.createRule(w.user(rl.user), []string{w.symbols[rl.symbol]}, cond)
		lat.add(took)
		return err
	})
}

// observe is the reference: it applies one tick to every rule on the
// symbol with the firing rule the engine documents. A rule fires when its
// condition becomes true; a crossing needs a previous tick.
func (w *workload) observe(symbol int, price float64) {
	prev, had := w.last[symbol], w.seen[symbol]
	for _, rl := range w.bySymbol[symbol] {
		var holds bool
		switch rl.op {
		case "gt":
			holds = price > rl.level
		case "lt":
			holds = price < rl.level
		case "crosses_above":
			holds = had && prev <= rl.level && price > rl.level
		case "crosses_below":
			holds = had && prev >= rl.level && price < rl.level
		}
		if holds && !rl.active {
			rl.fired++
		}
		rl.active = holds
	}
	w.last[symbol], w.seen[symbol] = price, true
}

// generate builds the request bodies for posters concurrent senders. Each
// poster owns a disjoint set of symbols, so every symbol's ticks stay in
// order however the posters interleave. The reference sees every tick.
func (w *workload) generate(posters, batches, size int, step time.Duration, keep bool,
	next func(rng *rand.Rand, symbol int, prev float64) float64) [][]batch {
	posters = min(posters, len(w.symbols))
	out := make([][]batch, posters)
	end := w.clock
	for p := range posters {
		rng := rand.New(rand.NewPCG(uint64(p)+1, uint64(len(w.rules))))
		var owned []int
		for s := p; s < len(w.symbols); s += posters {
			owned = append(owned, s)
		}
		clock := w.clock
		for range batches {
			b := batch{body: append(make([]byte, 0, size*80), `{"ticks":[`...), n: size}
			for k := range size {
				sym := owned[rng.IntN(len(owned))]
				prev := w.last[sym]
				if !w.seen[sym] {
					prev = 100
				}
				price := round4(next(rng, sym, prev))
				clock = clock.Add(step)
				w.observe(sym, price)
				if k > 0 {
					b.body = append(b.body, ',')
				}
				b.body = appendTick(b.body, w.symbols[sym], price, clock)
				if keep {
					b.ticks = append(b.ticks, tick{symbol: sym, price: price, at: clock})
				}
			}
			b.body = append(b.body, "]}"...)
			out[p] = append(out[p], b)
		}
		if clock.After(end) {
			end = clock
		}
	}
	w.clock = end.Add(time.Second)
	return out
}

// send posts every poster's batches in order, posters in parallel.
func (w *workload) send(streams [][]batch, lat *samples) (int, error) {
	var sent int
	var mu sync.Mutex
	err := parallel(len(streams), len(streams), func(p int) error {
		for _, b := range streams[p] {
			code, out, took, err := w.r.do(context.Background(), http.MethodPost, "/eval/ticks", b.body, true)
			if err != nil {
				return err
			}
			if code != http.StatusOK {
				return fmt.Errorf("POST /eval/ticks: %d %s", code, out)
			}
			lat.add(took)
			mu.Lock()
			sent += b.n
			mu.Unlock()
		}
		return nil
	})
	return sent, err
}

// verify compares what the engine stored with the reference: the number
// of alerts fired during the scenario (when engineFired is known), and the
// exact stored count for a sample of users.
func (w *workload) verify(res *Result, engineFired *uint64, sample int) {
	var total int
	perUser := make(map[int]int)
	for _, rl := range w.rules {
		total += rl.fired - rl.verified
		perUser[rl.user] += rl.fired
		rl.verified = rl.fired
	}
	if engineFired != nil {
		res.Checks = append(res.Checks, Check{
			Name: "alert total", OK: uint64(total) == *engineFired,
			Detail: fmt.Sprintf("reference %s, engine fired %s", commas(total), commas(int(*engineFired))),
		})
	}
	wrong, checked := 0, 0
	detail := ""
	for u := 0; u < w.users && checked < sample; u += max(w.users/sample, 1) {
		got, err := w.r.alertCount(w.user(u))
		checked++
		if err != nil || got != perUser[u] {
			wrong++
			detail = fmt.Sprintf("; e.g. %s: got %d, want %d (%v)", w.user(u), got, perUser[u], err)
		}
	}
	res.Checks = append(res.Checks, Check{
		Name: "per-user alerts", OK: wrong == 0,
		Detail: fmt.Sprintf("%d of %d sampled users exact, ids distinct%s", checked-wrong, checked, detail),
	})
}

// walk is a random walk of about sigma per tick.
func walk(sigma float64) func(*rand.Rand, int, float64) float64 {
	return func(rng *rand.Rand, _ int, prev float64) float64 {
		return prev * (1 + rng.NormFloat64()*sigma)
	}
}

func round4(v float64) float64 { return math.Round(v*1e4) / 1e4 }

func appendTick(buf []byte, symbol string, price float64, at time.Time) []byte {
	buf = append(buf, `{"symbol":"`...)
	buf = append(buf, symbol...)
	buf = append(buf, `","price":`...)
	buf = strconv.AppendFloat(buf, price, 'f', 4, 64)
	buf = append(buf, `,"timestamp":"`...)
	buf = at.AppendFormat(buf, "2006-01-02T15:04:05.000Z")
	return append(buf, `"}`...)
}
