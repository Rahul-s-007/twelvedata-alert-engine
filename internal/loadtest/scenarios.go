package loadtest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var scenarios = []scenario{
	{"rules", "rule creation storm: many users creating rules at once", runRules},
	{"ingest", "tick flood: large batches from parallel senders over thousands of rules", runIngest},
	{"single", "one tick per request from many connections: the cost of a commit", runSingle},
	{"hot", "hot symbol: tens of thousands of rules on one symbol", runHot},
	{"storm", "alert storm: every second tick fires every rule on its symbol", runStorm},
	{"indicators", "indicator-heavy rules: 40 distinct indicators per symbol", runIndicators},
	{"readers", "readers during writes: alert and rule lists while ticks pour in", runReaders},
	{"symbols", "symbol explosion: a huge number of symbols seen once", runSymbols},
	{"crash", "kill -9 during ingestion, five times: nothing lost, nothing repeated", runCrash},
	{"live", "live feed flood: the WebSocket path at full rate", runLive},
}

var mixedOps = []string{"gt", "lt", "crosses_above", "crosses_below"}

func runRules(r *Runner, res *Result) error {
	users, symbols, rules := r.scaled(1000, 10), r.scaled(2000, 20), r.scaled(20000, 200)
	w := r.newWorkload("r", users, symbols)
	rng := rand.New(rand.NewPCG(7, 7))
	for i := range rules {
		w.add(i%users, rng.IntN(symbols), mixedOps[i%4], 100*(1+(rng.Float64()-0.5)*0.06))
	}
	var lat samples
	start := time.Now()
	err := w.create(64, &lat)
	res.Seconds, res.Ops, res.Unit, res.Latency = time.Since(start).Seconds(), rules, "rules", lat.summary()
	res.Params = map[string]any{"users": users, "symbols": symbols, "rules": rules, "connections": 64}
	if err == nil {
		r.base = w
	}
	return err
}

// baseWorkload returns the rules made by the rules scenario, creating them
// when that scenario was not part of this run.
func (r *Runner) baseWorkload() (*workload, error) {
	if r.base != nil {
		return r.base, nil
	}
	if err := runRules(r, &Result{}); err != nil {
		return nil, err
	}
	return r.base, nil
}

// flood generates and sends ticks for w, measures the sending, and checks
// the alerts against the reference.
func (r *Runner) flood(w *workload, res *Result, total, posters, size int, step time.Duration,
	next func(*rand.Rand, int, float64) float64) error {
	streams := w.generate(posters, max(total/(posters*size), 1), size, step, false, next)
	before, err := r.status()
	if err != nil {
		return err
	}
	var lat samples
	start := time.Now()
	sent, err := w.send(streams, &lat)
	res.Seconds, res.Ops, res.Unit, res.Latency = time.Since(start).Seconds(), sent, "ticks", lat.summary()
	res.Params["rules"], res.Params["symbols"] = len(w.rules), len(w.symbols)
	res.Params["senders"], res.Params["ticks_per_request"] = len(streams), size
	if err != nil {
		return err
	}
	after, err := r.status()
	if err != nil {
		return err
	}
	fired := after.Stream.Alerts - before.Stream.Alerts
	res.Extra["alerts_per_second"] = int(float64(fired) / res.Seconds)
	w.verify(res, &fired, 25)
	return nil
}

func runIngest(r *Runner, res *Result) error {
	w, err := r.baseWorkload()
	if err != nil {
		return err
	}
	return r.flood(w, res, r.scaled(2_000_000, 20_000), 8, 5000, time.Millisecond, walk(0.002))
}

func runSingle(r *Runner, res *Result) error {
	const conns = 64
	w := r.newWorkload("s", 8, conns)
	for s := range conns {
		w.add(s%8, s, mixedOps[s%4], 100)
	}
	if err := w.create(conns, &samples{}); err != nil {
		return err
	}
	res.Params["connections"] = conns
	return r.flood(w, res, r.scaled(20_000, 640), conns, 1, 10*time.Millisecond, walk(0.002))
}

func runHot(r *Runner, res *Result) error {
	rules := r.scaled(20_000, 500)
	w := r.newWorkload("h", 100, 1)
	rng := rand.New(rand.NewPCG(3, 3))
	for i := range rules {
		w.add(i%100, 0, mixedOps[i%4], 100*(1+(rng.Float64()-0.5)*0.10))
	}
	if err := w.create(64, &samples{}); err != nil {
		return err
	}
	if err := r.flood(w, res, r.scaled(5000, 500), 1, 500, time.Millisecond, walk(0.0005)); err != nil {
		return err
	}
	res.Extra["rules_times_ticks_per_second"] = commas(int(float64(res.Ops) * float64(rules) / res.Seconds))
	return nil
}

func runStorm(r *Runner, res *Result) error {
	const symbols, users, perSymbol = 100, 200, 100
	w := r.newWorkload("a", users, symbols)
	for s := range symbols {
		for k := range perSymbol {
			w.add((s*perSymbol+k)%users, s, "gt", 100)
		}
	}
	if err := w.create(64, &samples{}); err != nil {
		return err
	}
	flip := func(_ *rand.Rand, _ int, prev float64) float64 {
		if prev > 100 {
			return 99
		}
		return 101
	}
	return r.flood(w, res, r.scaled(20_000, 400), 4, 500, time.Millisecond, flip)
}

func runIndicators(r *Runner, res *Result) error {
	symbols := r.scaled(200, 10)
	w := r.newWorkload("i", 8, symbols)
	names := []string{"sma", "ema", "rsi", "roc"}
	created := 0
	for k := range 40 {
		name, interval, level := names[k%4], []string{"1min", "5min"}[(k/4)%2], "100"
		op := mixedOps[k%2]
		switch name {
		case "rsi":
			level = []string{"35", "65"}[k/4%2]
		case "roc":
			level = "0.05"
		}
		cond := fmt.Sprintf(`{"left":{"indicator":{"name":%q,"interval":%q,"time_period":%d}},"op":%q,"right":{"value":%s}}`,
			name, interval, 5+k/8*4, op, level)
		if _, _, err := r.createRule(w.user(k%8), w.symbols, cond); err != nil {
			return err
		}
		created++
	}
	// Every symbol ticks about every three seconds of engine time, so
	// the run spans hours of one-minute candles.
	const posters = 8
	step := 3 * time.Second / time.Duration(max(symbols/posters, 1))
	streams := w.generate(posters, max(r.scaled(400_000, 8000)/(posters*5000), 1), 5000, step, false, walk(0.001))
	before, err := r.status()
	if err != nil {
		return err
	}
	var lat samples
	start := time.Now()
	sent, err := w.send(streams, &lat)
	res.Seconds, res.Ops, res.Unit, res.Latency = time.Since(start).Seconds(), sent, "ticks", lat.summary()
	res.Params = map[string]any{"symbols": symbols, "rules": created, "bindings": created * symbols, "senders": posters}
	if err != nil {
		return err
	}
	after, err := r.status()
	if err != nil {
		return err
	}
	fired := after.Stream.Alerts - before.Stream.Alerts
	res.Extra["engine_time_spanned"] = w.clock.Sub(time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)).Round(time.Minute).String()
	res.Checks = append(res.Checks, Check{Name: "indicator rules fire", OK: fired > 0, Detail: commas(int(fired)) + " alerts"})
	return nil
}

func runReaders(r *Runner, res *Result) error {
	w, err := r.baseWorkload()
	if err != nil {
		return err
	}
	const readers = 32
	var reads samples
	var failed atomic.Int64
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(i), 99))
			for ctx.Err() == nil {
				path := "/users/" + w.user(rng.IntN(w.users))
				if rng.IntN(2) == 0 {
					path += "/alerts"
				} else {
					path += "/rules"
				}
				code, _, took, err := r.do(ctx, http.MethodGet, path, nil, false)
				if ctx.Err() != nil {
					return
				}
				if err != nil || code != http.StatusOK {
					failed.Add(1)
					continue
				}
				reads.add(took)
			}
		})
	}
	err = r.flood(w, res, r.scaled(500_000, 10_000), 8, 5000, time.Millisecond, walk(0.002))
	stop()
	wg.Wait()
	if l := reads.summary(); l != nil {
		res.Extra["reads"] = fmt.Sprintf("%s requests on %d connections: p50 %.1f ms, p99 %.1f ms, max %.1f ms", commas(l.Count), readers, l.P50, l.P99, l.Max)
	}
	res.Checks = append(res.Checks, Check{Name: "reads succeed under write load", OK: failed.Load() == 0, Detail: fmt.Sprintf("%d failed", failed.Load())})
	return err
}

func runSymbols(r *Runner, res *Result) error {
	n := r.scaled(200_000, 2000)
	w := r.newWorkload("y", 1, n)
	const posters, size = 4, 10_000
	streams := make([][]batch, posters)
	for i := 0; i < n; i += size {
		b := batch{body: []byte(`{"ticks":[`), n: min(size, n-i)}
		for k := range b.n {
			if k > 0 {
				b.body = append(b.body, ',')
			}
			b.body = appendTick(b.body, w.symbols[i+k], 100, w.clock)
		}
		b.body = append(b.body, "]}"...)
		streams[(i/size)%posters] = append(streams[(i/size)%posters], b)
	}
	before, err := r.status()
	if err != nil {
		return err
	}
	rssBefore := rss(before.PID)
	var lat samples
	start := time.Now()
	sent, err := w.send(streams, &lat)
	res.Seconds, res.Ops, res.Unit, res.Latency = time.Since(start).Seconds(), sent, "new symbols", lat.summary()
	if err != nil {
		return err
	}
	after, err := r.status()
	if err != nil {
		return err
	}
	if grown := rss(after.PID) - rssBefore; grown > 0 {
		res.Extra["memory_per_symbol_bytes"] = int(grown * (1 << 20) / float64(n))
	}
	res.Extra["store_per_symbol_bytes"] = int(float64(after.Store.LiveBytes-before.Store.LiveBytes) / float64(n))
	return nil
}

func runCrash(r *Runner, res *Result) error {
	st, err := r.status()
	if err != nil {
		return err
	}
	if st.PID <= 0 || syscall.Kill(st.PID, 0) != nil {
		return errSkip("the engine is not a local process this test can kill")
	}
	w := r.newWorkload("c", 20, 200)
	rng := rand.New(rand.NewPCG(11, 11))
	for i := range r.scaled(2000, 200) {
		w.add(i%20, rng.IntN(200), mixedOps[i%4], 100*(1+(rng.Float64()-0.5)*0.04))
	}
	if err := w.create(32, &samples{}); err != nil {
		return err
	}
	const posters, kills = 4, 5
	streams := w.generate(posters, r.scaled(150, 20), 500, time.Millisecond, true, walk(0.002))

	var killed, resent, split atomic.Int64
	done := make(chan struct{})
	var killer sync.WaitGroup
	killer.Go(func() {
		for range kills {
			select {
			case <-done:
				return
			case <-time.After(time.Duration(150+rand.IntN(350)) * time.Millisecond):
			}
			if st, err := r.waitReady(20 * time.Second); err == nil && syscall.Kill(st.PID, syscall.SIGKILL) == nil {
				killed.Add(1)
			}
		}
	})

	start := time.Now()
	var sent atomic.Int64
	err = parallel(posters, posters, func(p int) error {
		for _, b := range streams[p] {
			if err := r.deliver(w, b, &resent, &split); err != nil {
				return err
			}
			sent.Add(int64(b.n))
		}
		return nil
	})
	close(done)
	killer.Wait()
	res.Seconds, res.Ops, res.Unit = time.Since(start).Seconds(), int(sent.Load()), "ticks"
	res.Params = map[string]any{"rules": len(w.rules), "symbols": len(w.symbols), "senders": posters}
	res.Extra["kills"], res.Extra["requests_resent"], res.Extra["requests_split_per_symbol"] = killed.Load(), resent.Load(), split.Load()
	if err != nil {
		return err
	}
	if _, err := r.waitReady(20 * time.Second); err != nil {
		return fmt.Errorf("engine did not come back after kill -9 (run it under ./run.sh): %w", err)
	}
	res.Checks = append(res.Checks, Check{Name: "engine was killed mid-run", OK: killed.Load() > 0, Detail: fmt.Sprintf("%d of %d kills landed", killed.Load(), kills)})
	w.verify(res, nil, w.users)
	return nil
}

// deliver sends one request until the engine has applied all of it. A
// request cut off by a crash may have been applied or not: sending it again
// is refused as out of order when it was. A request spans several shards,
// which commit separately, so after a crash it is sent again symbol by
// symbol, and each symbol's ticks are either all there or all missing.
func (r *Runner) deliver(w *workload, b batch, resent, split *atomic.Int64) error {
	for attempt := 0; ; attempt++ {
		code, out, _, err := r.do(context.Background(), http.MethodPost, "/eval/ticks", b.body, true)
		switch {
		case err == nil && code == http.StatusOK:
			return nil
		case err == nil && code == http.StatusBadRequest && attempt > 0:
			split.Add(1)
			return r.deliverBySymbol(w, b)
		case err == nil && code < 500:
			return fmt.Errorf("POST /eval/ticks: %d %s", code, out)
		}
		resent.Add(1)
		if _, err := r.waitReady(20 * time.Second); err != nil {
			return fmt.Errorf("engine did not come back after kill -9 (run it under ./run.sh): %w", err)
		}
	}
}

func (r *Runner) deliverBySymbol(w *workload, b batch) error {
	groups := make(map[int][]byte)
	var order []int
	for _, t := range b.ticks {
		body, ok := groups[t.symbol]
		if !ok {
			order = append(order, t.symbol)
			body = []byte(`{"ticks":[`)
		} else {
			body = append(body, ',')
		}
		groups[t.symbol] = appendTick(body, w.symbols[t.symbol], t.price, t.at)
	}
	for _, sym := range order {
		body := append(groups[sym], "]}"...)
		for {
			code, out, _, err := r.do(context.Background(), http.MethodPost, "/eval/ticks", body, true)
			if err == nil && (code == http.StatusOK || code == http.StatusBadRequest) {
				break // applied now, or already applied before the crash
			}
			if err == nil && code < 500 {
				return fmt.Errorf("POST /eval/ticks: %d %s", code, out)
			}
			if _, err := r.waitReady(20 * time.Second); err != nil {
				return err
			}
		}
	}
	return nil
}

func runLive(r *Runner, res *Result) error {
	st, err := r.status()
	if err != nil {
		return err
	}
	if !st.Feed.Connected {
		return errSkip("the engine's price feed is not connected")
	}
	n := r.scaled(1000, 20)
	symbols := make([]string, n)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("LT%s%d/USD", strings.ToUpper(r.id), i)
	}
	type owned struct{ user, id string }
	var created []owned
	defer func() {
		for _, o := range created {
			_, _, _, _ = r.do(context.Background(), http.MethodDelete, "/users/"+o.user+"/rules/"+o.id, nil, false)
		}
	}()
	// The fake feed walks every price around 100, so these flip often.
	for i := 0; i < n; i += 250 {
		for u, op := range []string{"gt", "lt", "crosses_above", "crosses_below"} {
			user := fmt.Sprintf("lt-%s-live-%d", r.id, u)
			id, _, err := r.createRule(user, symbols[i:min(i+250, n)], fmt.Sprintf(`{"left":{"price":{}},"op":%q,"right":{"value":100}}`, op))
			if err != nil {
				return err
			}
			created = append(created, owned{user, id})
		}
	}
	deadline := time.Now().Add(20 * time.Second)
	for st.Feed.Subscribed < n && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
		if st, err = r.status(); err != nil {
			return err
		}
	}
	if st.Feed.Subscribed < n {
		return fmt.Errorf("only %d of %d symbols subscribed after 20s", st.Feed.Subscribed, n)
	}
	before, start, maxQueue := st, time.Now(), 0
	for time.Since(start) < 15*time.Second {
		time.Sleep(250 * time.Millisecond)
		if st, err = r.status(); err != nil {
			return err
		}
		maxQueue = max(maxQueue, st.Stream.Queued)
	}
	res.Seconds, res.Unit = time.Since(start).Seconds(), "live ticks"
	res.Ops = int(st.Stream.Ticks - before.Stream.Ticks)
	res.Params = map[string]any{"symbols": n, "bindings": 4 * n}
	res.Extra["alerts_per_second"] = int(float64(st.Stream.Alerts-before.Stream.Alerts) / res.Seconds)
	res.Extra["tick_to_alert_ms"] = fmt.Sprintf("p50 %.3f, p99 %.3f, max %.3f (since engine start)", st.Stream.P50, st.Stream.P99, st.Stream.Max)
	res.Extra["max_queued_events"] = maxQueue
	res.Extra["dropped_out_of_order"] = st.Stream.OutOfOrder - before.Stream.OutOfOrder
	res.Checks = append(res.Checks, Check{Name: "feed keeps up", OK: maxQueue < 10_000, Detail: fmt.Sprintf("at most %d events queued", maxQueue)})
	return nil
}
