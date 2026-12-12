package stream

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"alertengine/app/condition"
)

func TestPriceLevel(t *testing.T) {
	tests := []struct {
		name      string
		condition string
		level     float64
		crossing  bool
		indexed   bool
	}{
		{name: "price above a constant", condition: `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`, level: 10, indexed: true},
		{name: "price at or below a constant", condition: `{"left": {"price": {}}, "op": "lte", "right": {"value": 2.5}}`, level: 2.5, indexed: true},
		{name: "price crosses a constant", condition: `{"left": {"price": {}}, "op": "crosses_below", "right": {"value": 7}}`, level: 7, crossing: true, indexed: true},
		{name: "constant on the left", condition: `{"left": {"value": 10}, "op": "lt", "right": {"price": {}}}`},
		{name: "price against an indicator", condition: priceAboveSMA3},
		{name: "a group, even of one", condition: `{"all": [` + priceAbove10 + `]}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tree, err := condition.Parse(json.RawMessage(tc.condition))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			level, crossing, indexed := priceLevel(tree)
			if level != tc.level || crossing != tc.crossing || indexed != tc.indexed {
				t.Errorf("priceLevel = %v, %v, %v; want %v, %v, %v", level, crossing, indexed, tc.level, tc.crossing, tc.indexed)
			}
		})
	}
}

func TestLevelIndexCollect(t *testing.T) {
	var ix levelIndex
	byLevel := map[*binding]float64{}
	for _, level := range []float64{30, 10, 20, 20, 40} {
		b := &binding{}
		byLevel[b] = level
		ix.add(level, b)
	}
	levels := func(picked []*binding) []float64 {
		out := make([]float64, len(picked))
		for i, b := range picked {
			out[i] = byLevel[b]
		}
		slices.Sort(out)
		return out
	}
	sample := func(prev, cur float64) *condition.Sample {
		return &condition.Sample{Prev: condition.Value{V: prev, OK: true}, Cur: condition.Value{V: cur, OK: true}}
	}

	// Every binding is due once after it is added, wherever the price is.
	if got := levels(ix.collect(nil, sample(1, 2), 1)); !slices.Equal(got, []float64{10, 20, 20, 30, 40}) {
		t.Fatalf("first tick picked levels %v, want all five", got)
	}

	tests := []struct {
		name      string
		prev, cur float64
		want      []float64
	}{
		{name: "no level passed", prev: 21, cur: 29, want: []float64{}},
		{name: "upwards across two levels", prev: 15, cur: 35, want: []float64{20, 20, 30}},
		{name: "downwards across the same levels", prev: 35, cur: 15, want: []float64{20, 20, 30}},
		{name: "landing exactly on a level", prev: 25, cur: 30, want: []float64{30}},
		{name: "leaving a level", prev: 30, cur: 31, want: []float64{30}},
		{name: "standing on a level", prev: 20, cur: 20, want: []float64{20, 20}},
		{name: "beyond the last level", prev: 41, cur: 50, want: []float64{}},
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := levels(ix.collect(nil, sample(tc.prev, tc.cur), uint64(i+2))); !slices.Equal(got, tc.want) {
				t.Errorf("picked levels %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("a crossing that fired is looked at on the next tick", func(t *testing.T) {
		b := ix.items[0].b
		b.crossing, b.active = true, true
		ix.settle(b)
		picked := ix.collect(nil, sample(41, 50), 100)
		if len(picked) != 1 || picked[0] != b {
			t.Fatalf("picked %d bindings, want the crossing alone", len(picked))
		}
		if again := ix.collect(nil, sample(50, 51), 101); len(again) != 0 {
			t.Errorf("picked %d bindings on the tick after, want none", len(again))
		}
	})

	t.Run("a due binding inside the range is picked once", func(t *testing.T) {
		b := &binding{}
		byLevel[b] = 25
		ix.add(25, b)
		if got := levels(ix.collect(nil, sample(22, 28), 200)); !slices.Equal(got, []float64{25}) {
			t.Errorf("picked levels %v, want 25 once", got)
		}
	})

	t.Run("a removed binding is never picked", func(t *testing.T) {
		b := &binding{}
		ix.add(26, b)
		ix.remove(b)
		for _, picked := range ix.collect(nil, sample(22, 28), 300) {
			if picked == b {
				t.Error("picked a removed binding")
			}
		}
	})
}

// modelRule is what an engine that looks at every rule on every tick would
// keep for one rule: the reference the indexed engine must agree with.
type modelRule struct {
	user    string
	id      string
	symbol  string
	op      string
	level   float64
	active  bool
	started bool
	fired   []int
}

func (m *modelRule) step(sec int, prev float64, havePrev bool, cur float64) {
	first := !m.started
	m.started = true
	var holds bool
	switch m.op {
	case "gt":
		holds = cur > m.level
	case "gte":
		holds = cur >= m.level
	case "lt":
		holds = cur < m.level
	case "lte":
		holds = cur <= m.level
	case "crosses_above":
		holds = !first && havePrev && prev <= m.level && cur > m.level
	case "crosses_below":
		holds = !first && havePrev && prev >= m.level && cur < m.level
	}
	if holds && !m.active {
		m.fired = append(m.fired, sec)
	}
	m.active = holds
}

// TestIndexedRulesFireLikeAFullWalk drives the engine and a model that
// evaluates every rule on every tick through the same random history of
// rules created and deleted, ticks, and restarts, on a coarse price grid so
// that prices land exactly on levels and repeat. Every rule's alerts must
// be the same in both.
func TestIndexedRulesFireLikeAFullWalk(t *testing.T) {
	ops := []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"}
	symbols := []string{"EVAL:A", "EVAL:B"}
	for seed := range uint64(8) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 42))
			grid := func() float64 { return 95 + float64(rng.IntN(21))/2 } // 95, 95.5, ... 105
			e := start(t, t.TempDir())

			var live, all []*modelRule
			last := map[string]float64{}
			seen := map[string]bool{}
			sec := 0
			for range 600 {
				switch n := rng.IntN(100); {
				case n < 12 || len(live) == 0:
					m := &modelRule{
						user: fmt.Sprintf("u%d", len(all)), symbol: symbols[rng.IntN(len(symbols))],
						op: ops[rng.IntN(len(ops))], level: grid(),
					}
					cond := fmt.Sprintf(`{"left": {"price": {}}, "op": %q, "right": {"value": %v}}`, m.op, m.level)
					m.id = e.rule(m.user, m.symbol, cond).ID
					live, all = append(live, m), append(all, m)
				case n < 16:
					i := rng.IntN(len(live))
					if err := e.rules.Delete(live[i].user, live[i].id); err != nil {
						t.Fatalf("delete rule: %v", err)
					}
					live = slices.Delete(live, i, i+1)
				case n < 19:
					e = e.restart()
					for _, m := range live {
						m.started = true // a restored rule carries on
					}
				default:
					symbol := symbols[rng.IntN(len(symbols))]
					price := grid()
					if seen[symbol] && rng.IntN(5) == 0 {
						price = last[symbol] // a tick that does not move the price
					}
					sec++
					e.feed(at(symbol, sec, price))
					for _, m := range live {
						if m.symbol == symbol {
							m.step(sec, last[symbol], seen[symbol], price)
						}
					}
					last[symbol], seen[symbol] = price, true
				}
			}

			fired := 0
			for _, m := range all {
				got := e.fired(m.user)
				if !equal(got, m.fired) {
					t.Errorf("%s %s %v on %s fired at %v, a full walk fires at %v", m.user, m.op, m.level, m.symbol, got, m.fired)
				}
				fired += len(m.fired)
			}
			if fired == 0 {
				t.Error("no rule fired: the history tests nothing")
			}
		})
	}
}
