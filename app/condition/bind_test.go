package condition_test

import (
	"maps"
	"slices"
	"testing"

	"alertengine/app/condition"
)

// samples resolves operands to one sample per operand key, as an engine
// does: operands with the same key share a sample.
type samples map[string]*condition.Sample

func (s samples) resolve(o condition.Operand) *condition.Sample {
	sample, ok := s[o.Key()]
	if !ok {
		sample = &condition.Sample{}
		s[o.Key()] = sample
	}
	return sample
}

func (s samples) set(key string, v float64) {
	s[key].Prev = s[key].Cur
	s[key].Cur = value(v)
}

func TestBoundEvalGroups(t *testing.T) {
	t.Parallel()
	// Comparisons of constants are decided at bind time, which makes them
	// convenient true and false leaves.
	const (
		yes = `{"left": {"value": 2}, "op": "gt", "right": {"value": 1}}`
		no  = `{"left": {"value": 1}, "op": "gt", "right": {"value": 2}}`
	)
	tests := []struct {
		name string
		raw  string
		want bool
	}{
		{"true comparison", yes, true},
		{"false comparison", no, false},
		{"all: every condition holds", group("all", yes, yes, yes), true},
		{"all: one condition fails", group("all", yes, no, yes), false},
		{"all: single condition", group("all", no), false},
		{"any: one condition holds", group("any", no, no, yes), true},
		{"any: no condition holds", group("any", no, no), false},
		{"any: single condition", group("any", yes), true},
		{"all of any: satisfied", group("all", yes, group("any", no, yes)), true},
		{"all of any: inner group fails", group("all", yes, group("any", no, no)), false},
		{"any of all: satisfied", group("any", no, group("all", yes, yes)), true},
		{"any of all: inner group fails", group("any", no, group("all", yes, no)), false},
		{"three levels", group("any", group("all", yes, group("any", no, group("all", yes, yes)))), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			bound := condition.Bind(mustParse(t, tt.raw), func(o condition.Operand) *condition.Sample {
				t.Errorf("resolve was called for the constant %s", o.Key())
				return &condition.Sample{}
			})
			if got := bound.Eval(); got != tt.want {
				t.Errorf("Eval() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBindResolvesEveryNonConstantOperand(t *testing.T) {
	t.Parallel()
	tree := mustParse(t, group("all",
		cmp(price, "gt", hundred),
		group("any", cmp(rsi5min, "lt", `{"value": 30}`), cmp(peRatio, "lt", price)),
	))
	want := []string{"price", rsi5minKey, peRatioKey, "price"}

	var got []string
	condition.Bind(tree, func(o condition.Operand) *condition.Sample {
		got = append(got, o.Key())
		return &condition.Sample{}
	})
	if !slices.Equal(got, want) {
		t.Errorf("resolve was called for %q, want %q", got, want)
	}
}

// Bind keeps the samples it was given, so the engine updates them in place
// and Eval sees every change without binding again.
func TestBoundFollowsItsSamples(t *testing.T) {
	t.Parallel()
	tree := mustParse(t, group("all",
		cmp(price, "gt", hundred),
		group("any", cmp(rsi5min, "lt", `{"value": 30}`), cmp(rsi5min, "gt", `{"value": 70}`)),
	))
	state := samples{}
	bound := condition.Bind(tree, state.resolve)

	steps := []struct {
		name       string
		price, rsi float64
		want       bool
	}{
		{"price below the level", 99, 20, false},
		{"price above, rsi oversold", 101, 20, true},
		{"rsi back in the neutral zone", 101, 50, false},
		{"rsi overbought", 101, 80, true},
		{"price falls back", 100, 80, false},
	}
	if bound.Eval() {
		t.Error("Eval() = true before any operand has a value")
	}
	for _, s := range steps {
		state.set("price", s.price)
		state.set(rsi5minKey, s.rsi)
		if got := bound.Eval(); got != s.want {
			t.Errorf("%s (price=%v rsi=%v): Eval() = %v, want %v", s.name, s.price, s.rsi, got, s.want)
		}
	}
}

func TestBoundValues(t *testing.T) {
	t.Parallel()
	tree := mustParse(t, group("any",
		cmp(price, "gt", hundred),
		cmp(rsi5min, "lt", price),
		cmp(peRatio, "lt", `{"value": 15}`),
	))
	state := samples{}
	bound := condition.Bind(tree, state.resolve)

	if got := bound.Values(); len(got) != 0 {
		t.Errorf("Values() = %v before any operand has a value, want none", got)
	}

	state.set("price", 101.5)
	state.set(rsi5minKey, 28)
	// The field stays missing; constants are never evidence.
	want := map[string]float64{"price": 101.5, rsi5minKey: 28}
	if got := bound.Values(); !maps.Equal(got, want) {
		t.Errorf("Values() = %v, want %v", got, want)
	}

	state.set(peRatioKey, 12.25)
	state.set("price", 102)
	want = map[string]float64{"price": 102, rsi5minKey: 28, peRatioKey: 12.25}
	if got := bound.Values(); !maps.Equal(got, want) {
		t.Errorf("Values() after an update = %v, want %v", got, want)
	}
}

func TestBoundEvalFirstIgnoresPreviousValues(t *testing.T) {
	t.Parallel()
	crossing, err := condition.Parse([]byte(`{"any": [
		{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 100}},
		{"left": {"price": {}}, "op": "gt", "right": {"value": 200}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	// The sample already carries a previous value below the level, as it
	// would when another rule has been watching the symbol.
	price := &condition.Sample{Prev: condition.Value{V: 90, OK: true}, Cur: condition.Value{V: 110, OK: true}}
	bound := condition.Bind(crossing, func(condition.Operand) *condition.Sample { return price })

	if !bound.Eval() {
		t.Error("Eval = false, want true: 90 -> 110 crosses 100")
	}
	if bound.EvalFirst() {
		t.Error("EvalFirst = true, want false: on a rule's first step nothing has crossed yet")
	}
	price.Cur.V = 250
	if !bound.EvalFirst() {
		t.Error("EvalFirst = false, want true: comparisons of current values still apply")
	}
}
