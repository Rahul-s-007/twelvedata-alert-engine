package condition_test

import (
	"slices"
	"testing"

	"alertengine/app/condition"
)

func value(v float64) condition.Value { return condition.Value{V: v, OK: true} }

// now is a sample with a current value and no previous step.
func now(cur float64) condition.Sample { return condition.Sample{Cur: value(cur)} }

// step is a sample that moved from prev to cur.
func step(prev, cur float64) condition.Sample {
	return condition.Sample{Cur: value(cur), Prev: value(prev)}
}

// compare evaluates "left op right" through the public API: it binds a
// parsed comparison of two non-constant operands to the given samples.
func compare(t *testing.T, op string, left, right condition.Sample) bool {
	t.Helper()
	tree := mustParse(t, cmp(price, op, peRatio))
	return condition.Bind(tree, func(o condition.Operand) *condition.Sample {
		if _, isPrice := o.(condition.Price); isPrice {
			return &left
		}
		return &right
	}).Eval()
}

func TestOperatorNames(t *testing.T) {
	t.Parallel()
	want := []string{"crosses_above", "crosses_below", "gt", "gte", "lt", "lte"}
	if got := condition.OperatorNames(); !slices.Equal(got, want) {
		t.Errorf("OperatorNames() = %q, want %q", got, want)
	}
}

func TestComparisonOperators(t *testing.T) {
	t.Parallel()
	tests := []struct {
		op                    string
		below, equal, greater bool // result for left < right, left == right, left > right
	}{
		{op: "gt", greater: true},
		{op: "gte", equal: true, greater: true},
		{op: "lt", below: true},
		{op: "lte", below: true, equal: true},
	}
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			t.Parallel()
			if got := compare(t, tt.op, now(1), now(2)); got != tt.below {
				t.Errorf("1 %s 2 = %v, want %v", tt.op, got, tt.below)
			}
			if got := compare(t, tt.op, now(2), now(2)); got != tt.equal {
				t.Errorf("2 %s 2 = %v, want %v", tt.op, got, tt.equal)
			}
			if got := compare(t, tt.op, now(3), now(2)); got != tt.greater {
				t.Errorf("3 %s 2 = %v, want %v", tt.op, got, tt.greater)
			}
		})
	}
}

func TestCrossingOperators(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		op          string
		left, right condition.Sample
		want        bool
	}{
		{"above: from below", "crosses_above", step(1, 3), step(2, 2), true},
		{"above: from exactly on the line", "crosses_above", step(2, 3), step(2, 2), true},
		{"above: already above", "crosses_above", step(3, 4), step(2, 2), false},
		{"above: reaches the line without passing it", "crosses_above", step(1, 2), step(2, 2), false},
		{"above: stays below", "crosses_above", step(0, 1), step(2, 2), false},
		{"above: moves down through the line", "crosses_above", step(3, 1), step(2, 2), false},
		{"above: the line moves under a still value", "crosses_above", step(5, 5), step(6, 4), true},
		{"above: both sides move", "crosses_above", step(10, 12), step(11, 11.5), true},

		{"below: from above", "crosses_below", step(3, 1), step(2, 2), true},
		{"below: from exactly on the line", "crosses_below", step(2, 1), step(2, 2), true},
		{"below: already below", "crosses_below", step(1, 0), step(2, 2), false},
		{"below: reaches the line without passing it", "crosses_below", step(3, 2), step(2, 2), false},
		{"below: stays above", "crosses_below", step(4, 3), step(2, 2), false},
		{"below: moves up through the line", "crosses_below", step(1, 3), step(2, 2), false},
		{"below: the line moves over a still value", "crosses_below", step(5, 5), step(4, 6), true},
		{"below: both sides move", "crosses_below", step(12, 10), step(11, 10.5), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := compare(t, tt.op, tt.left, tt.right); got != tt.want {
				t.Errorf("left %v->%v %s right %v->%v = %v, want %v",
					tt.left.Prev.V, tt.left.Cur.V, tt.op, tt.right.Prev.V, tt.right.Cur.V, got, tt.want)
			}
		})
	}
}

// Every operator is false while either side has no value: an indicator
// that is warming up, or a field the symbol does not have. The samples
// below would satisfy the operator if the missing value were present.
func TestOperatorsAreFalseWithoutAValue(t *testing.T) {
	t.Parallel()
	rising, falling, line := step(1, 3), step(3, 1), step(2, 2)
	tests := []struct {
		op   string
		left condition.Sample
	}{
		{"gt", rising},
		{"gte", rising},
		{"crosses_above", rising},
		{"lt", falling},
		{"lte", falling},
		{"crosses_below", falling},
	}
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			t.Parallel()
			if !compare(t, tt.op, tt.left, line) {
				t.Fatalf("%s is false with every value present; the cases below prove nothing", tt.op)
			}
			withoutLeft, withoutRight := tt.left, line
			withoutLeft.Cur = condition.Value{}
			withoutRight.Cur = condition.Value{}
			if compare(t, tt.op, withoutLeft, line) {
				t.Errorf("%s is true although the left side has no value", tt.op)
			}
			if compare(t, tt.op, tt.left, withoutRight) {
				t.Errorf("%s is true although the right side has no value", tt.op)
			}
			if compare(t, tt.op, withoutLeft, withoutRight) {
				t.Errorf("%s is true although neither side has a value", tt.op)
			}
		})
	}
}

// A missing value keeps its zero V; operators must look at OK, not at V.
func TestMissingValueIsNotZero(t *testing.T) {
	t.Parallel()
	missing := condition.Sample{}
	if compare(t, "lt", missing, now(5)) {
		t.Error("a missing value compared as 0 < 5")
	}
	if compare(t, "gte", missing, missing) {
		t.Error("two missing values compared as equal")
	}
}

// A crossing needs a step to cross on. The first sample of a series has no
// previous value, on either side, so nothing can have crossed yet.
func TestCrossingNeedsAPreviousValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		op          string
		left, right condition.Sample
	}{
		{"above: left has no previous value", "crosses_above", now(3), step(2, 2)},
		{"above: right has no previous value", "crosses_above", step(1, 3), now(2)},
		{"above: neither has a previous value", "crosses_above", now(3), now(2)},
		{"below: left has no previous value", "crosses_below", now(1), step(2, 2)},
		{"below: right has no previous value", "crosses_below", step(3, 1), now(2)},
		{"below: neither has a previous value", "crosses_below", now(1), now(2)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if compare(t, tt.op, tt.left, tt.right) {
				t.Errorf("%s fired without a previous value", tt.op)
			}
		})
	}
}

// A crossing is an event, not a state: over a series of steps it is true
// exactly on the steps where the left side passes the right one.
func TestCrossingFiresOnlyOnTheCrossingStep(t *testing.T) {
	t.Parallel()
	prices := []float64{99, 100, 101, 102, 100, 99, 99, 101, 100, 98}
	tests := []struct {
		op   string
		want []bool
	}{
		// 100 -> 101 and 99 -> 101 pass above 100; touching 100 does not.
		{"crosses_above", []bool{false, false, true, false, false, false, false, true, false, false}},
		// 100 -> 99 and 100 -> 98 pass below 100; 102 -> 100 only touches it.
		{"crosses_below", []bool{false, false, false, false, false, true, false, false, false, true}},
	}
	for _, tt := range tests {
		t.Run(tt.op, func(t *testing.T) {
			t.Parallel()
			var sample condition.Sample
			bound := condition.Bind(mustParse(t, cmp(price, tt.op, hundred)),
				func(condition.Operand) *condition.Sample { return &sample })

			got := make([]bool, len(prices))
			for i, p := range prices {
				// One engine step: the current value becomes the previous one.
				sample.Prev = sample.Cur
				sample.Cur = value(p)
				got[i] = bound.Eval()
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("%s 100 over prices %v\n got: %v\nwant: %v", tt.op, prices, got, tt.want)
			}
		})
	}
}
