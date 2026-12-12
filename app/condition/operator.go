package condition

import "sort"

// Value is an operand's value at one moment. OK is false when there is no
// value: an indicator still warming up, or a fundamentals path that does
// not exist for the symbol. Any comparison with a missing value is false.
type Value struct {
	V  float64
	OK bool
}

// Sample is an operand's value now and at the previous step: the previous
// tick on the stream, the previous candle in daily rules.
type Sample struct {
	Cur  Value
	Prev Value
}

// OpFunc decides a comparison from both sides' samples.
type OpFunc func(l, r *Sample) bool

// operators is the operator registry. To add an operator, add an entry.
var operators = map[string]OpFunc{
	"gt":  func(l, r *Sample) bool { return current(l, r) && l.Cur.V > r.Cur.V },
	"gte": func(l, r *Sample) bool { return current(l, r) && l.Cur.V >= r.Cur.V },
	"lt":  func(l, r *Sample) bool { return current(l, r) && l.Cur.V < r.Cur.V },
	"lte": func(l, r *Sample) bool { return current(l, r) && l.Cur.V <= r.Cur.V },
	// A crossing is true only at the step where it happens. With no
	// previous step there is nothing to cross from, so it is false.
	"crosses_above": func(l, r *Sample) bool {
		return current(l, r) && previous(l, r) && l.Prev.V <= r.Prev.V && l.Cur.V > r.Cur.V
	},
	"crosses_below": func(l, r *Sample) bool {
		return current(l, r) && previous(l, r) && l.Prev.V >= r.Prev.V && l.Cur.V < r.Cur.V
	},
}

func current(l, r *Sample) bool  { return l.Cur.OK && r.Cur.OK }
func previous(l, r *Sample) bool { return l.Prev.OK && r.Prev.OK }

// OperatorNames lists the supported operators, sorted.
func OperatorNames() []string {
	names := make([]string, 0, len(operators))
	for n := range operators {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}
