package stream

import (
	"cmp"
	"slices"
	"sort"

	"alertengine/app/condition"
)

// levelIndex holds the bindings of one symbol whose whole condition is the
// price against a constant ("price above 100", "price crosses below 95"),
// sorted by that constant.
//
// Such a rule can only change between holding and not holding on a tick
// that moves the price onto or across its level. So a tick that takes the
// price from a to b looks at the levels between a and b, found with one
// binary search, instead of at every rule on the symbol. Which rules are
// looked at is all the index decides: each one is then evaluated exactly
// as any other binding is, so indexed and walked rules cannot disagree.
type levelIndex struct {
	items  []levelItem
	sorted bool

	// due lists bindings to look at on the next tick wherever the price
	// goes: one that has never been evaluated since it was bound (new, or
	// restored after a restart, when the saved price can be older than the
	// saved trigger), and a crossing that has just fired, which stops
	// holding on the tick after it.
	due []*binding
}

type levelItem struct {
	level float64
	b     *binding
}

// priceLevel reports whether a rule's whole condition is the price compared
// with a constant by an operator the index covers, and returns the
// constant. Anything else, including an operator added later, is walked on
// every tick.
func priceLevel(tree *condition.Node) (level float64, crossing, ok bool) {
	if tree.Cmp == nil {
		return 0, false, false
	}
	if _, isPrice := tree.Cmp.Left.(condition.Price); !isPrice {
		return 0, false, false
	}
	c, isConst := tree.Cmp.Right.(condition.Const)
	if !isConst {
		return 0, false, false
	}
	switch tree.Cmp.Op {
	case "gt", "gte", "lt", "lte":
		return c.V, false, true
	case "crosses_above", "crosses_below":
		return c.V, true, true
	}
	return 0, false, false
}

func (ix *levelIndex) add(level float64, b *binding) {
	ix.items = append(ix.items, levelItem{level, b})
	ix.sorted = false
	ix.due = append(ix.due, b)
}

func (ix *levelIndex) remove(b *binding) {
	ix.items = slices.DeleteFunc(ix.items, func(it levelItem) bool { return it.b == b })
	ix.due = slices.DeleteFunc(ix.due, func(d *binding) bool { return d == b })
}

// collect appends to buf the bindings to evaluate for the tick that has
// just been applied to price, each once: those that are due, then those
// whose level lies between the previous and the current price, ends
// included. seq is the symbol's tick number.
func (ix *levelIndex) collect(buf []*binding, price *condition.Sample, seq uint64) []*binding {
	for _, b := range ix.due {
		b.seen = seq
		buf = append(buf, b)
	}
	ix.due = ix.due[:0]
	if !ix.sorted {
		slices.SortFunc(ix.items, func(a, b levelItem) int { return cmp.Compare(a.level, b.level) })
		ix.sorted = true
	}
	lo, hi := price.Cur.V, price.Cur.V
	if price.Prev.OK {
		lo, hi = min(lo, price.Prev.V), max(hi, price.Prev.V)
	}
	i := sort.Search(len(ix.items), func(i int) bool { return ix.items[i].level >= lo })
	for ; i < len(ix.items) && ix.items[i].level <= hi; i++ {
		if b := ix.items[i].b; b.seen != seq {
			buf = append(buf, b)
		}
	}
	return buf
}

// settle is called after an indexed binding has been evaluated.
func (ix *levelIndex) settle(b *binding) {
	if b.crossing && b.active {
		ix.due = append(ix.due, b)
	}
}
