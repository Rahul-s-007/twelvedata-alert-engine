package condition

// Bound is a condition tied to the samples of one symbol. An engine binds a
// rule once per symbol, then keeps the samples current and calls Eval: the
// hot path does no lookups and no allocation.
type Bound struct {
	root   boundNode
	leaves []*boundLeaf
}

type boundNode struct {
	all  []boundNode
	any  []boundNode
	leaf *boundLeaf
}

type boundLeaf struct {
	cmp         *Comparison
	left, right *Sample
}

// Bind resolves every operand to the sample that will carry its value.
// Constants are bound here; resolve is called for everything else and may
// return the same sample for operands with the same key.
func Bind(n *Node, resolve func(Operand) *Sample) *Bound {
	b := &Bound{}
	b.root = b.bind(n, func(o Operand) *Sample {
		if c, ok := o.(Const); ok {
			v := Value{V: c.V, OK: true}
			return &Sample{Cur: v, Prev: v}
		}
		return resolve(o)
	})
	return b
}

func (b *Bound) bind(n *Node, resolve func(Operand) *Sample) boundNode {
	switch {
	case n.All != nil:
		out := boundNode{all: make([]boundNode, len(n.All))}
		for i, c := range n.All {
			out.all[i] = b.bind(c, resolve)
		}
		return out
	case n.Any != nil:
		out := boundNode{any: make([]boundNode, len(n.Any))}
		for i, c := range n.Any {
			out.any[i] = b.bind(c, resolve)
		}
		return out
	}
	leaf := &boundLeaf{cmp: n.Cmp, left: resolve(n.Cmp.Left), right: resolve(n.Cmp.Right)}
	b.leaves = append(b.leaves, leaf)
	return boundNode{leaf: leaf}
}

// Eval reports whether the condition holds for the current samples.
func (b *Bound) Eval() bool { return b.root.eval(false) }

// EvalFirst is Eval for a rule's first step. Samples can be shared with
// rules that have been running for a while and so carry a previous value,
// but the new rule has not seen a previous step: for it, nothing can have
// crossed yet.
func (b *Bound) EvalFirst() bool { return b.root.eval(true) }

func (n *boundNode) eval(first bool) bool {
	switch {
	case n.leaf != nil:
		if first {
			return n.leaf.cmp.fn(&Sample{Cur: n.leaf.left.Cur}, &Sample{Cur: n.leaf.right.Cur})
		}
		return n.leaf.cmp.fn(n.leaf.left, n.leaf.right)
	case n.all != nil:
		for i := range n.all {
			if !n.all[i].eval(first) {
				return false
			}
		}
		return true
	}
	for i := range n.any {
		if n.any[i].eval(first) {
			return true
		}
	}
	return false
}

// Values returns the current value of every non-constant operand, keyed by
// operand key: the evidence attached to an alert.
func (b *Bound) Values() map[string]float64 {
	out := make(map[string]float64, len(b.leaves))
	for _, l := range b.leaves {
		for _, side := range []struct {
			o Operand
			s *Sample
		}{{l.cmp.Left, l.left}, {l.cmp.Right, l.right}} {
			if _, isConst := side.o.(Const); !isConst && side.s.Cur.OK {
				out[side.o.Key()] = side.s.Cur.V
			}
		}
	}
	return out
}
