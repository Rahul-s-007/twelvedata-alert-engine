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

// Eval reports whether the condition holds for the current samples. A
// crossing compares each sample's previous value with its current one, so a
// rule created on a symbol that already has ticks can cross on its first
// step: the previous tick is the symbol's, whoever was watching it.
func (b *Bound) Eval() bool { return b.root.eval() }

func (n *boundNode) eval() bool {
	switch {
	case n.leaf != nil:
		return n.leaf.cmp.fn(n.leaf.left, n.leaf.right)
	case n.all != nil:
		for i := range n.all {
			if !n.all[i].eval() {
				return false
			}
		}
		return true
	}
	for i := range n.any {
		if n.any[i].eval() {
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
