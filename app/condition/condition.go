// Package condition is the rule language: it parses and validates a rule's
// condition tree and evaluates it against operand values.
//
// The language has three extension points, each a registry in one file:
// operands (operand.go), operators (operator.go) and, for indicators the
// stream can compute, package indicator. Engines never switch on operand
// names; they resolve an Operand to a Sample and call Bound.Eval.
package condition

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

const (
	maxDepth  = 32
	maxLeaves = 256
)

// Error is a validation failure. Path points at the offending part of the
// rule so that a caller, human or agent, knows exactly what to fix.
type Error struct {
	Path   string
	Reason string
}

func (e *Error) Error() string { return e.Path + ": " + e.Reason }

func errAt(path, format string, args ...any) *Error {
	return &Error{Path: path, Reason: fmt.Sprintf(format, args...)}
}

// Node is one node of a condition tree: a group (All or Any) or a
// comparison.
type Node struct {
	All []*Node
	Any []*Node
	Cmp *Comparison
}

// Comparison is a leaf: left op right.
type Comparison struct {
	Left  Operand
	Op    string
	Right Operand
	fn    OpFunc
}

// Parse validates a condition and returns its tree.
func Parse(raw json.RawMessage) (*Node, error) {
	leaves := 0
	return parseNode(raw, "condition", 1, &leaves)
}

func parseNode(raw json.RawMessage, path string, depth int, leaves *int) (*Node, error) {
	if depth > maxDepth {
		return nil, errAt(path, "nested deeper than %d levels", maxDepth)
	}
	obj, err := object(raw, path)
	if err != nil {
		return nil, err
	}
	_, hasAll := obj["all"]
	_, hasAny := obj["any"]
	switch {
	case hasAll && hasAny:
		return nil, errAt(path, `has both "all" and "any"; nest one inside the other`)
	case hasAll, hasAny:
		key := "all"
		if hasAny {
			key = "any"
		}
		if len(obj) != 1 {
			return nil, errAt(path, `a group has only the key %q, also found %s`, key, otherKeys(obj, key))
		}
		var items []json.RawMessage
		if err := json.Unmarshal(obj[key], &items); err != nil {
			return nil, errAt(path+"."+key, "must be an array of conditions")
		}
		if len(items) == 0 {
			return nil, errAt(path+"."+key, "must contain at least one condition")
		}
		children := make([]*Node, len(items))
		for i, item := range items {
			child, err := parseNode(item, fmt.Sprintf("%s.%s[%d]", path, key, i), depth+1, leaves)
			if err != nil {
				return nil, err
			}
			children[i] = child
		}
		if hasAll {
			return &Node{All: children}, nil
		}
		return &Node{Any: children}, nil
	}

	*leaves++
	if *leaves > maxLeaves {
		return nil, errAt(path, "more than %d comparisons in one rule", maxLeaves)
	}
	for key := range obj {
		if key != "left" && key != "op" && key != "right" {
			return nil, errAt(path, `unknown key %q; a condition is {"all": [...]}, {"any": [...]} or {"left", "op", "right"}`, key)
		}
	}
	for _, key := range []string{"left", "op", "right"} {
		if _, ok := obj[key]; !ok {
			return nil, errAt(path, `missing %q; a comparison needs "left", "op" and "right"`, key)
		}
	}
	var opName string
	if err := json.Unmarshal(obj["op"], &opName); err != nil {
		return nil, errAt(path+".op", "must be a string, one of: %s", strings.Join(OperatorNames(), ", "))
	}
	fn, ok := operators[opName]
	if !ok {
		return nil, errAt(path+".op", "unknown operator %q; use one of: %s", opName, strings.Join(OperatorNames(), ", "))
	}
	left, err := parseOperand(obj["left"], path+".left")
	if err != nil {
		return nil, err
	}
	right, err := parseOperand(obj["right"], path+".right")
	if err != nil {
		return nil, err
	}
	return &Node{Cmp: &Comparison{Left: left, Op: opName, Right: right, fn: fn}}, nil
}

// Operands returns every operand in the tree, in order, repeats included.
func (n *Node) Operands() []Operand {
	var out []Operand
	n.walk(func(c *Comparison) { out = append(out, c.Left, c.Right) })
	return out
}

func (n *Node) walk(fn func(*Comparison)) {
	for _, c := range n.All {
		c.walk(fn)
	}
	for _, c := range n.Any {
		c.walk(fn)
	}
	if n.Cmp != nil {
		fn(n.Cmp)
	}
}

// Mode says which engine evaluates a rule.
type Mode string

const (
	// ModeStream rules are checked on every tick.
	ModeStream Mode = "stream"
	// ModeDaily rules are checked on closed daily candles.
	ModeDaily Mode = "daily"
)

// Profile summarises what a condition needs, which decides where it runs.
type Profile struct {
	Mode Mode
	// Backtestable is false for rules that need intraday candles: a
	// backtest replays daily candles only.
	Backtestable bool
	// News is true when the rule reacts to news items.
	News bool
}

// Profile classifies the tree. Intraday indicators run on the stream; daily
// indicators, fundamentals and news run on daily data; the two cannot be
// mixed in one rule because they are evaluated at different moments.
func (n *Node) Profile() (Profile, error) {
	var intraday, daily, news string
	for _, o := range n.Operands() {
		switch o.Scope() {
		case ScopeIntraday:
			intraday = o.Key()
		case ScopeDaily:
			daily = o.Key()
		case ScopeNews:
			daily, news = o.Key(), o.Key()
		}
	}
	if intraday != "" && daily != "" {
		return Profile{}, errAt("condition", "mixes the intraday operand %s with the daily operand %s; put them in separate rules", intraday, daily)
	}
	if daily != "" {
		return Profile{Mode: ModeDaily, Backtestable: true, News: news != ""}, nil
	}
	return Profile{Mode: ModeStream, Backtestable: intraday == ""}, nil
}

func object(raw json.RawMessage, path string) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errAt(path, "must be a JSON object")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &obj); err != nil {
		return nil, errAt(path, "must be a JSON object")
	}
	return obj, nil
}

func otherKeys(obj map[string]json.RawMessage, except string) string {
	keys := make([]string, 0, len(obj))
	for k := range obj {
		if k != except {
			keys = append(keys, fmt.Sprintf("%q", k))
		}
	}
	sort.Strings(keys)
	return strings.Join(keys, ", ")
}
