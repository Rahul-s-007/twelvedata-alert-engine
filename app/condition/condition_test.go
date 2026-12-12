package condition_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"alertengine/app/condition"
)

// Operands shared by the tests of this package, as they appear in a rule.
const (
	price   = `{"price": {}}`
	hundred = `{"value": 100}`
	rsi5min = `{"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}`
	sma1day = `{"indicator": {"name": "sma", "interval": "1day", "time_period": 50}}`
	peRatio = `{"field": "statistics.valuations_metrics.trailing_pe"}`
	news    = `{"news": {}}`

	rsi5minKey = "rsi(5min,time_period=14)"
	sma1dayKey = "sma(1day,time_period=50)"
	peRatioKey = "statistics.valuations_metrics.trailing_pe"
)

// cmp builds a comparison from two operands.
func cmp(left, op, right string) string {
	return fmt.Sprintf(`{"left": %s, "op": %q, "right": %s}`, left, op, right)
}

// group builds an "all" or "any" group.
func group(kind string, conditions ...string) string {
	return fmt.Sprintf(`{%q: [%s]}`, kind, strings.Join(conditions, ", "))
}

func mustParse(t *testing.T, raw string) *condition.Node {
	t.Helper()
	tree, err := condition.Parse(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("Parse(%s) failed: %v", raw, err)
	}
	return tree
}

// wantError asserts that err is a *condition.Error at the given path whose
// reason mentions the given text.
func wantError(t *testing.T, err error, path, reason string) {
	t.Helper()
	var cerr *condition.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("error = %v (%T), want a *condition.Error", err, err)
	}
	if cerr.Path != path {
		t.Errorf("error path = %q, want %q (reason: %s)", cerr.Path, path, cerr.Reason)
	}
	if !strings.Contains(cerr.Reason, reason) {
		t.Errorf("error reason = %q, want it to contain %q", cerr.Reason, reason)
	}
}

// render prints a tree in a compact form, operands by key, so that a table
// can state the expected shape of a parsed condition in one line.
func render(n *condition.Node) string {
	renderGroup := func(kind string, children []*condition.Node) string {
		parts := make([]string, len(children))
		for i, c := range children {
			parts[i] = render(c)
		}
		return kind + "(" + strings.Join(parts, ", ") + ")"
	}
	switch {
	case n.All != nil:
		return renderGroup("all", n.All)
	case n.Any != nil:
		return renderGroup("any", n.Any)
	}
	return n.Cmp.Left.Key() + " " + n.Cmp.Op + " " + n.Cmp.Right.Key()
}

func TestParseComparison(t *testing.T) {
	t.Parallel()
	tree := mustParse(t, cmp(price, "gt", hundred))

	if tree.All != nil || tree.Any != nil {
		t.Errorf("a comparison has no children, got All=%v Any=%v", tree.All, tree.Any)
	}
	if tree.Cmp == nil {
		t.Fatal("Cmp is nil for a comparison")
	}
	if tree.Cmp.Left != (condition.Price{}) {
		t.Errorf("Left = %#v, want condition.Price{}", tree.Cmp.Left)
	}
	if tree.Cmp.Op != "gt" {
		t.Errorf("Op = %q, want %q", tree.Cmp.Op, "gt")
	}
	if tree.Cmp.Right != (condition.Const{V: 100}) {
		t.Errorf("Right = %#v, want condition.Const{V: 100}", tree.Cmp.Right)
	}
}

func TestParseTree(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "comparison",
			raw:  cmp(price, "gt", hundred),
			want: "price gt value:100",
		},
		{
			name: "all",
			raw:  group("all", cmp(price, "gt", hundred), cmp(rsi5min, "lt", `{"value": 30}`)),
			want: "all(price gt value:100, " + rsi5minKey + " lt value:30)",
		},
		{
			name: "any",
			raw:  group("any", cmp(price, "lte", hundred), cmp(price, "gte", `{"value": 200}`)),
			want: "any(price lte value:100, price gte value:200)",
		},
		{
			name: "group of one",
			raw:  group("any", cmp(price, "gt", hundred)),
			want: "any(price gt value:100)",
		},
		{
			name: "nested groups",
			raw: group("all",
				cmp(price, "gt", hundred),
				group("any",
					cmp(rsi5min, "crosses_above", `{"value": 70}`),
					group("all", cmp(rsi5min, "crosses_below", `{"value": 30}`), cmp(price, "lt", `{"value": 150}`)),
				),
			),
			want: "all(price gt value:100, any(" + rsi5minKey + " crosses_above value:70, " +
				"all(" + rsi5minKey + " crosses_below value:30, price lt value:150)))",
		},
		{
			name: "operands on both sides",
			raw:  cmp(price, "crosses_above", sma1day),
			want: "price crosses_above " + sma1dayKey,
		},
		{
			name: "surrounding whitespace",
			raw:  " \n\t" + cmp(price, "gt", hundred) + "\n",
			want: "price gt value:100",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := render(mustParse(t, tt.raw)); got != tt.want {
				t.Errorf("parsed tree\n got: %s\nwant: %s", got, tt.want)
			}
		})
	}
}

func TestParseRejectsMalformedTree(t *testing.T) {
	t.Parallel()
	valid := cmp(price, "gt", hundred)
	tests := []struct {
		name       string
		raw        string
		wantPath   string
		wantReason string
	}{
		{"empty input", ``, "condition", "must be a JSON object"},
		{"invalid JSON", `{"left": `, "condition", "must be a JSON object"},
		{"array instead of object", `[` + valid + `]`, "condition", "must be a JSON object"},
		{"empty object", `{}`, "condition", `missing "left"`},
		{"all and any together", `{"all": [` + valid + `], "any": [` + valid + `]}`, "condition", `both "all" and "any"`},
		{"group with a stray key", `{"all": [` + valid + `], "op": "gt"}`, "condition", `also found "op"`},
		{"group that is not an array", `{"all": ` + valid + `}`, "condition.all", "must be an array"},
		{"empty group", `{"any": []}`, "condition.any", "at least one condition"},
		{"group item that is not an object", `{"all": [` + valid + `, 5]}`, "condition.all[1]", "must be a JSON object"},
		{"unknown key in a comparison", `{"left": ` + price + `, "op": "gt", "right": ` + hundred + `, "then": 1}`, "condition", `unknown key "then"`},
		{"missing left", `{"op": "gt", "right": ` + hundred + `}`, "condition", `missing "left"`},
		{"missing op", `{"left": ` + price + `, "right": ` + hundred + `}`, "condition", `missing "op"`},
		{"missing right", `{"left": ` + price + `, "op": "gt"}`, "condition", `missing "right"`},
		{"operator that is not a string", `{"left": ` + price + `, "op": 1, "right": ` + hundred + `}`, "condition.op", "must be a string"},
		{"unknown operator", cmp(price, "eq", hundred), "condition.op", `unknown operator "eq"`},
		{"operator in the wrong case", cmp(price, "GT", hundred), "condition.op", `unknown operator "GT"`},
		{"unknown operand on the right", cmp(price, "gt", `{"volume": {}}`), "condition.right", `unknown operand "volume"`},
		{
			name:       "error deep in the tree",
			raw:        group("all", valid, group("any", valid, cmp(price, "above", hundred))),
			wantPath:   "condition.all[1].any[1].op",
			wantReason: `unknown operator "above"`,
		},
		{
			name:       "operand error deep in the tree",
			raw:        group("any", group("all", valid, cmp(price, "gt", `{"value": "high"}`))),
			wantPath:   "condition.any[0].all[1].right.value",
			wantReason: "finite number",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tree, err := condition.Parse(json.RawMessage(tt.raw))
			if err == nil {
				t.Fatalf("Parse(%s) = %s, want an error", tt.raw, render(tree))
			}
			wantError(t, err, tt.wantPath, tt.wantReason)
		})
	}
}

func TestErrorMessageStartsWithPath(t *testing.T) {
	t.Parallel()
	err := &condition.Error{Path: "condition.all[0].op", Reason: "unknown operator"}
	if got, want := err.Error(), "condition.all[0].op: unknown operator"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// The limits below are part of the rule language: 32 levels and 256
// comparisons per rule.
func TestParseDepthLimit(t *testing.T) {
	t.Parallel()
	const maxDepth = 32
	// nest wraps a comparison in the given number of groups, which puts
	// the comparison at depth groups+1.
	nest := func(groups int) string {
		return strings.Repeat(`{"all": [`, groups) + cmp(price, "gt", hundred) + strings.Repeat(`]}`, groups)
	}

	t.Run("at the limit", func(t *testing.T) {
		t.Parallel()
		tree := mustParse(t, nest(maxDepth-1))
		if got := len(tree.Operands()); got != 2 {
			t.Errorf("Operands() returned %d operands, want 2", got)
		}
	})
	t.Run("over the limit", func(t *testing.T) {
		t.Parallel()
		_, err := condition.Parse(json.RawMessage(nest(maxDepth)))
		if err == nil {
			t.Fatalf("Parse accepted a condition nested %d levels deep", maxDepth+1)
		}
		wantError(t, err, "condition"+strings.Repeat(".all[0]", maxDepth), "nested deeper than 32 levels")
	})
}

func TestParseComparisonLimit(t *testing.T) {
	t.Parallel()
	const maxLeaves = 256
	// spread distributes the comparisons over nested groups so that the
	// limit is shown to count the whole rule, not one group.
	spread := func(comparisons int) string {
		half := comparisons / 2
		leaves := slices.Repeat([]string{cmp(price, "gt", hundred)}, comparisons)
		return group("any", group("all", leaves[:half]...), group("all", leaves[half:]...))
	}

	t.Run("at the limit", func(t *testing.T) {
		t.Parallel()
		tree := mustParse(t, spread(maxLeaves))
		if got, want := len(tree.Operands()), 2*maxLeaves; got != want {
			t.Errorf("Operands() returned %d operands, want %d", got, want)
		}
	})
	t.Run("over the limit", func(t *testing.T) {
		t.Parallel()
		_, err := condition.Parse(json.RawMessage(spread(maxLeaves + 1)))
		if err == nil {
			t.Fatalf("Parse accepted %d comparisons", maxLeaves+1)
		}
		// 257 comparisons split 128 + 129: the last one is the 257th.
		wantError(t, err, "condition.any[1].all[128]", "more than 256 comparisons")
	})
}

func TestOperandsInOrder(t *testing.T) {
	t.Parallel()
	tree := mustParse(t, group("all",
		cmp(price, "gt", hundred),
		group("any", cmp(rsi5min, "lt", price), cmp(price, "lt", `{"value": 5}`)),
	))
	want := []string{"price", "value:100", rsi5minKey, "price", "price", "value:5"}

	var got []string
	for _, o := range tree.Operands() {
		got = append(got, o.Key())
	}
	if !slices.Equal(got, want) {
		t.Errorf("Operands() keys = %q, want %q", got, want)
	}
}

func TestProfile(t *testing.T) {
	t.Parallel()
	stream := condition.Profile{Mode: condition.ModeStream, Backtestable: true}
	intraday := condition.Profile{Mode: condition.ModeStream, Backtestable: false}
	daily := condition.Profile{Mode: condition.ModeDaily, Backtestable: true}
	dailyNews := condition.Profile{Mode: condition.ModeDaily, Backtestable: true, News: true}

	tests := []struct {
		name string
		raw  string
		want condition.Profile
	}{
		{"price against a constant", cmp(price, "gt", hundred), stream},
		{"constants only", cmp(hundred, "gt", `{"value": 1}`), stream},
		{"intraday indicator", cmp(rsi5min, "lt", `{"value": 30}`), intraday},
		{"intraday indicator with price", group("all", cmp(price, "gt", hundred), cmp(rsi5min, "lt", price)), intraday},
		{"daily indicator", cmp(sma1day, "gt", hundred), daily},
		{"daily indicator with price", cmp(price, "crosses_above", sma1day), daily},
		{"fundamentals field", cmp(peRatio, "lt", `{"value": 15}`), daily},
		{"news", cmp(news, "gt", `{"value": 0}`), dailyNews},
		{"news with a daily indicator", group("all", cmp(news, "gt", `{"value": 0}`), cmp(price, "gt", sma1day)), dailyNews},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := mustParse(t, tt.raw).Profile()
			if err != nil {
				t.Fatalf("Profile() failed: %v", err)
			}
			if got != tt.want {
				t.Errorf("Profile() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

// Parse accepts each operand on its own; it is Profile that refuses a rule
// whose operands are evaluated at different moments.
func TestProfileRejectsMixedScopes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		raw       string
		wantNamed []string
	}{
		{
			name:      "intraday and daily indicators in one comparison",
			raw:       cmp(rsi5min, "gt", sma1day),
			wantNamed: []string{rsi5minKey, sma1dayKey},
		},
		{
			name:      "intraday indicator and field in separate comparisons",
			raw:       group("all", cmp(rsi5min, "lt", `{"value": 30}`), cmp(peRatio, "lt", `{"value": 15}`)),
			wantNamed: []string{rsi5minKey, peRatioKey},
		},
		{
			name:      "intraday indicator and news",
			raw:       group("any", cmp(news, "gt", `{"value": 0}`), cmp(rsi5min, "gt", `{"value": 70}`)),
			wantNamed: []string{rsi5minKey, "news"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			profile, err := mustParse(t, tt.raw).Profile()
			if err == nil {
				t.Fatalf("Profile() = %+v, want an error", profile)
			}
			wantError(t, err, "condition", "mixes the intraday operand")
			for _, key := range tt.wantNamed {
				if !strings.Contains(err.Error(), key) {
					t.Errorf("error %q does not name the operand %s", err, key)
				}
			}
		})
	}
}
