package rule

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"alertengine/app/storage"
)

// Conditions the tests build rules from. The first three differ in the
// engine that evaluates them.
const (
	priceAbove = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1.085}}`
	rsi5min    = `{"left": {"indicator": {"name": "rsi", "interval": "5min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`
	rsiDaily   = `{"left": {"indicator": {"name": "rsi", "interval": "1day", "time_period": 14}}, "op": "lt", "right": {"value": 30}}`
)

// ruleBody is the request body that creates a rule.
func ruleBody(name, symbols, condition string) []byte {
	return fmt.Appendf(nil, `{"name": %q, "symbols": %s, "condition": %s}`, name, symbols, condition)
}

// distinctSymbols returns a JSON array of n different symbols.
func distinctSymbols(t *testing.T, n int) string {
	t.Helper()
	symbols := make([]string, n)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("SYM%04d", i)
	}
	list, err := json.Marshal(symbols)
	if err != nil {
		t.Fatalf("marshal symbols: %v", err)
	}
	return string(list)
}

// sameJSON reports whether a and b are the same JSON value, whatever their
// spacing: a stored condition is compacted.
func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("not JSON: %s", a)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("not JSON: %s", b)
	}
	return reflect.DeepEqual(x, y)
}

// openStore opens the store at path and closes it when the test ends.
func openStore(t *testing.T, path string) *storage.Store {
	t.Helper()
	store, err := storage.Open(path, false)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	// A test that reopens the store has closed this handle already; the
	// second Close then fails, which is of no interest.
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// storePath returns the path of a store that does not exist yet.
func storePath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "engine.db")
}

// newService returns a rule service on a fresh store, with observers
// already subscribed.
func newService(t *testing.T, observers ...Observer) *Service {
	t.Helper()
	return serviceOn(openStore(t, storePath(t)), observers...)
}

// serviceOn returns a rule service on store. It does not load stored rules.
func serviceOn(store *storage.Store, observers ...Observer) *Service {
	svc := NewService(NewRepository(store), slog.New(slog.DiscardHandler))
	for _, o := range observers {
		svc.Subscribe(o)
	}
	return svc
}

// mustCreate creates a rule that is expected to be valid.
func mustCreate(t *testing.T, svc *Service, user string, body []byte) *Rule {
	t.Helper()
	r, err := svc.Create(user, body)
	if err != nil {
		t.Fatalf("Create for %s: %v\n%s", user, err, body)
	}
	return r
}

// recorder is an Observer that remembers what it was told, in order.
type recorder struct {
	mu     sync.Mutex
	events []string
}

func (rec *recorder) RuleAdded(r *Rule)   { rec.record("added " + r.ID) }
func (rec *recorder) RuleRemoved(r *Rule) { rec.record("removed " + r.ID) }

func (rec *recorder) record(event string) {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	rec.events = append(rec.events, event)
}

// seen returns the events so far.
func (rec *recorder) seen() []string {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return append([]string{}, rec.events...)
}

// ruleIDs lists the IDs of rules, in order.
func ruleIDs(rules []*Rule) []string {
	out := make([]string, len(rules))
	for i, r := range rules {
		out[i] = r.ID
	}
	return out
}
