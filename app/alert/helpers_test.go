package alert

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"alertengine/app/storage"
)

// t0 is the detection time the test alerts are spaced from.
var t0 = time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC)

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

// newRepository returns an empty repository on a fresh store.
func newRepository(t *testing.T, maxPerUser int) *Repository {
	t.Helper()
	return NewRepository(openStore(t, storePath(t)), maxPerUser)
}

// reopen closes store, as a shutdown would, and loads a new repository
// from the same file, as the next start would.
func reopen(t *testing.T, store *storage.Store, path string, maxPerUser int) *Repository {
	t.Helper()
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}
	repo := NewRepository(openStore(t, path), maxPerUser)
	if err := repo.Load(); err != nil {
		t.Fatalf("Load: %v", err)
	}
	return repo
}

// fired builds the alert of rule firing for symbol, detected the given
// time after t0. Its ID depends on those three alone.
func fired(user, rule, symbol string, after time.Duration) *Alert {
	at := t0.Add(after)
	return &Alert{
		ID:          ID(rule, symbol, TickCause(1, at)),
		RuleID:      rule,
		RuleName:    "rule " + rule,
		UserID:      user,
		Symbol:      symbol,
		TriggeredAt: Time{at.Add(-40 * time.Millisecond)},
		DetectedAt:  Time{at},
		Values:      map[string]any{"price": 279.95},
	}
}

// commit stores alerts, failing the test on error.
func commit(t *testing.T, repo *Repository, alerts ...*Alert) {
	t.Helper()
	if err := repo.Commit(alerts, nil); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

// ids lists the IDs of alerts, in order.
func ids(alerts []*Alert) []string {
	out := make([]string, len(alerts))
	for i, a := range alerts {
		out[i] = a.ID
	}
	return out
}

// asJSON renders v the way the API would, for comparing values that hold
// times and maps.
func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %T: %v", v, err)
	}
	return string(b)
}

// since returns what Since returns, decoded.
func since(t *testing.T, repo *Repository, user string, from time.Time, limit int) []*Alert {
	t.Helper()
	return parse(t, repo.Since(user, from, limit))
}

// parse decodes alerts served as JSON.
func parse(t *testing.T, raw []json.RawMessage) []*Alert {
	t.Helper()
	out := make([]*Alert, len(raw))
	for i, doc := range raw {
		out[i] = &Alert{}
		if err := json.Unmarshal(doc, out[i]); err != nil {
			t.Fatalf("decode alert %s: %v", doc, err)
		}
	}
	return out
}
