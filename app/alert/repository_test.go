package alert

import (
	"slices"
	"sync"
	"testing"
	"time"

	"alertengine/app/storage"
)

func TestCommitStoresAlerts(t *testing.T) {
	repo := newRepository(t, 100)
	first := fired("alice", "r_1", "EUR/USD", 0)
	second := fired("alice", "r_1", "GBP/USD", time.Second)

	commit(t, repo, first, second)

	if got := repo.Count(); got != 2 {
		t.Errorf("Count = %d, want 2", got)
	}
	for _, a := range []*Alert{first, second} {
		if !repo.Exists(a.ID) {
			t.Errorf("Exists(%s) = false for a committed alert", a.ID)
		}
	}
	if repo.Exists(ID("r_1", "USD/JPY", "tick:1:0")) {
		t.Error("Exists = true for an alert that was never committed")
	}
	got := since(t, repo, "alice", time.Time{}, 0)
	if want := []*Alert{first, second}; asJSON(t, got) != asJSON(t, want) {
		t.Errorf("Since = %s\nwant %s", asJSON(t, got), asJSON(t, want))
	}
}

func TestCommitDropsDuplicates(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	repo := NewRepository(store, 100)

	// The same firing reaches the repository three times: twice in one
	// batch, and once more as a copy built from scratch, as after a retry.
	a := fired("alice", "r_1", "EUR/USD", 0)
	commit(t, repo, a, a)
	commit(t, repo, fired("alice", "r_1", "EUR/USD", 0))

	if got := repo.Count(); got != 1 {
		t.Errorf("Count = %d, want 1", got)
	}
	if got := ids(since(t, repo, "alice", time.Time{}, 0)); !slices.Equal(got, []string{a.ID}) {
		t.Errorf("Since = %v, want the alert once: [%s]", got, a.ID)
	}

	// The duplicate must not have reached the disk either.
	repo = reopen(t, store, path, 100)
	if got := ids(since(t, repo, "alice", time.Time{}, 0)); !slices.Equal(got, []string{a.ID}) {
		t.Errorf("Since after a restart = %v, want the alert once: [%s]", got, a.ID)
	}
}

func TestCommitWritesStateWithAlerts(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	repo := NewRepository(store, 100)
	if err := store.Apply(storage.Put("trigger/r_1/GBP/USD", []byte("armed"))); err != nil {
		t.Fatalf("seed state: %v", err)
	}

	a := fired("alice", "r_1", "EUR/USD", 0)
	state := []storage.Op{
		storage.Put("trigger/r_1/EUR/USD", []byte("fired")),
		storage.Delete("trigger/r_1/GBP/USD"),
	}
	if err := repo.Commit([]*Alert{a}, state); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	check := func(store *storage.Store, when string) {
		t.Helper()
		if got, ok := store.Get("trigger/r_1/EUR/USD"); !ok || string(got) != "fired" {
			t.Errorf("%s: trigger state = %q, %v, want the value committed with the alert", when, got, ok)
		}
		if _, ok := store.Get("trigger/r_1/GBP/USD"); ok {
			t.Errorf("%s: state deleted with the alert is still stored", when)
		}
	}
	check(store, "after the commit")

	reopened := reopen(t, store, path, 100)
	if !reopened.Exists(a.ID) {
		t.Error("alert lost in a restart")
	}
	check(reopened.store, "after a restart")
}

func TestCommitWritesStateOfDuplicateAlert(t *testing.T) {
	store := openStore(t, storePath(t))
	repo := NewRepository(store, 100)
	a := fired("alice", "r_1", "EUR/USD", 0)
	commit(t, repo, a)

	// The alert is known, but the state that comes with it is still new.
	if err := repo.Commit([]*Alert{a}, []storage.Op{storage.Put("stream/EUR/USD", []byte("seq=7"))}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got, ok := store.Get("stream/EUR/USD"); !ok || string(got) != "seq=7" {
		t.Errorf("state = %q, %v, want it stored although the alert was a duplicate", got, ok)
	}
	if got := repo.Count(); got != 1 {
		t.Errorf("Count = %d, want 1", got)
	}
}

func TestSince(t *testing.T) {
	repo := newRepository(t, 100)
	first := fired("alice", "r_1", "EUR/USD", 0)
	second := fired("alice", "r_1", "GBP/USD", time.Second)
	third := fired("alice", "r_2", "EUR/USD", 2*time.Second)
	// Engines commit independently, so alerts do not arrive in order.
	commit(t, repo, third)
	commit(t, repo, first, second)

	tests := []struct {
		name  string
		since time.Time
		limit int
		want  []*Alert
	}{
		{name: "from the beginning of time", since: time.Time{}, want: []*Alert{first, second, third}},
		{name: "the moment of an alert includes it", since: t0.Add(time.Second), want: []*Alert{second, third}},
		{name: "just after an alert excludes it", since: t0.Add(time.Second + time.Nanosecond), want: []*Alert{third}},
		{name: "after the last alert", since: t0.Add(time.Hour), want: nil},
		{name: "limit keeps the oldest", since: time.Time{}, limit: 2, want: []*Alert{first, second}},
		{name: "limit above the number of alerts", since: time.Time{}, limit: 10, want: []*Alert{first, second, third}},
		{name: "limit applies after since", since: t0.Add(time.Second), limit: 1, want: []*Alert{second}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := repo.Since("alice", tc.since, tc.limit)
			if !slices.Equal(ids(parse(t, got)), ids(tc.want)) {
				t.Errorf("Since = %v, want %v", ids(parse(t, got)), ids(tc.want))
			}
			if got == nil {
				t.Error("Since = nil, want an empty list: the API renders it as []")
			}
		})
	}
}

func TestSinceReturnsItsOwnSlice(t *testing.T) {
	repo := newRepository(t, 100)
	a := fired("alice", "r_1", "EUR/USD", 0)
	commit(t, repo, a)

	got := repo.Since("alice", time.Time{}, 0)
	got[0] = nil

	if again := since(t, repo, "alice", time.Time{}, 0); len(again) != 1 || again[0].ID != a.ID {
		t.Error("changing a returned list changed what the repository holds")
	}
}

func TestUsersSeeOnlyTheirOwnAlerts(t *testing.T) {
	repo := newRepository(t, 100)
	// One symbol fires rules of two users at the same moment.
	alice := fired("alice", "r_alice", "EUR/USD", 0)
	bob := fired("bob", "r_bob", "EUR/USD", 0)
	commit(t, repo, alice, bob)

	tests := []struct {
		user string
		want []string
	}{
		{user: "alice", want: []string{alice.ID}},
		{user: "bob", want: []string{bob.ID}},
		{user: "carol", want: []string{}},
	}
	for _, tc := range tests {
		t.Run(tc.user, func(t *testing.T) {
			if got := ids(since(t, repo, tc.user, time.Time{}, 0)); !slices.Equal(got, tc.want) {
				t.Errorf("Since(%s) = %v, want %v", tc.user, got, tc.want)
			}
		})
	}
	if got := repo.Count(); got != 2 {
		t.Errorf("Count = %d, want 2 across users", got)
	}
}

func TestCommitTrimsToMaxPerUser(t *testing.T) {
	const maxPerUser = 3
	// Five alerts for alice, oldest first, and one for bob.
	build := func() (alice []*Alert, bob *Alert) {
		for i := range 5 {
			alice = append(alice, fired("alice", "r_1", "EUR/USD", time.Duration(i)*time.Second))
		}
		return alice, fired("bob", "r_2", "EUR/USD", 0)
	}

	tests := []struct {
		name   string
		commit func(t *testing.T, repo *Repository, alice []*Alert, bob *Alert)
	}{
		{
			name: "one commit per alert",
			commit: func(t *testing.T, repo *Repository, alice []*Alert, bob *Alert) {
				commit(t, repo, bob)
				for _, a := range alice {
					commit(t, repo, a)
				}
			},
		},
		{
			name: "one batch larger than the limit",
			commit: func(t *testing.T, repo *Repository, alice []*Alert, bob *Alert) {
				commit(t, repo, append([]*Alert{bob}, alice...)...)
			},
		},
		{
			name: "late arrival of the oldest alert",
			commit: func(t *testing.T, repo *Repository, alice []*Alert, bob *Alert) {
				commit(t, repo, alice[1:]...)
				commit(t, repo, alice[0], bob)
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := storePath(t)
			store := openStore(t, path)
			repo := NewRepository(store, maxPerUser)
			alice, bob := build()
			tc.commit(t, repo, alice, bob)

			check := func(repo *Repository, when string) {
				t.Helper()
				if got, want := ids(since(t, repo, "alice", time.Time{}, 0)), ids(alice[2:]); !slices.Equal(got, want) {
					t.Errorf("%s: alice has %v, want her newest %d: %v", when, got, maxPerUser, want)
				}
				if got := ids(since(t, repo, "bob", time.Time{}, 0)); !slices.Equal(got, []string{bob.ID}) {
					t.Errorf("%s: bob has %v, want his alert untouched by alice's limit", when, got)
				}
				if got := repo.Count(); got != maxPerUser+1 {
					t.Errorf("%s: Count = %d, want %d", when, got, maxPerUser+1)
				}
				for _, dropped := range alice[:2] {
					if repo.Exists(dropped.ID) {
						t.Errorf("%s: trimmed alert %s still exists", when, dropped.ID)
					}
				}
			}
			check(repo, "after the commits")
			// Trimmed alerts must be gone from the disk too, or they would
			// come back with the next start.
			check(reopen(t, store, path, maxPerUser), "after a restart")
		})
	}
}

func TestLoadRestoresAlerts(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	repo := NewRepository(store, 100)

	alice := []*Alert{
		fired("alice", "r_1", "EUR/USD", 0),
		fired("alice", "r_1", "GBP/USD", 10*time.Millisecond),
		fired("alice", "r_2", "BTC/USD", 20*time.Millisecond),
		fired("alice", "r_1", "USD/JPY", 30*time.Millisecond),
	}
	bob := fired("bob", "r_3", "EUR/USD", 5*time.Millisecond)
	commit(t, repo, alice[2], bob)
	commit(t, repo, alice[0], alice[3], alice[1])

	restored := reopen(t, store, path, 100)

	if got := restored.Count(); got != 5 {
		t.Errorf("Count after a restart = %d, want 5", got)
	}
	// Every field survives, and alerts are back in detection order however
	// they are keyed on disk.
	if got, want := asJSON(t, since(t, restored, "alice", time.Time{}, 0)), asJSON(t, alice); got != want {
		t.Errorf("alice after a restart:\n got %s\nwant %s", got, want)
	}
	if got, want := asJSON(t, since(t, restored, "bob", time.Time{}, 0)), asJSON(t, []*Alert{bob}); got != want {
		t.Errorf("bob after a restart:\n got %s\nwant %s", got, want)
	}

	// A firing that was stored before the restart is still a duplicate.
	commit(t, restored, fired("alice", "r_1", "EUR/USD", 0))
	if got := restored.Count(); got != 5 {
		t.Errorf("Count = %d after committing a stored alert again, want 5", got)
	}
}

func TestLoadFailsOnUnreadableAlert(t *testing.T) {
	store := openStore(t, storePath(t))
	if err := store.Apply(storage.Put(keyPrefix+"a_broken", []byte("{not json"))); err != nil {
		t.Fatalf("seed store: %v", err)
	}
	if err := NewRepository(store, 100).Load(); err == nil {
		t.Error("Load = nil for a stored alert that does not decode")
	}
}

func TestCommitFromManyGoroutines(t *testing.T) {
	const workers, perWorker = 8, 25
	repo := newRepository(t, 1000)
	shared := fired("alice", "r_shared", "EUR/USD", 0)

	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			rule := "r_" + string(rune('a'+w))
			for i := range perWorker {
				a := fired("alice", rule, "EUR/USD", time.Duration(i)*time.Millisecond)
				// Every worker also reports the same shared firing.
				if err := repo.Commit([]*Alert{a, shared}, nil); err != nil {
					t.Errorf("Commit: %v", err)
					return
				}
				since(t, repo, "alice", time.Time{}, 10)
			}
		})
	}
	wg.Wait()

	if got, want := repo.Count(), workers*perWorker+1; got != want {
		t.Errorf("Count = %d, want %d: every distinct firing once", got, want)
	}
	got := since(t, repo, "alice", time.Time{}, 0)
	inOrder := slices.IsSortedFunc(got, func(a, b *Alert) int { return a.DetectedAt.Compare(b.DetectedAt.Time) })
	if !inOrder {
		t.Error("alerts committed concurrently are not in detection order")
	}
}

func TestAlertsDetectedTogetherKeepTheirOrderAcrossRestart(t *testing.T) {
	path := storePath(t)
	store := openStore(t, path)
	repo := NewRepository(store, 100)

	// Three alerts detected within one millisecond, which is all the API
	// shows of a detection time, stored out of tick order.
	var alerts []*Alert
	for i, tick := range []time.Duration{3 * time.Second, time.Second, 2 * time.Second} {
		a := fired("alice", "r_1", "EUR/USD", 0)
		a.ID = ID("r_1", "EUR/USD", TickCause(uint64(i), t0.Add(tick)))
		a.TriggeredAt = Time{t0.Add(tick)}
		a.DetectedAt = Time{t0.Add(time.Minute + time.Duration(i)*time.Microsecond)}
		alerts = append(alerts, a)
		commit(t, repo, a)
	}
	want := []string{alerts[1].ID, alerts[2].ID, alerts[0].ID} // by tick time

	if got := ids(since(t, repo, "alice", time.Time{}, 0)); !slices.Equal(got, want) {
		t.Errorf("order = %v, want tick order %v", got, want)
	}
	restored := reopen(t, store, path, 100)
	if got := ids(since(t, restored, "alice", time.Time{}, 0)); !slices.Equal(got, want) {
		t.Errorf("order after a restart = %v, want the same tick order %v", got, want)
	}
}
