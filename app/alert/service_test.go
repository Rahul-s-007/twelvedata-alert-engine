package alert

import (
	"slices"
	"testing"
	"time"

	"alertengine/app/apierr"
	"alertengine/app/storage"
)

func TestParseTime(t *testing.T) {
	want := time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC)
	tests := []struct {
		name  string
		input string
		want  time.Time
	}{
		{name: "empty is the beginning of time", input: "", want: time.Time{}},
		{name: "blank is the beginning of time", input: "   ", want: time.Time{}},
		{name: "RFC 3339", input: "2026-12-12T15:00:00Z", want: want},
		{name: "RFC 3339 with milliseconds", input: "2026-12-12T15:00:00.250Z", want: want.Add(250 * time.Millisecond)},
		{name: "RFC 3339 with an offset", input: "2026-12-12T17:00:00+02:00", want: want},
		{name: "offset whose plus arrived as a space", input: "2026-12-12T17:00:00 02:00", want: want},
		{name: "surrounding spaces", input: " 2026-12-12T15:00:00Z ", want: want},
		{name: "unix seconds", input: "1797087600", want: want},
		{name: "unix seconds with a fraction", input: "1797087600.5", want: want.Add(500 * time.Millisecond)},
		{name: "unix milliseconds", input: "1797087600250", want: want.Add(250 * time.Millisecond)},
		{name: "zero is the unix epoch", input: "0", want: time.Unix(0, 0)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseTime(tc.input)
			if err != nil {
				t.Fatalf("ParseTime(%q): %v", tc.input, err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("ParseTime(%q) = %v, want %v", tc.input, got, tc.want)
			}
			if !got.IsZero() && got.Location() != time.UTC {
				t.Errorf("ParseTime(%q) is in %s, want UTC", tc.input, got.Location())
			}
		})
	}
}

func TestParseTimeRejects(t *testing.T) {
	for _, input := range []string{
		"yesterday",
		"2026-12-12",
		"2026-12-12 15:00:00",
		"12/12/2026",
		"15:00",
		"2026-12-12T15:00:00",
		"2026-13-45T15:00:00Z",
	} {
		t.Run(input, func(t *testing.T) {
			got, err := ParseTime(input)
			if err == nil {
				t.Fatalf("ParseTime(%q) = %v, want an error", input, got)
			}
			if kind := apierr.KindOf(err); kind != apierr.Invalid {
				t.Errorf("error kind = %v, want Invalid so that the API answers 400", kind)
			}
		})
	}
}

// newService returns a service holding three of alice's alerts, a second
// apart from t0, and one of bob's.
func newService(t *testing.T) (svc *Service, alice []*Alert, bob *Alert) {
	t.Helper()
	svc = NewService(newRepository(t, 100))
	alice = []*Alert{
		fired("alice", "r_1", "EUR/USD", 0),
		fired("alice", "r_1", "GBP/USD", time.Second),
		fired("alice", "r_2", "EUR/USD", 2*time.Second),
	}
	bob = fired("bob", "r_3", "EUR/USD", time.Second)
	if err := svc.Commit(append([]*Alert{bob}, alice...), nil); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return svc, alice, bob
}

func TestServiceList(t *testing.T) {
	svc, alice, bob := newService(t)

	tests := []struct {
		name  string
		user  string
		since string
		limit string
		want  []*Alert
	}{
		{name: "everything", user: "alice", want: alice},
		{name: "since an RFC 3339 time", user: "alice", since: "2026-12-12T15:00:01Z", want: alice[1:]},
		{name: "since unix seconds", user: "alice", since: "1797087602", want: alice[2:]},
		{name: "since unix milliseconds", user: "alice", since: "1797087600001", want: alice[1:]},
		{name: "since a time after the last alert", user: "alice", since: "2026-12-13T00:00:00Z", want: nil},
		{name: "limit", user: "alice", limit: "2", want: alice[:2]},
		{name: "since and limit", user: "alice", since: "2026-12-12T15:00:01Z", limit: "1", want: alice[1:2]},
		{name: "another user", user: "bob", want: []*Alert{bob}},
		{name: "user without alerts", user: "carol", want: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := svc.List(tc.user, tc.since, tc.limit)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if !slices.Equal(ids(parse(t, got)), ids(tc.want)) {
				t.Errorf("List = %v, want %v", ids(parse(t, got)), ids(tc.want))
			}
		})
	}
}

func TestServiceListRejectsBadParameters(t *testing.T) {
	svc, _, _ := newService(t)

	tests := []struct {
		name  string
		since string
		limit string
	}{
		{name: "since is not a time", since: "last tuesday"},
		{name: "since is a date without a time", since: "2026-12-12"},
		{name: "limit is zero", limit: "0"},
		{name: "limit is negative", limit: "-1"},
		{name: "limit is not a whole number", limit: "1.5"},
		{name: "limit is not a number", limit: "all"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := svc.List("alice", tc.since, tc.limit)
			if err == nil {
				t.Fatalf("List = %s, want an error", got)
			}
			if kind := apierr.KindOf(err); kind != apierr.Invalid {
				t.Errorf("error kind = %v (%v), want Invalid", kind, err)
			}
		})
	}
}

func TestServiceCommit(t *testing.T) {
	store := openStore(t, storePath(t))
	svc := NewService(NewRepository(store, 100))

	if err := svc.Commit(nil, nil); err != nil {
		t.Errorf("Commit of nothing = %v, want nil", err)
	}
	if logBytes, _, _ := store.Stats(); logBytes != 0 {
		t.Errorf("an empty commit wrote %d bytes to the store, want none", logBytes)
	}

	a := fired("alice", "r_1", "EUR/USD", 0)
	if err := svc.Commit([]*Alert{a}, []storage.Op{storage.Put("trigger/r_1/EUR/USD", []byte("fired"))}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if !svc.Exists(a.ID) || svc.Count() != 1 {
		t.Errorf("after Commit: Exists = %v, Count = %d, want true and 1", svc.Exists(a.ID), svc.Count())
	}
	if _, ok := store.Get("trigger/r_1/EUR/USD"); !ok {
		t.Error("state committed with the alert is not in the store")
	}

	// State alone is committed too: a rule can change state without firing.
	if err := svc.Commit(nil, []storage.Op{storage.Put("trigger/r_1/EUR/USD", []byte("armed"))}); err != nil {
		t.Fatalf("Commit of state alone: %v", err)
	}
	if got, _ := store.Get("trigger/r_1/EUR/USD"); string(got) != "armed" {
		t.Errorf("state = %q, want the value of the state-only commit", got)
	}
}
