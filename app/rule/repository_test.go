package rule

import (
	"slices"
	"testing"
	"time"
)

// stored builds a rule as the repository keeps it, created the given time
// after a fixed instant.
func stored(id, user string, after time.Duration) *Rule {
	created := time.Date(2026, time.December, 12, 15, 0, 0, 0, time.UTC).Add(after)
	return &Rule{ID: id, UserID: user, Name: id, Symbols: []string{"EUR/USD"}, Condition: []byte(priceAbove), CreatedAt: created}
}

// save stores rules, failing the test on error.
func save(t *testing.T, repo *Repository, rules ...*Rule) {
	t.Helper()
	for _, r := range rules {
		if err := repo.Save(r); err != nil {
			t.Fatalf("Save %s: %v", r.ID, err)
		}
	}
}

func TestRepositoryListsOldestFirst(t *testing.T) {
	repo := NewRepository(openStore(t, storePath(t)))
	save(t, repo,
		stored("r_c", "alice", 2*time.Second),
		stored("r_z", "alice", 0),
		stored("r_b", "bob", time.Second),
		// Created in the same instant: the ID decides, so the order is the
		// same on every call.
		stored("r_m", "alice", time.Second),
		stored("r_a", "alice", time.Second),
	)

	if got, want := ruleIDs(repo.List("alice")), []string{"r_z", "r_a", "r_m", "r_c"}; !slices.Equal(got, want) {
		t.Errorf("List(alice) = %v, want %v", got, want)
	}
	if got, want := ruleIDs(repo.All()), []string{"r_z", "r_a", "r_b", "r_m", "r_c"}; !slices.Equal(got, want) {
		t.Errorf("All = %v, want %v", got, want)
	}
	if got := repo.List("carol"); got == nil || len(got) != 0 {
		t.Errorf("List of a user without rules = %v, want an empty list: the API renders it as []", got)
	}
}

func TestRepositoryCount(t *testing.T) {
	repo := NewRepository(openStore(t, storePath(t)))
	save(t, repo, stored("r_1", "alice", 0), stored("r_2", "alice", time.Second), stored("r_3", "bob", 0))

	if _, err := repo.Delete("alice", "r_1"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	for user, want := range map[string]int{"alice": 1, "bob": 1, "carol": 0} {
		if got := repo.Count(user); got != want {
			t.Errorf("Count(%s) = %d, want %d", user, got, want)
		}
	}
}

func TestRepositoryDelete(t *testing.T) {
	repo := NewRepository(openStore(t, storePath(t)))
	rule := stored("r_1", "alice", 0)
	save(t, repo, rule)

	tests := []struct {
		name     string
		user, id string
		want     *Rule
	}{
		{name: "another user's rule", user: "bob", id: "r_1", want: nil},
		{name: "unknown rule", user: "alice", id: "r_2", want: nil},
		{name: "own rule", user: "alice", id: "r_1", want: rule},
		{name: "rule that was just deleted", user: "alice", id: "r_1", want: nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := repo.Delete(tc.user, tc.id)
			if err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if got != tc.want {
				t.Errorf("Delete returned %v, want %v", got, tc.want)
			}
		})
	}
	if got := repo.Get("alice", "r_1"); got != nil {
		t.Errorf("Get after Delete = %v, want nil", got)
	}
}

func TestRepositorySaveReplaces(t *testing.T) {
	repo := NewRepository(openStore(t, storePath(t)))
	save(t, repo, stored("r_1", "alice", 0))

	renamed := stored("r_1", "alice", 0)
	renamed.Name = "renamed"
	save(t, repo, renamed)

	if got := repo.Get("alice", "r_1"); got != renamed {
		t.Errorf("Get = %+v, want the rule saved last", got)
	}
	if got := repo.Count("alice"); got != 1 {
		t.Errorf("Count = %d, want 1: saving under the same ID replaces", got)
	}
}
