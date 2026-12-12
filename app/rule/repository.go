package rule

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"

	"alertengine/app/storage"
)

const keyPrefix = "rule/"

// Repository keeps rules in memory, indexed by user, and durable in the
// store.
type Repository struct {
	store *storage.Store

	mu     sync.RWMutex
	byUser map[string]map[string]*Rule
}

// NewRepository returns an empty repository on top of store.
func NewRepository(store *storage.Store) *Repository {
	return &Repository{store: store, byUser: make(map[string]map[string]*Rule)}
}

// Load reads every stored rule. prepare parses a rule's condition; a rule
// that no longer parses is reported and skipped rather than stopping the
// engine.
func (r *Repository) Load(prepare func(*Rule) error) (skipped []error, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	err = r.store.Scan(keyPrefix, func(key string, value []byte) error {
		rule := &Rule{}
		if err := json.Unmarshal(value, rule); err != nil {
			skipped = append(skipped, fmt.Errorf("%s: %w", key, err))
			return nil
		}
		if err := prepare(rule); err != nil {
			skipped = append(skipped, fmt.Errorf("%s: %w", key, err))
			return nil
		}
		r.index(rule)
		return nil
	})
	return skipped, err
}

func (r *Repository) index(rule *Rule) {
	rules := r.byUser[rule.UserID]
	if rules == nil {
		rules = make(map[string]*Rule)
		r.byUser[rule.UserID] = rules
	}
	rules[rule.ID] = rule
}

// Save makes the rule durable, then visible.
func (r *Repository) Save(rule *Rule) error {
	value, err := json.Marshal(rule)
	if err != nil {
		return fmt.Errorf("rule: encode: %w", err)
	}
	if err := r.store.Apply(storage.Put(keyPrefix+rule.ID, value)); err != nil {
		return err
	}
	r.mu.Lock()
	r.index(rule)
	r.mu.Unlock()
	return nil
}

// Delete removes the user's rule and returns it, or nil if there is none.
func (r *Repository) Delete(userID, ruleID string) (*Rule, error) {
	r.mu.Lock()
	rule := r.byUser[userID][ruleID]
	if rule != nil {
		delete(r.byUser[userID], ruleID)
		if len(r.byUser[userID]) == 0 {
			delete(r.byUser, userID)
		}
	}
	r.mu.Unlock()
	if rule == nil {
		return nil, nil
	}
	return rule, r.store.Apply(storage.Delete(keyPrefix + ruleID))
}

// Get returns the user's rule, or nil.
func (r *Repository) Get(userID, ruleID string) *Rule {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byUser[userID][ruleID]
}

// List returns the user's rules, oldest first.
func (r *Repository) List(userID string) []*Rule {
	r.mu.RLock()
	out := make([]*Rule, 0, len(r.byUser[userID]))
	for _, rule := range r.byUser[userID] {
		out = append(out, rule)
	}
	r.mu.RUnlock()
	sortRules(out)
	return out
}

// Count returns how many rules the user has.
func (r *Repository) Count(userID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byUser[userID])
}

// All returns every rule, oldest first.
func (r *Repository) All() []*Rule {
	r.mu.RLock()
	var out []*Rule
	for _, rules := range r.byUser {
		for _, rule := range rules {
			out = append(out, rule)
		}
	}
	r.mu.RUnlock()
	sortRules(out)
	return out
}

func sortRules(rules []*Rule) {
	sort.Slice(rules, func(a, b int) bool {
		if !rules[a].CreatedAt.Equal(rules[b].CreatedAt) {
			return rules[a].CreatedAt.Before(rules[b].CreatedAt)
		}
		return rules[a].ID < rules[b].ID
	})
}
