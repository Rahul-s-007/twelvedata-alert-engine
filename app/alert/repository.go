package alert

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"alertengine/app/storage"
)

const keyPrefix = "alert/"

// Repository indexes alerts per user in detection order.
type Repository struct {
	store      *storage.Store
	maxPerUser int

	mu     sync.RWMutex
	byUser map[string][]*Alert
	ids    map[string]struct{}
}

// NewRepository returns a repository that keeps at most maxPerUser alerts
// for each user, dropping the oldest beyond that.
func NewRepository(store *storage.Store, maxPerUser int) *Repository {
	return &Repository{
		store: store, maxPerUser: maxPerUser,
		byUser: make(map[string][]*Alert), ids: make(map[string]struct{}),
	}
}

// Load reads stored alerts.
func (r *Repository) Load() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	err := r.store.Scan(keyPrefix, func(key string, value []byte) error {
		a := &Alert{}
		if err := json.Unmarshal(value, a); err != nil {
			return fmt.Errorf("alert: decode %s: %w", key, err)
		}
		r.ids[a.ID] = struct{}{}
		r.byUser[a.UserID] = append(r.byUser[a.UserID], a)
		return nil
	})
	for _, list := range r.byUser {
		sort.SliceStable(list, func(a, b int) bool { return list[a].DetectedAt.Before(list[b].DetectedAt.Time) })
	}
	return err
}

// Commit stores new alerts together with the engine state that produced
// them, in one atomic batch, then makes the alerts visible. Alerts whose
// ID is already stored are dropped: that is the last line of defence
// against a duplicate.
func (r *Repository) Commit(alerts []*Alert, state []storage.Op) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	ops := state
	fresh := alerts[:0:0]
	for _, a := range alerts {
		if _, dup := r.ids[a.ID]; dup {
			continue
		}
		value, err := json.Marshal(a)
		if err != nil {
			return fmt.Errorf("alert: encode: %w", err)
		}
		r.ids[a.ID] = struct{}{}
		ops = append(ops, storage.Put(keyPrefix+a.ID, value))
		fresh = append(fresh, a)
	}
	// Trim before applying so the deletes ride in the same batch.
	touched := make(map[string]bool)
	for _, a := range fresh {
		list := r.byUser[a.UserID]
		// Alerts arrive nearly in order; insert where detection time says.
		i := sort.Search(len(list), func(i int) bool { return list[i].DetectedAt.After(a.DetectedAt.Time) })
		list = append(list, nil)
		copy(list[i+1:], list[i:])
		list[i] = a
		r.byUser[a.UserID] = list
		touched[a.UserID] = true
	}
	for user := range touched {
		list := r.byUser[user]
		if extra := len(list) - r.maxPerUser; extra > 0 {
			for _, old := range list[:extra] {
				delete(r.ids, old.ID)
				ops = append(ops, storage.Delete(keyPrefix+old.ID))
			}
			r.byUser[user] = append(list[:0:0], list[extra:]...)
		}
	}
	return r.store.Apply(ops...)
}

// Since returns the user's alerts detected at or after since, oldest
// first, at most limit of them (0 means all).
func (r *Repository) Since(userID string, since time.Time, limit int) []*Alert {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := r.byUser[userID]
	i := sort.Search(len(list), func(i int) bool { return !list[i].DetectedAt.Before(since) })
	out := list[i:]
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return append([]*Alert{}, out...)
}

// Count returns the number of stored alerts.
func (r *Repository) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.ids)
}

// Exists reports whether an alert with this ID is stored.
func (r *Repository) Exists(id string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.ids[id]
	return ok
}
