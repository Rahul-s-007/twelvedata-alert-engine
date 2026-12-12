package alert

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"alertengine/app/storage"
)

const keyPrefix = "alert/"

// entry is one stored alert as the repository remembers it: what orders
// it, and its JSON, which is the store's own copy and is what the API
// serves. An alert is never decoded again after it is written, so a
// million alerts cost their JSON plus a few dozen bytes each.
type entry struct {
	detected  int64 // unix nanoseconds, to the millisecond the API shows
	triggered int64 // unix nanoseconds
	id        string
	raw       []byte
}

// newEntry builds the index entry of an alert from the times as they are
// stored, so the order is the same before and after a restart.
func newEntry(id string, detected, triggered time.Time, raw []byte) entry {
	return entry{
		detected:  nanos(detected.Truncate(time.Millisecond)),
		triggered: nanos(triggered),
		id:        id,
		raw:       raw,
	}
}

// compare orders alerts by detection time. Alerts detected in the same
// millisecond are ordered by the time of what fired them, then by ID, so
// a list never depends on the order in which alerts happened to be stored.
func (e entry) compare(o entry) int {
	if c := cmp.Compare(e.detected, o.detected); c != 0 {
		return c
	}
	if c := cmp.Compare(e.triggered, o.triggered); c != 0 {
		return c
	}
	return cmp.Compare(e.id, o.id)
}

// Repository indexes alerts per user in detection order.
type Repository struct {
	store      *storage.Store
	maxPerUser int

	mu     sync.RWMutex
	byUser map[string][]entry
	count  int
	// pending holds the IDs of alerts being written, so that the same
	// firing reported twice at once is still stored once.
	pending map[string]struct{}
}

// NewRepository returns a repository that keeps at most maxPerUser alerts
// for each user, dropping the oldest beyond that.
func NewRepository(store *storage.Store, maxPerUser int) *Repository {
	return &Repository{
		store: store, maxPerUser: maxPerUser,
		byUser: make(map[string][]entry), pending: make(map[string]struct{}),
	}
}

// Load indexes the stored alerts.
func (r *Repository) Load() error {
	type stored struct {
		key string
		raw []byte
	}
	var all []stored
	err := r.store.Scan(keyPrefix, func(key string, value []byte) error {
		all = append(all, stored{key, value})
		return nil
	})
	if err != nil {
		return err
	}
	// Only the user and the two times are needed from each alert;
	// reading them is spread over the CPUs so a restart stays quick with
	// millions of alerts.
	type indexed struct {
		user string
		entry
	}
	out := make([]indexed, len(all))
	workers := max(min(runtime.GOMAXPROCS(0), len(all)/1024), 1)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := w * len(all) / workers; i < (w+1)*len(all)/workers; i++ {
				var head struct {
					UserID      string `json:"user_id"`
					TriggeredAt Time   `json:"triggered_at"`
					DetectedAt  Time   `json:"detected_at"`
				}
				if err := json.Unmarshal(all[i].raw, &head); err != nil {
					errs[w] = fmt.Errorf("alert: decode %s: %w", all[i].key, err)
					return
				}
				id := strings.TrimPrefix(all[i].key, keyPrefix)
				out[i] = indexed{head.UserID, newEntry(id, head.DetectedAt.Time, head.TriggeredAt.Time, all[i].raw)}
			}
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range out {
		r.byUser[a.user] = append(r.byUser[a.user], a.entry)
	}
	r.count = len(out)
	for user, list := range r.byUser {
		slices.SortFunc(list, entry.compare)
		r.trim(user)
	}
	return nil
}

// Commit stores new alerts together with the engine state that produced
// them, in one atomic batch, then makes the alerts visible. Alerts whose
// ID is already stored are dropped: that is the last line of defence
// against a duplicate.
//
// No lock is held while the batch goes to disk, so commits from different
// shards share an fsync and readers never wait for one.
func (r *Repository) Commit(alerts []*Alert, state []storage.Op) error {
	ops := state
	fresh := alerts[:0:0]
	r.mu.Lock()
	for _, a := range alerts {
		if _, writing := r.pending[a.ID]; writing {
			continue
		}
		if _, stored := r.store.Get(keyPrefix + a.ID); stored {
			continue
		}
		r.pending[a.ID] = struct{}{}
		fresh = append(fresh, a)
	}
	r.mu.Unlock()

	var err error
	for _, a := range fresh {
		var value []byte
		if value, err = json.Marshal(a); err != nil {
			err = fmt.Errorf("alert: encode: %w", err)
			break
		}
		ops = append(ops, storage.Put(keyPrefix+a.ID, value))
	}
	if err == nil {
		err = r.store.Apply(ops...)
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range fresh {
		delete(r.pending, a.ID)
	}
	if err != nil {
		return err
	}
	touched := make(map[string]struct{})
	for _, a := range fresh {
		raw, _ := r.store.Get(keyPrefix + a.ID)
		e := newEntry(a.ID, a.DetectedAt.Time, a.TriggeredAt.Time, raw)
		list := r.byUser[a.UserID]
		// Alerts arrive nearly in order, so the place is near the end.
		i := sort.Search(len(list), func(i int) bool { return list[i].compare(e) > 0 })
		r.byUser[a.UserID] = slices.Insert(list, i, e)
		touched[a.UserID] = struct{}{}
	}
	r.count += len(fresh)
	for user := range touched {
		r.trim(user)
	}
	return nil
}

// trim drops a user's oldest alerts beyond the limit. The deletes are not
// forced to disk: if they are lost in a crash, Load trims again.
func (r *Repository) trim(user string) {
	list := r.byUser[user]
	extra := len(list) - r.maxPerUser
	if extra <= 0 {
		return
	}
	ops := make([]storage.Op, extra)
	for i, old := range list[:extra] {
		ops[i] = storage.Delete(keyPrefix + old.id)
	}
	r.byUser[user] = slices.Clone(list[extra:])
	r.count -= extra
	_ = r.store.Write(ops...)
}

// Since returns the user's alerts detected at or after since, oldest
// first, at most limit of them (0 means all), each as its stored JSON.
func (r *Repository) Since(userID string, since time.Time, limit int) []json.RawMessage {
	from := nanos(since)
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := r.byUser[userID]
	i := sort.Search(len(list), func(i int) bool { return list[i].detected >= from })
	list = list[i:]
	if limit > 0 && len(list) > limit {
		list = list[:limit]
	}
	out := make([]json.RawMessage, len(list))
	for i, e := range list {
		out[i] = e.raw
	}
	return out
}

// Count returns the number of stored alerts.
func (r *Repository) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.count
}

// Exists reports whether an alert with this ID is stored.
func (r *Repository) Exists(id string) bool {
	_, ok := r.store.Get(keyPrefix + id)
	return ok
}

// nanos is t in unix nanoseconds, clamped to what an int64 can hold (the
// years 1678 to 2262), so any time a client sends can be compared.
func nanos(t time.Time) int64 {
	switch {
	case t.Before(time.Unix(0, math.MinInt64)):
		return math.MinInt64
	case t.After(time.Unix(0, math.MaxInt64)):
		return math.MaxInt64
	}
	return t.UnixNano()
}
