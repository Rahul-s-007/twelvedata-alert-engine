package market

import (
	"errors"
	"testing"
	"time"
)

// entry builds a cache entry that weighs len(key)+size bytes.
func entry(key string, size int, expires time.Time) *cacheEntry {
	return &cacheEntry{key: key, body: make([]byte, size), expires: expires}
}

func TestCacheGet(t *testing.T) {
	stored := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	expires := stored.Add(time.Minute)

	tests := []struct {
		name string
		key  string
		now  time.Time
		want bool
	}{
		{name: "fresh entry", key: "price?symbol=AAPL", now: stored, want: true},
		{name: "still valid at the moment it expires", key: "price?symbol=AAPL", now: expires, want: true},
		{name: "expired", key: "price?symbol=AAPL", now: expires.Add(time.Nanosecond), want: false},
		{name: "unknown key", key: "price?symbol=MSFT", now: stored, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := newCache(1 << 10)
			c.put(&cacheEntry{key: "price?symbol=AAPL", body: []byte(`{"price":"279.95"}`), expires: expires})

			e, ok := c.get(tc.key, tc.now)
			if ok != tc.want {
				t.Fatalf("get(%q) found = %v, want %v", tc.key, ok, tc.want)
			}
			if ok && string(e.body) != `{"price":"279.95"}` {
				t.Errorf("body = %s, want the stored body", e.body)
			}
		})
	}
}

func TestCacheDropsExpiredEntry(t *testing.T) {
	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	c := newCache(1 << 10)
	c.put(entry("a", 9, now))

	if _, ok := c.get("a", now.Add(time.Second)); ok {
		t.Fatal("get returned an expired entry")
	}
	if entries, bytes := c.stats(); entries != 0 || bytes != 0 {
		t.Errorf("stats = %d entries, %d bytes after expiry, want the entry gone", entries, bytes)
	}
}

func TestCacheKeepsErrors(t *testing.T) {
	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	noData := &APIError{Code: 404, Message: "symbol not found"}
	c := newCache(1 << 10)
	c.put(&cacheEntry{key: "earnings?symbol=SPY", err: noData, expires: now.Add(time.Hour)})

	e, ok := c.get("earnings?symbol=SPY", now)
	if !ok {
		t.Fatal("cached error not found")
	}
	if !errors.Is(e.err, noData) {
		t.Errorf("err = %v, want the stored error", e.err)
	}
}

func TestCacheEvictsOldestWhenFull(t *testing.T) {
	later := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	now := later.Add(-time.Hour)
	c := newCache(30)

	// Each entry weighs 10 bytes: a 1-byte key and a 9-byte body.
	for _, key := range []string{"a", "b", "c"} {
		c.put(entry(key, 9, later))
	}
	if entries, bytes := c.stats(); entries != 3 || bytes != 30 {
		t.Fatalf("stats = %d entries, %d bytes, want 3 entries filling all 30 bytes", entries, bytes)
	}

	c.put(entry("d", 9, later))

	if _, ok := c.get("a", now); ok {
		t.Error("oldest entry survived a put into a full cache")
	}
	for _, key := range []string{"b", "c", "d"} {
		if _, ok := c.get(key, now); !ok {
			t.Errorf("entry %q was evicted, want only the oldest gone", key)
		}
	}
	if entries, bytes := c.stats(); entries != 3 || bytes != 30 {
		t.Errorf("stats = %d entries, %d bytes, want 3 entries, 30 bytes", entries, bytes)
	}
}

func TestCacheEvictsAsManyAsNeeded(t *testing.T) {
	later := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	c := newCache(30)
	for _, key := range []string{"a", "b", "c"} {
		c.put(entry(key, 9, later))
	}

	c.put(entry("big", 17, later)) // 20 bytes: room for one small entry only

	if _, ok := c.get("c", later); !ok {
		t.Error("newest small entry was evicted, want the two oldest gone")
	}
	if entries, bytes := c.stats(); entries != 2 || bytes != 30 {
		t.Errorf("stats = %d entries, %d bytes, want 2 entries, 30 bytes", entries, bytes)
	}
}

func TestCacheReplaceRefreshesEntry(t *testing.T) {
	later := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	c := newCache(30)
	c.put(entry("a", 9, later))
	c.put(entry("b", 9, later))

	// Replacing "a" must not count its bytes twice, and makes it the
	// youngest entry.
	c.put(&cacheEntry{key: "a", body: []byte("refreshed"), expires: later})
	if entries, bytes := c.stats(); entries != 2 || bytes != 20 {
		t.Fatalf("stats = %d entries, %d bytes after a replace, want 2 entries, 20 bytes", entries, bytes)
	}

	c.put(entry("c", 9, later))
	c.put(entry("d", 9, later))

	if _, ok := c.get("b", later); ok {
		t.Error(`"b" survived, want it evicted as the oldest once "a" was refreshed`)
	}
	e, ok := c.get("a", later)
	if !ok {
		t.Fatal(`refreshed "a" was evicted`)
	}
	if string(e.body) != "refreshed" {
		t.Errorf("body = %q, want the replacement", e.body)
	}
}

func TestCacheKeepsNewestEntryEvenWhenOversized(t *testing.T) {
	later := time.Date(2026, 12, 12, 16, 0, 0, 0, time.UTC)
	c := newCache(30)
	c.put(entry("a", 9, later))

	// A response larger than the whole cache is still worth one entry: it
	// pushes everything else out but is not thrown away itself.
	c.put(entry("huge", 100, later))

	if _, ok := c.get("huge", later); !ok {
		t.Error("the entry just stored is gone")
	}
	if _, ok := c.get("a", later); ok {
		t.Error("an older entry survived next to an oversized one")
	}
	if entries, _ := c.stats(); entries != 1 {
		t.Errorf("entries = %d, want 1", entries)
	}
}
