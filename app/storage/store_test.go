package storage_test

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"alertengine/app/storage"
)

// open opens the store at path without fsync, which no test here depends
// on. The store is closed when the test ends; a test that needs it closed
// earlier, to reopen the log or to inspect the file, calls the returned
// function.
func open(t *testing.T, path string) (s *storage.Store, closeStore func()) {
	t.Helper()
	return openWith(t, path, false)
}

func openWith(t *testing.T, path string, fsync bool) (s *storage.Store, closeStore func()) {
	t.Helper()
	s, err := storage.Open(path, fsync)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", path, err)
	}
	closeStore = sync.OnceFunc(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close() failed: %v", err)
		}
	})
	t.Cleanup(closeStore)
	return s, closeStore
}

func logPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "store.log")
}

func apply(t *testing.T, s *storage.Store, ops ...storage.Op) {
	t.Helper()
	if err := s.Apply(ops...); err != nil {
		t.Fatalf("Apply() failed: %v", err)
	}
}

func put(key, value string) storage.Op { return storage.Put(key, []byte(value)) }

// contents returns everything in the store.
func contents(t *testing.T, s *storage.Store) map[string]string {
	t.Helper()
	got := make(map[string]string)
	err := s.Scan("", func(key string, value []byte) error {
		got[key] = string(value)
		return nil
	})
	if err != nil {
		t.Fatalf("Scan() failed: %v", err)
	}
	return got
}

func wantContents(t *testing.T, s *storage.Store, want map[string]string) {
	t.Helper()
	if got := contents(t, s); !maps.Equal(got, want) {
		t.Errorf("store contents\n got: %v\nwant: %v", got, want)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func TestGet(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))

	if v, ok := s.Get("rule/1"); ok {
		t.Fatalf("Get on an empty store = %q, true", v)
	}

	apply(t, s, put("rule/1", "armed"))
	if v, ok := s.Get("rule/1"); !ok || string(v) != "armed" {
		t.Errorf("after Put: Get = %q, %v; want %q, true", v, ok, "armed")
	}

	apply(t, s, put("rule/1", "fired"))
	if v, ok := s.Get("rule/1"); !ok || string(v) != "fired" {
		t.Errorf("after overwrite: Get = %q, %v; want %q, true", v, ok, "fired")
	}

	apply(t, s, storage.Delete("rule/1"))
	if v, ok := s.Get("rule/1"); ok {
		t.Errorf("after Delete: Get = %q, true", v)
	}

	apply(t, s, storage.Delete("rule/1"), storage.Delete("never/existed"))
	wantContents(t, s, map[string]string{})
}

// A key with an empty value exists; only Delete removes a key.
func TestPutEmptyValue(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	s, closeStore := open(t, path)
	apply(t, s, storage.Put("nil", nil), storage.Put("empty", []byte{}))

	check := func(s *storage.Store) {
		t.Helper()
		for _, key := range []string{"nil", "empty"} {
			if v, ok := s.Get(key); !ok || len(v) != 0 {
				t.Errorf("Get(%q) = %q, %v; want an empty value that exists", key, v, ok)
			}
		}
	}
	check(s)
	closeStore()
	reopened, _ := open(t, path)
	check(reopened)
}

func TestBatchAppliesOperationsInOrder(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))
	apply(t, s, put("kept", "old"), put("removed", "old"))

	apply(t, s,
		put("kept", "first"),
		put("kept", "second"),
		storage.Delete("removed"),
		put("recreated", "first"),
		storage.Delete("recreated"),
		put("recreated", "second"),
		put("transient", "x"),
		storage.Delete("transient"),
	)
	wantContents(t, s, map[string]string{"kept": "second", "recreated": "second"})
}

func TestEmptyBatchWritesNothing(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	s, _ := open(t, path)
	apply(t, s, put("key", "value"))
	before := fileSize(t, path)

	if err := s.Apply(); err != nil {
		t.Errorf("Apply() with no operations failed: %v", err)
	}
	if err := s.Write(); err != nil {
		t.Errorf("Write() with no operations failed: %v", err)
	}
	if after := fileSize(t, path); after != before {
		t.Errorf("the log grew from %d to %d bytes for empty batches", before, after)
	}
}

// The store keeps its own copy of a value, so callers may reuse buffers.
func TestStoreCopiesValues(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))
	buf := []byte("original")

	apply(t, s, storage.Put("applied", buf))
	if err := s.Write(storage.Put("written", buf)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	copy(buf, "MODIFIED")

	wantContents(t, s, map[string]string{"applied": "original", "written": "original"})
}

func TestScan(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))
	// Inserted out of order, with keys that are prefixes of one another.
	apply(t, s,
		put("rule/2", "r2"), put("alert/10", "a10"), put("rules", "plural"), put("alert/1", "a1"),
		put("rule", "bare"), put("state/EUR/USD", "s"), put("alert/2", "a2"), put("rule/1", "r1"),
	)

	tests := []struct {
		prefix string
		want   []string
	}{
		{"", []string{"alert/1", "alert/10", "alert/2", "rule", "rule/1", "rule/2", "rules", "state/EUR/USD"}},
		{"alert/", []string{"alert/1", "alert/10", "alert/2"}},
		{"alert/1", []string{"alert/1", "alert/10"}},
		{"rule", []string{"rule", "rule/1", "rule/2", "rules"}},
		{"rule/", []string{"rule/1", "rule/2"}},
		{"state/EUR/USD", []string{"state/EUR/USD"}},
		{"state/EUR/USD/", nil},
		{"missing", nil},
	}
	for _, tt := range tests {
		t.Run("prefix="+tt.prefix, func(t *testing.T) {
			t.Parallel()
			var keys []string
			err := s.Scan(tt.prefix, func(key string, value []byte) error {
				if stored, _ := s.Get(key); !bytes.Equal(value, stored) {
					t.Errorf("Scan passed %q for %s, Get returns %q", value, key, stored)
				}
				keys = append(keys, key)
				return nil
			})
			if err != nil {
				t.Fatalf("Scan(%q) failed: %v", tt.prefix, err)
			}
			if !slices.Equal(keys, tt.want) {
				t.Errorf("Scan(%q) visited %q, want %q", tt.prefix, keys, tt.want)
			}
		})
	}
}

func TestScanStopsOnError(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))
	apply(t, s, put("a", "1"), put("b", "2"), put("c", "3"))
	stop := errors.New("stop here")

	var visited []string
	err := s.Scan("", func(key string, _ []byte) error {
		visited = append(visited, key)
		if key == "b" {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) {
		t.Errorf("Scan() error = %v, want the callback's error", err)
	}
	if want := []string{"a", "b"}; !slices.Equal(visited, want) {
		t.Errorf("Scan visited %q, want %q", visited, want)
	}
}

// Scan iterates over a snapshot, so the callback may write to the store:
// it neither deadlocks nor changes what the scan visits.
func TestScanCallbackMayWrite(t *testing.T) {
	t.Parallel()
	s, _ := open(t, logPath(t))
	apply(t, s, put("old/1", "x"), put("old/2", "y"), put("old/3", "z"))

	var visited []string
	err := s.Scan("old/", func(key string, value []byte) error {
		visited = append(visited, key)
		return s.Apply(
			storage.Delete("old/1"), storage.Delete("old/2"), storage.Delete("old/3"),
			storage.Put("new/"+strings.TrimPrefix(key, "old/"), value),
		)
	})
	if err != nil {
		t.Fatalf("Scan() failed: %v", err)
	}
	if want := []string{"old/1", "old/2", "old/3"}; !slices.Equal(visited, want) {
		t.Errorf("Scan visited %q, want the snapshot %q", visited, want)
	}
	wantContents(t, s, map[string]string{"new/1": "x", "new/2": "y", "new/3": "z"})
}

func TestStats(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	s, _ := open(t, path)

	// Live bytes are the keys and values currently stored.
	steps := []struct {
		name     string
		ops      []storage.Op
		wantLive int64
		wantKeys int
	}{
		{"first key", []storage.Op{put("a", "123")}, 4, 1},
		{"shorter value for the same key", []storage.Op{put("a", "1")}, 2, 1},
		{"second key with an empty value", []storage.Op{storage.Put("bb", nil)}, 4, 2},
		{"batch that adds and overwrites", []storage.Op{put("ccc", "33"), put("bb", "2")}, 10, 3},
		{"delete", []storage.Op{storage.Delete("a")}, 8, 2},
		{"delete of a missing key", []storage.Op{storage.Delete("zzz")}, 8, 2},
		{"delete everything", []storage.Op{storage.Delete("bb"), storage.Delete("ccc")}, 0, 0},
	}

	if log, live, keys := s.Stats(); log != 0 || live != 0 || keys != 0 {
		t.Fatalf("Stats() of a new store = %d, %d, %d; want zeros", log, live, keys)
	}
	var prevLog int64
	for _, step := range steps {
		apply(t, s, step.ops...)
		log, live, keys := s.Stats()
		if live != step.wantLive || keys != step.wantKeys {
			t.Errorf("%s: live bytes = %d, keys = %d; want %d and %d", step.name, live, keys, step.wantLive, step.wantKeys)
		}
		if log <= prevLog {
			t.Errorf("%s: log size went from %d to %d, want it to grow with every batch", step.name, prevLog, log)
		}
		if size := fileSize(t, path); log != size {
			t.Errorf("%s: log size = %d, the file has %d bytes", step.name, log, size)
		}
		prevLog = log
	}
}

func TestOpenCreatesMissingDirectories(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "data", "engine", "store.log")
	s, closeStore := open(t, path)
	apply(t, s, put("key", "value"))
	closeStore()

	reopened, _ := open(t, path)
	wantContents(t, reopened, map[string]string{"key": "value"})
}

func TestOpenFailsOnUnusablePath(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		path string
	}{
		{"the path is a directory", dir},
		{"a parent is a regular file", filepath.Join(file, "store.log")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s, err := storage.Open(tt.path, false)
			if err == nil {
				_ = s.Close()
				t.Fatalf("Open(%s) succeeded", tt.path)
			}
			if !strings.HasPrefix(err.Error(), "storage: ") {
				t.Errorf("error %q does not say it comes from storage", err)
			}
		})
	}
}

// TestConcurrentUse runs writers and readers against one store. Each
// writer applies batches of two operations that only make sense together;
// readers check that no snapshot ever shows half a batch. Run with -race.
func TestConcurrentUse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		fsync   bool
		writers int
		batches int
	}{
		{"without fsync", false, 12, 100},
		// Group commit: concurrent Apply calls share fsyncs.
		{"with fsync", true, 8, 25},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := logPath(t)
			s, closeStore := openWith(t, path, tt.fsync)

			// Writer w appends item/w/n and records n as its latest item,
			// in one batch.
			var writers sync.WaitGroup
			for w := range tt.writers {
				writers.Go(func() {
					for n := range tt.batches {
						err := s.Apply(
							put(fmt.Sprintf("item/%d/%d", w, n), "payload"),
							put(fmt.Sprintf("latest/%d", w), strconv.Itoa(n)),
						)
						if err != nil {
							t.Errorf("writer %d: Apply() failed: %v", w, err)
							return
						}
					}
				})
			}

			done := make(chan struct{})
			var readers sync.WaitGroup
			for range 4 {
				readers.Go(func() {
					for {
						select {
						case <-done:
							return
						default:
						}
						checkSnapshot(t, s, tt.writers)
						s.Stats()
					}
				})
			}
			writers.Wait()
			close(done)
			readers.Wait()

			want := contents(t, s)
			if got, wantKeys := len(want), tt.writers*(tt.batches+1); got != wantKeys {
				t.Errorf("store has %d keys after all writers finished, want %d", got, wantKeys)
			}
			for w := range tt.writers {
				if got, wantLatest := want[fmt.Sprintf("latest/%d", w)], strconv.Itoa(tt.batches-1); got != wantLatest {
					t.Errorf("writer %d: latest = %q, want %q", w, got, wantLatest)
				}
			}

			closeStore()
			reopened, _ := open(t, path)
			wantContents(t, reopened, want)
		})
	}
}

// checkSnapshot verifies the writers' invariant on one consistent view of
// the store: a writer whose latest item is n has exactly items 0..n.
func checkSnapshot(t *testing.T, s *storage.Store, writers int) {
	t.Helper()
	snapshot := contents(t, s)
	items := make([]int, writers)
	for key := range snapshot {
		if rest, ok := strings.CutPrefix(key, "item/"); ok {
			w, _ := strconv.Atoi(rest[:strings.IndexByte(rest, '/')])
			items[w]++
		}
	}
	for w, count := range items {
		latest, ok := snapshot[fmt.Sprintf("latest/%d", w)]
		if !ok {
			if count != 0 {
				t.Errorf("writer %d has %d items but no latest marker: half a batch is visible", w, count)
			}
			continue
		}
		if n, _ := strconv.Atoi(latest); count != n+1 {
			t.Errorf("writer %d: latest = %s with %d items: half a batch is visible", w, latest, count)
		}
		if v, ok := s.Get(fmt.Sprintf("item/%d/%s", w, latest)); !ok || string(v) != "payload" {
			t.Errorf("writer %d: item %s is marked latest but Get = %q, %v", w, latest, v, ok)
		}
	}
}

func TestOpenRefusesAStoreThatIsInUse(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.log")
	first, closeFirst := open(t, path)
	if err := first.Apply(storage.Put("rule/1", []byte("kept"))); err != nil {
		t.Fatalf("Apply() failed: %v", err)
	}

	if _, err := storage.Open(path, true); !errors.Is(err, storage.ErrInUse) {
		t.Fatalf("second Open() error = %v, want ErrInUse", err)
	}
	// The refused open must not have touched the log the first is writing.
	if err := first.Apply(storage.Put("rule/2", []byte("also kept"))); err != nil {
		t.Fatalf("Apply() after a refused open failed: %v", err)
	}
	closeFirst()

	second, closeSecond := open(t, path)
	defer closeSecond()
	for key, want := range map[string]string{"rule/1": "kept", "rule/2": "also kept"} {
		if got, ok := second.Get(key); !ok || string(got) != want {
			t.Errorf("Get(%q) = %q, %v; want %q once the first store is closed", key, got, ok, want)
		}
	}
}
