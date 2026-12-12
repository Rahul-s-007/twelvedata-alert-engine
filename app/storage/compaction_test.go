package storage_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"alertengine/app/storage"
)

// wantOnlyLog checks that compaction left nothing but the log behind: its
// temporary file must have replaced the log, not sit next to it.
func wantOnlyLog(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if name := e.Name(); name != filepath.Base(path) && name != filepath.Base(path)+".lock" {
			t.Errorf("unexpected file %s next to the log", e.Name())
		}
	}
}

// A log full of overwritten and deleted entries is rewritten when the
// store opens, so replay time follows live data instead of history.
func TestOpenCompactsTheLog(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	s, closeStore := open(t, path)

	// History: one key overwritten many times, and keys that come and go.
	for i := range 400 {
		apply(t, s, put("state/EUR/USD", fmt.Sprintf(`{"seq":%d,"pad":%q}`, i, strings.Repeat("x", 100))))
	}
	for i := range 100 {
		apply(t, s, put(fmt.Sprintf("tmp/%d", i), strings.Repeat("y", 50)))
	}
	for i := range 100 {
		apply(t, s, storage.Delete(fmt.Sprintf("tmp/%d", i)))
	}
	apply(t, s, put("rule/1", "kept"), storage.Put("rule/2", nil))

	want := contents(t, s)
	historyBytes, wantLive, wantKeys := s.Stats()
	if wantKeys != 3 {
		t.Fatalf("store has %d keys before compaction, want 3", wantKeys)
	}
	closeStore()

	compacted, closeCompacted := open(t, path)
	wantContents(t, compacted, want)
	logBytes, live, keys := compacted.Stats()
	if live != wantLive || keys != wantKeys {
		t.Errorf("after compaction: live bytes = %d, keys = %d; want %d and %d", live, keys, wantLive, wantKeys)
	}
	if logBytes >= historyBytes/10 {
		t.Errorf("log is %d bytes after compaction of %d bytes holding %d live bytes", logBytes, historyBytes, live)
	}
	if size := fileSize(t, path); size != logBytes {
		t.Errorf("Stats() reports a log of %d bytes, the file has %d", logBytes, size)
	}
	wantOnlyLog(t, path)

	// The rewritten log is the one new batches go to.
	apply(t, compacted, put("rule/3", "written after compaction"), storage.Delete("rule/1"))
	want["rule/3"] = "written after compaction"
	delete(want, "rule/1")
	closeCompacted()

	reopened, _ := open(t, path)
	wantContents(t, reopened, want)
}

func TestOpenCompactsAwayDeletedData(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	s, closeStore := open(t, path)
	apply(t, s, put("a", "1"), put("b", "2"))
	apply(t, s, storage.Delete("a"), storage.Delete("b"))
	closeStore()

	emptied, _ := open(t, path)
	wantContents(t, emptied, map[string]string{})
	if logBytes, live, keys := emptied.Stats(); logBytes != 0 || live != 0 || keys != 0 {
		t.Errorf("Stats() = %d, %d, %d for a store with everything deleted; want zeros", logBytes, live, keys)
	}
	if size := fileSize(t, path); size != 0 {
		t.Errorf("the log still has %d bytes", size)
	}
}

// A long-running engine overwrites symbol state all day, so the log is
// also compacted while the store is in use: once it has passed 64 MB and
// is several times larger than the live data. The swap to the rewritten
// file must be invisible to readers and writers.
func TestCompactionWhileRunning(t *testing.T) {
	if testing.Short() {
		t.Skip("writes about 70 MB to disk")
	}
	t.Parallel()
	const (
		valueSize = 4 << 20
		rounds    = 18 // 72 MB of history for 4 MB of live data
	)
	path := logPath(t)
	s, closeStore := open(t, path)

	value := make([]byte, valueSize)
	want := make(map[string]string, rounds+1)
	for round := range rounds {
		value[0], value[valueSize-1] = byte(round), byte(round)
		marker := fmt.Sprintf("round/%02d", round)
		apply(t, s, storage.Put("blob", value), put(marker, "done"))
		want[marker] = "done"
	}
	want["blob"] = string(value)

	logBytes, live, keys := s.Stats()
	if history := int64(rounds * valueSize); logBytes > history/2 {
		t.Errorf("log is %d bytes after %d bytes of writes with %d live bytes: it was not compacted", logBytes, history, live)
	}
	if keys != len(want) {
		t.Errorf("store has %d keys, want %d", keys, len(want))
	}
	if size := fileSize(t, path); size != logBytes {
		t.Errorf("Stats() reports a log of %d bytes, the file has %d", logBytes, size)
	}
	wantOnlyLog(t, path)
	wantContents(t, s, want)

	// Batches applied after the swap go to the new file.
	apply(t, s, put("after", "compaction"), storage.Delete("round/00"))
	want["after"] = "compaction"
	delete(want, "round/00")
	closeStore()

	reopened, _ := open(t, path)
	wantContents(t, reopened, want)
}
