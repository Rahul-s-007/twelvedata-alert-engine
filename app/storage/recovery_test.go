package storage_test

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"alertengine/app/storage"
)

// The record layout documented in the package comment: a little-endian
// payload length, a CRC-32C of the payload, then the payload.
const (
	lengthOffset = 0
	crcOffset    = 4
	headerSize   = 8
)

func readLog(t *testing.T, path string) []byte {
	t.Helper()
	log, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return log
}

func writeLog(t *testing.T, path string, log []byte) {
	t.Helper()
	if err := os.WriteFile(path, log, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestReopenRestoresData(t *testing.T) {
	t.Parallel()
	binaryValue := string([]byte{0x00, 0xff, 0x01, 0x00, '\n', 0x80})
	largeValue := strings.Repeat("0123456789abcdef", 1<<14) // 256 KiB

	for _, fsync := range []bool{false, true} {
		t.Run(fmt.Sprintf("fsync=%v", fsync), func(t *testing.T) {
			t.Parallel()
			path := logPath(t)
			s, closeStore := openWith(t, path, fsync)
			apply(t, s, put("rule/1", "v1"), put("rule/2", "v1"), put("rule/3", "v1"))
			apply(t, s, put("rule/1", "v2"), storage.Delete("rule/2"))
			apply(t, s, put("binary", binaryValue), put("large", largeValue), storage.Put("empty", nil))
			apply(t, s, put("ключ/€", "unicode key"))
			apply(t, s, put("gone", "x"))
			apply(t, s, storage.Delete("gone"))
			want := map[string]string{
				"rule/1": "v2", "rule/3": "v1",
				"binary": binaryValue, "large": largeValue, "empty": "",
				"ключ/€": "unicode key",
			}
			wantContents(t, s, want)
			_, wantLive, wantKeys := s.Stats()
			closeStore()

			// Twice: the second open reads a log the first one may have
			// rewritten.
			for attempt := 1; attempt <= 2; attempt++ {
				reopened, closeReopened := openWith(t, path, fsync)
				wantContents(t, reopened, want)
				if _, live, keys := reopened.Stats(); live != wantLive || keys != wantKeys {
					t.Errorf("reopen %d: live bytes = %d, keys = %d; want %d and %d", attempt, live, keys, wantLive, wantKeys)
				}
				closeReopened()
			}
		})
	}
}

// A killed process never calls Close. Whatever Apply or Write returned for
// has reached the operating system, so the next process finds it.
func TestDataSurvivesWithoutClose(t *testing.T) {
	t.Parallel()
	path := logPath(t)
	// The store of the "killed" process: used, then dropped without a
	// sync or an orderly close.
	killed, err := storage.Open(path, false)
	if err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	apply(t, killed, put("applied", "durable"))
	if err := killed.Write(put("written", "unsynced"), put("applied/too", "x")); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if err := killed.Write(storage.Delete("applied/too"), put("written/last", "y")); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	want := map[string]string{"applied": "durable", "written": "unsynced", "written/last": "y"}
	wantContents(t, killed, want)
	killed.Kill()

	restarted, _ := open(t, path)
	wantContents(t, restarted, want)
}

// TestBatchIsAllOrNothing simulates a crash at every possible point of
// writing a batch: the log is cut after each byte of the record. However
// much of it reached the disk, a restart must show the state before the
// batch, never a part of it. This is what ties an alert to the trigger
// flag that suppresses its repeat.
func TestBatchIsAllOrNothing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "store.log")
	s, closeStore := open(t, path)

	apply(t, s, put("trigger/rule-1", "armed"), put("pending/rule-1", "EUR/USD"))
	before := contents(t, s)
	committed := int(fileSize(t, path))

	apply(t, s,
		put("alert/0001", `{"rule":"rule-1","price":1.0853}`),
		put("trigger/rule-1", "fired"),
		storage.Delete("pending/rule-1"),
	)
	after := contents(t, s)
	closeStore()
	log := readLog(t, path)
	if maps.Equal(before, after) || len(log) <= committed+headerSize {
		t.Fatalf("the second batch changed nothing (log %d bytes, first batch %d)", len(log), committed)
	}

	for cut := committed; cut <= len(log); cut++ {
		crashed := filepath.Join(dir, fmt.Sprintf("cut-at-%d.log", cut))
		writeLog(t, crashed, log[:cut])
		recovered, closeRecovered := open(t, crashed)

		want := before
		if cut == len(log) {
			want = after
		}
		if got := contents(t, recovered); !maps.Equal(got, want) {
			t.Errorf("log cut at byte %d of %d (batch starts at %d)\n got: %v\nwant: %v", cut, len(log), committed, got, want)
		}
		closeRecovered()
	}
}

// TestDamagedTailIsDropped damages the end of a log in the ways a crash or
// a failing disk can, and checks three things: Open succeeds, every intact
// record before the damage survives, and the store keeps working, which
// requires the damaged bytes to be gone before new records are appended.
func TestDamagedTailIsDropped(t *testing.T) {
	t.Parallel()
	// The log holds two records; last is the offset of the second one.
	tests := []struct {
		name     string
		damage   func(log []byte, last int) []byte
		wantLast bool // whether the second record survives
	}{
		{
			name:   "cut inside the header",
			damage: func(log []byte, last int) []byte { return log[:last+headerSize/2] },
		},
		{
			name:   "cut right after the header",
			damage: func(log []byte, last int) []byte { return log[:last+headerSize] },
		},
		{
			name:   "cut one byte before the end",
			damage: func(log []byte, _ int) []byte { return log[:len(log)-1] },
		},
		{
			name: "bit flipped in the payload",
			damage: func(log []byte, _ int) []byte {
				log[len(log)-1] ^= 0x01
				return log
			},
		},
		{
			name: "bit flipped in the first payload byte",
			damage: func(log []byte, last int) []byte {
				log[last+headerSize] ^= 0x80
				return log
			},
		},
		{
			name: "bit flipped in the checksum",
			damage: func(log []byte, last int) []byte {
				log[last+crcOffset] ^= 0x10
				return log
			},
		},
		{
			name: "length shorter than the payload",
			damage: func(log []byte, last int) []byte {
				length := binary.LittleEndian.Uint32(log[last+lengthOffset:])
				binary.LittleEndian.PutUint32(log[last+lengthOffset:], length-1)
				return log
			},
		},
		{
			name: "length longer than the file",
			damage: func(log []byte, last int) []byte {
				binary.LittleEndian.PutUint32(log[last+lengthOffset:], 1<<20)
				return log
			},
		},
		{
			name: "length of four gigabytes",
			damage: func(log []byte, last int) []byte {
				binary.LittleEndian.PutUint32(log[last+lengthOffset:], 0xffffffff)
				return log
			},
		},
		{
			name:     "garbage after the last record",
			damage:   func(log []byte, _ int) []byte { return append(log, "\x05\x00\x00\x00junk after the log"...) },
			wantLast: true,
		},
		{
			name:     "a few stray bytes after the last record",
			damage:   func(log []byte, _ int) []byte { return append(log, 0xde, 0xad, 0xbe) },
			wantLast: true,
		},
		{
			// Some filesystems extend a file with zeros before the data
			// arrives. A zero header is a zero-length record whose checksum
			// (of nothing) is also zero, so only decoding can reject it.
			name:     "zero padding after the last record",
			damage:   func(log []byte, _ int) []byte { return append(log, make([]byte, 64)...) },
			wantLast: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := logPath(t)
			s, closeStore := open(t, path)
			apply(t, s, put("first/a", "kept"), put("first/b", "kept too"))
			last := int(fileSize(t, path))
			apply(t, s, put("second/a", "the tail"), storage.Delete("first/b"))
			closeStore()

			writeLog(t, path, tt.damage(readLog(t, path), last))

			want := map[string]string{"first/a": "kept", "first/b": "kept too"}
			if tt.wantLast {
				want = map[string]string{"first/a": "kept", "second/a": "the tail"}
			}
			recovered, closeRecovered := open(t, path)
			wantContents(t, recovered, want)

			// New writes must land after the last good record, not after
			// the damage, or the next restart would lose them.
			apply(t, recovered, put("third/a", "written after recovery"))
			if err := recovered.Write(put("third/b", "and once more")); err != nil {
				t.Fatalf("Write() after recovery failed: %v", err)
			}
			want["third/a"], want["third/b"] = "written after recovery", "and once more"
			wantContents(t, recovered, want)
			closeRecovered()

			restarted, _ := open(t, path)
			wantContents(t, restarted, want)
		})
	}
}

// A file that never held a valid record, such as one left by a crash
// during the very first write, opens as an empty store.
func TestOpenWithoutAnyValidRecord(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		log  []byte
	}{
		{"empty file", nil},
		{"three bytes", []byte{1, 2, 3}},
		{"text file", []byte("this was never a log\n")},
		{"zeros", make([]byte, 4096)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			path := logPath(t)
			writeLog(t, path, tt.log)

			s, closeStore := open(t, path)
			wantContents(t, s, map[string]string{})
			apply(t, s, put("key", "value"))
			closeStore()

			reopened, _ := open(t, path)
			wantContents(t, reopened, map[string]string{"key": "value"})
		})
	}
}

// A record can carry a valid checksum and still be undecodable. A key
// length near the top of uint64 used to overflow the bounds check.
func TestUndecodableRecordWithValidChecksum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.log")
	payload := binary.AppendUvarint(nil, 1) // one op
	payload = binary.AppendUvarint(payload, math.MaxUint64)
	record := make([]byte, 8, 8+len(payload))
	binary.LittleEndian.PutUint32(record[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(record[4:8], crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	writeLog(t, path, append(record, payload...))

	s, err := storage.Open(path, false)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = s.Close() }()
	if keys, _, _ := s.Stats(); keys != 0 {
		t.Fatalf("keys after opening a corrupt log: %d, want 0", keys)
	}
	if err := s.Apply(storage.Put("k", []byte("v"))); err != nil {
		t.Fatalf("write after recovery: %v", err)
	}
}
