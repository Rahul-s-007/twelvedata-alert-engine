// Package storage is the engine's durable state: a key-value store backed by
// an append-only log of checksummed batches.
//
// Everything that must survive kill -9 goes through Apply: rules, alerts,
// trigger state and per-symbol stream state. A batch is one record, so the
// operations in it become visible after a restart together or not at all.
// That is what makes "one firing, one alert" hold across a crash: the alert
// and the trigger flag that suppresses its repeat are in the same batch.
//
// File layout, repeated:
//
//	length  uint32 little-endian   size of the payload
//	crc     uint32 little-endian   CRC-32C of the payload
//	payload a batch of put and delete operations
package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

const (
	headerSize = 8
	// maxRecord bounds one batch so a corrupt length cannot make replay
	// allocate gigabytes.
	maxRecord = 256 << 20
	// compactMinSize is the log size below which compaction never runs.
	compactMinSize = 64 << 20
	// compactRatio triggers compaction when the log is this many times
	// larger than the live data.
	compactRatio = 4

	opPut    = 1
	opDelete = 0
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Op is one operation in a batch. A nil Value deletes the key.
type Op struct {
	Key   string
	Value []byte
}

// Put returns an operation that sets key to value.
func Put(key string, value []byte) Op {
	if value == nil {
		value = []byte{}
	}
	return Op{Key: key, Value: value}
}

// Delete returns an operation that removes key.
func Delete(key string) Op { return Op{Key: key} }

// Store is safe for concurrent use.
type Store struct {
	path  string
	fsync bool

	// mu guards the file position and the in-memory copy.
	mu       sync.Mutex
	f        *os.File
	lock     *os.File // held for the life of the store; see acquire
	data     map[string][]byte
	logSize  int64
	liveSize int64
	written  uint64 // batches appended
	buf      []byte

	// syncMu serialises fsync and compaction. Lock order: syncMu, then mu.
	syncMu sync.Mutex
	synced uint64 // batches known to be on disk
}

// ErrInUse is returned by Open when another process has the store open.
var ErrInUse = errors.New("storage: the data directory is in use by another engine")

// Open loads the store at path, creating it if needed. A record torn by a
// crash is detected by its checksum and dropped: it was never acknowledged.
//
// One process owns a store. Opening truncates and may rewrite the log, so a
// second engine pointed at the same directory, even one that goes on to
// fail because its port is taken, would destroy what the first is writing.
// Open therefore takes a lock first and fails with ErrInUse if it is held.
func Open(path string, fsync bool) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("storage: create directory: %w", err)
	}
	lock, err := acquire(path + ".lock")
	if err != nil {
		return nil, err
	}
	s, err := load(path, fsync)
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	s.lock = lock
	return s, nil
}

// acquire takes an exclusive advisory lock on a file next to the log. The
// kernel drops it when the process ends, however it ends, so a kill -9
// never leaves a stale lock behind.
func acquire(path string) (*os.File, error) {
	lock, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w (%s)", ErrInUse, filepath.Dir(path))
		}
		return nil, fmt.Errorf("storage: lock: %w", err)
	}
	return lock, nil
}

func load(path string, fsync bool) (*Store, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open: %w", err)
	}
	s := &Store{path: path, fsync: fsync, f: f, data: make(map[string][]byte)}
	good, err := s.replay(f)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := f.Truncate(good); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("storage: truncate torn tail: %w", err)
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("storage: seek: %w", err)
	}
	s.logSize = good
	// Start every run from a compact log so replay time tracks live data,
	// not history.
	if s.logSize > 2*s.liveSize {
		if err := s.compactLocked(); err != nil {
			_ = s.f.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) replay(r io.Reader) (good int64, err error) {
	br := bufio.NewReaderSize(r, 1<<20)
	var hdr [headerSize]byte
	var buf []byte
	for {
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return good, nil
			}
			return good, fmt.Errorf("storage: read: %w", err)
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n > maxRecord {
			return good, nil
		}
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(br, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return good, nil
			}
			return good, fmt.Errorf("storage: read: %w", err)
		}
		if crc32.Checksum(buf, castagnoli) != sum {
			return good, nil
		}
		ops, err := decodeBatch(buf)
		if err != nil {
			return good, nil // undecodable despite a good checksum: stop here
		}
		s.applyToMemory(ops)
		good += headerSize + int64(n)
	}
}

func (s *Store) applyToMemory(ops []Op) {
	for _, op := range ops {
		if old, ok := s.data[op.Key]; ok {
			s.liveSize -= int64(len(op.Key) + len(old))
		}
		if op.Value == nil {
			delete(s.data, op.Key)
			continue
		}
		s.data[op.Key] = op.Value
		s.liveSize += int64(len(op.Key) + len(op.Value))
	}
}

// Apply makes a batch durable and visible, atomically. It returns once the
// batch is on disk (or handed to the OS when fsync is off).
func (s *Store) Apply(ops ...Op) error {
	seq, err := s.append(ops)
	if err != nil || seq == 0 {
		return err
	}
	return s.syncTo(seq)
}

// Write appends a batch without waiting for the disk. The batch is atomic
// and survives the process being killed, since it has reached the OS, but
// not a power failure. Use it for state that is cheap to lose: a later
// Apply makes it durable along with everything before it.
func (s *Store) Write(ops ...Op) error {
	_, err := s.append(ops)
	return err
}

func (s *Store) append(ops []Op) (seq uint64, err error) {
	if len(ops) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	s.buf = encodeBatch(s.buf[:0], ops)
	if len(s.buf)-headerSize > maxRecord {
		s.mu.Unlock()
		return 0, fmt.Errorf("storage: batch of %d bytes exceeds the %d byte limit", len(s.buf), maxRecord)
	}
	if _, err := s.f.Write(s.buf); err != nil {
		s.mu.Unlock()
		return 0, fmt.Errorf("storage: append: %w", err)
	}
	s.logSize += int64(len(s.buf))
	// Values are retained: copy so callers may reuse their buffers.
	for i := range ops {
		if ops[i].Value != nil {
			ops[i].Value = append([]byte{}, ops[i].Value...)
		}
	}
	s.applyToMemory(ops)
	s.written++
	seq = s.written
	s.mu.Unlock()
	return seq, nil
}

// syncTo is group commit: concurrent Apply calls share one fsync. A caller
// that arrives while another's fsync already covered its batch returns
// without syncing again.
func (s *Store) syncTo(seq uint64) error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if s.synced < seq {
		s.mu.Lock()
		target, f := s.written, s.f
		s.mu.Unlock()
		if s.fsync {
			if err := f.Sync(); err != nil {
				return fmt.Errorf("storage: sync: %w", err)
			}
		}
		s.synced = target
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logSize > compactMinSize && s.logSize > compactRatio*s.liveSize {
		return s.compactLocked()
	}
	return nil
}

// compactLocked rewrites the log as one snapshot of live keys and swaps it
// in with a rename, so a crash at any point leaves either the old log or
// the new one, both complete.
func (s *Store) compactLocked() error {
	tmp := s.path + ".compact"
	out, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("storage: compact: %w", err)
	}
	w := bufio.NewWriterSize(out, 1<<20)
	var size int64
	batch := make([]Op, 0, 1024)
	var bytesInBatch int
	var buf []byte
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		buf = encodeBatch(buf[:0], batch)
		size += int64(len(buf))
		batch, bytesInBatch = batch[:0], 0
		_, err := w.Write(buf)
		return err
	}
	for k, v := range s.data {
		batch = append(batch, Op{Key: k, Value: v})
		bytesInBatch += len(k) + len(v)
		if len(batch) == cap(batch) || bytesInBatch > 4<<20 {
			if err := flush(); err != nil {
				_ = out.Close()
				return fmt.Errorf("storage: compact: %w", err)
			}
		}
	}
	err = flush()
	if err == nil {
		err = w.Flush()
	}
	if err == nil {
		err = out.Sync()
	}
	if err == nil {
		err = os.Rename(tmp, s.path)
	}
	if err != nil {
		_ = out.Close()
		return fmt.Errorf("storage: compact: %w", err)
	}
	if dir, err := os.Open(filepath.Dir(s.path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	_ = s.f.Close()
	s.f, s.logSize = out, size
	return nil
}

// Scan calls fn for every key with the prefix, in key order. The value must
// not be modified.
func (s *Store) Scan(prefix string, fn func(key string, value []byte) error) error {
	s.mu.Lock()
	keys := make([]string, 0, 64)
	for k := range s.data {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	values := make([][]byte, len(keys))
	for i, k := range keys {
		values[i] = s.data[k]
	}
	s.mu.Unlock()
	for i, k := range keys {
		if err := fn(k, values[i]); err != nil {
			return err
		}
	}
	return nil
}

// Get returns the value stored at key.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// Stats reports the log size and the size of live data, in bytes.
func (s *Store) Stats() (logBytes, liveBytes int64, keys int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logSize, s.liveSize, len(s.data)
}

// Close syncs and closes the log.
func (s *Store) Close() error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	syncErr := s.f.Sync()
	closeErr := s.f.Close()
	_ = s.lock.Close() // releases the lock
	if closeErr != nil && syncErr == nil {
		return fmt.Errorf("storage: close: %w", closeErr)
	}
	return syncErr
}

func encodeBatch(buf []byte, ops []Op) []byte {
	buf = append(buf, make([]byte, headerSize)...)
	buf = binary.AppendUvarint(buf, uint64(len(ops)))
	for _, op := range ops {
		buf = binary.AppendUvarint(buf, uint64(len(op.Key)))
		buf = append(buf, op.Key...)
		if op.Value == nil {
			buf = append(buf, opDelete)
			continue
		}
		buf = append(buf, opPut)
		buf = binary.AppendUvarint(buf, uint64(len(op.Value)))
		buf = append(buf, op.Value...)
	}
	payload := buf[headerSize:]
	binary.LittleEndian.PutUint32(buf[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[4:8], crc32.Checksum(payload, castagnoli))
	return buf
}

var errCorrupt = errors.New("storage: corrupt batch")

func decodeBatch(p []byte) ([]Op, error) {
	n, w := binary.Uvarint(p)
	if w <= 0 {
		return nil, errCorrupt
	}
	p = p[w:]
	ops := make([]Op, 0, min(n, 4096))
	for range n {
		kl, w := binary.Uvarint(p)
		if w <= 0 || kl >= uint64(len(p)-w) { // the key and its kind byte must fit
			return nil, errCorrupt
		}
		p = p[w:]
		key := string(p[:kl])
		kind := p[kl]
		p = p[kl+1:]
		if kind == opDelete {
			ops = append(ops, Op{Key: key})
			continue
		}
		vl, w := binary.Uvarint(p)
		if w <= 0 || uint64(len(p)-w) < vl {
			return nil, errCorrupt
		}
		p = p[w:]
		ops = append(ops, Op{Key: key, Value: append([]byte{}, p[:vl]...)})
		p = p[vl:]
	}
	return ops, nil
}
