package storage

// Kill drops the store the way the kernel drops a killed process: its file
// descriptors are closed, which releases the lock, and nothing is synced
// or flushed first.
func (s *Store) Kill() {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.f.Close()
	_ = s.lock.Close()
}
