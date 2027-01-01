package storage

import (
	"crypto/sha256"
	"errors"
	"io"
	"sync"
)

const maxReaders = 3
const maxPinnedBytes = 48 << 20

// SnapshotReader pins the exact parts selected by the manifest under
// the store lock. A slow peer never holds the lock across filesystem
// reads or network sends. Close waits for a read that is still in flight.
type SnapshotReader struct {
	mu     sync.Mutex
	store  *Store
	parts  []partRef
	next   int
	buffer []byte
	pos    int
	size   int
	digest [32]byte
	failed error
}

func (r *SnapshotReader) Size() int        { return r.size }
func (r *SnapshotReader) Digest() [32]byte { return r.digest }

func (s *Store) PinSnapshot(index, term uint64) (*SnapshotReader, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return nil, s.failed
	}
	if !s.m.packed || index == 0 || index != s.m.base || term != s.m.baseTerm {
		return nil, ErrRange
	}
	if s.readers >= maxReaders {
		return nil, ErrLimit
	}
	total := 0
	for part := range s.pins {
		total += part.size
	}
	for _, part := range s.parts {
		if s.pins[part] == 0 {
			total += part.size
		}
	}
	limit := maxPinnedBytes
	if s.m.extended {
		limit = s.m.imageLimit()
	}
	if total > limit {
		return nil, ErrLimit
	}
	desc, err := s.readFile(snapshotName(s.m.snapshotGen), maxPackBytes)
	if err != nil || len(desc) != packHeader+len(s.parts)*partBytes || sha256.Sum256(desc) != s.m.digest {
		return nil, s.fail(errors.Join(ErrCorrupt, err))
	}
	if s.pins == nil {
		s.pins = make(map[partRef]int)
	}
	s.readers++
	for _, part := range s.parts {
		s.pins[part]++
	}
	// Publication assigns a new slice. No writer mutates these references.
	return &SnapshotReader{store: s, parts: s.parts, size: s.snapshotBytes, digest: [32]byte(desc[36:68])}, nil
}

func (r *SnapshotReader) Read(dst []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.store == nil {
		return 0, io.ErrClosedPipe
	}
	if r.failed != nil {
		return 0, r.failed
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if r.pos == len(r.buffer) {
		if r.next == len(r.parts) {
			return 0, io.EOF
		}
		part := r.parts[r.next]
		if cap(r.buffer) < part.size {
			r.buffer = make([]byte, part.size)
		}
		r.buffer = r.buffer[:part.size]
		if err := part.read(r.store, r.buffer); err != nil {
			r.buffer = nil
			r.pos = 0
			r.store.mu.Lock()
			defer r.store.mu.Unlock()
			r.failed = r.store.fail(err)
			return 0, r.failed
		}
		r.pos = 0
		r.next++
	}
	n := copy(dst, r.buffer[r.pos:])
	r.pos += n
	return n, nil
}

func (r *SnapshotReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.store
	if s == nil {
		return nil
	}
	r.store, r.buffer = nil, nil
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readers--
	var retired []string
	var bytes uint64
	for _, part := range r.parts {
		s.pins[part]--
		if s.pins[part] == 0 {
			delete(s.pins, part)
			if s.retired[part] {
				retired = append(retired, part.name())
				bytes += uint64(part.size)
				delete(s.retired, part)
			}
		}
	}
	r.parts = nil
	if s.failed != nil {
		return s.failed
	}
	if err := s.removeFiles(retired); err != nil {
		return s.fail(err)
	}
	s.lifetime.ReclaimedBytes += bytes
	return nil
}

// Failure includes asynchronous reader errors. The owner must stop before
// accepting more work if an outstanding transfer discovers corruption.
func (s *Store) Failure() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failed
}
