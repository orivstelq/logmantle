package storage

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/limits"
)

// A packed snapshot is a local encoding of the same portable byte stream.
// Only the manifest selects a descriptor. No extent can advance the log.
const (
	maxPartBytes = 5 << 20
	maxParts     = limits.Entries/64 + 3
	partBytes    = 56
	packHeader   = 68
	maxPackBytes = packHeader + maxParts*partBytes
)

// SnapshotPart ends at an exclusive byte boundary in the portable image.
// Key is the first absolute event offset, or zero for the header.
type SnapshotPart struct {
	Key uint64
	End int
}

type partRef struct {
	gen, key uint64
	size     int
	digest   [32]byte
}

func (r partRef) name() string {
	return fmt.Sprintf("snap-part-%020d-%020d.lm", r.gen, r.key)
}

func (r partRef) read(s *Store, dst []byte) error {
	data, err := s.readRange(r.name(), r.size, r.size, 0, r.size, dst)
	if err != nil || sha256.Sum256(data) != r.digest {
		return errors.Join(ErrCorrupt, err)
	}
	return nil
}

func (s *Store) unpack(desc []byte) ([]byte, []partRef, error) {
	m := s.m
	if len(desc) < packHeader || string(desc[:4]) != "LMP1" ||
		order.Uint64(desc[4:]) != m.snapshotGen || order.Uint64(desc[12:]) != m.base ||
		order.Uint64(desc[20:]) != m.baseTerm {
		return nil, nil, ErrCorrupt
	}
	total := order.Uint64(desc[28:])
	count := (len(desc) - packHeader) / partBytes
	if total == 0 || total > limits.SnapshotBytes || count == 0 || count > maxParts ||
		len(desc) != packHeader+count*partBytes {
		return nil, nil, ErrCorrupt
	}
	refs := make([]partRef, count)
	var sum uint64
	for i := range refs {
		b := desc[packHeader+i*partBytes:]
		gen, key, n := order.Uint64(b), order.Uint64(b[8:]), order.Uint64(b[16:])
		if gen == 0 || gen > m.snapshotGen || n == 0 || n > maxPartBytes ||
			i == 0 && key != 0 || i > 0 && key <= refs[i-1].key || key > limits.MaxIndex {
			return nil, nil, ErrCorrupt
		}
		sum += n
		refs[i] = partRef{gen, key, int(n), [32]byte(b[24:56])}
	}
	if sum != total {
		return nil, nil, ErrCorrupt
	}
	data := make([]byte, total)
	pos := 0
	for _, ref := range refs {
		if err := ref.read(s, data[pos:pos+ref.size]); err != nil {
			return nil, nil, err
		}
		pos += ref.size
	}
	if sha256.Sum256(data) != [32]byte(desc[36:68]) {
		return nil, nil, ErrCorrupt
	}
	return data, refs, nil
}

// pack runs under the exclusive store lock. An error stops the voter.
// Interrupted writes remain unreachable until recovery validates the
// current generation and synchronizes its directory before collection.
func (s *Store) pack(m manifest, data []byte, parts []SnapshotPart) ([]byte, []partRef, error) {
	if len(parts) == 0 {
		// Installs use the portable bytes, never an index as proof of equality.
		for start := 0; start < len(data); start += limits.SegmentBytes {
			parts = append(parts, SnapshotPart{uint64(start), min(start+limits.SegmentBytes, len(data))})
		}
	}
	if len(parts) > maxParts || parts[len(parts)-1].End != len(data) {
		return nil, nil, ErrRange
	}
	refs := make([]partRef, len(parts))
	pos := 0
	for i, p := range parts {
		if p.End <= pos || p.End > len(data) || p.End-pos > maxPartBytes ||
			i == 0 && p.Key != 0 || i > 0 && p.Key <= parts[i-1].Key || p.Key > limits.MaxIndex {
			return nil, nil, ErrRange
		}
		refs[i] = partRef{m.snapshotGen, p.Key, p.End - pos, sha256.Sum256(data[pos:p.End])}
		pos = p.End
	}
	desc := make([]byte, packHeader, packHeader+len(parts)*partBytes)
	copy(desc, "LMP1")
	order.PutUint64(desc[4:], m.snapshotGen)
	order.PutUint64(desc[12:], m.base)
	order.PutUint64(desc[20:], m.baseTerm)
	order.PutUint64(desc[28:], uint64(len(data)))
	digest := sha256.Sum256(data)
	copy(desc[36:], digest[:])
	old := make(map[uint64]partRef, len(s.parts))
	for _, r := range s.parts {
		old[r.key] = r
	}
	var scratch []byte
	pos = 0
	for i, r := range refs {
		if prior, ok := old[r.key]; ok && prior.size == r.size && prior.digest == r.digest {
			// Never republish an extent on the strength of cached metadata.
			if cap(scratch) < r.size {
				scratch = make([]byte, r.size)
			}
			if err := prior.read(s, scratch[:r.size]); err != nil {
				return nil, nil, err
			}
			r = prior
			refs[i] = r
		} else if err := s.writeNew(r.name(), data[pos:pos+r.size]); err != nil {
			return nil, nil, err
		}
		pos += r.size
		desc = order.AppendUint64(desc, r.gen)
		desc = order.AppendUint64(desc, r.key)
		desc = order.AppendUint64(desc, uint64(r.size))
		desc = append(desc, r.digest[:]...)
	}
	return desc, refs, nil
}

// ReadPacked copies bytes from exactly one published generation into
// caller-owned memory. The store lock excludes publication and retirement.
// Keep one verified part, never a pointer into a caller's image.
func (s *Store) ReadPacked(index uint64, offset int, dst []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if !s.m.packed || index == 0 || s.m.base != index || offset < 0 ||
		offset > s.snapshotBytes || len(dst) > s.snapshotBytes-offset {
		return ErrRange
	}
	for _, part := range s.parts {
		if len(dst) == 0 {
			break
		}
		if offset >= part.size {
			offset -= part.size
			continue
		}
		if s.cached != part {
			s.cached = partRef{}
			if cap(s.cache) < part.size {
				s.cache = make([]byte, part.size)
			}
			s.cache = s.cache[:part.size]
			if err := part.read(s, s.cache); err != nil {
				return s.fail(err)
			}
			s.cached = part
		}
		n := copy(dst, s.cache[offset:])
		dst = dst[n:]
		offset = 0
	}
	if len(dst) != 0 {
		return s.fail(ErrCorrupt)
	}
	return nil
}
