package storage

import (
	"bytes"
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

func (s *Store) unpack(desc []byte, materialize bool) ([]byte, []partRef, error) {
	m := s.m
	if len(desc) < packHeader || string(desc[:4]) != "LMP1" ||
		order.Uint64(desc[4:]) != m.snapshotGen || order.Uint64(desc[12:]) != m.base ||
		order.Uint64(desc[20:]) != m.baseTerm {
		return nil, nil, ErrCorrupt
	}
	total := order.Uint64(desc[28:])
	count := (len(desc) - packHeader) / partBytes
	if total == 0 || total > uint64(m.imageLimit()) || count == 0 || count > maxParts ||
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
	if !materialize {
		check := sha256.New()
		var scratch []byte
		for _, ref := range refs {
			if cap(scratch) < ref.size {
				scratch = make([]byte, ref.size)
			}
			if err := ref.read(s, scratch[:ref.size]); err != nil {
				return nil, nil, err
			}
			check.Write(scratch[:ref.size])
		}
		if [32]byte(check.Sum(nil)) != [32]byte(desc[36:68]) {
			return nil, nil, ErrCorrupt
		}
		return nil, refs, nil
	}
	if total > limits.SnapshotBytes {
		return nil, nil, ErrLimit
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

// RangeReader copies from the published snapshot under the writer lock.
// Neither callback may escape the synchronous call to ImageSource.
type RangeReader func(index uint64, offset int, dst []byte) error
type ImageSource func(RangeReader, func(uint64, []byte) error) error

// PortableSource emits the header and event groups, then finishes exactly
// once with the producer and checkpoint bytes, excluding the image checksum.
// All calls are synchronous. Neither callback may escape the writer lock.
type PortableSource func(read RangeReader, emit, finish func(uint64, []byte) error) error

type packedSource struct {
	image    ImageSource
	portable PortableSource
}

func fromBytes(data []byte, parts []SnapshotPart) ImageSource {
	return func(_ RangeReader, emit func(uint64, []byte) error) error {
		if len(parts) == 0 {
			for start := 0; start < len(data); start += limits.SegmentBytes {
				parts = append(parts, SnapshotPart{uint64(start), min(start+limits.SegmentBytes, len(data))})
			}
		}
		pos := 0
		for _, p := range parts {
			if p.End <= pos || p.End > len(data) {
				return ErrRange
			}
			if err := emit(p.Key, data[pos:p.End]); err != nil {
				return err
			}
			pos = p.End
		}
		if pos != len(data) {
			return ErrRange
		}
		return nil
	}
}

// A failed source can leave only unreachable parts. Never publish a
// descriptor if a producer swallowed a failed write or invalid range.
func (s *Store) pack(m manifest, source packedSource) ([]byte, []partRef, error) {
	desc := make([]byte, packHeader, maxPackBytes)
	copy(desc, "LMP1")
	order.PutUint64(desc[4:], m.snapshotGen)
	order.PutUint64(desc[12:], m.base)
	order.PutUint64(desc[20:], m.baseTerm)
	// Only a read under this publication's exclusive lock can
	// witness an immutable part. Never inherit an older cache hit.
	s.cached = partRef{}
	old := make(map[uint64]partRef, len(s.parts))
	for _, r := range s.parts {
		old[r.key] = r
	}
	h := sha256.New()
	var scratch []byte
	var refs []partRef
	var pending partGroup
	defer pending.abort()
	var failed error
	total := 0
	finished := false
	write := func(key uint64, data []byte, final bool) error {
		if failed != nil {
			return failed
		}
		if finished || final && (len(refs) == 0 || len(data) < 16 || len(data) > maxPartBytes-sha256.Size) {
			failed = ErrRange
			return failed
		}
		if final {
			// The portable trailer authenticates the preceding stream.
			// Sum leaves h intact. The packed descriptor covers that same
			// prefix followed by the trailer itself. Keep both digests and
			// verify every inherited extent under this publication lock.
			h.Write(data)
			data = h.Sum(data)
			finished = true
		}
		if len(data) == 0 || len(data) > maxPartBytes || len(refs) >= maxParts ||
			total+len(data) > m.imageLimit() || key > limits.MaxIndex ||
			len(refs) == 0 && key != 0 || len(refs) > 0 && key <= refs[len(refs)-1].key {
			failed = ErrRange
			return failed
		}
		prior, found := old[key]
		var r partRef
		// readPacked sets cached only after reading and verifying the
		// entire part from disk. Compare every byte, including metadata.
		// A partial, evicted or unrelated range uses the normal path.
		if found && s.cached == prior && bytes.Equal(data, s.cache) {
			r = prior
		} else {
			r = partRef{m.snapshotGen, key, len(data), sha256.Sum256(data)}
			if found && prior.size == r.size && prior.digest == r.digest {
				if cap(scratch) < r.size {
					scratch = make([]byte, r.size)
				}
				failed = prior.read(s, scratch[:r.size])
				r = prior
			} else if m.extended && source.portable != nil {
				failed = pending.add(s, r.name(), data)
			} else {
				failed = s.writeNew(r.name(), data)
			}
		}
		if failed != nil {
			return failed
		}
		total += r.size
		if final {
			h.Write(data[len(data)-sha256.Size:])
		} else {
			h.Write(data)
		}
		refs = append(refs, r)
		desc = order.AppendUint64(desc, r.gen)
		desc = order.AppendUint64(desc, r.key)
		desc = order.AppendUint64(desc, uint64(r.size))
		desc = append(desc, r.digest[:]...)
		return nil
	}
	emit := func(key uint64, data []byte) error { return write(key, data, false) }
	var err error
	switch {
	case source.portable != nil && source.image == nil:
		err = source.portable(s.readPacked, emit, func(key uint64, data []byte) error {
			return write(key, data, true)
		})
		if err == nil && !finished {
			err = ErrRange
		}
	case source.image != nil && source.portable == nil:
		err = source.image(s.readPacked, emit)
	default:
		return nil, nil, ErrRange
	}
	if err := pending.flush(s, errors.Join(err, failed, s.failed)); err != nil {
		return nil, nil, err
	}
	if total == 0 {
		return nil, nil, ErrRange
	}
	order.PutUint64(desc[28:], uint64(total))
	copy(desc[36:68], h.Sum(nil))
	return desc, refs, nil
}

// ReadPacked copies bytes from exactly one published generation into
// caller-owned memory. The store lock excludes publication and retirement.
// Keep one verified part, never a pointer into a caller's image.
func (s *Store) ReadPacked(index uint64, offset int, dst []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readPacked(index, offset, dst)
}

func (s *Store) readPacked(index uint64, offset int, dst []byte) error {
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
