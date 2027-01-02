package storage

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"

	"github.com/orivstelq/logmantle/internal/limits"
)

// Keep the original header semantics, digest and checksum. A single
// producer pays for two publications per write. Store only significant
// bytes of integers and the identity. No cross-generation dependencies.
var densePacked = []byte{'L', 'M', 'M', '5', 0, 5}
var denseExtended = []byte{'L', 'M', 'M', '6', 0, 6}

func (m manifest) encodeDense() []byte {
	buf := make([]byte, 0, 128+16*len(m.segments))
	if m.extended {
		buf = append(buf, denseExtended...)
	} else {
		buf = append(buf, densePacked...)
	}
	put := func(x uint64) { buf = binary.AppendUvarint(buf, x) }
	put(uint64(len(m.identity.ClusterID)))
	buf = append(buf, m.identity.ClusterID...)
	put(m.identity.NodeID)
	put(m.generation)
	put(uint64(m.segmentBytes))
	put(m.hard.Term)
	put(m.hard.Vote)
	put(m.hard.Commit)
	put(m.base)
	put(m.baseTerm)
	put(m.snapshotGen)
	buf = append(buf, m.digest[:]...)
	put(uint64(len(m.segments)))
	for _, s := range m.segments {
		put(s.first)
		put(s.last)
		put(s.generation)
		put(uint64(s.size))
	}
	return order.AppendUint32(buf, crc32.Checksum(buf, castagnoli))
}

func decodeDense(buf []byte) (manifest, error) {
	var m manifest
	if len(buf) < 10 || len(buf) > maxManifestBytes ||
		order.Uint32(buf[len(buf)-4:]) != crc32.Checksum(buf[:len(buf)-4], castagnoli) {
		return m, ErrCorrupt
	}
	m.v2, m.packed, m.extended = true, true, bytes.Equal(buf[:6], denseExtended)
	src := buf[6 : len(buf)-4]
	bad := false
	get := func() uint64 {
		x, n := binary.Uvarint(src)
		if n <= 0 || n > 1 && src[n-1] == 0 {
			bad = true
			return 0
		}
		src = src[n:]
		return x
	}
	length := get()
	if length > 64 || length > uint64(len(src)) {
		return m, ErrCorrupt
	}
	m.identity.ClusterID = string(src[:length])
	src = src[length:]
	m.identity.NodeID, m.generation = get(), get()
	segmentBytes := get()
	if segmentBytes > limits.SegmentBytes {
		return m, ErrCorrupt
	}
	m.segmentBytes = int(segmentBytes)
	m.hard.Term, m.hard.Vote, m.hard.Commit = get(), get(), get()
	m.base, m.baseTerm, m.snapshotGen = get(), get(), get()
	if bad || len(src) < 32 {
		return m, ErrCorrupt
	}
	copy(m.digest[:], src[:32])
	src = src[32:]
	n := get()
	if bad || n > limits.Segments || n*4 > uint64(len(src)) {
		return m, ErrCorrupt
	}
	m.segments = make([]segment, n)
	for i := range m.segments {
		first, last, generation, size := get(), get(), get(), get()
		if bad || size > limits.SegmentBytes {
			return m, ErrCorrupt
		}
		m.segments[i] = segment{first, last, generation, int(size)}
	}
	if len(src) != 0 {
		return m, ErrCorrupt
	}
	// Share all bounds and Raft consistency checks with the old reader.
	verified, err := decodeFixed(m.fixed())
	if err != nil {
		return manifest{}, err
	}
	verified.dense = true
	return verified, nil
}
