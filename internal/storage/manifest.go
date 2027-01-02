package storage

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"math"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

const (
	manifestName     = "manifest.lm"
	stageName        = "manifest.tmp"
	manifestHeader   = 120
	segmentRefBytes  = 32
	v2Header         = manifestHeader + 56
	maxManifestBytes = v2Header + segmentRefBytes*limits.Segments + 4
)

var manifestMagic = []byte{'L', 'M', 'M', '1', 0, formatVersion}

type segment struct {
	first, last uint64
	generation  uint64
	size        int
}

func (s segment) name() string {
	return fmt.Sprintf("seg-%020d-%020d.lm", s.generation, s.first)
}

var magicExtended = []byte{'L', 'M', 'M', '4', 0, 4}
var magicPacked = []byte{'L', 'M', 'M', '3', 0, 3}
var magicV2 = []byte{'L', 'M', 'M', '2', 0, 2}

type manifest struct {
	dense                       bool
	v2, packed, extended        bool
	base, baseTerm, snapshotGen uint64
	digest                      [32]byte
	identity                    config.Config
	generation                  uint64
	segmentBytes                int
	hard                        raftpb.HardState
	segments                    []segment
}

func (m manifest) last() uint64 {
	if len(m.segments) == 0 {
		return m.base
	}
	return m.segments[len(m.segments)-1].last
}

func (m manifest) encode() []byte {
	if m.dense {
		return m.encodeDense()
	}
	return m.fixed()
}

func (m manifest) fixed() []byte {
	header, magic := manifestHeader, manifestMagic
	if m.v2 {
		header, magic = v2Header, magicV2
		if m.packed {
			magic = magicPacked
		}
		if m.extended {
			magic = magicExtended
		}
	}
	buf := make([]byte, header+segmentRefBytes*len(m.segments)+4)
	copy(buf, magic)
	if m.v2 {
		order.PutUint64(buf[120:], m.base)
		order.PutUint64(buf[128:], m.baseTerm)
		order.PutUint64(buf[136:], m.snapshotGen)
		copy(buf[144:], m.digest[:])
	}
	order.PutUint16(buf[6:], uint16(len(m.identity.ClusterID)))
	order.PutUint64(buf[8:], m.generation)
	order.PutUint64(buf[16:], m.identity.NodeID)
	order.PutUint32(buf[24:], uint32(m.segmentBytes))
	order.PutUint32(buf[28:], uint32(len(m.segments)))
	order.PutUint64(buf[32:], m.hard.Term)
	order.PutUint64(buf[40:], m.hard.Vote)
	order.PutUint64(buf[48:], m.hard.Commit)
	copy(buf[56:manifestHeader], m.identity.ClusterID)
	for i, s := range m.segments {
		p := buf[header+i*segmentRefBytes:]
		order.PutUint64(p, s.first)
		order.PutUint64(p[8:], s.last)
		order.PutUint64(p[16:], s.generation)
		order.PutUint64(p[24:], uint64(s.size))
	}
	order.PutUint32(buf[len(buf)-4:], crc32.Checksum(buf[:len(buf)-4], castagnoli))
	return buf
}

func decodeManifest(buf []byte) (manifest, error) {
	if len(buf) >= 6 && (bytes.Equal(buf[:6], densePacked) || bytes.Equal(buf[:6], denseExtended)) {
		return decodeDense(buf)
	}
	return decodeFixed(buf)
}

func decodeFixed(buf []byte) (manifest, error) {
	var m manifest
	header := manifestHeader
	if len(buf) >= v2Header+4 && (bytes.Equal(buf[:6], magicV2) || bytes.Equal(buf[:6], magicPacked) || bytes.Equal(buf[:6], magicExtended)) {
		m.extended = bytes.Equal(buf[:6], magicExtended)
		m.packed = m.extended || bytes.Equal(buf[:6], magicPacked)
		m.v2, header = true, v2Header
		m.base = order.Uint64(buf[120:])
		m.baseTerm = order.Uint64(buf[128:])
		m.snapshotGen = order.Uint64(buf[136:])
		copy(m.digest[:], buf[144:176])
	} else if len(buf) < manifestHeader+4 || !bytes.Equal(buf[:6], manifestMagic) {
		return m, fmt.Errorf("%w: manifest magic, version or length", ErrCorrupt)
	}
	n := int(order.Uint32(buf[28:]))
	if n > limits.Segments || len(buf) != header+segmentRefBytes*n+4 ||
		crc32.Checksum(buf[:len(buf)-4], castagnoli) != order.Uint32(buf[len(buf)-4:]) {
		return m, fmt.Errorf("%w: manifest bounds or checksum", ErrCorrupt)
	}
	idLen := int(order.Uint16(buf[6:]))
	if idLen > 64 {
		return m, fmt.Errorf("%w: cluster ID length", ErrCorrupt)
	}
	m.identity = config.Config{ClusterID: string(buf[56 : 56+idLen]), NodeID: order.Uint64(buf[16:])}
	m.generation = order.Uint64(buf[8:])
	m.segmentBytes = int(order.Uint32(buf[24:]))
	m.hard = raftpb.HardState{Term: order.Uint64(buf[32:]), Vote: order.Uint64(buf[40:]), Commit: order.Uint64(buf[48:])}
	if err := m.identity.Validate(); err != nil {
		return m, fmt.Errorf("%w: manifest identity: %v", ErrCorrupt, err)
	}
	if m.generation == 0 || m.generation == math.MaxUint64 || m.segmentBytes < recordHeader ||
		m.segmentBytes > limits.SegmentBytes || m.hard.Vote > 3 ||
		(m.hard.Term == 0 && (m.hard.Vote != 0 || m.hard.Commit != 0)) {
		return m, fmt.Errorf("%w: invalid manifest state", ErrCorrupt)
	}
	m.segments = make([]segment, n)
	if m.base == 0 {
		if m.baseTerm != 0 || m.snapshotGen != 0 || m.digest != [32]byte{} {
			return m, ErrCorrupt
		}
	} else if m.base < 3 || m.base > limits.MaxIndex || m.base > m.hard.Commit || m.baseTerm == 0 || m.baseTerm > m.hard.Term || m.snapshotGen == 0 || m.snapshotGen > m.generation {
		return m, ErrCorrupt
	}
	next := m.base + 1
	total := uint64(0)
	for i := range m.segments {
		p := buf[header+i*segmentRefBytes:]
		size := order.Uint64(p[24:])
		s := segment{first: order.Uint64(p), last: order.Uint64(p[8:]), generation: order.Uint64(p[16:]), size: int(size)}
		if s.first != next || s.last < s.first || s.last > limits.MaxIndex || s.last-m.base > limits.Entries ||
			s.generation == 0 || s.generation > m.generation ||
			size < recordHeader*(s.last-s.first+1) || size > uint64(m.segmentBytes) {
			return m, fmt.Errorf("%w: invalid segment reference %d", ErrCorrupt, i)
		}
		total += size
		next = s.last + 1
		m.segments[i] = s
	}
	if total > limits.StorageBytes || m.hard.Commit > m.last() {
		return m, fmt.Errorf("%w: storage size or commit boundary", ErrCorrupt)
	}
	return m, nil
}

func (m manifest) imageLimit() int {
	if m.extended {
		return limits.ExtendedImage
	}
	return limits.SnapshotBytes
}
