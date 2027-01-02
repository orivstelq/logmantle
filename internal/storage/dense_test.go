package storage

import (
	"bytes"
	"hash/crc32"
	"math"
	"strings"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

func TestCanonicalDenseManifest(t *testing.T) {
	m := manifest{v2: true, packed: true, dense: true, generation: 20, segmentBytes: limits.SegmentBytes,
		identity: config.Config{ClusterID: "dense", NodeID: 1}, hard: raftpb.HardState{Term: 7, Vote: 1, Commit: 4},
		segments: []segment{{1, 4, 2, 1024}}}
	for _, extended := range []bool{false, true} {
		m.extended = extended
		wire := m.encode()
		decoded, err := decodeManifest(wire)
		if err != nil || !bytes.Equal(decoded.fixed(), m.fixed()) || !bytes.Equal(decoded.encode(), wire) || len(wire) >= len(m.fixed()) {
			t.Fatal("round trip", err)
		}
		for i := range wire {
			if _, err := decodeManifest(wire[:i]); err == nil {
				t.Fatalf("accepted prefix %d", i)
			}
		}
		bad := append(bytes.Clone(wire[:6]), wire[6]|128, 0)
		bad = append(bad, wire[7:len(wire)-4]...)
		if _, err := decodeManifest(order.AppendUint32(bad, crc32.Checksum(bad, castagnoli))); err == nil {
			t.Fatal("accepted redundant integer encoding")
		}
	}
	m.identity.ClusterID = strings.Repeat("a", 64)
	m.generation = math.MaxUint64 - 1
	m.hard.Term, m.hard.Commit = math.MaxUint64-2, limits.MaxIndex
	m.snapshotGen, m.base, m.baseTerm = m.generation, limits.MaxIndex-limits.Segments, m.hard.Term
	m.segments = nil
	for i := m.base + 1; i <= limits.MaxIndex; i++ {
		m.segments = append(m.segments, segment{i, i, m.generation, limits.SegmentBytes})
	}
	if len(m.encode()) > maxManifestBytes {
		t.Fatal("encoded size exceeds read bound")
	}
}
