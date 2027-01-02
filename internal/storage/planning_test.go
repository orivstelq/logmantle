package storage

import (
	"bytes"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

func TestPlannedFramesMatchIndependentRecords(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		for _, limit := range []int{1024, 32768, 1 << 20} {
			s := Store{m: manifest{v2: enabled, segmentBytes: limit}}
			var entries []raftpb.Entry
			var expected []byte
			for i := 1; i <= 257; i++ {
				e := raftpb.Entry{Term: 2, Index: uint64(i), Data: bytes.Repeat([]byte{byte(i)}, (53*i)%990)}
				entries = append(entries, e)
				expected = append(expected, encodeRecord(e)...)
			}
			_, _, writes, refs, err := s.plan(entries, 2)
			if err != nil || len(refs) != len(entries) {
				t.Fatal("planning", limit, err)
			}
			var actual []byte
			for _, w := range writes {
				if len(w.data) != cap(w.data) || w.ref.size != len(w.data) || w.ref.size > limit {
					t.Fatal("unexpected segment size", limit, w.ref.size)
				}
				actual = append(actual, w.data...)
			}
			if !bytes.Equal(expected, actual) {
				t.Fatal("record bytes changed")
			}
			for i, loc := range refs {
				data := writes[loc.segment].data
				if !bytes.Equal(data[loc.offset:loc.offset+loc.size], encodeRecord(entries[i])) {
					t.Fatal("incorrect offset", i)
				}
			}
		}
	}
}
