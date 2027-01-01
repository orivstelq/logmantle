package consensus

import (
	"errors"
	"testing"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

func TestReplicationTailBoundaries(t *testing.T) {
	for _, width := range []int{1024, 16384, 65536} {
		const applied = 256
		v := &raftStorage{MemoryStorage: raft.NewMemoryStorage()}
		rows := make([]raftpb.Entry, applied+2)
		for j := range rows {
			rows[j] = raftpb.Entry{Index: uint64(j + 1), Term: uint64(1 + j/64), Data: make([]byte, width)}
		}
		if err := v.Append(rows); err != nil {
			t.Fatal(err)
		}
		if _, err := v.CreateSnapshot(applied, &raftpb.ConfState{Voters: []uint64{1, 2, 3}}, []byte("state")); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := compactView(v, applied, 512); err != nil {
				t.Fatal(err)
			}
		}
		first, err := v.FirstIndex()
		if err != nil || first > applied || first < applied-127 {
			t.Fatal(first, err)
		}
		term, err := v.Term(first - 1)
		if err != nil || term != rows[first-2].Term {
			t.Fatal(term, err)
		}
		if _, err := v.Term(first - 2); !errors.Is(err, raft.ErrCompacted) {
			t.Fatal(err)
		}
		if _, err := v.Entries(first-1, first, 1); !errors.Is(err, raft.ErrCompacted) {
			t.Fatal(err)
		}
		entries, err := v.Entries(first, applied+1, ^uint64(0))
		if err != nil {
			t.Fatal(err)
		}
		used := 0
		for i := range entries {
			used += entries[i].Size()
		}
		if used > 2<<20 || len(entries) < 128 && used+rows[first-2].Size() <= 2<<20 {
			t.Fatal(width, used, len(entries))
		}
		last, err := v.LastIndex()
		if err != nil || last != applied+2 {
			t.Fatal(last, err)
		}
		snap, err := v.Snapshot()
		if err != nil || snap.Metadata.Index != applied {
			t.Fatal(snap.Metadata, err)
		}
		cold := raft.NewMemoryStorage()
		if err := cold.ApplySnapshot(snap); err != nil {
			t.Fatal(err)
		}
		if first, err := cold.FirstIndex(); err != nil || first != applied+1 {
			t.Fatal(first, err)
		}
		if err := cold.ApplySnapshot(snap); !errors.Is(err, raft.ErrSnapOutOfDate) {
			t.Fatal(err)
		}
	}
}

func TestPackedTailAtObservedLag(t *testing.T) {
	const applied = 600
	v := &raftStorage{MemoryStorage: raft.NewMemoryStorage()}
	rows := make([]raftpb.Entry, applied)
	for i := range rows {
		rows[i] = raftpb.Entry{Index: uint64(i + 1), Term: 2, Data: make([]byte, 16384, 17000)}
	}
	if err := v.Append(rows); err != nil {
		t.Fatal(err)
	}
	if _, err := v.CreateSnapshot(applied, &raftpb.ConfState{Voters: []uint64{1, 2, 3}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := compactBounded(v, applied, 512, true); err != nil {
		t.Fatal(err)
	}
	first, err := v.FirstIndex()
	if err != nil || first > applied-153+1 || first < applied-255 {
		t.Fatal(first, err)
	}
	total := 0
	for _, e := range rows[first-1:] {
		total += e.Size() + cap(e.Data) - len(e.Data)
	}
	if total > 4<<20 {
		t.Fatal(total)
	}
	if _, err := v.Entries(applied-153+1, applied+1, ^uint64(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Term(first - 2); !errors.Is(err, raft.ErrCompacted) {
		t.Fatal(err)
	}
}
