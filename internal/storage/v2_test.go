package storage_test

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3/raftpb"
)

func TestV2AppendCrash(t *testing.T) {
	for _, fault := range []faultfs.Fault{
		{Operation: faultfs.Write, Prefix: "seg-", Partial: 19},
		{Operation: faultfs.FileSync, Prefix: "seg-"},
		{Operation: faultfs.Create, Prefix: "manifest"},
		{Operation: faultfs.Write, Prefix: "manifest", Partial: 10},
		{Operation: faultfs.FileSync, Prefix: "manifest"},
		{Operation: faultfs.Rename},
		{Operation: faultfs.DirectorySync},
	} {
		for _, power := range []bool{false, true} {
			fs := faultfs.New()
			opts := storage.Options{FS: fs, V2: true, SegmentBytes: 128, Identity: config.Config{ClusterID: "wal", NodeID: 1}}
			d, err := storage.Open("/node", opts)
			if err != nil {
				t.Fatal(err)
			}
			if err = d.Save([]raftpb.Entry{{Index: 1, Term: 1}}, raftpb.HardState{Term: 1, Commit: 1}); err != nil {
				t.Fatal(err)
			}
			fs.Arm(fault)
			err = d.Save([]raftpb.Entry{{Index: 2, Term: 2}, {Index: 3, Term: 2}}, raftpb.HardState{Term: 2, Commit: 2})
			if !errors.Is(err, storage.ErrFailed) || fs.Armed() {
				t.Fatalf("%+v: %v", fault, err)
			}
			if power {
				fs.PowerLoss()
			}
			d, err = storage.OpenExisting("/node", opts)
			if err != nil {
				t.Fatalf("%+v: %v", fault, err)
			}
			last, _ := d.LastIndex()
			if !power && fault.Operation == faultfs.DirectorySync {
				if last != 3 || d.HardState().Commit != 2 {
					t.Fatal("missing successor")
				}
			} else if last != 1 || d.HardState().Commit != 1 {
				t.Fatal("unpublished frame recovered")
			}
			if err = d.Save([]raftpb.Entry{{Index: last, Term: 3}}, raftpb.HardState{Term: 3, Commit: d.HardState().Commit}); last == 1 && !errors.Is(err, storage.ErrCommitted) || last == 3 && err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestSnapshotFaultMatrix(t *testing.T) {
	faults := []faultfs.Fault{
		{Operation: faultfs.Create, Prefix: "snap-"},
		{Operation: faultfs.Write, Prefix: "snap-", Partial: 2},
		{Operation: faultfs.FileSync, Prefix: "snap-"},
		{Operation: faultfs.DirectorySync},
		{Operation: faultfs.Create, Prefix: "manifest"},
		{Operation: faultfs.Write, Prefix: "manifest", Partial: 14},
		{Operation: faultfs.FileSync, Prefix: "manifest"},
		{Operation: faultfs.Rename},
		{Operation: faultfs.DirectorySync, Skip: 1},
		{Operation: faultfs.Remove},
		{Operation: faultfs.DirectorySync, Skip: 2},
	}
	for _, mode := range []string{"compact", "install", "install-with-suffix"} {
		cases := faults
		if mode != "install" {
			cases = append(cases,
				faultfs.Fault{Operation: faultfs.Create, Prefix: "seg-"},
				faultfs.Fault{Operation: faultfs.Write, Prefix: "seg-", Partial: 7},
				faultfs.Fault{Operation: faultfs.FileSync, Prefix: "seg-"})
		}
		for _, power := range []bool{false, true} {
			for _, fault := range cases {
				fs := faultfs.New()
				opts := storage.Options{FS: fs, V2: true, Identity: config.Config{ClusterID: "test", NodeID: 1}}
				s, err := storage.Open("/node", opts)
				if err != nil {
					t.Fatal(err)
				}
				hard := raftpb.HardState{Term: 2, Vote: 1, Commit: 3}
				if err = s.Save([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}, {Index: 4, Term: 2}}, hard); err != nil {
					t.Fatal(err)
				}
				snap := raftpb.Snapshot{Data: []byte("state"), Metadata: raftpb.SnapshotMetadata{Index: 3, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
				fs.Arm(fault)
				wantLast := uint64(4)
				if mode != "compact" {
					snap.Metadata.Index, snap.Metadata.Term = 5, 2
					hard.Commit = 5
					wantLast = 5
					var suffix []raftpb.Entry
					if mode == "install-with-suffix" {
						wantLast = 6
						suffix = []raftpb.Entry{{Index: 6, Term: 2, Data: []byte("uncommitted")}}
					}
					err = s.Install(snap, suffix, hard)
				} else {
					err = s.Compact(snap)
				}
				if fs.Armed() || !errors.Is(err, storage.ErrFailed) {
					t.Fatalf("%+v: %v", fault, err)
				}
				if power {
					fs.PowerLoss()
				}
				s, err = storage.OpenExisting("/node", opts)
				if err != nil {
					t.Fatalf("%+v: %v", fault, err)
				}
				first, _ := s.FirstIndex()
				last, _ := s.LastIndex()
				if first == 1 {
					if last != 4 || s.HardState().Commit != 3 {
						t.Fatal("mixed old state")
					}
				} else {
					got, err := s.Snapshot()
					if err != nil || string(got.Data) != "state" || first != snap.Metadata.Index+1 || s.HardState() != hard || last != wantLast {
						t.Fatal("mixed new state", err)
					}
				}
				if s.HardState().Vote != 1 {
					t.Fatal("vote lost")
				}
			}
		}
	}
}

func TestV2MissingImageAndDiskFull(t *testing.T) {
	opts := storage.Options{V2: true, Identity: config.Config{ClusterID: "test", NodeID: 2}}
	dir := filepath.Join(t.TempDir(), "node")
	s, err := storage.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	snap := raftpb.Snapshot{Data: []byte("state"), Metadata: raftpb.SnapshotMetadata{Index: 40000, Term: 2, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
	hard := raftpb.HardState{Term: 2, Commit: 40000, Vote: 2}
	if err = s.Install(snap, nil, hard); err != nil {
		t.Fatal(err)
	}
	if err = s.Save([]raftpb.Entry{{Index: 40001, Term: 2}}, hard); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(dir, "snap-*.lm"))
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	if err = os.Remove(files[0]); err != nil {
		t.Fatal(err)
	}
	if _, err = storage.OpenExisting(dir, opts); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatal(err)
	}
	fs := faultfs.New()
	opts.FS = fs
	s, err = storage.Open("/node", opts)
	if err != nil {
		t.Fatal(err)
	}
	fs.Arm(faultfs.Fault{Operation: faultfs.Write, Prefix: "snap-", Partial: 1, Cause: syscall.ENOSPC})
	if err = s.Install(snap, nil, hard); !errors.Is(err, syscall.ENOSPC) || !errors.Is(err, storage.ErrFailed) {
		t.Fatal(err)
	}
	if err = s.Save(nil, hard); !errors.Is(err, storage.ErrFailed) {
		t.Fatal(err)
	}
}

// The new generation shares two complete extents with its predecessor.
// Publication may select either complete view, never a mixture.
func TestSharedSuffixRecovery(t *testing.T) {
	for _, power := range []bool{false, true} {
		for _, cut := range []uint64{4, 5} {
			for _, fault := range []faultfs.Fault{
				{Operation: faultfs.FileSync, Prefix: "snap-"},
				{Operation: faultfs.Write, Prefix: "manifest", Partial: 7, Cause: syscall.ENOSPC},
				{Operation: faultfs.Rename},
				{Operation: faultfs.DirectorySync, Skip: 1},
				{Operation: faultfs.Remove, Prefix: "seg-"},
				{Operation: faultfs.DirectorySync, Skip: 2},
			} {
				disk := faultfs.New()
				opts := storage.Options{V2: true, FS: disk, Identity: config.Config{ClusterID: "shared", NodeID: 1}, SegmentBytes: 132}
				s, err := storage.Open("/node", opts)
				if err != nil {
					t.Fatal(err)
				}
				var entries []raftpb.Entry
				for i := uint64(1); i <= 16; i++ {
					entries = append(entries, raftpb.Entry{Index: i, Term: 1, Data: []byte{byte(i)}})
				}
				hard := raftpb.HardState{Term: 2, Vote: 1, Commit: cut}
				if err = s.Save(entries, hard); err != nil {
					t.Fatal(err)
				}
				snap := raftpb.Snapshot{Data: []byte("portable"), Metadata: raftpb.SnapshotMetadata{Index: cut, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
				disk.Arm(fault)
				if err = s.Compact(snap); disk.Armed() || !errors.Is(err, storage.ErrFailed) {
					t.Fatal(fault, err)
				}
				if power {
					disk.PowerLoss()
				}
				s, err = storage.OpenExisting("/node", opts)
				if err != nil {
					t.Fatal(fault, err)
				}
				first, _ := s.FirstIndex()
				if first != 1 && first != cut+1 || s.HardState() != hard {
					t.Fatal(first, s.HardState())
				}
				suffix, err := s.Entries(first, 17, 4096)
				if err != nil || len(suffix) != 17-int(first) {
					t.Fatal(first, err)
				}
				for i, e := range suffix {
					if e.Index != first+uint64(i) || len(e.Data) != 1 || e.Data[0] != byte(e.Index) {
						t.Fatal(e.Index)
					}
				}
				// Replace a conflicting suffix in a previously shared extent.
				if err = s.Save([]raftpb.Entry{{Index: 11, Term: 2, Data: []byte("new")}}, hard); err != nil {
					t.Fatal(err)
				}
				disk.PowerLoss()
				s, err = storage.OpenExisting("/node", opts)
				if err != nil {
					t.Fatal(err)
				}
				tail, err := s.Entries(10, 12, 4096)
				if err != nil || len(tail) != 2 || tail[0].Data[0] != 10 || string(tail[1].Data) != "new" {
					t.Fatal(tail, err)
				}
			}
		}
	}
}
