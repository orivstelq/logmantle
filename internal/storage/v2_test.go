package storage_test

import (
	"errors"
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
