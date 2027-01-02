package storage_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// An independent process holds OS descriptors and observes the filesystem
// at these barriers. The application must never claim their release.
func TestCapacityWitness(t *testing.T) {
	if os.Getenv("LOGMANTLE_CAPACITY_WITNESS") != "1" || !filepath.IsAbs(os.Getenv("LOGMANTLE_CAPACITY_ROOT")) {
		t.Skip("requires the supervised filesystem observer")
	}
	dir := filepath.Join(os.Getenv("LOGMANTLE_CAPACITY_ROOT"), "store")
	opts := storage.Options{V2: true, Packed: true, Identity: config.Config{ClusterID: "capacity", NodeID: 1}}
	s, err := storage.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	step := func(phase string, gen uint64) {
		t.Helper()
		u := s.Usage()
		row, err := json.Marshal(map[string]any{"phase": phase, "gen": gen, "readers": u.Ownership.Readers,
			"pinned": u.Ownership.PinnedBytes, "retired": u.Ownership.RetiredBytes, "unlinks": u.Lifecycle.UnlinkedAllocatedBytes,
			"unknown": u.Lifecycle.UnmeasuredUnlinks, "writes": u.Written.Snapshot})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Println("WITNESS", string(row))
		var signal string
		if _, err := fmt.Scanln(&signal); err != nil || signal != "next" {
			t.Fatal("missing observer")
		}
	}
	const mib = 1 << 20
	data := make([]byte, 25*mib)
	parts := []storage.SnapshotPart{{Key: 0, End: mib}}
	for i := 1; i <= 6; i++ {
		parts = append(parts, storage.SnapshotPart{Key: uint64(i), End: (1 + 4*i) * mib})
	}
	random := rand.NewChaCha8([32]byte{6})
	publish := func(gen uint64) {
		t.Helper()
		start := mib
		if gen == 3 {
			start = 0
		}
		if _, err := io.ReadFull(random, data[start:]); err != nil {
			t.Fatal(err)
		}
		if err := s.Save([]raftpb.Entry{{Index: gen, Term: 1}}, raftpb.HardState{Term: 1, Commit: gen}); err != nil {
			t.Fatal(err)
		}
		snap := raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: gen, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
		if err := s.CompactParts(snap, parts); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Save([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}, raftpb.HardState{Term: 1, Commit: 2}); err != nil {
		t.Fatal(err)
	}
	publish(3)
	step("initial", 1)
	for gen := uint64(2); gen <= 5; gen++ {
		want := sha256.Sum256(data)
		a, err := s.PinSnapshot(gen+1, 1)
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.PinSnapshot(gen+1, 1)
		if err != nil {
			t.Fatal(err)
		}
		publish(gen + 2)
		step("pinned", gen)
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		step("shared", gen)
		h := sha256.New()
		if n, err := io.Copy(h, b); err != nil || n != int64(len(data)) || [32]byte(h.Sum(nil)) != want {
			t.Fatal("retired reader content")
		}
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		step("released", gen)
	}
	reopened, err := storage.OpenExisting(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Snapshot()
	if err != nil || got.Metadata.Index != 7 || sha256.Sum256(got.Data) != sha256.Sum256(data) {
		t.Fatal("cold recovery mismatch")
	}
}
