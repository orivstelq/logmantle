package storage_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/storage/faultfs"
	"go.etcd.io/raft/v3/raftpb"
)

func startPacked(t *testing.T, dir string, fs storage.FS) (*storage.Store, storage.Options, raftpb.Snapshot, []storage.SnapshotPart) {
	t.Helper()
	return startPackedMode(t, dir, fs, false)
}

func startPackedMode(t *testing.T, dir string, fs storage.FS, extended bool) (*storage.Store, storage.Options, raftpb.Snapshot, []storage.SnapshotPart) {
	t.Helper()
	opts := storage.Options{FS: fs, V2: true, Packed: true, Extended: extended, Identity: config.Config{ClusterID: "test", NodeID: 1}}
	s, err := storage.Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 8192)
	for j := range data {
		data[j] = byte(j*17 + j/251)
	}
	snap := raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: 3, Term: 2, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
	parts := []storage.SnapshotPart{{Key: 0, End: 16}, {Key: 1, End: len(data) - 16}, {Key: 65, End: len(data)}}
	hard := raftpb.HardState{Term: 2, Commit: 3}
	if err := s.Save([]raftpb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}, hard); err != nil {
		t.Fatal(err)
	}
	if err := s.CompactParts(snap, parts); err != nil {
		t.Fatal(err)
	}
	hard.Commit++
	if err := s.Save([]raftpb.Entry{{Index: 4, Term: 2}}, hard); err != nil {
		t.Fatal(err)
	}
	snap.Metadata.Index++
	snap.Data[0]++
	snap.Data[len(data)-1]++
	return s, opts, snap, parts
}

func TestPackedRetainsOnlyLiveRanges(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "voter")
	s, opts, snap, parts := startPacked(t, dir, nil)
	first, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	before := s.Usage()
	if err := s.CompactParts(snap, parts); err != nil {
		t.Fatal(err)
	}
	after := s.Usage()
	if n := after.Written.Snapshot - before.Written.Snapshot; n != 32+68+3*56 {
		t.Fatal("unexpected descriptor or payload charge", n)
	}
	if first.Data[0]+1 != snap.Data[0] || after.Lifecycle.ReclaimedBytes-before.Lifecycle.ReclaimedBytes >= 8192 {
		t.Fatal("pinned data changed or shared range counted as reclaimed")
	}
	legacy := opts
	legacy.Packed = false
	if _, err := storage.OpenExisting(dir, legacy); err == nil {
		t.Fatal("opened packed generation as inline")
	}
	reopened, err := storage.OpenExisting(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Snapshot()
	if err != nil || !bytes.Equal(got.Data, snap.Data) || got.Metadata.Index != 4 {
		t.Fatal(err)
	}
	names, err := filepath.Glob(filepath.Join(dir, "snap-part-*.lm"))
	if err != nil || len(names) != 3 {
		t.Fatal(names, err)
	}
	for _, name := range names {
		info, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() > 16 {
			if err := os.WriteFile(name, make([]byte, info.Size()), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := storage.OpenExisting(dir, opts); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatal("accepted corrupt shared range", err)
	}
}

type rangeWitness struct {
	storage.OSFS
	opens int
}

func (w *rangeWitness) OpenFile(name string, flags int, mode os.FileMode) (storage.File, error) {
	if flags == os.O_RDONLY {
		if match, _ := filepath.Match("snap-part-*.lm", filepath.Base(name)); match {
			w.opens++
		}
	}
	return w.OSFS.OpenFile(name, flags, mode)
}

func TestDensePackedGeneration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "voter")
	startPacked(t, dir, nil)
	if gen, err := storage.DensePackedGeneration(dir, "test", 1); err != nil || gen == 0 {
		t.Fatal(gen, err)
	}
	reject := func(cluster string, id uint64) {
		t.Helper()
		if _, err := storage.DensePackedGeneration(dir, cluster, id); err == nil {
			t.Fatal("unexpected format or identity accepted")
		}
	}
	reject("other", 1)
	reject("test", 2)
	path := filepath.Join(dir, "manifest.lm")
	buf, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	buf[len(buf)-1] ^= 1
	if err := os.WriteFile(path, buf, 0600); err != nil {
		t.Fatal(err)
	}
	reject("test", 1)
	for _, extended := range []bool{false, true} {
		dir = filepath.Join(t.TempDir(), "voter")
		_, err := storage.Open(dir, storage.Options{V2: true, Packed: extended, Extended: extended, Identity: config.Config{ClusterID: "test", NodeID: 1}})
		if err != nil {
			t.Fatal(err)
		}
		reject("test", 1)
	}
}

func TestPackedReuseRequiresFreshRead(t *testing.T) {
	for _, action := range []string{"same", "changed", "damaged"} {
		t.Run(action, func(t *testing.T) {
			fs := &rangeWitness{}
			dir := filepath.Join(t.TempDir(), "voter")
			s, opts, snap, _ := startPacked(t, dir, fs)
			mid := make([]byte, len(snap.Data)-32)
			if err := s.ReadPacked(3, 16, mid); err != nil {
				t.Fatal(err)
			}
			if action == "damaged" {
				paths, err := filepath.Glob(filepath.Join(dir, "snap-part-*-00000000000000000001.lm"))
				if err != nil || len(paths) != 1 {
					t.Fatal(paths, err)
				}
				if err := os.WriteFile(paths[0], make([]byte, len(mid)), 0600); err != nil {
					t.Fatal(err)
				}
			}
			fs.opens = 0
			err := s.CompactStream(snap.Metadata, func(read storage.RangeReader, emit func(uint64, []byte) error) error {
				if err := emit(0, snap.Data[:16]); err != nil {
					return err
				}
				if err := read(3, 16, mid); err != nil {
					return err
				}
				if action == "changed" {
					mid[23]++
					snap.Data[39]++
				}
				if err := emit(1, mid); err != nil {
					return err
				}
				return emit(65, snap.Data[len(snap.Data)-16:])
			})
			if action == "damaged" {
				if !errors.Is(err, storage.ErrCorrupt) || fs.opens != 1 {
					t.Fatal("cached bytes hid storage damage", fs.opens, err)
				}
				return
			}
			if err != nil || fs.opens != 1 {
				t.Fatal("unexpected part reads", fs.opens, err)
			}
			clear(mid)
			disk, err := storage.OpenExisting(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			got, err := disk.Snapshot()
			if err != nil || !bytes.Equal(got.Data, snap.Data) {
				t.Fatal("restart differs", err)
			}
		})
	}
}

func TestPortableSeal(t *testing.T) {
	for _, mode := range []string{"complete", "missing", "short", "twice", "extra"} {
		t.Run(mode, func(t *testing.T) {
			fs := faultfs.New()
			s, opts, next, _ := startPacked(t, "/node", fs)
			sum := sha256.Sum256(next.Data)
			want := append(bytes.Clone(next.Data), sum[:]...)
			err := s.CompactPortable(next.Metadata, func(_ storage.RangeReader, emit, finish func(uint64, []byte) error) error {
				if err := emit(0, next.Data[:16]); err != nil {
					return err
				}
				if mode == "missing" {
					return nil
				}
				if mode == "short" {
					return finish(1, next.Data[16:31])
				}
				if err := finish(1, next.Data[16:]); err != nil {
					return err
				}
				if mode == "twice" {
					return finish(65, next.Data[:16])
				}
				if mode == "extra" {
					return emit(65, next.Data[:16])
				}
				return nil
			})
			if mode == "complete" && err != nil || mode != "complete" && !errors.Is(err, storage.ErrFailed) {
				t.Fatal(mode, err)
			}
			fs.PowerLoss()
			disk, err := storage.OpenExisting("/node", opts)
			if err != nil {
				t.Fatal(err)
			}
			got, err := disk.Snapshot()
			if err != nil || mode == "complete" && !bytes.Equal(got.Data, want) || mode != "complete" && got.Metadata.Index != 3 {
				t.Fatal("wrong durable image", mode, err)
			}
		})
	}
}

func TestPackedPublicationInterruptions(t *testing.T) {
	t.Run("parts", func(t *testing.T) { checkPublicationInterruptions(t, false, false) })
	t.Run("portable", func(t *testing.T) { checkPublicationInterruptions(t, true, false) })
	t.Run("extended", func(t *testing.T) { checkPublicationInterruptions(t, true, true) })
}

func checkPublicationInterruptions(t *testing.T, portable, extended bool) {
	for _, fault := range []faultfs.Fault{
		{Operation: faultfs.Create, Prefix: "snap-part-"},
		{Operation: faultfs.Write, Prefix: "snap-part-", Partial: 1},
		{Operation: faultfs.FileSync, Prefix: "snap-part-"},
		{Operation: faultfs.Write, Prefix: "snap-0", Partial: 4},
		{Operation: faultfs.FileSync, Prefix: "snap-0"},
		{Operation: faultfs.DirectorySync},
		{Operation: faultfs.Write, Prefix: "manifest", Partial: 12},
		{Operation: faultfs.FileSync, Prefix: "manifest"},
		{Operation: faultfs.Rename},
		{Operation: faultfs.DirectorySync, Skip: 1},
		{Operation: faultfs.Remove, Prefix: "snap-part-"},
		{Operation: faultfs.DirectorySync, Skip: 2},
	} {
		for _, power := range []bool{false, true} {
			fs := faultfs.New()
			s, opts, next, parts := startPackedMode(t, "/node", fs, extended)
			old, err := s.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			fs.Arm(fault)
			if portable {
				sum := sha256.Sum256(next.Data)
				body := next.Data
				next.Data = append(bytes.Clone(body), sum[:]...)
				err = s.CompactPortable(next.Metadata, func(_ storage.RangeReader, emit, finish func(uint64, []byte) error) error {
					if err := emit(0, body[:16]); err != nil {
						return err
					}
					if err := emit(1, body[16:len(body)-16]); err != nil {
						return err
					}
					return finish(65, body[len(body)-16:])
				})
			} else {
				err = s.CompactParts(next, parts)
			}
			if !errors.Is(err, storage.ErrFailed) || fs.Armed() {
				t.Fatalf("fault %+v not exercised: %v", fault, err)
			}
			if power {
				fs.PowerLoss()
			}
			for range 2 {
				disk, err := storage.OpenExisting("/node", opts)
				if err != nil {
					t.Fatalf("%+v power=%t: %v", fault, power, err)
				}
				snap, err := disk.Snapshot()
				if err != nil || disk.HardState().Commit != 4 {
					t.Fatal(err)
				}
				want := old
				if fault.Operation == faultfs.Remove || fault.Operation == faultfs.DirectorySync && (fault.Skip == 2 || fault.Skip == 1 && !power) {
					want = next
				}
				if snap.Metadata.Index != want.Metadata.Index || !bytes.Equal(snap.Data, want.Data) {
					t.Fatalf("wrong generation after %+v power=%t", fault, power)
				}
				fs.PowerLoss()
			}
		}
	}
}

func TestPackedRangeBoundaries(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "voter")
	s, _, next, parts := startPacked(t, dir, nil)
	old, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, start := range []int{0, 7, 16, 8172, 8192} {
		got := make([]byte, len(old.Data)-start)
		if err := s.ReadPacked(3, start, got); err != nil || !bytes.Equal(got, old.Data[start:]) {
			t.Fatal(start, err)
		}
		clear(got)
	}
	if err := s.CompactParts(next, parts); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []struct {
		index uint64
		start int
	}{
		{3, 0}, {4, -1}, {4, 8192}, {5, 0},
	} {
		if err := s.ReadPacked(bad.index, bad.start, make([]byte, 1)); !errors.Is(err, storage.ErrRange) {
			t.Fatal(bad, err)
		}
	}
	got := make([]byte, len(next.Data))
	if err := s.ReadPacked(4, 0, got); err != nil || !bytes.Equal(got, next.Data) {
		t.Fatal("stale range", err)
	}
}

func TestPackedStreamCannotPublishPartialImage(t *testing.T) {
	for _, swallow := range []bool{false, true} {
		fs := faultfs.New()
		s, opts, next, _ := startPacked(t, "/node", fs)
		old, err := s.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		err = s.CompactStream(next.Metadata, func(read storage.RangeReader, emit func(uint64, []byte) error) error {
			if err := emit(0, next.Data[:16]); err != nil {
				return err
			}
			if swallow {
				_ = emit(0, next.Data[16:])
				return nil
			}
			return errors.New("producer failed")
		})
		if !errors.Is(err, storage.ErrFailed) {
			t.Fatal(err)
		}
		fs.PowerLoss()
		disk, err := storage.OpenExisting("/node", opts)
		if err != nil {
			t.Fatal(err)
		}
		got, err := disk.Snapshot()
		if err != nil || got.Metadata.Index != 3 || !bytes.Equal(old.Data, got.Data) {
			t.Fatal("partial image published", err)
		}
	}
}

type partHandles struct {
	*faultfs.FS
	live, peak int
}

type partHandle struct {
	storage.File
	owner *partHandles
}

func (h *partHandle) Close() error {
	h.owner.live--
	return h.File.Close()
}

func (fs *partHandles) OpenFile(name string, flags int, mode os.FileMode) (storage.File, error) {
	f, err := fs.FS.OpenFile(name, flags, mode)
	match, _ := filepath.Match("snap-part-*.lm", filepath.Base(name))
	if err != nil || !match || flags&os.O_EXCL == 0 {
		return f, err
	}
	fs.live++
	fs.peak = max(fs.peak, fs.live)
	return &partHandle{f, fs}, nil
}

func TestPortableSealEveryPart(t *testing.T) {
	// One full group followed by a short group including the trailer.
	for _, op := range []faultfs.Operation{faultfs.FileSync, faultfs.Write} {
		for skip := -1; skip < 7; skip++ {
			fs := &partHandles{FS: faultfs.New()}
			s, opts, next, _ := startPackedMode(t, "/node", fs, true)
			old, err := s.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if skip >= 0 {
				fs.Arm(faultfs.Fault{Operation: op, Prefix: "snap-part-", Skip: skip, Partial: 1})
			}
			err = s.CompactPortable(next.Metadata, func(_ storage.RangeReader, emit, finish func(uint64, []byte) error) error {
				for i := range 6 {
					if err := emit(uint64(i), next.Data[i*1024:(i+1)*1024]); err != nil {
						return err
					}
				}
				return finish(6, next.Data[6*1024:])
			})
			if fs.live != 0 || fs.peak > 4 || fs.Armed() {
				t.Fatalf("%s %d: live %d peak %d armed %t", op, skip, fs.live, fs.peak, fs.Armed())
			}
			want := old
			if skip < 0 {
				peak := 1
				if runtime.GOOS == "linux" {
					peak = 4
				}
				if err != nil || fs.peak != peak {
					t.Fatal(err, fs.peak)
				}
				sum := sha256.Sum256(next.Data)
				want = next
				want.Data = append(bytes.Clone(next.Data), sum[:]...)
			} else if !errors.Is(err, storage.ErrFailed) {
				t.Fatalf("%s %d: %v", op, skip, err)
			}
			fs.PowerLoss()
			reopened, err := storage.OpenExisting("/node", opts)
			if err != nil {
				t.Fatal(err)
			}
			got, err := reopened.Snapshot()
			if err != nil || reopened.HardState().Commit != 4 || got.Metadata.Index != want.Metadata.Index || !bytes.Equal(got.Data, want.Data) {
				t.Fatalf("%s %d: generation mismatch after restart: %v", op, skip, err)
			}
		}
	}
}
