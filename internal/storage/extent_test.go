package storage

import (
	"bytes"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.etcd.io/raft/v3/raftpb"
)

// Witness the underlying I/O, including failed partial writes, independently
// of the Store's publication and resource accounting.
type witnessFS struct {
	OSFS
	read, calls int
	buffers     map[*byte]bool
	writes      WriteStats
	short       bool
}
type witnessFile struct {
	File
	owner *witnessFS
	name  string
}

func (o *witnessFS) OpenFile(path string, flags int, mode fs.FileMode) (File, error) {
	f, e := o.OSFS.OpenFile(path, flags, mode)
	if e != nil {
		return nil, e
	}
	return &witnessFile{f, o, filepath.Base(path)}, nil
}
func (f *witnessFile) ReadAt(data []byte, off int64) (int, error) {
	if f.owner.buffers != nil && len(data) > 0 {
		f.owner.buffers[&data[0]] = true
	}
	n, e := f.File.ReadAt(data, off)
	f.owner.read += n
	f.owner.calls++
	return n, e
}
func (f *witnessFile) Write(data []byte) (int, error) {
	if f.owner.short {
		data = data[:min(7, len(data))]
	}
	n, e := f.File.Write(data)
	switch {
	case strings.HasPrefix(f.name, "snap-"):
		f.owner.writes.Snapshot += uint64(n)
	case f.name == stageName:
		f.owner.writes.Manifest += uint64(n)
	default:
		f.owner.writes.WAL += uint64(n)
	}
	return n, e
}
func TestExtentIO(t *testing.T) {
	obs := &witnessFS{}
	s, _ := openTest(t, Options{V2: true, Identity: identity, FS: obs})
	payload := string(bytes.Repeat([]byte("a"), 1024))
	var list []raftpb.Entry
	for i := 1; i <= 512; i++ {
		list = append(list, entry(uint64(i), 1, payload))
	}
	hard := raftpb.HardState{Term: 1, Vote: 1, Commit: 504}
	if err := s.Save(list, hard); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 8, 64, 256} {
		obs.calls, obs.read = 0, 0
		out, e := s.Entries(uint64(513-n), 513, math.MaxUint64)
		if e != nil || len(out) != n || string(out[0].Data) != payload || out[n-1].Index != 512 || obs.calls != 1 {
			t.Fatal(n, e, obs.calls)
		}
		if obs.read != n*(recordHeader+len(payload)) {
			t.Fatalf("read %d bytes for %d frames", obs.read, n)
		}
		t.Logf("suffix entries=%d read_bytes=%d calls=%d", n, obs.read, obs.calls)
	}
	obs.calls, obs.read = 0, 0
	snap := raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 504, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}, Data: []byte("state")}
	if err := s.Compact(snap); err != nil {
		t.Fatal(err)
	}
	if obs.writes != s.Usage().Written {
		t.Fatal(obs.writes, s.Usage())
	}
	t.Logf("compact read=%d written=%+v", obs.read, obs.writes)
	obs.short = true
	if err := s.Save([]raftpb.Entry{entry(513, 1, "more")}, hard); err == nil {
		t.Fatal("short append succeeded")
	}
	if obs.writes != s.Usage().Written {
		t.Fatal(obs.writes, s.Usage())
	}
}

func TestCompactionSuffixExtent(t *testing.T) {
	for _, cut := range []uint64{4, 5, 15, 16} {
		obs := &witnessFS{}
		opts := Options{V2: true, Identity: identity, FS: obs, SegmentBytes: 4 * (recordHeader + 32)}
		s, dir := openTest(t, opts)
		var list []raftpb.Entry
		for i := 1; i <= 16; i++ {
			list = append(list, entry(uint64(i), 1, string(bytes.Repeat([]byte{byte(i)}, 32))))
		}
		hard := raftpb.HardState{Term: 1, Vote: 1, Commit: cut}
		if e := s.Save(list, hard); e != nil {
			t.Fatal(e)
		}
		prev := obs.writes
		obs.buffers = map[*byte]bool{}
		snap := raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: cut, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}, Data: []byte("state")}
		if e := s.Compact(snap); e != nil {
			t.Fatal(e)
		}
		if got, want := obs.writes.WAL-prev.WAL, (4-cut%4)%4*64; got != want {
			t.Fatalf("rewrote %d bytes, want %d", got, want)
		}
		wantBuffers := map[uint64]int{4: 1, 5: 2, 15: 1, 16: 0}
		if len(obs.buffers) != wantBuffers[cut] || obs.read != int(16-cut)*64 {
			t.Fatal(cut, len(obs.buffers), obs.read)
		}
		t.Logf("cut=%d distinct read buffers=%d", cut, len(obs.buffers))
		u := s.Usage()
		if u.Lifecycle.SuffixRewrittenBytes != obs.writes.WAL-prev.WAL || u.Lifecycle.SuffixReusedBytes+u.Lifecycle.SuffixRewrittenBytes != (16-cut)*64 {
			t.Fatal(u)
		}
		t.Logf("cut=%d wal=%d manifest=%d snapshot=%d", cut, obs.writes.WAL-prev.WAL, obs.writes.Manifest-prev.Manifest, obs.writes.Snapshot-prev.Snapshot)
		if obs.writes != s.Usage().Written {
			t.Fatal(obs.writes, s.Usage())
		}
		recovered, e := OpenExisting(dir, opts)
		if e != nil {
			t.Fatal(e)
		}
		if e = recovered.Save([]raftpb.Entry{entry(17, 1, "after")}, hard); e != nil {
			t.Fatal(e)
		}
		tail := readTest(t, recovered, cut+1, 18)
		if len(tail) != 17-int(cut) || string(tail[len(tail)-1].Data) != "after" {
			t.Fatal(tail)
		}
		for i, v := range tail[:len(tail)-1] {
			if v.Index != cut+1+uint64(i) || !bytes.Equal(v.Data, list[v.Index-1].Data) {
				t.Fatal(v)
			}
		}
	}
}

// Equality of the positions and terms alone cannot authorize local reuse on
// install. A pinned Entries result must outlive both kinds of publication.
func TestSharedExtentOwnership(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		opts := Options{V2: true, Identity: identity, SegmentBytes: 132}
		s, dir := openTest(t, opts)
		var entries []raftpb.Entry
		for i := uint64(1); i <= 16; i++ {
			entries = append(entries, entry(i, 1, string([]byte{byte(i)})))
		}
		hard := raftpb.HardState{Term: 1, Vote: 1, Commit: 4}
		if err := s.Save(entries, hard); err != nil {
			t.Fatal(err)
		}
		pinned := readTest(t, s, 5, 17)
		snap := raftpb.Snapshot{Metadata: raftpb.SnapshotMetadata{Index: 4, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}, Data: []byte("local")}
		if corrupt {
			p := filepath.Join(dir, s.m.segments[3].name())
			file, err := os.OpenFile(p, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = file.WriteAt([]byte{0xff}, recordHeader)
			if e := file.Close(); err != nil || e != nil {
				t.Fatal(err, e)
			}
			prior := s.Usage()
			if err = s.Compact(snap); !errors.Is(err, ErrFailed) || !errors.Is(err, ErrCorrupt) || s.Usage().Written != prior.Written {
				t.Fatal(err)
			}
			if _, err = OpenExisting(dir, opts); !errors.Is(err, ErrCorrupt) {
				t.Fatal(err)
			}
			continue
		}
		if err := s.Compact(snap); err != nil {
			t.Fatal(err)
		}
		snap.Metadata.Index = 8
		snap.Data = []byte("sender")
		hard.Commit = 8
		for i := 8; i < len(entries); i++ {
			entries[i].Data = []byte{99}
		}
		if err := s.Install(snap, entries[8:], hard); err != nil {
			t.Fatal(err)
		}
		reopened, err := OpenExisting(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range readTest(t, reopened, 9, 17) {
			if !bytes.Equal(v.Data, []byte{99}) {
				t.Fatal(v)
			}
		}
		for i, v := range pinned {
			if !bytes.Equal(v.Data, []byte{byte(5 + i)}) {
				t.Fatal(v)
			}
		}
		if u := s.Usage().Lifecycle; u.SuffixReusedBytes != 396 || u.Installs != 1 {
			t.Fatal(u)
		}
	}
}
