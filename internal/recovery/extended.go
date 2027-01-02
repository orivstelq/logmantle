package recovery

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

func extendedReport(info consensus.ImageInfo, digest [32]byte) Report {
	return Report{Version: 3, Source: info.Cluster, Commit: info.Index, Term: info.Term, First: info.First, HighWater: info.High, SHA256: fmt.Sprintf("%x", digest)}
}

// The caller holds all three locks. Generate the first image only once
// and compare the other two normalized byte streams by length and digest.
func backupExtended(parent, path string, dirs []string) (Report, error) {
	tmp, err := os.CreateTemp(parent, ".logmantle-extended-*")
	if err != nil {
		return Report{}, err
	}
	defer tmp.Close()
	var expected Report
	var seen [4]bool
	var longest []raftpb.Entry
	var length int64
	for i, dir := range dirs {
		r, log, err := storage.InspectLog(dir, nil)
		if err != nil || r.Version != 4 || r.NodeID < 1 || r.NodeID > 3 || seen[r.NodeID] ||
			r.IncompleteTailBytes != 0 || r.Commit < 3 || r.Commit != r.LastIndex || r.Commit != r.Base+uint64(len(log)) ||
			len(log) > 0 && log[len(log)-1].Term > r.Term {
			return Report{}, errors.Join(err, errors.New("require three fully committed extended voters"))
		}
		seen[r.NodeID] = true
		common := min(len(longest), len(log))
		if !sameLog(longest[len(longest)-common:], log[len(log)-common:]) {
			return Report{}, errors.New("extended voter suffixes disagree")
		}
		if len(log) > len(longest) {
			longest = log
		}
		h := sha256.New()
		var out io.Writer = h
		if i == 0 {
			out = io.MultiWriter(tmp, h)
		}
		var info consensus.ImageInfo
		counter := &countWriter{w: out}
		err = storage.InspectExtended(dir, nil, func(s *storage.Store) error {
			var e error
			info, e = consensus.OfflineExtended(s, r.ClusterID, log, counter)
			return e
		})
		if err != nil {
			return Report{}, err
		}
		result := extendedReport(info, [32]byte(h.Sum(nil)))
		if i == 0 {
			expected, length = result, counter.n
		} else if result != expected || counter.n != length {
			return Report{}, errors.New("extended voter images disagree")
		}
	}
	if err := errors.Join(tmp.Sync(), tmp.Close()); err != nil {
		return Report{}, err
	}
	if actual, err := Verify(tmp.Name()); err != nil || actual != expected {
		return Report{}, errors.Join(err, errors.New("extended backup readback mismatch"))
	}
	return expected, finish(tmp.Name(), path)
}

type countWriter struct {
	w io.Writer
	n int64
}

func (w *countWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

func withExtended(path, target string, apply func(Report, storage.ImageSource) error) (Report, bool, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return Report{}, false, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() || st.Size() > limits.ExtendedImage {
		return Report{}, false, errors.Join(err, errors.New("expected bounded regular backup"))
	}
	var prefix [4]byte
	if _, err := f.ReadAt(prefix[:], 0); err != nil {
		return Report{}, false, err
	}
	if string(prefix[:]) != "LMS3" {
		return Report{}, false, nil
	}
	info, digest, source, err := consensus.ExtendedSource(f, int(st.Size()), target)
	if err != nil {
		return Report{}, true, err
	}
	r := extendedReport(info, digest)
	if apply != nil {
		if err := apply(r, source); err != nil {
			return Report{}, true, err
		}
		r.Target = target
	}
	return r, true, nil
}

func restoreExtended(root, target, digest string, r Report, source storage.ImageSource, fs storage.FS) error {
	if digest != r.SHA256 || source == nil {
		return errors.New("expected original backup SHA-256")
	}
	parent, err := destination(root)
	if err != nil {
		return err
	}
	stage, err := os.MkdirTemp(parent, ".logmantle-restore-*")
	if err != nil {
		return err
	}
	meta := raftpb.SnapshotMetadata{Index: r.Commit, Term: r.Term, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
	hard := raftpb.HardState{Term: meta.Term, Commit: meta.Index}
	for id := uint64(1); id <= 3; id++ {
		dir := filepath.Join(stage, fmt.Sprintf("node-%d", id))
		opts := storage.Options{V2: true, Packed: true, Extended: true, Identity: config.Config{ClusterID: target, NodeID: id}, FS: fs}
		disk, err := storage.Open(dir, opts)
		if err != nil {
			return err
		}
		h := sha256.New()
		err = disk.InstallStream(meta, nil, hard, func(read storage.RangeReader, emit func(uint64, []byte) error) error {
			return source(read, func(key uint64, part []byte) error {
				h.Write(part)
				return emit(key, part)
			})
		})
		if err != nil {
			return fmt.Errorf("install extended voter %d: %w", id, err)
		}
		check, err := storage.OpenExisting(dir, opts)
		if err != nil || check.HardState() != hard {
			return errors.Join(err, errors.New("extended state readback failed"))
		}
		readback := sha256.New()
		info, err := consensus.OfflineExtended(check, target, nil, readback)
		if err != nil || info.Cluster != target || info.Index != r.Commit || info.Term != r.Term ||
			info.First != r.First || info.High != r.HighWater || [32]byte(readback.Sum(nil)) != [32]byte(h.Sum(nil)) {
			return errors.Join(err, errors.New("extended voter readback mismatch"))
		}
	}
	if err := syncDir(stage); err != nil {
		return err
	}
	return finish(stage, root)
}
