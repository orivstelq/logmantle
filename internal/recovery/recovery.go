// Package recovery verifies online and stopped-group backups and installs
// only fresh identities under trusted, exclusively published parents.
package recovery

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/nodehost"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"golang.org/x/sys/unix"
)

type Report struct {
	Version   int    `json:"version"`
	First     uint64 `json:"first_readable_offset"`
	Term      uint64 `json:"term"`
	Source    string `json:"source_cluster"`
	Target    string `json:"target_cluster,omitempty"`
	Commit    uint64 `json:"commit"`
	HighWater uint64 `json:"high_water"`
	SHA256    string `json:"sha256"`
}

func sameLog(a, b []raftpb.Entry) bool {
	return slices.EqualFunc(a, b, func(x, y raftpb.Entry) bool {
		return x.Index == y.Index && x.Term == y.Term && x.Type == y.Type && bytes.Equal(x.Data, y.Data)
	})
}

func destination(path string) (string, error) {
	if path == "" || filepath.Clean(path) != path {
		return "", errors.New("use a clean destination path")
	}
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return "", os.ErrExist
		}
		return "", err
	}
	parent := filepath.Dir(path)
	for _, name := range []string{"manifest.lm", "manifest.tmp"} {
		if _, err := os.Lstat(filepath.Join(parent, name)); !errors.Is(err, os.ErrNotExist) {
			return "", errors.New("destination must be outside voter storage in an accessible directory")
		}
	}
	return parent, nil
}

func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func finish(stage, path string) error {
	if err := publish(stage, path); err != nil {
		return fmt.Errorf("exclusive publication failed, retained %q: %w", stage, err)
	}
	if err := syncDir(filepath.Dir(path)); err != nil {
		return fmt.Errorf("destination %q visible, publication durability unknown: %w", path, err)
	}
	return nil
}

func Backup(path string, dirs []string) (Report, error) {
	var zero Report
	if len(dirs) != 3 {
		return zero, errors.New("need all three stopped voters")
	}
	parent, err := destination(path)
	if err != nil {
		return zero, err
	}
	// Lock all three before the first read. Refuse even an uncommitted
	// suffix so a backup never silently chooses between possible histories.
	for _, dir := range dirs {
		f, err := nodehost.LockDirectory(dir)
		if err != nil {
			return zero, err
		}
		defer f.Close()
	}
	var version int
	var image []byte
	var source string
	var entries []raftpb.Entry
	var seen [4]bool
	for i, dir := range dirs {
		r, log, err := storage.InspectLog(dir, nil)
		if err != nil {
			return zero, fmt.Errorf("inspect source %d: %w", i+1, err)
		}
		if r.NodeID < 1 || r.NodeID > 3 || seen[r.NodeID] || r.IncompleteTailBytes != 0 || r.Commit < 3 || r.Commit != r.LastIndex || r.Commit != r.Base+uint64(len(log)) || len(log) > 0 && log[len(log)-1].Term > r.Term {
			return zero, errors.New("require three distinct, fully committed, intact voter logs")
		}
		seen[r.NodeID] = true
		if i == 0 {
			version = r.Version
		}
		if i == 0 && version == 4 {
			return backupExtended(parent, path, dirs)
		}
		if r.Version < 1 || r.Version > 3 {
			return zero, errors.New("unknown storage version")
		}
		if version != r.Version {
			return zero, errors.New("mixed storage versions")
		}
		if version == 2 || version == 3 {
			// Compacted voters may differ in how much history remains. Require
			// byte agreement for every overlapping entry and the entire image.
			if i > 0 {
				common := min(len(entries), len(log))
				if !sameLog(entries[len(entries)-common:], log[len(log)-common:]) {
					return zero, errors.New("voter WAL suffixes disagree")
				}
			}
			if len(log) > len(entries) {
				entries = log
			}
			snap, err := storage.InspectSnapshot(dir, nil)
			if err != nil {
				return zero, err
			}
			data, err := consensus.OfflineImage(r.ClusterID, snap, log)
			if err != nil {
				return zero, err
			}
			if i != 0 && !bytes.Equal(data, image) {
				return zero, errors.New("voter application images disagree")
			}
			image = data
			continue
		}
		if i == 0 {
			source, entries = r.ClusterID, log
		} else if source != r.ClusterID || !sameLog(entries, log) {
			return zero, errors.New("source cluster or committed logs disagree")
		}
	}
	if version == 2 || version == 3 {
		r, err := reportV2(image)
		if err != nil {
			return zero, err
		}
		return writeImage(parent, path, image, r)
	}
	data, err := storage.EncodeImage(source, entries)
	if err != nil {
		return zero, err
	}
	report, _, err := validate(data)
	if err != nil {
		return zero, err
	}
	return writeImage(parent, path, data, report)
}

func writeImage(parent, path string, data []byte, report Report) (Report, error) {
	var zero Report
	tmp, err := os.CreateTemp(parent, ".logmantle-image-*")
	if err != nil {
		return zero, err
	}
	if _, err = tmp.Write(data); err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return zero, fmt.Errorf("incomplete staging file %q: %w", tmp.Name(), err)
	}
	readback, err := Verify(tmp.Name())
	if err != nil {
		return zero, fmt.Errorf("unverified staging file %q: %w", tmp.Name(), err)
	}
	if readback != report {
		return zero, fmt.Errorf("snapshot readback mismatch in %q", tmp.Name())
	}
	return report, finish(tmp.Name(), path)
}

func validate(data []byte) (Report, []raftpb.Entry, error) {
	source, entries, err := storage.DecodeImage(data)
	if err != nil {
		return Report{}, nil, err
	}
	high, err := consensus.ValidateSnapshot(source, entries)
	if err != nil {
		return Report{}, nil, err
	}
	return Report{Version: 1, First: 1, Term: entries[len(entries)-1].Term, Source: source, Commit: uint64(len(entries)), HighWater: high, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}, entries, nil
}

func read(path string) (Report, []byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return Report{}, nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Report{}, nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(limits.SnapshotBytes) {
		return Report{}, nil, errors.New("expected bounded regular snapshot file")
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(limits.SnapshotBytes)+1))
	if err != nil {
		return Report{}, nil, err
	}
	if len(data) >= 4 && string(data[:4]) == "LMS2" {
		r, err := reportV2(data)
		return r, data, err
	}
	r, entries, err := validate(data)
	if err != nil {
		return Report{}, nil, err
	}
	image, err := consensus.OfflineImage(r.Source, raftpb.Snapshot{}, entries)
	return r, image, err
}

func Verify(path string) (Report, error) {
	if r, ok, err := withExtended(path, "", nil); ok || err != nil {
		return r, err
	}
	report, _, err := read(path)
	return report, err
}

// Restore verifies the source before publishing any voter. Extended
// images stay on an open descriptor with individually verified ranges.
func Restore(path, root, target, digest string) (Report, error) {
	return restore(path, root, target, digest, storage.OSFS{})
}

func restore(path, root, target, digest string, fs storage.FS) (Report, error) {
	return restoreAs(path, root, target, digest, "auto", fs)
}

// RestoreAs always creates a new identity. Never downsize LMS3.
func RestoreAs(path, root, target, digest, format string) (Report, error) {
	return restoreAs(path, root, target, digest, format, storage.OSFS{})
}

func restoreAs(path, root, target, digest, format string, fs storage.FS) (Report, error) {
	var zero Report
	if format != "auto" && format != "packed" && format != "extended" {
		return zero, errors.New("unknown destination format")
	}
	if target == "" {
		return zero, errors.New("restore requires a new cluster ID")
	}
	if r, ok, err := withExtended(path, target, func(r Report, source storage.ImageSource) error {
		if format == "packed" {
			return errors.New("LMS3 requires extended storage")
		}
		return restoreExtended(root, target, digest, r, source, fs)
	}); ok || err != nil {
		return r, err
	}
	r, data, err := read(path)
	if err != nil {
		return zero, err
	}
	if digest != r.SHA256 {
		return zero, errors.New("expected original backup SHA-256")
	}
	if format == "extended" {
		source, err := consensus.UpgradeSource(data, target)
		if err != nil {
			return zero, err
		}
		if err := restoreExtended(root, target, digest, r, source, fs); err != nil {
			return zero, err
		}
		r.Target = target
		return r, nil
	}
	snap, err := consensus.RestoreImage(data, target)
	if err != nil {
		return zero, err
	}
	parent, err := destination(root)
	if err != nil {
		return zero, err
	}
	stage, err := os.MkdirTemp(parent, ".logmantle-restore-*")
	if err != nil {
		return zero, err
	}
	if err = install(stage, target, snap, fs, format == "packed"); err != nil {
		return zero, fmt.Errorf("incomplete staging directory %s: %w", stage, err)
	}
	r.Target = target
	return r, finish(stage, root)
}

func install(stage, target string, snap raftpb.Snapshot, fs storage.FS, packed bool) error {
	hard := raftpb.HardState{Term: snap.Metadata.Term, Commit: snap.Metadata.Index}
	for id := uint64(1); id <= 3; id++ {
		dir := filepath.Join(stage, fmt.Sprintf("node-%d", id))
		opts := storage.Options{V2: true, Packed: packed, Identity: config.Config{ClusterID: target, NodeID: id}, FS: fs}
		disk, err := storage.Open(dir, opts)
		if err != nil {
			return err
		}
		if err = disk.Install(snap, nil, hard); err != nil {
			return err
		}
		check, err := storage.OpenExisting(dir, opts)
		if err != nil {
			return err
		}
		got, err := check.Snapshot()
		if err != nil {
			return err
		}
		if check.HardState() != hard || !bytes.Equal(got.Data, snap.Data) || got.Metadata.Index != hard.Commit || got.Metadata.Term != hard.Term {
			return errors.New("restored voter verification failed")
		}
		if _, err = consensus.InspectImage(got.Data); err != nil {
			return err
		}
	}
	return syncDir(stage)
}

func reportV2(data []byte) (Report, error) {
	info, err := consensus.InspectImage(data)
	if err != nil {
		return Report{}, err
	}
	return Report{Version: 2, Source: info.Cluster, Commit: info.Index, Term: info.Term, First: info.First, HighWater: info.High, SHA256: fmt.Sprintf("%x", sha256.Sum256(data))}, nil
}

// Online downloads exactly one applied point over a mutually authenticated
// stream. A truncated stream cannot publish a visible backup.
func Online(ctx context.Context, c *streamclient.Client, cluster, path string) (Report, error) {
	parent, err := destination(path)
	if err != nil {
		return Report{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stream, err := c.Backup(ctx, &wire.BackupRequest{})
	if err != nil {
		return Report{}, err
	}
	tmp, err := os.CreateTemp(parent, ".logmantle-online-*")
	if err != nil {
		return Report{}, err
	}
	defer tmp.Close()
	h := sha256.New()
	var total, received uint64
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return Report{}, err
		}
		if total == 0 && chunk.Total > 0 && chunk.Total <= limits.ExtendedImage {
			total = chunk.Total
		}
		if total == 0 || chunk.Total != total || chunk.Offset != received || len(chunk.Data) == 0 || len(chunk.Data) > 128<<10 || uint64(len(chunk.Data)) > total-received {
			return Report{}, errors.New("invalid backup chunk")
		}
		if _, err := tmp.Write(chunk.Data); err != nil {
			return Report{}, err
		}
		h.Write(chunk.Data)
		received += uint64(len(chunk.Data))
	}
	if received == 0 || total != received {
		return Report{}, io.ErrUnexpectedEOF
	}
	if err := errors.Join(tmp.Sync(), tmp.Close()); err != nil {
		return Report{}, err
	}
	r, err := Verify(tmp.Name())
	if err != nil || r.Source != cluster || r.Version < 2 || r.SHA256 != fmt.Sprintf("%x", h.Sum(nil)) {
		return Report{}, errors.Join(err, errors.New("backup verification failed"))
	}
	return r, finish(tmp.Name(), path)
}
