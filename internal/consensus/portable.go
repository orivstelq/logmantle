package consensus

import (
	"crypto/sha256"
	"errors"
	"io"
	"maps"
	"slices"
	"sync"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

// BackupStream belongs to the requesting RPC, even if it loses a race
// with a late ReadIndex result. Close prevents subsequent acquisition.
type BackupStream struct {
	mu     sync.Mutex
	closed bool
	im     image
	lease  *storage.SnapshotReader
}

func (b *BackupStream) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.im = image{}
	if b.lease != nil {
		err := b.lease.Close()
		b.lease = nil
		return err
	}
	return nil
}

func (n *Node) BeginBackup(b *BackupStream, deadline uint64) (Ticket, error) {
	if !n.options.Packed {
		return n.Backup(deadline)
	}
	return n.readBarrier(deadline, func() Result {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.closed || b.im.index != 0 {
			return Result{Err: io.ErrClosedPipe}
		}
		term, err := n.view.Term(n.applied)
		if err != nil {
			return Result{Err: err}
		}
		s := n.stream
		if s.backing != nil {
			meta, err := n.disk.PublishedMetadata()
			if err != nil || meta.Index != s.backing.index {
				return Result{Err: errors.Join(err, storage.ErrRange)}
			}
			b.lease, err = n.disk.PinSnapshot(meta.Index, meta.Term)
			if err != nil {
				return Result{Err: err}
			}
			s.backing = &payloadIndex{index: meta.Index, locations: maps.Clone(s.backing.locations)}
		}
		// Payload strings in the unpublished suffix are immutable.
		s.events = slices.Clone(s.events)
		s.producers = maps.Clone(s.producers)
		s.checkpoints = maps.Clone(s.checkpoints)
		b.im = image{n.options.Identity.ClusterID, n.applied, term, s}
		return Result{}
	})
}

func (b *BackupStream) Send(send func(int, int, []byte) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.im.index == 0 {
		return io.ErrClosedPipe
	}
	im := &b.im
	s := &im.state
	total := imageHeader(im.cluster) + 16*len(s.events) + s.bytes + 16 + sha256.Size
	for k := range s.producers {
		total += 72 + len(k.actor) + len(k.id)
	}
	for k := range s.checkpoints {
		total += 24 + len(k.actor) + len(k.id)
	}
	if total > limits.ExtendedImage || !s.extended && total > limits.SnapshotBytes {
		return storage.ErrLimit
	}
	cursor, sent := 0, 0
	read := func(index uint64, start int, dst []byte) error {
		if b.lease == nil || index != s.backing.index || start < cursor {
			return storage.ErrRange
		}
		if _, err := io.CopyN(io.Discard, b.lease, int64(start-cursor)); err != nil {
			return err
		}
		cursor = start + len(dst)
		_, err := io.ReadFull(b.lease, dst)
		return err
	}
	err := s.emitImage(im.cluster, im.index, im.term, read, func(_ uint64, part []byte) error {
		for len(part) > 0 {
			n := min(128<<10, len(part))
			if sent+n > total {
				return errImage
			}
			// gRPC may retain the message after Send returns.
			if err := send(sent, total, slices.Clone(part[:n])); err != nil {
				return err
			}
			sent += n
			part = part[n:]
		}
		return nil
	})
	if err == nil && sent != total {
		return errImage
	}
	return err
}

// OfflineExtended requires an exclusively locked, fully committed store.
// Normalize differing snapshot indexes by applying the verified suffix.
func OfflineExtended(disk *storage.Store, cluster string, entries []raftpb.Entry, w io.Writer) (ImageInfo, error) {
	var zero ImageInfo
	snap, extended, err := disk.PublishedView()
	if err != nil || !extended {
		return zero, errors.Join(err, errImage)
	}
	index, term := snap.Metadata.Index, snap.Metadata.Term
	s := streamState{extended: true}
	if index != 0 {
		s, err = openExtended(disk, snap.Metadata, cluster)
		if err != nil {
			return zero, err
		}
	} else if len(entries) < 3 {
		return zero, errImage
	} else if _, err := ValidateSnapshot(cluster, entries[:3]); err != nil {
		return zero, err
	}
	for _, e := range entries {
		if e.Index != index+1 || e.Term < term || e.Term >= ^uint64(0)-2 || validateEntryFor(e, cluster, true) != nil {
			return zero, errImage
		}
		if _, _, _, err := s.applyData(e); err != nil {
			return zero, err
		}
		index, term = e.Index, e.Term
	}
	if index != disk.HardState().Commit {
		return zero, errImage
	}
	err = s.emitImage(cluster, index, term, disk.ReadPacked, func(_ uint64, part []byte) error {
		n, err := w.Write(part)
		if err == nil && n != len(part) {
			return io.ErrShortWrite
		}
		return err
	})
	return ImageInfo{cluster, index, term, s.high(), s.first()}, err
}

// UpgradeSource accepts a bounded legacy image from the offline reader.
// Retention, receipts and checkpoints stay unchanged.
func UpgradeSource(data []byte, target string) (storage.ImageSource, error) {
	im, err := decodeState(data)
	if err != nil {
		return nil, err
	}
	if !config.ValidClusterID(target) || im.cluster == target {
		return nil, errors.New("restore requires a new cluster ID")
	}
	im.state.extended = true
	return func(_ storage.RangeReader, emit func(uint64, []byte) error) error {
		return im.state.emitImage(target, im.index, im.term, nil, emit)
	}, nil
}

func ExtendedSource(file io.ReaderAt, size int, target string) (ImageInfo, [32]byte, storage.ImageSource, error) {
	s, err := parseStage(file, size)
	if err != nil {
		return ImageInfo{}, [32]byte{}, nil, err
	}
	im := &s.im
	if target != "" && (!config.ValidClusterID(target) || target == im.cluster) {
		return ImageInfo{}, [32]byte{}, nil, errors.New("restore requires a new cluster ID")
	}
	info := ImageInfo{im.cluster, im.index, im.term, im.state.high(), im.state.first()}
	if target == "" {
		return info, s.digest, nil, nil
	}
	return info, s.digest, s.source(target), nil
}
