package consensus

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

const extendedMagic = "LMS3"

// The size comes from a verified descriptor or a bounded file. Keep a
// single payload scratch buffer. The offset table is never trusted input.
func decodeExtended(r io.Reader, size int) (image, error) {
	return decodeRanges(r, size, nil)
}

func decodeRanges(r io.Reader, size int, keep *[][32]byte) (image, error) {
	var im image
	if size < 36 || size > limits.ExtendedImage {
		return im, errImage
	}
	body := size - 32
	left := &io.LimitedReader{R: r, N: int64(body)}
	h := sha256.New()
	input := io.TeeReader(left, h)
	scratch := make([]byte, limits.PayloadBytes)
	bad := false
	take := func(n uint64) []byte {
		if bad || n > uint64(len(scratch)) || n > uint64(left.N) {
			bad = true
			return nil
		}
		if _, err := io.ReadFull(input, scratch[:n]); err != nil {
			bad = true
			return nil
		}
		return scratch[:n]
	}
	num := func() uint64 {
		b := take(8)
		if bad {
			return 0
		}
		return binary.BigEndian.Uint64(b)
	}
	str := func(max uint64) string {
		n := num()
		if n > max {
			bad = true
			return ""
		}
		return string(take(n))
	}
	if string(take(4)) != extendedMagic {
		return im, errImage
	}
	im.cluster, im.index, im.term = str(64), num(), num()
	if !config.ValidClusterID(im.cluster) || im.index < 3 || im.index > limits.MaxIndex || im.term == 0 || im.term >= ^uint64(0)-2 || num() != 1 || num() != 2 || num() != 3 {
		return im, errImage
	}
	high, first := num(), num()
	s := &im.state
	s.maxEvents, s.maxBytes = num(), num()
	if high > im.index-3 || first == 0 || first > high+1 || high+1-first > limits.Entries || s.maxEvents > limits.Entries || s.maxBytes > limits.ExtendedRetention {
		return im, errImage
	}
	s.extended = true
	s.expired = first - 1
	s.backing = &payloadIndex{index: im.index, locations: make(map[uint64]payloadRange, high+1-first)}
	digests := make([][32]byte, high+1-first)
	prev := uint64(3)
	for offset := first; offset <= high; offset++ {
		e := Event{Index: num()}
		n := num()
		if bad || n > MaxEventBytes || e.Index <= prev || e.Index > im.index || e.Index < offset+3 || s.bytes+int(n) > limits.ExtendedRetention {
			return im, errImage
		}
		s.backing.locations[e.Index] = payloadRange{uint32(body - int(left.N)), uint32(n)}
		s.bytes += int(n)
		digests[offset-first] = sha256.Sum256(take(n))
		if bad {
			return im, errImage
		}
		s.events = append(s.events, e)
		prev = e.Index
	}
	if s.overPolicy() {
		return im, errImage
	}
	count := num()
	if count > MaxProducers {
		return im, errImage
	}
	s.producers = make(map[streamKey]producerState)
	seen := map[uint64]bool{}
	for range count {
		k := streamKey{str(48), str(64)}
		p := producerState{sequence: num(), offset: num(), size: int(num())}
		if bad || !ValidPrincipal(k.actor) || !validIdentifier(k.id, 64) || p.sequence == 0 || p.sequence > p.offset || p.offset > high || seen[p.offset] || s.producers[k].sequence != 0 || p.size < 0 || p.size > MaxStreamPayload {
			return im, errImage
		}
		copy(p.digest[:], take(32))
		if bad || p.offset >= first && (digests[p.offset-first] != p.digest || p.size != s.payloadSize(s.events[p.offset-first])) {
			return im, errImage
		}
		s.producers[k] = p
		seen[p.offset] = true
	}
	count = num()
	if count > MaxCheckpoints {
		return im, errImage
	}
	s.checkpoints = make(map[streamKey]uint64)
	for range count {
		k := streamKey{str(48), str(64)}
		off := num()
		if !ValidPrincipal(k.actor) || !validIdentifier(k.id, 64) || off == 0 || off > high || s.checkpoints[k] != 0 {
			return im, errImage
		}
		s.checkpoints[k] = off
	}
	var sum [32]byte
	if _, err := io.ReadFull(r, sum[:]); err != nil || bad || left.N != 0 || sum != [32]byte(h.Sum(nil)) {
		return im, errImage
	}
	if keep != nil {
		*keep = digests
	}
	return im, nil
}

func openExtended(disk *storage.Store, meta raftpb.SnapshotMetadata, cluster string) (streamState, error) {
	r, err := disk.PinSnapshot(meta.Index, meta.Term)
	if err != nil {
		return streamState{}, err
	}
	im, err := decodeExtended(r, r.Size())
	if err = errors.Join(err, r.Close()); err != nil {
		return streamState{}, err
	}
	if im.cluster != cluster || im.index != meta.Index || im.term != meta.Term || meta.ConfState.Equivalent(fixedVoters()) != nil {
		return streamState{}, errImage
	}
	im.state.backing.disk = disk
	return im.state, nil
}

type stagedImage struct {
	im     image
	file   io.ReaderAt
	digest [32]byte
	ranges [][32]byte
}

func parseStage(file io.ReaderAt, size int) (*stagedImage, error) {
	h := sha256.New()
	var ranges [][32]byte
	im, err := decodeRanges(io.TeeReader(io.NewSectionReader(file, 0, int64(size)), h), size, &ranges)
	if err != nil {
		return nil, err
	}
	return &stagedImage{im, file, [32]byte(h.Sum(nil)), ranges}, nil
}

func (s *stagedImage) matches(snap raftpb.Snapshot) bool {
	meta := snap.Metadata
	return meta.Index == s.im.index && meta.Term == s.im.term && meta.ConfState.Equivalent(fixedVoters()) == nil &&
		len(snap.Data) == 32 && [32]byte(snap.Data) == s.digest
}

// Recheck every byte as it enters the new generation. When restoring
// under a different cluster ID, verify the original payload ranges too.
func (s *stagedImage) source(target string) storage.ImageSource {
	return func(_ storage.RangeReader, emit func(uint64, []byte) error) error {
		next := 0
		read := func(_ uint64, offset int, dst []byte) error {
			_, err := s.file.ReadAt(dst, int64(offset))
			if err != nil {
				return err
			}
			if next >= len(s.ranges) || sha256.Sum256(dst) != s.ranges[next] {
				return errImage
			}
			next++
			return nil
		}
		im := &s.im
		h := sha256.New()
		err := im.state.emitImage(target, im.index, im.term, read, func(key uint64, data []byte) error {
			h.Write(data)
			return emit(key, data)
		})
		if err != nil {
			return err
		}
		if next != len(s.ranges) || target == im.cluster && [32]byte(h.Sum(nil)) != s.digest {
			return errImage
		}
		return nil
	}
}

// InstallStaged borrows the receiver's unnamed file until the entire
// Ready cycle is complete. RawNode sees only a fixed-size content ID.
// A stale or ignored image never reaches the publication path.
func (n *Node) InstallStaged(packet Packet, file io.ReaderAt, size int) error {
	m := packet.Message
	if !n.options.Extended || file == nil || n.staged != nil || m.Type != raftpb.MsgSnap ||
		ValidatePacketFor(packet, n.options.Identity, true) != nil {
		return ErrPeer
	}
	stage, err := parseStage(file, size)
	if err != nil || stage.im.cluster != packet.ClusterID || !stage.matches(*m.Snapshot) {
		return ErrPeer
	}
	n.staged = stage
	defer func() { n.staged = nil }()
	if err := n.Step(packet); err != nil {
		return err
	}
	return n.Drain()
}
