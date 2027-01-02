package consensus

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"maps"
	"runtime/trace"
	"slices"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3/raftpb"
)

const stateMagic = "LMS2"

var errImage = errors.New("invalid v2 application image")

func fixedVoters() raftpb.ConfState { return raftpb.ConfState{Voters: []uint64{1, 2, 3}} }

func ordered[V any](m map[streamKey]V) []streamKey {
	return slices.SortedFunc(maps.Keys(m), func(a, b streamKey) int { return cmp.Or(cmp.Compare(a.actor, b.actor), cmp.Compare(a.id, b.id)) })
}

// encodeState is deterministic. Encode raw strings as lengths and bytes so
// arbitrary event data survives without JSON conversions or decompression.
func (s *streamState) encodeState(cluster string, index, term uint64) raftpb.Snapshot {
	data := make([]byte, 0, 256+s.bytes+16*len(s.events)+200*len(s.producers)+144*len(s.checkpoints))
	data = append(data, stateMagic...)
	put := func(n uint64) { data = binary.BigEndian.AppendUint64(data, n) }
	str := func(v string) { put(uint64(len(v))); data = append(data, v...) }
	str(cluster)
	put(index)
	put(term)
	for _, v := range fixedVoters().Voters {
		put(v)
	}
	put(s.high())
	put(s.first())
	put(s.maxEvents)
	put(s.maxBytes)
	for _, e := range s.events {
		put(e.Index)
		str(e.Payload)
	}
	put(uint64(len(s.producers)))
	for _, k := range ordered(s.producers) {
		p := s.producers[k]
		str(k.actor)
		str(k.id)
		put(p.sequence)
		put(p.offset)
		put(uint64(p.size))
		data = append(data, p.digest[:]...)
	}
	put(uint64(len(s.checkpoints)))
	for _, k := range ordered(s.checkpoints) {
		str(k.actor)
		str(k.id)
		put(s.checkpoints[k])
	}
	sum := sha256.Sum256(data)
	return raftpb.Snapshot{Data: append(data, sum[:]...), Metadata: raftpb.SnapshotMetadata{Index: index, Term: term, ConfState: fixedVoters()}}
}

func (s *streamState) encodePortable(cluster string, index, term uint64) (raftpb.Snapshot, error) {
	data := make([]byte, 0, 256+s.bytes+16*len(s.events)+200*len(s.producers)+144*len(s.checkpoints))
	var read storage.RangeReader
	if s.backing != nil {
		read = s.backing.disk.ReadPacked
	}
	err := s.emitImage(cluster, index, term, read, func(_ uint64, part []byte) error {
		data = append(data, part...)
		return nil
	})
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	return raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: index, Term: term, ConfState: fixedVoters()}}, nil
}

// The concatenation is byte-for-byte LMS2. Emit uses the buffer only until
// it returns. Absolute offsets keep range boundaries fixed during expiry.
func (s *streamState) emitImage(cluster string, index, term uint64, read storage.RangeReader, emit func(uint64, []byte) error) error {
	h := sha256.New()
	return s.emitBody(cluster, index, term, read, func(key uint64, part []byte) error {
		h.Write(part)
		return emit(key, part)
	}, func(key uint64, tail []byte) error {
		h.Write(tail)
		return emit(key, h.Sum(tail))
	})
}

func (s *streamState) emitBody(cluster string, index, term uint64, read storage.RangeReader, emit, finish func(uint64, []byte) error) error {
	data := make([]byte, 0, 256)
	if s.extended {
		data = append(data, extendedMagic...)
	} else {
		data = append(data, stateMagic...)
	}
	put := func(n uint64) { data = binary.BigEndian.AppendUint64(data, n) }
	str := func(v string) { put(uint64(len(v))); data = append(data, v...) }
	str(cluster)
	put(index)
	put(term)
	for _, v := range fixedVoters().Voters {
		put(v)
	}
	put(s.high())
	put(s.first())
	put(s.maxEvents)
	put(s.maxBytes)
	if err := emit(0, data); err != nil {
		return err
	}
	data = data[:0]
	key := s.first()
	for i, e := range s.events {
		if i == 0 || len(data) == 0 {
			// Size the next offset-aligned group once without reading payloads.
			count := min(64-int((key-1)%64), len(s.events)-i)
			size := count * 16
			for _, v := range s.events[i : i+count] {
				size += s.payloadSize(v)
			}
			if cap(data) < size {
				data = make([]byte, 0, size)
			}
		}
		put(e.Index)
		var loc payloadRange
		var backed bool
		if s.backing != nil {
			loc, backed = s.backing.locations[e.Index]
		}
		if backed {
			if read == nil {
				return errImage
			}
			put(uint64(loc.size))
			start := len(data)
			data = data[:start+int(loc.size)]
			if err := read(s.backing.index, int(loc.start), data[start:]); err != nil {
				return err
			}
		} else {
			str(e.Payload)
		}
		offset := s.first() + uint64(i)
		if offset%64 == 0 || i+1 == len(s.events) {
			if err := emit(key, data); err != nil {
				return err
			}
			data = data[:0]
			key = offset + 1
		}
	}
	put(uint64(len(s.producers)))
	for _, k := range ordered(s.producers) {
		p := s.producers[k]
		str(k.actor)
		str(k.id)
		put(p.sequence)
		put(p.offset)
		put(uint64(p.size))
		data = append(data, p.digest[:]...)
	}
	put(uint64(len(s.checkpoints)))
	for _, k := range ordered(s.checkpoints) {
		str(k.actor)
		str(k.id)
		put(s.checkpoints[k])
	}
	return finish(key, data)
}

type image struct {
	cluster     string
	index, term uint64
	state       streamState
}

func decodeState(data []byte) (image, error) {
	var im image
	if len(data) < 36 || len(data) > limits.SnapshotBytes || string(data[:4]) != stateMagic {
		return im, errImage
	}
	end := len(data) - 32
	if sha256.Sum256(data[:end]) != [32]byte(data[end:]) {
		return im, errImage
	}
	data = data[4:end]
	bad := false
	num := func() uint64 {
		if len(data) < 8 {
			bad = true
			return 0
		}
		n := binary.BigEndian.Uint64(data)
		data = data[8:]
		return n
	}
	str := func(max uint64) string {
		n := num()
		if n > max || n > uint64(len(data)) {
			bad = true
			return ""
		}
		v := string(data[:n])
		data = data[n:]
		return v
	}
	im.cluster, im.index, im.term = str(64), num(), num()
	if !config.ValidClusterID(im.cluster) || im.index < 3 || im.index > limits.MaxIndex || im.term == 0 || im.term >= ^uint64(0)-2 || num() != 1 || num() != 2 || num() != 3 {
		return im, errImage
	}
	high, first := num(), num()
	s := &im.state
	s.maxEvents, s.maxBytes = num(), num()
	if high > im.index-3 || first == 0 || first > high+1 || high+1-first > limits.Entries || s.maxEvents > limits.Entries || s.maxBytes > limits.StorageBytes {
		return im, errImage
	}
	s.expired = first - 1
	prev := uint64(3)
	for offset := first; offset <= high; offset++ {
		e := Event{Index: num(), Payload: str(MaxEventBytes)}
		s.bytes += len(e.Payload)
		if bad || e.Index <= prev || e.Index > im.index || e.Index < offset+3 || s.bytes > limits.StorageBytes {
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
		if bad || !ValidPrincipal(k.actor) || !validIdentifier(k.id, 64) || p.sequence == 0 || p.sequence > p.offset || p.offset > high || seen[p.offset] || s.producers[k].sequence != 0 || p.size < 0 || p.size > MaxStreamPayload || len(data) < 32 {
			return im, errImage
		}
		p.digest = [32]byte(data[:32])
		data = data[32:]
		if p.offset >= first && !p.matches([]byte(s.events[p.offset-first].Payload)) {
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
	if bad || len(data) != 0 {
		return im, errImage
	}
	return im, nil
}

func validateStateSnapshot(snap raftpb.Snapshot, cluster string) (streamState, error) {
	im, err := decodeState(snap.Data)
	if err != nil || im.cluster != cluster || im.index != snap.Metadata.Index || im.term != snap.Metadata.Term || snap.Metadata.ConfState.Equivalent(fixedVoters()) != nil {
		return streamState{}, errImage
	}
	return im.state, nil
}

func (n *Node) capture() (raftpb.Snapshot, error) {
	if n.options.Extended {
		return raftpb.Snapshot{}, storage.ErrLimit
	}
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "image").End()
	}
	term, err := n.view.Term(n.applied)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	if n.stream.backing == nil {
		return n.stream.encodeState(n.options.Identity.ClusterID, n.applied, term), nil
	}
	return n.stream.encodePortable(n.options.Identity.ClusterID, n.applied, term)
}

func (n *Node) maybeCompact() error {
	limit := n.options.SnapshotEntries
	if limit == 0 {
		limit = 4096
	}
	first, _ := n.disk.FirstIndex()
	usage := n.disk.Usage()
	if n.applied < first || n.applied < 4 || n.applied != n.disk.HardState().Commit ||
		(n.applied-first+1 < limit && usage.Bytes < 8<<20 && usage.Segments < 384) {
		return nil
	}
	began := time.Now()
	var snap raftpb.Snapshot
	var err error
	if n.options.Packed {
		term, e := n.view.Term(n.applied)
		if e != nil {
			return e
		}
		snap.Metadata = raftpb.SnapshotMetadata{Index: n.applied, Term: term, ConfState: fixedVoters()}
		err = n.disk.CompactPortable(snap.Metadata, func(read storage.RangeReader, emit, finish func(uint64, []byte) error) error {
			// Exclude time in the storage writer from the encoding timer.
			began = time.Now()
			defer func() { n.buildNS += uint64(time.Since(began)) }()
			timed := func(write func(uint64, []byte) error) func(uint64, []byte) error {
				return func(key uint64, data []byte) error {
					n.buildNS += uint64(time.Since(began))
					err := write(key, data)
					began = time.Now()
					return err
				}
			}
			return n.stream.emitBody(n.options.Identity.ClusterID, n.applied, term, read, timed(emit), timed(finish))
		})
	} else {
		snap, err = n.capture()
		n.buildNS += uint64(time.Since(began))
		if err == nil {
			err = n.disk.Compact(snap)
		}
	}
	if err != nil {
		return err
	}
	// Durable publication precedes exposing the snapshot to Raft and
	// discarding a single entry of the previously published memory view.
	if n.options.Packed {
		n.movePayloads(n.applied)
		snap.Data = nil
	}
	if _, err = n.view.CreateSnapshot(n.applied, &snap.Metadata.ConfState, snap.Data); err != nil {
		return err
	}
	if err := compactBounded(n.view, n.applied, limit, n.options.Packed); err != nil {
		return err
	}
	n.recordCut()
	return nil
}

// compactView runs only after durable publication and CreateSnapshot.
// Preserve a short suffix of already applied normal entries for replication.
// Disk recovery and ApplySnapshot may discard it at any point. Never use
// follower progress to pin storage or retain the membership bootstrap.
func compactView(view *raftStorage, applied, threshold uint64) error {
	return compactBounded(view, applied, threshold, false)
}

func compactBounded(view *raftStorage, applied, threshold uint64, packed bool) error {
	first, err := view.FirstIndex()
	if err != nil {
		return err
	}
	if first > applied {
		return nil
	}
	budget, count := 2<<20, min(uint64(128), threshold/4)
	if packed && threshold >= 512 {
		// A 32 MiB run observed 153 outstanding indexes at publication.
		// Keep at most half a trigger and charge spare slice capacity.
		budget, count = 4<<20, min(uint64(256), threshold/2)
	}
	count = min(count, applied-first+1)
	cut := applied
	if count > 0 {
		entries, err := view.Entries(applied-count+1, applied+1, ^uint64(0))
		if err != nil {
			return err
		}
		left := budget
		for j := len(entries) - 1; j >= 0; j-- {
			e := &entries[j]
			cost := e.Size() + cap(e.Data) - len(e.Data)
			if e.Index <= 3 || e.Index != cut || cost > left {
				break
			}
			left -= cost
			cut--
		}
	}
	if cut < first {
		return nil
	}
	return view.Compact(cut)
}

// Backup captures an immutable point only after the read barrier applies.
func (n *Node) Backup(deadline uint64) (Ticket, error) {
	return n.readBarrier(deadline, func() Result {
		began := time.Now()
		snap, err := n.capture()
		n.buildNS += uint64(time.Since(began))
		return Result{Image: snap.Data, Err: err}
	})
}

type ImageInfo struct {
	Cluster                  string
	Index, Term, High, First uint64
}

func InspectImage(data []byte) (ImageInfo, error) {
	im, err := decodeState(data)
	if err != nil {
		return ImageInfo{}, err
	}
	return ImageInfo{im.cluster, im.index, im.term, im.state.high(), im.state.first()}, nil
}
func RestoreImage(data []byte, target string) (raftpb.Snapshot, error) {
	im, err := decodeState(data)
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	if !config.ValidClusterID(target) || target == im.cluster {
		return raftpb.Snapshot{}, errors.New("restore requires a new cluster ID")
	}
	return im.state.encodeState(target, im.index, im.term), nil
}

// OfflineImage normalizes a completely committed prefix for comparison
// even when the three voters compacted at different indexes.
func OfflineImage(cluster string, snap raftpb.Snapshot, entries []raftpb.Entry) ([]byte, error) {
	var s streamState
	var err error
	index, term := snap.Metadata.Index, snap.Metadata.Term
	if index == 0 {
		if _, err := ValidateSnapshot(cluster, entries); err != nil {
			return nil, err
		}
	} else {
		s, err = validateStateSnapshot(snap, cluster)
		if err != nil {
			return nil, err
		}
	}
	for _, e := range entries {
		if e.Index != index+1 || e.Term < term || e.Index > 3 && e.Type != raftpb.EntryNormal {
			return nil, errImage
		}
		if _, _, _, err := s.applyData(e); err != nil {
			return nil, err
		}
		index, term = e.Index, e.Term
	}
	return s.encodeState(cluster, index, term).Data, nil
}
