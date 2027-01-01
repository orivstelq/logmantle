package storage

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

func snapshotName(gen uint64) string { return fmt.Sprintf("snap-%020d.lm", gen) }
func (s *Store) Snapshot() (raftpb.Snapshot, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return raftpb.Snapshot{}, s.failed
	}
	return s.snapshot()
}
func (s *Store) snapshot() (raftpb.Snapshot, error) {
	snap, _, err := s.readSnapshot(true)
	return snap, err
}

func (s *Store) readSnapshot(materialize bool) (raftpb.Snapshot, []partRef, error) {
	m := s.m
	if m.base == 0 {
		return raftpb.Snapshot{}, nil, nil
	}
	limit := limits.SnapshotBytes
	if m.packed {
		limit = maxPackBytes
	}
	data, err := s.readFile(snapshotName(m.snapshotGen), limit)
	if err != nil || sha256.Sum256(data) != m.digest {
		return raftpb.Snapshot{}, nil, errors.Join(ErrCorrupt, err)
	}
	var parts []partRef
	if m.packed {
		data, parts, err = s.unpack(data, materialize)
		if err != nil {
			return raftpb.Snapshot{}, nil, err
		}
	}
	return raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: m.base, Term: m.baseTerm, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}, parts, nil
}

// Compact publishes an applied image while preserving every unstable suffix
// entry already on disk. No other writer can change the point during capture.
func (s *Store) Compact(snap raftpb.Snapshot) error {
	return s.CompactParts(snap, nil)
}

// CompactParts preserves complete event ranges across local publications.
func (s *Store) CompactParts(snap raftpb.Snapshot, parts []SnapshotPart) error {
	return s.compact(snap, packedSource{image: fromBytes(snap.Data, parts)})
}

// CompactStream publishes bounded parts without allocating the portable
// image. Read the preceding generation only through the supplied reader.
func (s *Store) CompactStream(meta raftpb.SnapshotMetadata, source ImageSource) error {
	if source == nil {
		return ErrRange
	}
	return s.compact(raftpb.Snapshot{Metadata: meta}, packedSource{image: source})
}

// CompactPortable is only for locally constructed LMS images. Received
// images still pass through the independent installation and decode path.
func (s *Store) CompactPortable(meta raftpb.SnapshotMetadata, source PortableSource) error {
	if source == nil {
		return ErrRange
	}
	return s.compact(raftpb.Snapshot{Metadata: meta}, packedSource{portable: source})
}

func (s *Store) compact(snap raftpb.Snapshot, source packedSource) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	index := snap.Metadata.Index
	if index <= s.m.base || index != s.m.hard.Commit || s.locations[index-s.m.base-1].term != snap.Metadata.Term {
		return ErrRange
	}
	// Only a partial first segment needs rewriting. All subsequent
	// segments are validated in place while publication is excluded.
	retire := len(s.m.segments)
	if index < s.m.last() {
		start := s.locations[index-s.m.base]
		retire = start.segment
		if start.offset != 0 {
			retire++
		}
	}
	suffix, err := s.entries(index+1, s.m.last()+1, math.MaxUint64, retire)
	if err != nil {
		return s.fail(err)
	}
	if err = s.replace(snap, suffix, s.m.hard, retire, source); err != nil {
		return err
	}
	s.lifetime.Compactions++
	return nil
}

// Install replaces the log only when RawNode has selected a newer snapshot,
// or during offline seeding of a fresh group. The caller validates the image.
func (s *Store) Install(snap raftpb.Snapshot, entries []raftpb.Entry, hard raftpb.HardState) error {
	return s.install(snap, entries, hard, fromBytes(snap.Data, nil))
}

// InstallStream publishes a verified portable image only after Raft
// selected it. The callback must verify its exact input again on replay.
func (s *Store) InstallStream(meta raftpb.SnapshotMetadata, entries []raftpb.Entry, hard raftpb.HardState, source ImageSource) error {
	if source == nil {
		return ErrRange
	}
	return s.install(raftpb.Snapshot{Metadata: meta}, entries, hard, source)
}

func (s *Store) install(snap raftpb.Snapshot, entries []raftpb.Entry, hard raftpb.HardState, source ImageSource) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if snap.Metadata.Index <= s.m.hard.Commit {
		return ErrCommitted
	}
	if err := s.replace(snap, entries, hard, -1, packedSource{image: source}); err != nil {
		return err
	}
	s.lifetime.Installs++
	return nil
}

// retire is the number of old segments to remove after local publication.
// Install passes -1 to force an independent replacement of every extent.
func (s *Store) replace(snap raftpb.Snapshot, entries []raftpb.Entry, hard raftpb.HardState, retire int, source packedSource) error {
	meta := snap.Metadata
	fixed := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	if !s.m.v2 || meta.Index < 3 || meta.Index > limits.MaxIndex || meta.Term == 0 || meta.Term > hard.Term ||
		meta.ConfState.Equivalent(fixed) != nil || hard.Commit < meta.Index || !s.m.packed && len(snap.Data) == 0 ||
		len(snap.Data) > limits.SnapshotBytes || s.m.generation >= math.MaxUint64-1 || len(entries) > limits.Entries {
		return ErrRange
	}
	if s.m.hard.Commit > s.m.base && meta.Term < s.locations[s.m.hard.Commit-s.m.base-1].term || meta.Term < s.m.baseTerm {
		return ErrCommitted
	}
	for i, e := range entries {
		if e.Index != meta.Index+1+uint64(i) || e.Index > limits.MaxIndex || e.Term > hard.Term {
			return ErrRange
		}
	}
	next := s.m
	next.generation++
	next.base, next.baseTerm, next.snapshotGen = meta.Index, meta.Term, next.generation
	next.segments = nil
	// Plan against an empty suffix with the old voting constraints.
	shadow := Store{m: next}
	if err := shadow.validateState(entries, hard, meta.Index+uint64(len(entries))); err != nil {
		return err
	}
	next.hard = hard
	var writes []segmentWrite
	var refs []location
	// Only Compact supplies the verified suffix of our current manifest.
	// Keep complete extents under the same lock through publication. An
	// Install must never infer equality from matching indexes or terms.
	local := retire >= 0
	if !local {
		retire = len(s.m.segments)
	}
	if retire < len(s.m.segments) {
		entries = entries[:s.m.segments[retire].first-meta.Index-1]
	}
	if len(entries) != 0 {
		var err error
		_, _, writes, refs, err = shadow.plan(entries, next.generation)
		if err != nil {
			return err
		}
		for _, w := range writes {
			next.segments = append(next.segments, w.ref)
		}
	}
	if retire < len(s.m.segments) {
		// The preceding generation remains authoritative on any failure.
		// Rebase the derived locations without changing the prior slice.
		first := s.m.segments[retire].first
		shift := len(next.segments) - retire
		for _, loc := range s.locations[first-s.m.base-1:] {
			loc.segment += shift
			refs = append(refs, loc)
		}
		next.segments = append(next.segments, s.m.segments[retire:]...)
	}
	data := snap.Data
	var packed []partRef
	if next.packed {
		var err error
		data, packed, err = s.pack(next, source)
		if err != nil {
			return s.fail(err)
		}
	}
	next.digest = sha256.Sum256(data)
	if err := s.writeNew(snapshotName(next.snapshotGen), data); err != nil {
		return s.fail(err)
	}
	for _, w := range writes {
		if err := s.writeNew(w.ref.name(), w.data); err != nil {
			return s.fail(err)
		}
	}
	if err := s.syncDirectory(s.dir); err != nil {
		return s.fail(err)
	}
	if err := s.publish(next); err != nil {
		return s.fail(err)
	}
	removed := uint64(s.snapshotBytes)
	segments := retire
	var old []string
	if s.m.base != 0 {
		old = append(old, snapshotName(s.m.snapshotGen))
		if next.packed {
			// Charge only unlinked files. Referenced parts may survive many cuts.
			removed = uint64(packHeader + len(s.parts)*partBytes)
			live := make(map[partRef]bool, len(packed))
			for _, r := range packed {
				live[r] = true
			}
			for _, r := range s.parts {
				if !live[r] && s.pins[r] > 0 {
					if s.retired == nil {
						s.retired = make(map[partRef]bool)
					}
					s.retired[r] = true
				} else if !live[r] {
					old = append(old, r.name())
					removed += uint64(r.size)
				}
			}
		}
	}
	for _, seg := range s.m.segments[:retire] {
		old = append(old, seg.name())
		removed += uint64(seg.size)
	}
	s.m, s.locations, s.parts = next, refs, packed
	s.cached, s.cache = partRef{}, nil
	s.snapshotBytes = len(snap.Data)
	if next.packed {
		s.snapshotBytes = int(order.Uint64(data[28:]))
	}
	if err := s.removeFiles(old); err != nil {
		return s.fail(err)
	}
	if local {
		for _, w := range writes {
			s.lifetime.SuffixRewrittenBytes += uint64(len(w.data))
		}
		for _, seg := range next.segments[len(writes):] {
			s.lifetime.SuffixReusedBytes += uint64(seg.size)
		}
	}
	s.lifetime.SegmentsRemoved += uint64(segments)
	s.lifetime.ReclaimedBytes += removed
	return nil
}

// InspectSnapshot reads only the image selected by the published manifest.
func InspectSnapshot(dir string, fs FS) (raftpb.Snapshot, error) {
	s := newStore(dir, fs)
	m, _, err := s.loadManifest()
	if err != nil {
		return raftpb.Snapshot{}, err
	}
	s.m = m
	return s.snapshot()
}

func (s *Store) PublishedMetadata() (raftpb.SnapshotMetadata, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return raftpb.SnapshotMetadata{}, s.failed
	}
	return raftpb.SnapshotMetadata{Index: s.m.base, Term: s.m.baseTerm, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}, nil
}

// PublishedView returns the metadata used by RawNode. Extended images
// are streamed through a lease outside Raft state transitions.
func (s *Store) PublishedView() (raftpb.Snapshot, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return raftpb.Snapshot{}, false, s.failed
	}
	if !s.m.extended {
		snap, err := s.snapshot()
		return snap, false, err
	}
	meta := raftpb.SnapshotMetadata{Index: s.m.base, Term: s.m.baseTerm, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}
	return raftpb.Snapshot{Metadata: meta}, true, nil
}
