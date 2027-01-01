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
	m := s.m
	if m.base == 0 {
		return raftpb.Snapshot{}, nil
	}
	data, err := s.readFile(snapshotName(m.snapshotGen), limits.SnapshotBytes)
	if err != nil || sha256.Sum256(data) != m.digest {
		return raftpb.Snapshot{}, errors.Join(ErrCorrupt, err)
	}
	return raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: m.base, Term: m.baseTerm, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}, nil
}

// Compact publishes an applied image while preserving every unstable suffix
// entry already on disk. No other writer can change the point during capture.
func (s *Store) Compact(snap raftpb.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	index := snap.Metadata.Index
	if index <= s.m.base || index != s.m.hard.Commit || s.locations[index-s.m.base-1].term != snap.Metadata.Term {
		return ErrRange
	}
	// Read each referenced suffix segment once while publication is excluded.
	suffix, err := s.entries(index+1, s.m.last()+1, math.MaxUint64)
	if err != nil {
		return s.fail(err)
	}
	if err = s.replace(snap, suffix, s.m.hard); err != nil {
		return err
	}
	s.lifetime.Compactions++
	return nil
}

// Install replaces the log only when RawNode has selected a newer snapshot,
// or during offline seeding of a fresh group. The caller validates the image.
func (s *Store) Install(snap raftpb.Snapshot, entries []raftpb.Entry, hard raftpb.HardState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if snap.Metadata.Index <= s.m.hard.Commit {
		return ErrCommitted
	}
	if err := s.replace(snap, entries, hard); err != nil {
		return err
	}
	s.lifetime.Installs++
	return nil
}

func (s *Store) replace(snap raftpb.Snapshot, entries []raftpb.Entry, hard raftpb.HardState) error {
	meta := snap.Metadata
	fixed := raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	if !s.m.v2 || meta.Index < 3 || meta.Index > limits.MaxIndex || meta.Term == 0 || meta.Term > hard.Term ||
		meta.ConfState.Equivalent(fixed) != nil || hard.Commit < meta.Index || len(snap.Data) == 0 ||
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
	next.digest = sha256.Sum256(snap.Data)
	next.segments = nil
	// Plan against an empty suffix with the old voting constraints.
	shadow := Store{m: next}
	if err := shadow.validateState(entries, hard, meta.Index+uint64(len(entries))); err != nil {
		return err
	}
	next.hard = hard
	var writes []segmentWrite
	var refs []location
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
	if err := s.writeNew(snapshotName(next.snapshotGen), snap.Data); err != nil {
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
	segments := len(s.m.segments)
	var old []string
	if s.m.base != 0 {
		old = append(old, snapshotName(s.m.snapshotGen))
	}
	for _, seg := range s.m.segments {
		old = append(old, seg.name())
		removed += uint64(seg.size)
	}
	s.m, s.locations = next, refs
	s.snapshotBytes = len(snap.Data)
	if err := s.removeFiles(old); err != nil {
		return s.fail(err)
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
