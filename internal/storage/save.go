package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime/trace"
	"slices"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

type segmentWrite struct {
	extend int
	ref    segment
	data   []byte
}

// Save replaces the suffix beginning at entries[0].Index and optionally
// publishes a new HardState. A zero HardState leaves the existing value intact.
func (s *Store) Save(entries []raftpb.Entry, hard raftpb.HardState) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "persist").End()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if len(entries) > limits.Entries {
		return ErrLimit
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[0].Index+uint64(i) {
			return errors.New("Raft entries are not consecutive")
		}
	}
	if len(entries) != 0 {
		if entries[0].Index <= s.m.base || entries[0].Index > s.m.last()+1 {
			return ErrRange
		}
		for len(entries) != 0 && entries[0].Index <= s.m.hard.Commit {
			prior, err := s.readEntry(entries[0].Index)
			if err != nil {
				return s.fail(err)
			}
			e := entries[0]
			if e.Term != prior.Term || e.Type != prior.Type || !bytes.Equal(e.Data, prior.Data) {
				return ErrCommitted
			}
			entries = entries[1:]
		}
	}

	if hard == (raftpb.HardState{}) {
		hard = s.m.hard
	}
	last := s.m.last()
	if len(entries) != 0 {
		last = entries[len(entries)-1].Index
	}
	if last > limits.MaxIndex || last-s.m.base > limits.Entries || s.m.generation >= math.MaxUint64-1 {
		return ErrLimit
	}
	if err := s.validateState(entries, hard, last); err != nil {
		return err
	}
	if len(entries) == 0 && hard == s.m.hard {
		return nil
	}

	next := s.m
	next.generation++
	next.hard = hard
	var writes []segmentWrite
	var refs []location
	keep := len(s.m.segments)
	prefix := len(s.locations)
	if len(entries) != 0 {
		var err error
		keep, prefix, writes, refs, err = s.plan(entries, next.generation)
		if err != nil {
			if errors.Is(err, ErrLimit) {
				return err
			}
			return s.fail(err)
		}
		next.segments = slices.Clone(s.m.segments[:keep])
		for _, w := range writes {
			next.segments = append(next.segments, w.ref)
		}
	}

	newNames := false
	for _, w := range writes {
		if w.extend > 0 {
			if err := s.extend(w); err != nil {
				return s.fail(err)
			}
			continue
		}
		newNames = true
		if err := s.writeNew(w.ref.name(), w.data); err != nil {
			return s.fail(err)
		}
	}
	if newNames {
		if err := s.syncDirectory(s.dir); err != nil {
			return s.fail(err)
		}
	}
	if err := s.publish(next); err != nil {
		return s.fail(err)
	}

	var removed uint64
	obsolete := make([]string, 0, len(s.m.segments)-keep)
	for _, old := range s.m.segments[keep:] {
		if len(writes) == 0 || old.name() != writes[0].ref.name() {
			obsolete = append(obsolete, old.name())
			removed += uint64(old.size)
		}
	}
	s.m = next
	s.locations = append(s.locations[:prefix], refs...)
	if err := s.removeFiles(obsolete); err != nil {
		return s.fail(err)
	}
	s.lifetime.SegmentsRemoved += uint64(len(obsolete))
	s.lifetime.ReclaimedBytes += removed
	return nil
}

func (s *Store) validateState(entries []raftpb.Entry, hard raftpb.HardState, last uint64) error {
	prior := s.m.hard
	if hard.Commit < prior.Commit || hard.Commit > last || hard.Term < prior.Term || hard.Vote > 3 ||
		hard.Term == prior.Term && prior.Vote != 0 && hard.Vote != prior.Vote ||
		hard.Term == 0 && (hard.Vote != 0 || hard.Commit != 0) {
		return errors.New("invalid HardState transition")
	}

	offset := s.m.last() + 1
	if len(entries) != 0 {
		offset = entries[0].Index
	}
	term := s.m.baseTerm
	if offset > s.m.base+1 {
		term = s.locations[offset-s.m.base-2].term
	}
	for _, e := range entries {
		if len(e.Data) > limits.PayloadBytes || recordHeader+len(e.Data) > s.m.segmentBytes {
			return ErrLimit
		}
		if e.Term == 0 || e.Term < term || !validType(e.Type) {
			return fmt.Errorf("invalid term or type at entry %d", e.Index)
		}
		term = e.Term
	}
	if hard.Commit != 0 {
		var commitTerm uint64
		if hard.Commit == s.m.base {
			commitTerm = s.m.baseTerm
		} else if hard.Commit < offset {
			commitTerm = s.locations[hard.Commit-s.m.base-1].term
		} else {
			commitTerm = entries[hard.Commit-offset].Term
		}
		if commitTerm > hard.Term {
			return errors.New("HardState term precedes the committed entry term")
		}
	}
	return nil
}

// Version 1 seals short initial segments to avoid recopying the whole prefix on
// small logs. The remaining 32 MiB needs at most 410 more segments at
// 80 KiB. The threshold is checked BEFORE the next append, so a large
// record never wastes the remainder of a small target. Keep explicit
// custom segment limits and the on-disk version 1 ceiling unchanged.
func (s *Store) rotate(count, used, frame int) bool {
	if used+frame > s.m.segmentBytes {
		return true
	}
	if s.m.v2 || s.m.segmentBytes != limits.SegmentBytes {
		return false
	}
	return used >= 80<<10 || count <= 32 && used >= 8<<10
}

func (s *Store) plan(entries []raftpb.Entry, generation uint64) (int, int, []segmentWrite, []location, error) {
	prefix := int(entries[0].Index - s.m.base - 1)
	keep := len(s.m.segments)
	var carry int
	if prefix < len(s.locations) {
		loc := s.locations[prefix]
		keep = loc.segment
		carry = loc.offset
	} else if keep != 0 {
		old := s.m.segments[keep-1]
		if !s.rotate(keep, old.size, recordHeader+len(entries[0].Data)) {
			keep--
			carry = old.size
		}
	}

	total := carry
	for _, seg := range s.m.segments[:keep] {
		total += seg.size
	}
	segments, size := keep, carry
	// Reserve only bytes that will be encoded, excluding an extension's
	// existing prefix. Keep the small Ready case on the stack.
	spans := make([]int, 0, 8)
	if carry > 0 {
		spans = append(spans, 0)
		segments++
	}
	for _, e := range entries {
		frameSize := recordHeader + len(e.Data)
		if size == 0 || s.rotate(segments, size, frameSize) {
			segments++
			if segments > limits.Segments {
				return 0, 0, nil, nil, ErrLimit
			}
			spans = append(spans, 0)
			size = 0
		}
		spans[len(spans)-1] += frameSize
		size += frameSize
		total += frameSize
	}
	if segments > limits.Segments || total > limits.StorageBytes {
		return 0, 0, nil, nil, ErrLimit
	}

	writes := make([]segmentWrite, 0, segments-keep)
	refs := make([]location, 0, len(entries))
	if carry != 0 && s.m.v2 && prefix == len(s.locations) {
		writes = append(writes, segmentWrite{ref: s.m.segments[keep], extend: carry, data: make([]byte, 0, spans[0])})
	} else if carry != 0 {
		old := s.m.segments[keep]
		data, err := s.readFile(old.name(), s.m.segmentBytes)
		if err != nil {
			return 0, 0, nil, nil, err
		}
		if len(data) != old.size {
			return 0, 0, nil, nil, fmt.Errorf("%w: %s changed after open", ErrCorrupt, old.name())
		}
		if err := s.validateCarry(old, data[:carry]); err != nil {
			return 0, 0, nil, nil, err
		}
		prefixData := data[:carry:carry]
		if spans[0] != 0 {
			prefixData = make([]byte, carry, carry+spans[0])
			copy(prefixData, data[:carry])
		}
		writes = append(writes, segmentWrite{
			ref:  segment{first: old.first, last: s.m.base + uint64(prefix), generation: generation, size: carry},
			data: prefixData,
		})
	}
	for _, e := range entries {
		frameSize := recordHeader + len(e.Data)
		if len(writes) == 0 || s.rotate(keep+len(writes), writes[len(writes)-1].ref.size, frameSize) {
			writes = append(writes, segmentWrite{ref: segment{first: e.Index, generation: generation}, data: make([]byte, 0, spans[len(writes)])})
		}
		w := &writes[len(writes)-1]
		refs = append(refs, location{segment: keep + len(writes) - 1, offset: w.ref.size, size: frameSize, term: e.Term})
		w.data = appendRecord(w.data, e)
		w.ref.last, w.ref.size = e.Index, w.extend+len(w.data)
	}
	return keep, prefix, writes, refs, nil
}

// Only the active file may grow in place. A failed or unpublished extension
// leaves the prior manifest authoritative, even for complete frames.
func (s *Store) extend(w segmentWrite) error {
	f, err := s.fs.OpenFile(s.path(w.ref.name()), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err == nil && info.Size() != int64(w.extend) {
		err = ErrCorrupt
	}
	if err == nil {
		var n int
		n, err = f.Write(w.data)
		s.written.WAL += uint64(n)
		if err == nil && n != len(w.data) {
			err = io.ErrShortWrite
		}
	}
	if err == nil {
		err = s.sync(f, "wal")
	}
	return errors.Join(err, f.Close())
}

func (s *Store) validateCarry(seg segment, data []byte) error {
	for i := seg.first; len(data) != 0; i++ {
		entry, size, err := decodeRecord(data)
		if err != nil {
			return fmt.Errorf("%w: validate copied entry %d: %w", ErrCorrupt, i, err)
		}
		loc := s.locations[i-s.m.base-1]
		if entry.Index != i || entry.Term != loc.term || size != loc.size {
			return fmt.Errorf("%w: copied entry %d differs from the recovered index", ErrCorrupt, i)
		}
		data = data[size:]
	}
	return nil
}

func (s *Store) fail(err error) error {
	s.failed = fmt.Errorf("%w: %w", ErrFailed, err)
	return s.failed
}
