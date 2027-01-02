package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime/trace"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3/raftpb"
)

var (
	ErrRange     = errors.New("entry index outside log")
	ErrCommitted = errors.New("replacement would change a committed entry")
	ErrFailed    = errors.New("storage stopped after I/O failure")
)

type Options struct {
	// Only an omitted configuration may follow the existing manifest.
	// Extended storage always needs an explicit opt-in.
	FollowPacked bool

	Extended    bool // Separate large-window contract. Never change in place.
	Packed      bool // Create or require the packed snapshot format.
	V2          bool // Create or require version 2. Never convert existing files.
	ObserveSync func(string, time.Duration)
	FS          FS
	Identity    config.Config
	// SegmentBytes is zero for the default. An existing log retains its limit.
	SegmentBytes int
}

type location struct {
	segment int
	offset  int
	size    int
	term    uint64
}

// Store serializes mutation, and permits concurrent readers. One Store may
// own a directory at a time. A failed store must be reopened before reuse.
type Store struct {
	pins          map[partRef]int
	retired       map[partRef]bool
	readers       int
	parts         []partRef
	cached        partRef
	cache         []byte
	written       WriteStats
	snapshotBytes int
	mu            sync.RWMutex
	fs            FS
	dir           string
	m             manifest
	locations     []location
	failed        error
	observeSync   func(string, time.Duration)
	lifetime      Lifecycle
}

type Report struct {
	Version             int    `json:"version"`
	Base                uint64 `json:"snapshot_index"`
	ClusterID           string `json:"cluster_id"`
	NodeID              uint64 `json:"node_id"`
	Segments            int    `json:"segments"`
	LastIndex           uint64 `json:"last_index"`
	Commit              uint64 `json:"commit"`
	Term                uint64 `json:"term"`
	Vote                uint64 `json:"vote"`
	IncompleteTailBytes int    `json:"incomplete_tail_bytes"`
}

func Open(dir string, options Options) (*Store, error) {
	return open(dir, options, false)
}

// OpenExisting requires a published nonempty log before recovery makes any
// changes. A missing directory or empty manifest cannot bootstrap a voter.
func OpenExisting(dir string, options Options) (*Store, error) {
	return open(dir, options, true)
}

func open(dir string, options Options, existing bool) (*Store, error) {
	if options.Extended && !options.Packed {
		return nil, errors.New("extended storage requires packed snapshots")
	}
	if options.Packed && !options.V2 {
		return nil, errors.New("packed snapshots require v2 semantics")
	}
	options.Identity = options.Identity.Identity()
	if err := options.Identity.Validate(); err != nil {
		return nil, err
	}
	if options.SegmentBytes != 0 && (options.SegmentBytes < recordHeader || options.SegmentBytes > limits.SegmentBytes) {
		return nil, fmt.Errorf("%w: invalid segment size", ErrLimit)
	}
	s := newStore(dir, options.FS)
	s.observeSync = options.ObserveSync
	if !existing {
		created := s.fs.Mkdir(s.dir, 0700)
		if created != nil && !errors.Is(created, fs.ErrExist) {
			return nil, fmt.Errorf("create storage directory: %w", created)
		}
		// An existing directory may be the result of interrupted initialization.
		// The trusted parent may itself be a symlink (for example /tmp on
		// macOS). Keep it an ancestor when opening the directory for sync.
		if err := s.syncDirectory(filepath.Dir(s.dir) + "/."); err != nil {
			return nil, err
		}
	}
	m, files, err := s.loadManifest()
	if !existing && errors.Is(err, fs.ErrNotExist) && files != nil {
		if len(files) != 0 && (len(files) != 1 || files[0].Name() != stageName) {
			return nil, fmt.Errorf("%w: manifest missing from nonempty directory", ErrCorrupt)
		}
		m = manifest{v2: options.V2, packed: options.Packed, dense: options.Packed, extended: options.Extended, identity: options.Identity, generation: 1, segmentBytes: options.SegmentBytes}
		if m.segmentBytes == 0 {
			m.segmentBytes = limits.SegmentBytes
		}
		if err := s.removeStage(); err != nil {
			return nil, err
		}
		if err := s.publish(m); err != nil {
			return nil, err
		}
		s.m = m
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if options.FollowPacked && options.V2 && existing && !options.Extended {
		options.Packed = m.packed
	}
	if options.Packed != m.packed || options.Extended != m.extended {
		return nil, errors.New("packed snapshot option differs from persisted format, restore into fresh storage")
	}
	if options.V2 && !m.v2 {
		return nil, errors.New("version 1 storage requires offline migration to a fresh group")
	}
	if existing && m.last() == 0 {
		return nil, errors.New("existing log is empty")
	}
	if m.identity != options.Identity || options.SegmentBytes != 0 && options.SegmentBytes != m.segmentBytes {
		return nil, errors.New("storage identity or segment limit does not match the requested configuration")
	}
	if _, err := s.recover(m, files, true); err != nil {
		return nil, err
	}
	return s, nil
}

func Inspect(dir string, filesystem FS) (Report, error) {
	_, report, err := inspect(dir, filesystem)
	return report, err
}

// InspectLog returns a read-only view of the published log for verification.
func InspectLog(dir string, filesystem FS) (Report, []raftpb.Entry, error) {
	s, report, err := inspect(dir, filesystem)
	if err != nil {
		return report, nil, err
	}
	entries, err := s.Entries(report.Base+1, report.LastIndex+1, math.MaxUint64)
	return report, entries, err
}

// InspectExtended must run while the caller holds the stopped directory
// lock. No recovery write, truncation or debris collection is performed.
func InspectExtended(dir string, filesystem FS, visit func(*Store) error) error {
	s, report, err := inspect(dir, filesystem)
	if err != nil {
		return err
	}
	if report.Version != 4 || report.IncompleteTailBytes != 0 || report.Commit != report.LastIndex {
		return ErrRange
	}
	return visit(s)
}

func inspect(dir string, filesystem FS) (*Store, Report, error) {
	s := newStore(dir, filesystem)
	m, files, err := s.loadManifest()
	if err != nil {
		return nil, Report{}, err
	}
	report, err := s.recover(m, files, false)
	return s, report, err
}

// DensePackedGeneration reads only the atomically published manifest.
// It validates the complete LMM5 encoding, checksum and voter identity.
// It does not open a writer or verify the files referenced by the manifest.
func DensePackedGeneration(dir, cluster string, voter uint64) (uint64, error) {
	data, err := newStore(dir, nil).readFile(manifestName, maxManifestBytes)
	if err != nil {
		return 0, err
	}
	m, err := decodeManifest(data)
	if err != nil {
		return 0, err
	}
	if !m.dense || !m.packed || m.extended || m.identity.ClusterID != cluster ||
		m.identity.NodeID != voter || m.generation == 0 {
		return 0, errors.New("unexpected packed manifest")
	}
	return m.generation, nil
}

func newStore(dir string, filesystem FS) *Store {
	if filesystem == nil {
		filesystem = OSFS{}
	}
	return &Store{fs: filesystem, dir: filepath.Clean(dir)}
}

func (s *Store) path(name string) string {
	return filepath.Join(s.dir, name)
}

func (s *Store) loadManifest() (manifest, []fs.DirEntry, error) {
	f, err := s.fs.OpenFile(s.dir, os.O_RDONLY, 0)
	if err != nil {
		return manifest{}, nil, fmt.Errorf("open storage directory: %w", err)
	}
	// Include the old and staged generations plus bounded reader pins.
	const maxFiles = 2*limits.Segments + (2+maxReaders)*maxParts + 5
	files, readErr := f.ReadDir(maxFiles)
	err = errors.Join(f.Close(), readErrExceptEOF(readErr))
	if err != nil {
		return manifest{}, nil, fmt.Errorf("read storage directory: %w", err)
	}
	if len(files) == maxFiles {
		return manifest{}, nil, fmt.Errorf("%w: directory entry count", ErrLimit)
	}
	if files == nil {
		files = []fs.DirEntry{}
	}
	data, err := s.readFile(manifestName, maxManifestBytes)
	if err != nil {
		return manifest{}, files, err
	}
	m, err := decodeManifest(data)
	if err == nil && !m.packed && len(files) >= 2*limits.Segments+5 {
		return manifest{}, nil, fmt.Errorf("%w: directory entry count", ErrLimit)
	}
	return m, files, err
}

func readErrExceptEOF(err error) error {
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

func (s *Store) readFile(name string, maxBytes int) ([]byte, error) {
	return s.readRange(name, maxBytes, 0, 0, -1, nil)
}

// readRange checks the whole published extent even for a one-entry read.
// The caller holds the generation stable until the owned buffer is filled.
// A negative end requests the entire file during recovery.
func (s *Store) readRange(name string, maxBytes, required, start, end int, scratch []byte) ([]byte, error) {
	f, err := s.fs.OpenFile(s.path(name), os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", name, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", name, err)
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > int64(maxBytes) {
		return nil, fmt.Errorf("%w: invalid %s size or file type", ErrCorrupt, name)
	}
	if end < 0 {
		end = int(info.Size())
	}
	if info.Size() < int64(required) || start < 0 || end < start || int64(end) > info.Size() {
		return nil, ErrCorrupt
	}
	if cap(scratch) < end-start {
		scratch = make([]byte, end-start)
	}
	data := scratch[:end-start]
	if len(data) != 0 {
		if n, err := f.ReadAt(data, int64(start)); err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		} else if n != len(data) {
			return nil, io.ErrUnexpectedEOF
		}
	}
	return data, nil
}

// Packed reports the selected manifest format, including on an old store.
func (s *Store) Packed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.packed
}

func (s *Store) HardState() raftpb.HardState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.hard
}

func (s *Store) FirstIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.base + 1, nil
}

func (s *Store) LastIndex() (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.m.last(), nil
}

func (s *Store) Term(index uint64) (uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.failed != nil {
		return 0, s.failed
	}
	if index < s.m.base {
		return 0, ErrRange
	}
	if index == s.m.base {
		return s.m.baseTerm, nil
	}
	if index > s.m.last() {
		return 0, ErrRange
	}
	return s.locations[index-s.m.base-1].term, nil
}

func (s *Store) Entries(lo, hi, maxBytes uint64) ([]raftpb.Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.entries(lo, hi, maxBytes, len(s.m.segments))
}

// entries requires the caller to hold the store lock. Only Compact can
// request metadata alone for whole segments at or after firstShared.
func (s *Store) entries(lo, hi, maxBytes uint64, firstShared int) ([]raftpb.Entry, error) {
	if s.failed != nil {
		return nil, s.failed
	}
	if lo <= s.m.base || lo > hi || hi > s.m.last()+1 {
		return nil, ErrRange
	}
	entries := make([]raftpb.Entry, 0, min(hi-lo, 32))
	var total uint64
	// The manifest owns the extent. Recovery can visit tens of thousands
	// of records. Read each referenced segment once per contiguous range.
	var data, scratch []byte
	current, origin := -1, 0
	for i := lo; i < hi; i++ {
		loc := s.locations[i-s.m.base-1]
		if loc.segment != current {
			current = loc.segment
			ref := s.m.segments[current]
			var err error
			// Frames alias data. Limit a retained suffix to its own bytes,
			// independent of the expired prefix or an unpublished tail.
			origin = loc.offset
			last := s.locations[min(ref.last, hi-1)-s.m.base-1]
			end := last.offset + last.size
			if last.segment != current || end > ref.size {
				return nil, ErrCorrupt
			}
			data, err = s.readRange(ref.name(), s.m.segmentBytes, ref.size, origin, end, scratch)
			if err != nil {
				return nil, err
			}
		}
		off := loc.offset - origin
		if off < 0 || loc.size > len(data)-off {
			return nil, ErrCorrupt
		}
		e, sz, err := decodeRecord(data[off : off+loc.size : off+loc.size])
		if err != nil {
			return nil, err
		}
		if sz != loc.size || e.Index != i || e.Term != loc.term {
			return nil, ErrCorrupt
		}
		total += uint64(e.Size())
		if current >= firstShared {
			// decodeRecord checked length, type and CRC. Only index, term and
			// type participate in the remaining transition checks. No reference
			// into this validation buffer may survive the next read.
			e.Data = nil
			scratch = data
		}
		if len(entries) != 0 && total > maxBytes {
			break
		}
		entries = append(entries, e)
	}
	return entries, nil
}

func (s *Store) readEntry(index uint64) (raftpb.Entry, error) {
	loc := s.locations[index-s.m.base-1]
	name := s.m.segments[loc.segment].name()
	f, err := s.fs.OpenFile(s.path(name), os.O_RDONLY, 0)
	if err != nil {
		return raftpb.Entry{}, fmt.Errorf("open entry %d: %w", index, err)
	}
	buf := make([]byte, loc.size)
	_, readErr := f.ReadAt(buf, int64(loc.offset))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return raftpb.Entry{}, fmt.Errorf("read entry %d: %w", index, err)
	}
	e, size, err := decodeRecord(buf)
	if err != nil {
		return e, err
	}
	if size != loc.size || e.Index != index || e.Term != loc.term {
		return e, fmt.Errorf("%w: entry %d differs from the recovered index", ErrCorrupt, index)
	}
	return e, nil
}

func (s *Store) syncDirectory(path string) error {
	f, err := s.fs.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open directory for synchronization: %w", err)
	}
	if err := errors.Join(s.sync(f, "directory"), f.Close()); err != nil {
		return fmt.Errorf("synchronize directory %s: %w", path, err)
	}
	return nil
}

func (s *Store) writeNew(name string, data []byte) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "write-new").End()
	}
	f, err := s.createCounted(name, data)
	if err != nil {
		return err
	}
	target := "wal"
	if name == stageName {
		target = "manifest"
	} else if strings.HasPrefix(name, "snap-") {
		target = "snapshot"
	}
	return s.sealFile(f, name, target)
}

// The caller owns a successfully written file until sealFile or abort.
// Even a short write is charged to this generation's physical counters.
func (s *Store) createCounted(name string, data []byte) (File, error) {
	f, err := s.fs.OpenFile(s.path(name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", name, err)
	}
	n, writeErr := f.Write(data)
	switch {
	case name == stageName:
		s.written.Manifest += uint64(n)
	case strings.HasPrefix(name, "snap-"):
		s.written.Snapshot += uint64(n)
	default:
		s.written.WAL += uint64(n)
	}
	if n != len(data) && writeErr == nil {
		writeErr = io.ErrShortWrite
	}
	if writeErr != nil {
		return nil, fmt.Errorf("write %s: %w", name, errors.Join(writeErr, f.Close()))
	}
	return f, nil
}

func (s *Store) sealFile(f File, name, target string) error {
	if err := errors.Join(s.sync(f, target), f.Close()); err != nil {
		return fmt.Errorf("write or synchronize %s: %w", name, err)
	}
	return nil
}

func (s *Store) removeStage() error {
	if err := s.fs.Remove(s.path(stageName)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove staged manifest: %w", err)
	}
	return nil
}

func (s *Store) publish(m manifest) error {
	if err := s.writeNew(stageName, m.encode()); err != nil {
		return err
	}
	if err := s.fs.Rename(s.path(stageName), s.path(manifestName)); err != nil {
		return fmt.Errorf("publish manifest: %w", err)
	}
	return s.syncDirectory(s.dir)
}

func (s *Store) removeFiles(names []string) error {
	if len(names) == 0 {
		return nil
	}
	slices.Sort(names)
	var allocated, unknown uint64
	for _, name := range names {
		// Observe the physical allocation before unlink. The store owns
		// this namespace exclusively and releases readers before removal.
		if probe, ok := s.fs.(interface{ allocated(string) (uint64, bool) }); ok {
			if n, measured := probe.allocated(s.path(name)); measured {
				allocated += n
			} else {
				unknown++
			}
		} else {
			unknown++
		}
		if err := s.fs.Remove(s.path(name)); err != nil {
			return fmt.Errorf("remove obsolete file %s: %w", name, err)
		}
	}
	if err := s.syncDirectory(s.dir); err != nil {
		return err
	}
	s.lifetime.UnlinkedAllocatedBytes += allocated
	s.lifetime.UnmeasuredUnlinks += unknown
	return nil
}

// WriteStats counts bytes accepted by Write since open. Filesystem
// metadata, journaling and device-level amplification are excluded.
type WriteStats struct{ WAL, Manifest, Snapshot uint64 }

// Lifecycle counts completed publications and unlinks since this open.
// Removed bytes are logical referenced lengths, not device allocation.
type Lifecycle struct {
	UnlinkedAllocatedBytes, UnmeasuredUnlinks              uint64
	Compactions, Installs, SegmentsRemoved, ReclaimedBytes uint64
	// Logical extents referenced again and WAL bytes rewritten by successful
	// local compactions. Reused bytes must not enter the write numerator.
	SuffixReusedBytes, SuffixRewrittenBytes uint64
}

// Ownership separates active ranges from old parts held by live readers.
// Readers can share files. Count a pinned part exactly once.
type Ownership struct {
	Parts, Readers, PinnedBytes, RetiredBytes, CacheBytes uint64
}

type Usage struct {
	Ownership       Ownership
	Lifecycle       Lifecycle
	Written         WriteStats
	SnapshotBytes   int
	Bytes, Segments int
	Entries         uint64
}

func (s *Store) Usage() Usage {
	s.mu.RLock()
	defer s.mu.RUnlock()
	u := Usage{Lifecycle: s.lifetime, Written: s.written, SnapshotBytes: s.snapshotBytes, Segments: len(s.m.segments), Entries: s.m.last() - s.m.base}
	u.Ownership = Ownership{Parts: uint64(len(s.parts)), Readers: uint64(s.readers), CacheBytes: uint64(cap(s.cache))}
	for part := range s.pins {
		u.Ownership.PinnedBytes += uint64(part.size)
		if s.retired[part] {
			u.Ownership.RetiredBytes += uint64(part.size)
		}
	}
	for _, segment := range s.m.segments {
		u.Bytes += segment.size
	}
	return u
}

func (s *Store) sync(f File, target string) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "sync."+target).End()
	}
	if s.observeSync == nil {
		return f.Sync()
	}
	start := time.Now()
	err := f.Sync()
	s.observeSync(target, time.Since(start))
	return err
}
