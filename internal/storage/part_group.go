package storage

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"runtime/trace"
	"sync"
	"time"
)

// Only unpublished, exclusive-create extended snapshot parts can overlap.
// Writes are serial. On Linux, sync distinct OS files together and wait
// inside the publication lock. No payload or worker escapes the barrier.
// Every file must pass its own sync and close before writing the descriptor.
type partGroup struct {
	files [4]struct {
		name string
		file File
	}
	n int
}

func (g *partGroup) add(s *Store, name string, data []byte) error {
	if runtime.GOOS != "linux" {
		return s.writeNew(name, data)
	}
	f, err := s.createCounted(name, data)
	if err != nil {
		return err
	}
	g.files[g.n].name, g.files[g.n].file = name, f
	g.n++
	if g.n == len(g.files) {
		return g.flush(s, nil)
	}
	return nil
}

// Once a failure is known, close the remaining unreachable files.
// The caller propagates the error and may never publish this generation.
func (g *partGroup) flush(s *Store, err error) error {
	// Custom filesystems need not support concurrent calls. Never use
	// this for WAL, descriptors, manifest, staging or directory handles.
	if _, native := s.fs.(OSFS); native && g.n > 1 && err == nil {
		return g.syncAll(s)
	}
	for i := range g.n {
		item := &g.files[i]
		if err == nil {
			err = s.sealFile(item.file, item.name, "snapshot")
		} else {
			err = errors.Join(err, item.file.Close())
		}
		item.file = nil
	}
	g.n = 0
	return err
}

// A panicking encoder must also relinquish every remaining descriptor.
func (g *partGroup) abort() {
	for i := range g.n {
		if file := g.files[i].file; file != nil {
			_ = file.Close()
		}
	}
}

// Start only after every write in the group has completed. Each worker
// owns a distinct file and result. Observe and close on the store owner
// even after errors. A failure prevents all later writes and publication.
func (g *partGroup) syncAll(s *Store) error {
	var results [4]struct {
		err     error
		elapsed time.Duration
	}
	var wg sync.WaitGroup
	for i := range g.n {
		wg.Go(func() {
			if trace.IsEnabled() {
				defer trace.StartRegion(context.Background(), "sync.snapshot").End()
			}
			start := time.Now()
			results[i].err = g.files[i].file.Sync()
			results[i].elapsed = time.Since(start)
		})
	}
	wg.Wait()
	var err error
	for i := range g.n {
		item := &g.files[i]
		if s.observeSync != nil {
			s.observeSync("snapshot", results[i].elapsed)
		}
		if e := errors.Join(results[i].err, item.file.Close()); e != nil {
			err = errors.Join(err, fmt.Errorf("synchronize %s: %w", item.name, e))
		}
		item.file = nil
	}
	g.n = 0
	return err
}
