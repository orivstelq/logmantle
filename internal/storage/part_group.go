package storage

import "errors"

// Only unpublished, exclusive-create extended snapshot parts can overlap.
// Give the filesystem a bounded set of dirty files before the first sync.
// No background writer, retained payload or concurrent filesystem calls.
// Every file must pass its own sync and close before writing the descriptor.
type partGroup struct {
	files [4]struct {
		name string
		file File
	}
	n int
}

func (g *partGroup) add(s *Store, name string, data []byte) error {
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
