package storage_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/orivstelq/logmantle/internal/storage"
)

func TestTransferPinOwnsPublishedParts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "voter")
	s, opts, next, parts := startPacked(t, dir, nil)
	image, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.PinSnapshot(3, 1); !errors.Is(err, storage.ErrRange) {
		t.Fatal(err)
	}
	var active []*storage.SnapshotReader
	for range 3 {
		r, err := s.PinSnapshot(3, 2)
		if err != nil {
			t.Fatal(err)
		}
		active = append(active, r)
	}
	if _, err := s.PinSnapshot(3, 2); !errors.Is(err, storage.ErrLimit) {
		t.Fatal("unbounded reader", err)
	}
	head := make([]byte, 12)
	if _, err := io.ReadFull(active[0], head); err != nil {
		t.Fatal(err)
	}
	if err := s.CompactParts(next, parts); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PinSnapshot(3, 2); !errors.Is(err, storage.ErrRange) {
		t.Fatal("superseded cut", err)
	}
	checkCount := func(count int) {
		t.Helper()
		names, err := filepath.Glob(filepath.Join(dir, "snap-part-*.lm"))
		if err != nil || len(names) != count {
			t.Fatal(names, err)
		}
	}
	checkCount(5)
	ownership := s.Usage().Ownership
	if ownership.Readers != 3 || ownership.PinnedBytes != uint64(len(image.Data)) || ownership.RetiredBytes != 32 || ownership.Parts != 3 {
		t.Fatal("unexpected shared ownership", ownership)
	}
	before := s.Usage().Lifecycle.ReclaimedBytes
	for i, r := range active {
		tail, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			tail = append(head, tail...)
		}
		if len(tail) != r.Size() || !bytes.Equal(tail, image.Data) || sha256.Sum256(tail) != r.Digest() {
			t.Fatal("mixed generations")
		}
		checkCount(5)
		for range 2 {
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := r.Read(head); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatal(err)
		}
	}
	checkCount(3)
	if end := s.Usage().Ownership; end.Readers != 0 || end.PinnedBytes != 0 || end.RetiredBytes != 0 {
		t.Fatal("stale ownership", end)
	}
	if s.Usage().Lifecycle.ReclaimedBytes-before != 32 {
		t.Fatal("retirement charged before final release or counted twice")
	}
	if _, err := storage.OpenExisting(dir, opts); err != nil {
		t.Fatal(err)
	}
}
