package storage

import (
	"errors"
	"testing"
	"time"
)

// Release all sync calls only after every handle is in the barrier.
type gatedPart struct {
	File
	started chan<- struct{}
	release <-chan struct{}
	failure error
	closing error
	syncs   int
	closes  int
}

func (p *gatedPart) Sync() error {
	p.syncs++
	p.started <- struct{}{}
	<-p.release
	return p.failure
}

func (p *gatedPart) Close() error {
	p.closes++
	return p.closing
}

func TestPortableSealWaitsForEverySync(t *testing.T) {
	for width := 2; width <= 4; width++ {
		for bad := -1; bad < width; bad++ {
			started := make(chan struct{}, width)
			release := make(chan struct{})
			var files [4]gatedPart
			g := partGroup{n: width}
			for i := range width {
				files[i] = gatedPart{started: started, release: release}
				g.files[i].file = &files[i]
			}
			syncErr, closeErr := errors.New("sync"), errors.New("close")
			if bad >= 0 {
				files[bad].failure = syncErr
				files[(bad+1)%width].closing = closeErr
			}
			observations := 0
			s := &Store{fs: OSFS{}, observeSync: func(target string, d time.Duration) {
				if target == "snapshot" && d >= 0 {
					observations++
				}
			}}
			done := make(chan error, 1)
			go func() { done <- g.flush(s, nil) }()
			timer := time.NewTimer(5 * time.Second)
			for range width {
				select {
				case <-started:
				case <-timer.C:
					close(release)
					t.Fatal("did not reach every file")
				}
			}
			timer.Stop()
			for i := range width {
				if files[i].closes != 0 {
					t.Fatal("closed before sync completion")
				}
			}
			close(release)
			err := <-done
			if bad < 0 && err != nil || bad >= 0 && (!errors.Is(err, syncErr) || !errors.Is(err, closeErr)) {
				t.Fatal(width, bad, err)
			}
			if observations != width || g.n != 0 {
				t.Fatal("incomplete barrier", observations, g.n)
			}
			g.abort()
			for i := range width {
				if files[i].syncs != 1 || files[i].closes != 1 || g.files[i].file != nil {
					t.Fatal("handle not released exactly once", i)
				}
			}
		}
	}
}
