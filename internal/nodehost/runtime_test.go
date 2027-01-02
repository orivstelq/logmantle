package nodehost

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
)

func TestStatusRuntime(t *testing.T) {
	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			var s consensus.Status
			s.ID, s.Commit = 2, 100
			for range 128 {
				observeRuntime(&s)
				d := s.Diagnostics
				if s.ID != 2 || s.Commit != 100 || s.GCPauseNS < before.PauseTotalNs ||
					d.HeapLive == 0 || d.HeapObjects == 0 || d.HeapGoal == 0 ||
					d.HeapInUse != d.HeapLive+d.UnusedSpanBytes || d.ManagedBytes < d.HeapInUse ||
					d.Goroutines == 0 || d.StackBytes == 0 {
					t.Error("inconsistent runtime status")
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkStatusRuntime(b *testing.B) {
	// The original request also read a scheduler histogram. Time just
	// its mandatory ReadMemStats call as a conservative baseline.
	b.Run("MemStatsOnly", func(b *testing.B) {
		var m runtime.MemStats
		for b.Loop() {
			runtime.ReadMemStats(&m)
		}
	})
	b.Run("FullProbe", func(b *testing.B) {
		var s consensus.Status
		for b.Loop() {
			observeRuntime(&s)
		}
	})
}

func TestStatusSlowSync(t *testing.T) {
	m := newMetrics()
	var d consensus.Diagnostics
	m.observeSync("wal", 25*time.Millisecond)
	m.fill(&d, 0)
	if d.LongestSlowSync != [3]uint64{} || d.LastSlowSync != [2]uint64{} {
		t.Fatal("slow boundary")
	}
	for i, target := range []string{"wal", "manifest", "snapshot", "directory", "other"} {
		m.observeSync(target, time.Duration(50+i)*time.Millisecond)
		m.fill(&d, 0)
		if d.LongestSlowSync != [3]uint64{d.LastSlowSync[0], d.LastSlowSync[1], uint64(i + 1)} {
			t.Fatal("target", target, d.LongestSlowSync)
		}
	}
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			m.observeSync("wal", time.Duration(1263+i)*time.Millisecond)
		})
	}
	wg.Wait()
	m.observeSync("directory", 448*time.Millisecond)
	m.fill(&d, 0)
	if d.LongestSlowSync[1] != 1326000000 || d.LongestSlowSync[2] != 1 ||
		d.LastSlowSync[1] != 448000000 || d.SyncBuckets[4] != 70 {
		t.Fatal("lost peak or double count", d)
	}
}
