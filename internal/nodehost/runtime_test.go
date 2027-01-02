package nodehost

import (
	"runtime"
	"sync"
	"testing"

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
