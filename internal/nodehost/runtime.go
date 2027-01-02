package nodehost

import (
	"math"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"sync"

	"github.com/orivstelq/logmantle/internal/consensus"
)

type runtimeProbe struct {
	gc      debug.GCStats
	samples []metrics.Sample
}

var probes = sync.Pool{New: func() any {
	return &runtimeProbe{samples: []metrics.Sample{
		{Name: "/cpu/classes/gc/mark/assist:cpu-seconds"},
		{Name: "/sched/latencies:seconds"},
		{Name: "/gc/gomemlimit:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/memory/classes/heap/stacks:bytes"},
		{Name: "/gc/heap/objects:objects"},
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/goal:bytes"},
	}}
}}

// Request fresh counters without forcing the runtime to stop every
// goroutine to flush allocation caches. Only scalars leave the probe.
// These are overlapping runtime classes, never additive RSS estimates.
func observeRuntime(v *consensus.Status) {
	p := probes.Get().(*runtimeProbe)
	defer probes.Put(p)
	debug.ReadGCStats(&p.gc)
	v.GCPauseNS = uint64(p.gc.PauseTotal)
	samples := p.samples
	metrics.Read(samples)
	d := &v.Diagnostics
	d.MemoryTarget = 0
	if target := samples[2].Value.Uint64(); target < math.MaxInt64 {
		d.MemoryTarget = target
	}
	d.AssistNS = uint64(samples[0].Value.Float64() * 1e9)
	d.HeapReleased = samples[4].Value.Uint64()
	d.ManagedBytes = samples[3].Value.Uint64() - d.HeapReleased
	d.UnusedSpanBytes = samples[5].Value.Uint64()
	d.StackBytes = samples[6].Value.Uint64()
	d.HeapObjects = samples[7].Value.Uint64()
	d.HeapLive = samples[8].Value.Uint64()
	d.HeapInUse = d.HeapLive + d.UnusedSpanBytes
	d.HeapGoal = samples[9].Value.Uint64()
	d.Goroutines = uint64(runtime.NumGoroutine())
	d.SchedulerP99NS = 0
	hist := samples[1].Value.Float64Histogram()
	var sum, total uint64
	for _, count := range hist.Counts {
		total += count
	}
	for i, count := range hist.Counts {
		sum += count
		if total > 0 && sum*100 >= 99*total {
			if bound := hist.Buckets[i+1]; bound > 0 && !math.IsInf(bound, 1) {
				d.SchedulerP99NS = uint64(bound * 1e9)
			}
			break
		}
	}
}
