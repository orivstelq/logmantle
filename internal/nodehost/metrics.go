package nodehost

import (
	"errors"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/prometheus/client_golang/prometheus"
)

type nodeMetrics struct {
	syncTarget                      *prometheus.HistogramVec
	groupSize                       prometheus.Histogram
	age, peak, groups, items, bytes atomic.Uint64
	queuedBytes                     atomic.Int64
	buckets                         [5]atomic.Uint64
	slowSync                        atomic.Pointer[slowRecord]

	registry                              *prometheus.Registry
	admission, operations, unknown, dedup *prometheus.CounterVec
	fatal                                 prometheus.Counter
	latency                               *prometheus.HistogramVec
	sync                                  prometheus.Histogram
}

func metricOptions(name, help string) prometheus.CounterOpts {
	return prometheus.CounterOpts{Namespace: "logmantle", Name: name, Help: help}
}

func newMetrics() *nodeMetrics {
	m := &nodeMetrics{
		registry:   prometheus.NewRegistry(),
		syncTarget: prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: "logmantle", Name: "storage_target_sync_duration_seconds", Help: "Sync duration by fixed storage target.", Buckets: []float64{.0001, .001, .005, .01, .025, .05, .1, .5, 1}}, []string{"target"}),
		groupSize:  prometheus.NewHistogram(prometheus.HistogramOpts{Namespace: "logmantle", Name: "append_group_requests", Help: "Consecutive requests per owner admission group.", Buckets: []float64{1, 2, 4, 8, 16, 32, 64}}),
		admission:  prometheus.NewCounterVec(metricOptions("proposal_admission_total", "Local mutation admission decisions."), []string{"outcome"}),
		operations: prometheus.NewCounterVec(metricOptions("stream_operations_total", "Completed stream calls by operation and outcome."), []string{"operation", "outcome"}),
		unknown:    prometheus.NewCounterVec(metricOptions("unknown_mutations_total", "Admitted or potentially admitted mutations with unknown outcomes."), []string{"operation"}),
		dedup:      prometheus.NewCounterVec(metricOptions("producer_dedup_total", "Producer append and retry outcomes."), []string{"outcome"}),
		fatal:      prometheus.NewCounter(metricOptions("fatal_node_failures_total", "Fatal owner or listener failures.")),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "logmantle", Name: "stream_operation_duration_seconds", Help: "Stream operation duration in seconds.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}, []string{"operation"}),
		sync: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: "logmantle", Name: "storage_sync_duration_seconds", Help: "File and directory synchronization duration in seconds.",
			Buckets: []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, 1},
		}),
	}
	m.registry.MustRegister(m.syncTarget, m.groupSize, m.admission, m.operations, m.unknown, m.dedup, m.fatal, m.latency, m.sync)
	return m
}

// Collect both followers from one owner snapshot. A follower has no local
// estimate of replication lag, so it must not export zero-valued samples.
type replicationLag struct {
	host *Host
	desc *prometheus.Desc
}

func (r replicationLag) Describe(out chan<- *prometheus.Desc) { out <- r.desc }

func (r replicationLag) Collect(out chan<- prometheus.Metric) {
	s := r.host.Status()
	if s.IsLeader {
		for _, peer := range s.Followers {
			out <- prometheus.MustNewConstMetric(r.desc, prometheus.GaugeValue, float64(peer.Lag), strconv.FormatUint(peer.ID, 10))
		}
	}
}

func (m *nodeMetrics) attach(h *Host) {
	m.attachLifecycle(h)
	m.registry.MustRegister(replicationLag{host: h, desc: prometheus.NewDesc(
		"logmantle_raft_replication_lag_entries",
		"Leader's durable last index minus each follower's acknowledged match index.",
		[]string{"voter"}, nil,
	)})
	for _, metric := range []struct {
		name, help string
		read       func(consensus.Status) float64
	}{
		{"raft_term", "Current local Raft term.", func(s consensus.Status) float64 { return float64(s.Term) }},
		{"raft_leader_id", "Known leader voter ID or zero.", func(s consensus.Status) float64 { return float64(s.Leader) }},
		{"raft_is_leader", "Whether the local owner is leader.", func(s consensus.Status) float64 {
			if s.IsLeader {
				return 1
			}
			return 0
		}},
		{"raft_commit_index", "Durable local committed Raft index.", func(s consensus.Status) float64 { return float64(s.Commit) }},
		{"raft_applied_index", "Local applied Raft index.", func(s consensus.Status) float64 { return float64(s.Applied) }},
		{"event_high_water", "Highest applied logical event offset.", func(s consensus.Status) float64 { return float64(s.Events) }},
		{"pending_operations", "Tracked consensus operations.", func(s consensus.Status) float64 { return float64(s.Pending) }},
		{"first_readable_offset", "First retained offset, or high water plus one.", func(s consensus.Status) float64 { return float64(s.FirstReadableOffset) }},
		{"storage_snapshot_index", "Last durable snapshot index.", func(s consensus.Status) float64 { return float64(s.SnapshotIndex) }},
		{"storage_snapshot_bytes", "Bytes in the published recovery image.", func(s consensus.Status) float64 { return float64(s.SnapshotBytes) }},
		{"storage_live_bytes", "WAL bytes referenced by the active storage manifest.", func(s consensus.Status) float64 { return float64(s.StorageBytes) }},
		{"storage_segments", "Segments referenced by the active storage manifest.", func(s consensus.Status) float64 { return float64(s.StorageSegments) }},
		{"storage_utilization_ratio", "Maximum utilization across hard byte, entry and segment limits.", func(s consensus.Status) float64 {
			return max(float64(s.Last-s.SnapshotIndex)/limits.Entries, float64(s.StorageBytes)/limits.StorageBytes, float64(s.StorageSegments)/limits.Segments)
		}},
	} {
		m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: metric.name, Help: metric.help}, func() float64 {
			return metric.read(h.Status())
		}))
	}
	m.registry.MustRegister(
		prometheus.NewCounterFunc(metricOptions("peer_delivery_failures_total", "Peer delivery and admission failures."), func() float64 { return float64(h.PeerStats().Failures) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: "peer_queue_depth", Help: "Queued inbound and outbound peer packets."},
			func() float64 { return float64(h.PeerStats().Queued) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: "peer_queue_capacity", Help: "Total inbound and outbound peer packet slots."},
			func() float64 { return float64(h.PeerStats().Capacity) }),
	)
}

func (m *nodeMetrics) observe(kind string, mutation bool, start time.Time, r consensus.Result, err error) {
	outcome := "success"
	var expired *consensus.OffsetExpired
	switch {
	case errors.As(err, &expired):
		outcome = "expired"
	case errors.Is(err, consensus.ErrOffset):
		outcome = "out_of_range"
	case errors.Is(err, consensus.ErrReceiptExpired):
		outcome = "superseded"
	case errors.Is(err, consensus.ErrReceiptUnknown):
		outcome = "absent"
	case errors.Is(err, consensus.ErrUnknown) && mutation:
		outcome = "unknown"
		m.unknown.WithLabelValues(kind).Inc()
	case err != nil:
		outcome = "rejected"
	case r.Duplicate:
		outcome = "duplicate"
	}
	m.operations.WithLabelValues(kind, outcome).Inc()
	m.latency.WithLabelValues(kind).Observe(time.Since(start).Seconds())
	if kind == "append" {
		switch {
		case err == nil:
			m.dedup.WithLabelValues(outcome).Inc()
		case errors.Is(err, consensus.ErrConflict):
			m.dedup.WithLabelValues("conflict").Inc()
		case errors.Is(err, consensus.ErrSequence):
			m.dedup.WithLabelValues("sequence").Inc()
		}
	}
}

type slowRecord struct {
	last [2]uint64
	peak [3]uint64
}

// Keep the original last observation and one bounded high-water record.
// Do not lose the initiating stall behind a slower-than-normal catch-up.
func (m *nodeMetrics) recordSlow(target string, elapsed time.Duration) {
	var kind uint64
	switch target {
	case "wal":
		kind = 1
	case "manifest":
		kind = 2
	case "snapshot":
		kind = 3
	case "directory":
		kind = 4
	default:
		kind = 5
	}
	now, ns := uint64(time.Now().UnixNano()), uint64(elapsed)
	for {
		prior := m.slowSync.Load()
		next := &slowRecord{last: [2]uint64{now, ns}, peak: [3]uint64{now, ns, kind}}
		if prior != nil && prior.peak[1] >= ns {
			next.peak = prior.peak
		}
		if m.slowSync.CompareAndSwap(prior, next) {
			return
		}
	}
}

func (m *nodeMetrics) observeSync(target string, elapsed time.Duration) {
	m.sync.Observe(elapsed.Seconds())
	m.syncTarget.WithLabelValues(target).Observe(elapsed.Seconds())
	i := 0
	for _, limit := range [...]time.Duration{time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond, 25 * time.Millisecond} {
		if elapsed <= limit {
			break
		}
		i++
	}
	m.buckets[i].Add(1)
	if i == len(m.buckets)-1 {
		m.recordSlow(target, elapsed)
	}
}
func (m *nodeMetrics) notePeak(n int) {
	for old := m.peak.Load(); old < uint64(n); old = m.peak.Load() {
		if m.peak.CompareAndSwap(old, uint64(n)) {
			return
		}
	}
}
func (m *nodeMetrics) group(n, size int) {
	m.groups.Add(1)
	m.items.Add(uint64(n))
	m.bytes.Add(uint64(size))
	m.groupSize.Observe(float64(n))
}
func (m *nodeMetrics) fill(d *consensus.Diagnostics, n int) {
	d.Queued = uint64(n)
	d.QueueBytes = uint64(max(0, m.queuedBytes.Load()))
	d.QueuePeak = m.peak.Load()
	d.QueueWaitNS = m.age.Load()
	d.Groups, d.GroupAppends, d.GroupBytes = m.groups.Load(), m.items.Load(), m.bytes.Load()
	if slow := m.slowSync.Load(); slow != nil {
		d.LastSlowSync = slow.last
		d.LongestSlowSync = slow.peak
	}
	for i := range d.SyncBuckets {
		d.SyncBuckets[i] = m.buckets[i].Load()
	}
}

func (m *nodeMetrics) attachLifecycle(h *Host) {
	for _, c := range []struct {
		name, help string
		value      func(consensus.Diagnostics) uint64
	}{
		{"storage_suffix_reused_bytes_total", "WAL extent bytes carried forward by local compaction without a write.", func(d consensus.Diagnostics) uint64 { return d.SuffixReusedBytes }},
		{"storage_suffix_rewritten_bytes_total", "WAL bytes rewritten by completed local compactions, included in WAL writes.", func(d consensus.Diagnostics) uint64 { return d.SuffixRewrittenBytes }},
		{"storage_compactions_total", "Completed local image compactions.", func(d consensus.Diagnostics) uint64 { return d.Compactions }},
		{"storage_unlinked_allocation_bytes_total", "Allocation observed before successful unlink and directory sync. Excludes unknown allocations.", func(d consensus.Diagnostics) uint64 { return d.UnlinkedAllocatedBytes }},
		{"storage_unmeasured_unlinks_total", "Unlinks without an allocation observation.", func(d consensus.Diagnostics) uint64 { return d.UnmeasuredUnlinks }},
		{"storage_staging_bytes_total", "Writes to anonymous receive files, included in snapshot writes.", func(d consensus.Diagnostics) uint64 { return d.StagingBytes }},
		{"storage_reclaimed_bytes_total", "Logical obsolete snapshot and WAL bytes removed after publication.", func(d consensus.Diagnostics) uint64 { return d.ReclaimedBytes }},
		{"storage_removed_segments_total", "Obsolete WAL segments removed after publication.", func(d consensus.Diagnostics) uint64 { return d.SegmentsRemoved }},
		{"storage_snapshot_installs_total", "Published remote images.", func(d consensus.Diagnostics) uint64 { return d.Installs }},
		{"peer_snapshot_sent_bytes_total", "Image bytes accepted by peers.", func(d consensus.Diagnostics) uint64 { return d.TransferSent }},
		{"peer_snapshot_received_bytes_total", "Staged bytes including interrupted transfers.", func(d consensus.Diagnostics) uint64 { return d.TransferReceived }},
		{"peer_snapshot_failures_total", "Failed outbound transfers.", func(d consensus.Diagnostics) uint64 { return d.TransferFailures }},
		{"producer_receipts_superseded_total", "Prior receipts replaced on local application.", func(d consensus.Diagnostics) uint64 { return d.ReceiptEvictions }},
		{"append_group_bytes_total", "Encoded request allowance in admission groups.", func(d consensus.Diagnostics) uint64 { return d.GroupBytes }},
	} {
		m.registry.MustRegister(prometheus.NewCounterFunc(metricOptions(c.name, c.help), func() float64 { return float64(c.value(h.Status().Diagnostics)) }))
	}
	for _, g := range []struct {
		name, help string
		value      func(consensus.Status) uint64
	}{
		{"event_retained_bytes", "Retained event payload bytes.", func(s consensus.Status) uint64 { return s.RetainedBytes }},
		{"event_retained_records", "Events in the readable range.", func(s consensus.Status) uint64 {
			if s.FirstReadableOffset == 0 {
				return 0
			}
			return s.Events + 1 - s.FirstReadableOffset
		}},
		{"storage_snapshot_parts", "Parts in the active packed descriptor.", func(s consensus.Status) uint64 { return s.Diagnostics.Parts }},
		{"storage_snapshot_readers", "Open snapshot readers.", func(s consensus.Status) uint64 { return s.Diagnostics.Readers }},
		{"storage_snapshot_pinned_bytes", "Distinct bytes pinned by all readers, including active parts.", func(s consensus.Status) uint64 { return s.Diagnostics.PinnedBytes }},
		{"storage_snapshot_retired_bytes", "Pinned bytes no longer in the active descriptor.", func(s consensus.Status) uint64 { return s.Diagnostics.RetiredBytes }},
		{"storage_snapshot_cache_bytes", "Capacity of the owner range cache.", func(s consensus.Status) uint64 { return s.Diagnostics.CacheBytes }},
		{"event_segments", "Independent event files. Always zero for the WAL and image architecture.", func(s consensus.Status) uint64 { return 0 }},
		{"raft_apply_lag_entries", "Durable commit minus local application.", func(s consensus.Status) uint64 { return s.Commit - s.Applied }},
		{"storage_snapshot_installing", "Inbound snapshot in progress.", func(s consensus.Status) uint64 {
			if s.Installing {
				return 1
			}
			return 0
		}},
		{"client_queue_depth", "Requests awaiting admission.", func(s consensus.Status) uint64 { return s.Diagnostics.Queued }},
		{"client_queue_bytes", "Reserved request bytes awaiting admission.", func(s consensus.Status) uint64 { return s.Diagnostics.QueueBytes }},
	} {
		m.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: "logmantle", Name: g.name, Help: g.help}, func() float64 { return float64(g.value(h.Status())) }))
	}
	m.registry.MustRegister(prometheus.NewCounterFunc(metricOptions("storage_snapshot_build_seconds_total", "Cumulative time encoding local compaction images."), func() float64 { return float64(h.Status().Diagnostics.SnapshotBuildNS) / 1e9 }),
		prometheus.NewCounterFunc(metricOptions("client_queue_wait_seconds_total", "Cumulative time waiting for the owner."), func() float64 { return float64(m.age.Load()) / 1e9 }))
}
