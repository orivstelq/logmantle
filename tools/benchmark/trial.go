package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/demokit"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/status"
)

var (
	omitBatch bool

	cyclePair = flag.Bool("paired-6", false, "Independent 16 KiB trial with 1,024 warm and 512 measured calls")
	longLoad  = flag.Bool("scheduled-minute", false, "One minute of scheduled 400/s traffic")

	inlineMode = flag.Bool("inline-snapshots", false, "Explicit legacy inline storage control")
	supplement = flag.Bool("supplement-512", false, "Unscored 512-call 16 KiB capacity comparison")

	controlBytes  = flag.Bool("varied-payload", false, "Diagnostic deterministic payloads, ineligible for scoring")
	trialTick     = flag.Int("trial-tick-ms", 0, "Runtime tick on each voter, zero for production default")
	extendedTrial = flag.Bool("extended-window", false, "Require LMS3 packed storage and 64 or 128 MiB retention")
	packedTrial   = flag.Bool("packed-snapshots", false, "Use fresh packed snapshot storage on all three voters")
	listenerSlots = flag.Int("listener-slots", 8, "Short diagnostics only: client connection ceiling (8 or 16)")
	windowMiB     = flag.Int("window-mib", 32, "Retained MiB for the window trial (8, 16 or 32)")
	dedicated     = flag.Bool("dedicated-channels", false, "Diagnostic only: one connection per worker")
	trialMode     = flag.String("trial", "", "One fresh qualification group: short, paired, sustained, scheduled, steady-kill, turnover-kill, window, large, soak or rotation")
	trialSize     = flag.Int("size", 1024, "Payload bytes per logical append")
	trialWorkers  = flag.Int("producers", 16, "Concurrent producers")
	trialPhase    = flag.Int("phase", 0, "Kill phase or scheduled arrivals per second")
)

type observation struct {
	StatusErrors  [3][32]byte
	StatusStartNS [3]int64
	StatusNS      [3]int64

	StartedNS int64
	Errors    []string
	AtNS      int64
	Status    [3]consensus.Status
}
type failure struct {
	Code       uint32
	LookupCode [3]uint32
	LookupNS   [3]int64
	DetailHash [32]byte
	Receipts   [3]uint64

	Worker, Sequence int
	Err              string
	ElapsedNS        int64
	ResolvedOffset   uint64
}

// No event data, credentials, addresses or storage paths enter the result.
type trialResult struct {
	ManifestGenerations [2][3]uint64

	Converged observation

	Reconciliation []observation

	ProbeCode       uint32
	ProbeDetailHash [32]byte

	CyclePair, LongLoad, DefaultBatch bool

	Supplement bool
	SlotMisses []missedSlot

	ScheduledSlots []int
	RecoveredHigh  uint64
	FirstAppend    uint64
	RetryOffset    uint64
	RetryDuplicate bool

	ExtendedCheck windowCheck
	VariedPayload bool

	KillUnixNS           int64
	PackedSnapshots      bool
	SamplePIDs           [][3]int
	SampleFailures       []int64
	FirstSampleError     string
	Alignment            observation
	ListenerSlots        int
	Startup              startup
	WindowMiB            int
	DedicatedChannels    bool
	WarmHistory, History []attempt
	Accounting           accounting
	VoterRSSKiB          [][3]uint64
	VoterPIDs            [3]int
	Foreground           observation

	RSSSeries                                                      [][2]int64
	InvalidOffsets                                                 bool
	CapacityLimited                                                bool
	Mode                                                           string
	Size, Producers, Batch, Phase, Warm, Attempts, Success, Missed int
	DurationNS, WarmNS                                             int64
	LatencyNS, ServiceNS                                           []int64
	Failed                                                         []failure
	Before, After                                                  observation
	Series                                                         []observation
	RSSKiB                                                         uint64
	Samples                                                        int
	Syncs                                                          uint64
	CPUSeconds                                                     float64
	ElectionNS, NewCommitNS, ReadNS, NextAppendNS                  int64
	LostLeader                                                     uint64
	ProbeOutcome                                                   string
	ProbeOffset, RecoveredProbe                                    uint64
	ProbeDelayNS                                                   int64
	PostKill                                                       []observation
}
type trialGroup struct {
	ctx     context.Context
	ports   [9]string
	nodes   [4]*child
	dir     string
	leader  uint64
	clients []*streamclient.Client
	payload []byte
	start   time.Time
	http    http.Client
}

func readStatus(client *http.Client, addr string, id uint64, out *consensus.Status) error {
	resp, err := client.Get("http://" + addr + "/status")
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.New("status deadline exceeded")
		}
		return errors.New("status request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status HTTP %d", resp.StatusCode)
	}
	const limit = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) > limit {
		return errors.New("incomplete or oversized status")
	}
	var value consensus.Status
	if json.Unmarshal(data, &value) != nil || value.ID != id || value.Stopped {
		return errors.New("invalid status")
	}
	// Require the common v1/v2 fields even when their true value is zero.
	// Missing and null must not turn into a plausible zero watermark.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return errors.New("malformed status")
	}
	for _, key := range []string{
		"ID", "Term", "Leader", "IsLeader", "Last", "Commit", "Applied", "Events",
		"Stopped", "MutationCapacity", "StorageBytes", "StorageSegments", "Pending",
	} {
		if v := fields[key]; len(v) == 0 || string(v) == "null" {
			return fmt.Errorf("missing status field %s", key)
		}
	}
	if value.Last < value.Commit || value.Commit < value.Applied || value.Applied < value.SnapshotIndex {
		return errors.New("inconsistent status watermarks")
	}
	*out = value
	return nil
}

func (g *trialGroup) observe(skip uint64) observation {
	return g.sweep(skip, false)
}

// Only periodic observations fan out. Keep the original order for
// readiness, recovery and all foreground and terminal barriers.
func (g *trialGroup) sweep(skip uint64, parallel bool) observation {
	s := observation{StartedNS: time.Since(g.start).Nanoseconds()}
	var wg sync.WaitGroup
	var failed [3]bool
	read := func(i int, addr string) {
		start := time.Now()
		s.StatusStartNS[i] = start.Sub(g.start).Nanoseconds()
		err := readStatus(&g.http, addr, uint64(i+1), &s.Status[i])
		s.StatusNS[i] = time.Since(start).Nanoseconds()
		if err != nil {
			s.StatusErrors[i] = sha256.Sum256([]byte(err.Error()))
			failed[i] = true
		}
	}
	for i, addr := range g.ports[6:] {
		if uint64(i+1) == skip {
			continue
		}
		if parallel {
			wg.Go(func() { read(i, addr) })
		} else {
			read(i, addr)
		}
	}
	wg.Wait()
	for _, bad := range failed {
		if bad {
			s.Errors = append(s.Errors, "unknown")
		}
	}
	s.AtNS = time.Since(g.start).Nanoseconds()
	return s
}

func (g *trialGroup) run(t *trialResult, cap int, duration time.Duration) {
	type row struct {
		lat, service []int64
		offsets      []uint64
		history      []attempt
		slots        []int
		fail         *failure
		missed       int
		skip         []missedSlot
	}
	rows := make([]row, t.Producers)
	var wg sync.WaitGroup
	start := time.Now()
	for worker := range rows {
		wg.Go(func() {
			r := &rows[worker]
			for seq, slot := 1, worker; ; slot += t.Producers {
				if slot >= 1<<20 {
					r.missed++
					break
				}
				if (cap > 0 && slot >= cap) || (duration > 0 && t.Mode != "scheduled" && time.Since(start) >= duration) || g.ctx.Err() != nil {
					break
				}
				var timing missedSlot
				var latestNS int64
				intended := time.Now()
				if t.Mode == "scheduled" {
					intended = start.Add(time.Duration(slot) * time.Second / time.Duration(t.Phase))
					if intended.Sub(start) >= duration {
						break
					}
					var late bool
					timing, late = awaitSlot(start, intended, slot, t.Phase)
					if late {
						r.missed++
						r.skip = append(r.skip, timing)
						continue
					}
					latestNS = int64(slot+1) * int64(time.Second) / int64(t.Phase)
				}
				sent := time.Now()
				a, err := g.issueBefore(worker, seq, start, latestNS)
				if err == errSlotClosed {
					timing.PreparedNS = a.StartNS
					r.missed++
					r.skip = append(r.skip, timing)
					continue
				}
				if t.Mode == "scheduled" {
					r.slots = append(r.slots, slot)
				}
				r.history = append(r.history, a)
				if err == nil {
					r.offsets = append(r.offsets, a.Offset)
				}
				elapsed := time.Since(intended).Nanoseconds()
				if err != nil {
					r.fail = &failure{Worker: worker, Sequence: seq, ElapsedNS: elapsed,
						Err: a.Outcome, Code: uint32(status.Code(err)), DetailHash: sha256.Sum256([]byte(err.Error()))}
					break
				}
				r.lat = append(r.lat, elapsed)
				r.service = append(r.service, time.Since(sent).Nanoseconds())
				seq++
				if t.Mode == "soak" {
					time.Sleep(80 * time.Millisecond)
				}
			}
		})
	}
	wg.Wait()
	// The last scheduled slot precedes the end of the offered interval.
	// Keep observing the whole interval and charge any additional drain.
	if t.Mode == "scheduled" && g.ctx.Err() == nil {
		time.Sleep(time.Until(start.Add(duration)))
	}
	t.DurationNS = time.Since(start).Nanoseconds()
	var offsets []uint64
	for _, r := range rows {
		t.LatencyNS = append(t.LatencyNS, r.lat...)
		t.History = append(t.History, r.history...)
		t.ScheduledSlots = append(t.ScheduledSlots, r.slots...)
		t.ServiceNS = append(t.ServiceNS, r.service...)
		t.Missed += r.missed
		t.SlotMisses = append(t.SlotMisses, r.skip...)
		offsets = append(offsets, r.offsets...)
		if r.fail != nil {
			t.Failed = append(t.Failed, *r.fail)
		}
	}
	t.Success = len(t.LatencyNS)
	if len(t.Failed) == 0 {
		t.InvalidOffsets = !contiguous(offsets, uint64(t.Warm))
	}
	t.Attempts = t.Success + len(t.Failed)
	if t.Mode == "scheduled" {
		t.Missed = max(t.Missed, int(duration/time.Second)*t.Phase-t.Attempts)
	}
}
func (g *trialGroup) kill(t *trialResult) error {
	killed := g.leader
	t.LostLeader = killed
	prev := t.After.Status[killed-1]
	if !prev.IsLeader || prev.Events == 0 {
		return errors.New("lost stable prefix before kill")
	}
	// Cross the next snapshot boundary with one distinct mutation. Vary the
	// delay to cover different portions of the append, including late kills.
	probe := &wire.AppendRequest{Producer: "kill-probe", Sequence: 1, Payload: g.payload}
	done := make(chan struct{})
	sent := make(chan struct{})
	var probeErr error
	var probeOffset uint64
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(g.ctx, 3*time.Second)
		defer cancel()
		close(sent)
		r, e := g.clients[0].Append(ctx, probe)
		probeErr = e
		if e == nil {
			probeOffset = r.Offset
		}
	}()
	defer func() { <-done }()
	<-sent
	sendTime := time.Now()
	time.Sleep(time.Duration((t.Phase*7)%83) * time.Millisecond)
	t.ProbeDelayNS = time.Since(sendTime).Nanoseconds()
	start := time.Now()
	t.KillUnixNS = start.UnixNano()
	if err := g.nodes[killed].cmd.Process.Kill(); err != nil {
		return err
	}
	for time.Since(start) < 12*time.Second {
		s := g.observe(killed)
		s.StartedNS -= start.Sub(g.start).Nanoseconds()
		s.AtNS -= start.Sub(g.start).Nanoseconds()
		t.PostKill = append(t.PostKill, s)
		if len(s.Errors) > 0 {
			return errors.New("incomplete successor observation")
		}
		for _, v := range s.Status {
			if !v.IsLeader || v.Term <= prev.Term || v.ID < 1 || v.ID > 3 {
				continue
			}
			if t.ElectionNS == 0 {
				t.ElectionNS = time.Since(start).Nanoseconds()
			}
			if v.Commit <= prev.Commit || v.Applied < v.Commit {
				continue
			}
			if t.NewCommitNS == 0 {
				t.NewCommitNS = time.Since(start).Nanoseconds()
			}
			c, err := streamclient.Dial(g.ports[v.ID+2], benchCluster, v.ID, demokit.TLSFiles(filepath.Join(g.dir, "client"), "stream"))
			if err != nil {
				continue
			}
			ctx, cancel := context.WithTimeout(g.ctx, 600*time.Millisecond)
			page, err := c.Fetch(ctx, &wire.FetchRequest{Offset: prev.Events, MaxRecords: 1})
			cancel()
			if err != nil {
				c.Close()
				continue
			}
			if (page.HighWater != prev.Events && page.HighWater != prev.Events+1) || len(page.Events) != 1 || page.Events[0].Offset != prev.Events || !bytes.Equal(page.Events[0].Payload, g.payload) {
				c.Close()
				return errors.New("wrong recovered tail")
			}
			t.ReadNS = time.Since(start).Nanoseconds()
			t.RecoveredHigh = page.HighWater
			ctx, cancel = context.WithTimeout(g.ctx, 3*time.Second)
			r, err := c.Append(ctx, &wire.AppendRequest{Producer: "post-kill", Sequence: 1, Payload: g.payload})
			cancel()
			defer c.Close()
			if err != nil {
				return err
			}
			if r.Duplicate || r.Offset != page.HighWater+1 {
				return errors.New("wrong first post-election append")
			}
			t.NextAppendNS = time.Since(start).Nanoseconds()
			t.FirstAppend = r.Offset
			<-done
			t.ProbeOffset = probeOffset
			t.ProbeOutcome = "acknowledged"
			if probeErr != nil {
				// Transport error strings may contain ephemeral addresses.
				// Keep the original classified outcome and a commitment
				// to its detail without publishing endpoint identifiers.
				detail := streamclient.Outcome(probeErr, true).Error()
				t.ProbeOutcome, _, _ = strings.Cut(detail, ":")
				t.ProbeCode = uint32(status.Code(probeErr))
				t.ProbeDetailHash = sha256.Sum256([]byte(detail))
			} else if probeOffset != prev.Events+1 || page.HighWater != probeOffset {
				return errors.New("lost acknowledged probe")
			}
			ctx, cancel = context.WithTimeout(g.ctx, 3*time.Second)
			defer cancel()
			if page.HighWater > prev.Events {
				receipt, e := c.LookupReceipt(ctx, probe)
				if e != nil || receipt.Offset != page.HighWater {
					return errors.New("probe receipt unavailable after leader loss")
				}
				t.RecoveredProbe = receipt.Offset
			}
			retry, e := c.Append(ctx, probe)
			expected := r.Offset + 1
			if page.HighWater > prev.Events {
				expected = page.HighWater
			}
			if e != nil || retry.Duplicate != (page.HighWater > prev.Events) || retry.Offset != expected {
				return errors.New("inconsistent probe retry")
			}
			t.RetryOffset, t.RetryDuplicate = retry.Offset, retry.Duplicate
			// Keep the measured recovery endpoints above. After the probe
			// retry, require both survivors to apply the exact final tail.
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				o := g.observe(killed)
				t.Converged = o
				if len(o.Errors) != 0 {
					return errors.New("failed final survivor observation")
				}
				count := 0
				var applied uint64
				for i, peer := range o.Status {
					if uint64(i+1) == killed {
						continue
					}
					if peer.ID == uint64(i+1) && peer.Term == v.Term && peer.Leader == v.ID &&
						peer.Applied == peer.Commit && (applied == 0 || applied == peer.Applied) &&
						peer.Events == max(r.Offset, expected) && peer.Pending == 0 {
						applied = peer.Applied
						count++
					}
				}
				if count == 2 {
					return nil
				}
				time.Sleep(10 * time.Millisecond)
			}
			return errors.New("survivors did not converge")
		}
		time.Sleep(12 * time.Millisecond)
	}
	return errors.New("no linearizable successor within 12 seconds")
}

// A failed call never qualifies. Preserve the original offset if any
// reachable quorum can still confirm the exact producer and bytes.
// These diagnostic reads occur after measurement. Never resend a write.
func (g *trialGroup) reconcileFailures(t *trialResult) {
	// A term change can span the last timed observation. Preserve
	// that observation. Wait separately for a possible read target.
	// Only LookupReceipt can establish the original offset.
	deadline := time.Now().Add(5 * time.Second)
	for g.ctx.Err() == nil && time.Now().Before(deadline) {
		obs := g.observe(0)
		t.Reconciliation = append(t.Reconciliation, obs)
		if id := lookupCandidate(obs); id != 0 && len(t.Reconciliation) >= 2 {
			prev := t.Reconciliation[len(t.Reconciliation)-2]
			if lookupCandidate(prev) == id && prev.Status[id-1].Term == obs.Status[id-1].Term {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	for id := uint64(1); id <= 3; id++ {
		// The original listener may still have every slot occupied by
		// this trial. Its channels are idle now. Borrow one without
		// changing the listener budget or replaying a mutation.
		var c *streamclient.Client
		var err error
		borrow := id == g.leader && len(g.clients) > 0
		if borrow {
			c = g.clients[0]
		} else {
			c, err = streamclient.Dial(g.ports[id+2], benchCluster, id, demokit.TLSFiles(filepath.Join(g.dir, "client"), "stream"))
		}
		for i := range t.Failed {
			t.Failed[i].LookupCode[id-1] = ^uint32(0)
		}
		if err != nil {
			continue
		}
		ctx, stop := context.WithTimeout(g.ctx, 10*time.Second)
		for i := range t.Failed {
			if ctx.Err() != nil {
				break
			}
			f := &t.Failed[i]
			// Only diagnostic reads follow a failed interval. Use the same
			// 3 s deadline as a normal request and preserve each duration.
			began := time.Now()
			inner, end := context.WithTimeout(ctx, 3*time.Second)
			rec, e := c.LookupReceipt(inner, &wire.AppendRequest{Producer: fmt.Sprintf("producer-%d", f.Worker), Sequence: uint64(f.Sequence), Payload: g.trialPayload(f.Worker, f.Sequence)})
			end()
			f.LookupNS[id-1] = time.Since(began).Nanoseconds()
			f.LookupCode[id-1] = uint32(status.Code(e))
			if e == nil && rec.Duplicate && rec.Offset > 0 {
				f.Receipts[id-1] = rec.Offset
			}
		}
		stop()
		if !borrow {
			c.Close()
		}
	}
	for i := range t.Failed {
		f := &t.Failed[i]
		f.ResolvedOffset = consistentReceipt(f.Receipts)
	}
}

func lookupCandidate(obs observation) uint64 {
	// An old leader and one stale follower can agree while the third
	// voter is already in a higher term. Wait for a drained leader at
	// the highest observed term. Only a quorum read can prove a receipt.
	var highest uint64
	for _, v := range obs.Status {
		highest = max(highest, v.Term)
	}
	for _, v := range obs.Status {
		if v.ID == 0 || v.ID > 3 || v.Term == 0 || v.Term != highest || v.Stopped ||
			!v.IsLeader || v.Leader != v.ID || v.Last != v.Commit || v.Applied != v.Commit {
			continue
		}
		for _, peer := range obs.Status {
			if peer.ID != 0 && peer.ID <= 3 && peer.ID != v.ID && !peer.Stopped && peer.Term == v.Term && peer.Leader == v.ID {
				return v.ID
			}
		}
	}
	return 0
}

func consistentReceipt(receipts [3]uint64) uint64 {
	var confirmed uint64
	for _, offset := range receipts {
		if offset != 0 {
			if confirmed != 0 && confirmed != offset {
				return 0
			}
			confirmed = offset
		}
	}
	return confirmed
}

func (t *trialResult) observePacked(dir string, point int) error {
	for i := range t.ManifestGenerations[point] {
		gen, err := storage.DensePackedGeneration(filepath.Join(dir, fmt.Sprint(i+1), "data"), benchCluster, uint64(i+1))
		if err != nil {
			return err
		}
		if point == 1 && gen <= t.ManifestGenerations[0][i] {
			return errors.New("packed generation did not advance")
		}
		t.ManifestGenerations[point][i] = gen
	}
	return nil
}

func qualification(binary string, batch int) (t trialResult, err error) {
	if *controlBytes && (*trialMode != "large" && *trialMode != "window" || *extendedTrial) {
		return t, errors.New("payload control requires the large or original window workload")
	}
	t.CyclePair, t.LongLoad, t.DefaultBatch = *cyclePair, *longLoad, omitBatch
	if t.CyclePair && (*trialMode != "paired" || *trialSize != 16384 || *supplement) {
		return t, errors.New("paired-6 requires an independent 16 KiB comparison")
	}
	if t.LongLoad && (*trialMode != "scheduled" || *trialPhase != 400 || *trialWorkers != 16 || *trialSize != 1024) {
		return t, errors.New("scheduled-minute requires 400/s, 16 workers and 1 KiB")
	}
	t.Supplement = *supplement
	if t.Supplement && (*trialMode != "paired" || *trialSize != 16384) {
		return t, errors.New("supplement requires 16 KiB paired mode")
	}
	t.VariedPayload = *controlBytes
	if *extendedTrial && (!*packedTrial || *trialMode != "window" || (*windowMiB != 64 && *windowMiB != 128) || *trialSize != 16384 || *trialWorkers != 64 || !omitBatch && batch != 64) {
		return t, errors.New("extended windows require packed storage, 64 or 128 MiB, 16 KiB events, 64 producers and default grouping or batch 64")
	}
	if *inlineMode && *packedTrial {
		return t, errors.New("conflicting storage modes")
	}
	t.PackedSnapshots = *packedTrial
	t.Mode, t.Size, t.Producers, t.Batch, t.Phase = *trialMode, *trialSize, *trialWorkers, batch, *trialPhase
	if t.Size < 1 || t.Size > consensus.MaxStreamPayload || t.Producers < 1 || t.Producers > 64 || t.Phase < 0 || t.Phase > 1000 {
		return t, errors.New("invalid trial bounds")
	}
	t.DedicatedChannels = *dedicated
	t.ListenerSlots = *listenerSlots
	if (t.ListenerSlots != 8 && t.ListenerSlots != 16) || ((t.ListenerSlots != 8 || t.DedicatedChannels) && t.Mode != "short") || (t.DedicatedChannels && t.Producers > t.ListenerSlots) {
		return t, errors.New("short channel diagnostic requires one available client slot per dedicated channel and 8 or 16 listener slots")
	}
	if t.Mode != "window" && *windowMiB != 32 {
		return t, errors.New("window-mib requires window trial")
	}
	cap, duration, threshold := 0, time.Duration(0), uint64(0)
	var policy *wire.RetentionRequest
	switch t.Mode {
	case "short":
		cap = 128
	case "paired":
		cap = 2048
		duration = 30 * time.Second
	case "sustained":
		duration = 60 * time.Second
		threshold = 1024
		policy = &wire.RetentionRequest{MaxEvents: 4096, MaxBytes: 8 << 20}
	case "scheduled":
		if t.Phase == 0 {
			return t, errors.New("arrival rate required")
		}
		duration = 10 * time.Second
		if t.LongLoad {
			duration = time.Minute
			threshold = 1024
			policy = &wire.RetentionRequest{MaxEvents: 4096, MaxBytes: 8 << 20}
		}
	case "steady-kill", "turnover-kill", "rotation":
		cap = 128
		if t.Mode != "steady-kill" {
			threshold = 32
			policy = &wire.RetentionRequest{MaxEvents: 16, MaxBytes: 32 << 10}
		}
	case "soak":
		threshold = 512
		duration = time.Hour
		policy = &wire.RetentionRequest{MaxEvents: 512, MaxBytes: 512 << 10}
	case "large":
		threshold = 512
		cap = 2048
		policy = &wire.RetentionRequest{MaxEvents: 512, MaxBytes: 8 << 20}
	case "window":
		t.WindowMiB = *windowMiB
		if !*extendedTrial && (t.WindowMiB != 8 && t.WindowMiB != 16 && t.WindowMiB != 32) || t.Size != 16384 {
			return t, errors.New("window requires 16 KiB payloads and 8, 16 or 32 MiB retention")
		}
		threshold = 512
		cap = 5120
		if *extendedTrial {
			cap = 4 * 64 * t.WindowMiB
		}
		policy = &wire.RetentionRequest{MaxEvents: 32768, MaxBytes: uint64(t.WindowMiB) << 20}
	default:
		return t, errors.New("unknown trial")
	}
	ctx, cancel := context.WithTimeout(context.Background(), duration+10*time.Minute)
	defer cancel()
	dir, err := os.MkdirTemp("", "logmantle-group-")
	if err != nil {
		return t, err
	}
	defer os.RemoveAll(dir)
	ports, err := addresses()
	if err != nil {
		return t, err
	}
	t.Startup.Stage = "launch"
	launch := time.Now()
	nodes, err := launchWithSlots(ctx, binary, dir, ports, batch, threshold, t.ListenerSlots)
	t.Startup.LaunchNS = time.Since(launch).Nanoseconds()
	if err != nil {
		return t, err
	}
	g := trialGroup{ctx: ctx, dir: dir, ports: ports, nodes: nodes, payload: bytes.Repeat([]byte{0x6a}, t.Size), start: time.Now(), http: http.Client{Timeout: 350 * time.Millisecond}}
	defer func() {
		g.http.CloseIdleConnections()
		for _, c := range g.clients {
			c.Close()
		}
		for _, v := range nodes {
			if v != nil {
				err = errors.Join(err, v.stop(syscall.SIGTERM))
				if st := v.cmd.ProcessState; st != nil {
					t.CPUSeconds += (st.UserTime() + st.SystemTime()).Seconds()
				}
			}
		}
	}()
	t.Startup.Stage = "operator-ready"
	g.leader, err = ready(ctx, ports, 0)
	t.Startup.ReadyNS = time.Since(g.start).Nanoseconds()
	if err != nil {
		return t, err
	}
	t.Startup.Stage = "client-construction"
	construction := time.Now()
	channels := min(t.Producers, 8)
	if *dedicated {
		channels = t.Producers
	}
	for range channels {
		c, e := streamclient.Dial(ports[g.leader+2], benchCluster, g.leader, demokit.TLSFiles(filepath.Join(dir, "client"), "stream"))
		if e != nil {
			return t, e
		}
		g.clients = append(g.clients, c)
	}
	t.Startup.ConstructNS = time.Since(construction).Nanoseconds()
	if err = g.probe(&t.Startup); err != nil {
		return t, err
	}
	var voters [][3]uint64
	for i := range t.VoterPIDs {
		t.VoterPIDs[i] = nodes[i+1].cmd.Process.Pid
	}
	var rss [][2]int64
	var misses []int64
	var firstFailure string
	var identities [][3]int
	pids := t.VoterPIDs
	_, endRSS := observeRSS(ctx, nodes, func(kib uint64, perVoter [3]uint64) {
		voters = append(voters, perVoter)
		identities = append(identities, pids)
		rss = append(rss, [2]int64{time.Since(g.start).Nanoseconds(), int64(kib)})
	}, func(reason string) {
		if len(misses) == 0 {
			firstFailure = reason
		}
		misses = append(misses, time.Since(g.start).Nanoseconds())
	})
	// Finish the three-process interval before the intentional leader kill.
	finishRSS := sync.OnceFunc(func() {
		t.RSSKiB, t.Samples = endRSS()
		t.RSSSeries = rss
		t.VoterRSSKiB = voters
		t.SamplePIDs = identities
		t.SampleFailures = misses
		t.FirstSampleError = firstFailure
	})
	defer func() {
		finishRSS()
		if len(t.SampleFailures) > 0 || t.Samples < 2 {
			err = errors.Join(err, errors.New("incomplete RSS samples"))
		}
	}()
	if policy != nil {
		t.Startup.Stage = "policy"
		inner, stop := context.WithTimeout(ctx, 3*time.Second)
		_, err = g.clients[0].SetRetention(inner, policy)
		stop()
		if err != nil {
			return t, err
		}
	}
	t.Startup.Stage = "warmup"
	start := time.Now()
	for t.Warm < 8 || t.CyclePair || (t.Mode != "short" && t.Mode != "large" && t.Mode != "rotation" && time.Since(start) < 2*time.Second) {
		if t.CyclePair && t.Warm == 1024 {
			break
		}
		if t.Mode == "paired" && pairBudget(t.Size, t.Warm) == 0 {
			t.CapacityLimited = true
			return t, errors.New("warmup exhausted common payload budget")
		}
		if err = g.warm(&t, 64+t.Warm%8, 1+t.Warm/8); err != nil {
			if len(t.Failed) != 0 {
				t.After = g.observe(0)
				g.reconcileFailures(&t)
			}
			return t, err
		}
	}
	if t.Mode == "turnover-kill" {
		// Align the kill probe after the measured prefix, outside throughput accounting.
		if _, err = clusterSyncs(ctx, ports, t.Warm+t.Success); err != nil {
			return t, err
		}
		t.Alignment = g.observe(0)
		if len(t.Alignment.Errors) > 0 {
			return t, errors.New("missing alignment status")
		}
		idx := t.Alignment.Status[g.leader-1].Applied
		for i := 0; i < int(31-idx%32); i++ {
			if err = g.warm(&t, 72, i+1); err != nil {
				if len(t.Failed) != 0 {
					t.After = g.observe(0)
					g.reconcileFailures(&t)
				}
				return t, err
			}
		}
	}
	t.WarmNS = time.Since(start).Nanoseconds()
	before, err := clusterSyncs(ctx, ports, t.Warm)
	if err != nil {
		return t, err
	}
	t.Startup.Stage = "ready"
	t.Before = g.observe(0)
	if len(t.Before.Errors) > 0 {
		return t, errors.New("missing warmup status")
	}
	if t.DefaultBatch {
		t.Batch = t.Before.Status[0].Diagnostics.AppendLimit
		for _, v := range t.Before.Status {
			if t.Batch < 1 || v.Diagnostics.AppendLimit != t.Batch {
				return t, errors.New("missing or inconsistent append limit")
			}
		}
	}
	// Record the observed format even on a failed foreground append.
	t.PackedSnapshots = t.Before.Status[0].Diagnostics.Packed
	// The Cycle 4 status schema has no packed bit. For both packed
	// comparison arms verify all three manifests outside measurement.
	comparePacked := (t.Mode == "short" || t.Mode == "paired") && (*packedTrial || t.PackedSnapshots)
	if comparePacked {
		if err := t.observePacked(dir, 0); err != nil {
			return t, err
		}
		t.PackedSnapshots = true
	}
	// Keep headroom for the bounded v1 WAL and the v2 event limit.
	// A capacity stop never qualifies as a 30 second or 2048 call cell.
	if t.Mode == "paired" && t.Size >= 16384 {
		cap = pairBudget(t.Size, t.Warm)
		if t.Supplement || t.CyclePair {
			cap = min(cap, 512)
		}
		if cap < 1 {
			return t, errors.New("no common log capacity")
		}
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		period := time.Second
		if t.Mode == "soak" {
			period = 5 * time.Second
		}
		tick := time.NewTicker(period)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				t.Series = append(t.Series, g.sweep(0, true))
			}
		}
	}()
	g.run(&t, cap, duration)
	// The final request may complete after the clock boundary. If the
	// last reservation exhausted the budget, draining adds no capacity.
	t.CapacityLimited = t.Mode == "paired" && exhausted(cap, t.Attempts, t.Supplement || t.CyclePair)
	close(stop)
	<-done
	t.Foreground = g.observe(0)
	t.Accounting, err = account(t.History, len(g.clients), t.DurationNS)
	if err != nil {
		return t, err
	}
	if t.Accounting.Issued != t.Attempts || t.Accounting.Pending != 0 {
		return t, errors.New("incomplete attempt ledger")
	}
	if t.Mode != "scheduled" && t.Missed != 0 {
		return t, errors.New("trial history limit reached")
	}
	if t.InvalidOffsets {
		return t, errors.New("noncontiguous acknowledged offsets")
	}
	if len(t.Failed) > 0 {
		t.After = g.observe(0)
		g.reconcileFailures(&t)
		return t, errors.New("unexpected append failure")
	}
	if ctx.Err() != nil {
		return t, ctx.Err()
	}
	after, err := clusterSyncs(ctx, ports, t.Warm+t.Success)
	if err != nil {
		return t, err
	}
	if after <= before {
		return t, errors.New("sync counter did not advance")
	}
	t.Syncs = after - before
	t.After = g.observe(0)
	if len(t.Foreground.Errors)+len(t.After.Errors) > 0 {
		return t, errors.New("missing terminal status")
	}
	for _, o := range t.Series {
		if len(o.Errors) > 0 {
			return t, errors.New("missing periodic status")
		}
	}
	if comparePacked {
		if err := t.observePacked(dir, 1); err != nil {
			return t, err
		}
	}
	if (*packedTrial && !t.PackedSnapshots) || t.Before.Status[0].Diagnostics.Packed != t.After.Status[0].Diagnostics.Packed {
		return t, errors.New("unexpected storage mode")
	}
	for i, v := range t.After.Status {
		if (*inlineMode && v.Diagnostics.Packed) || v.Diagnostics.Packed != t.After.Status[0].Diagnostics.Packed || v.Diagnostics.Extended != t.After.Status[0].Diagnostics.Extended {
			return t, errors.New("inconsistent voter storage mode")
		}
		if v.ID != uint64(i+1) || v.Events != uint64(t.Warm+t.Success) || v.Applied < v.Commit || t.Before.Status[i].ID != v.ID {
			return t, errors.New("missing or unconverged status")
		}
		if t.Mode == "large" && v.RetainedBytes != 8<<20 {
			return t, errors.New("large trial did not fill window")
		}
		if t.Mode == "soak" || t.Mode == "window" {
			d := v.Diagnostics
			if d.SegmentsRemoved < 16 || d.Compactions < 8 || d.ReclaimedBytes == 0 || v.FirstReadableOffset <= 1 {
				return t, errors.New("insufficient reclamation")
			}
			if t.Mode == "soak" && (d.Compactions < 10 || v.FirstReadableOffset <= 10*512 || t.DurationNS < int64(time.Hour)) {
				return t, errors.New("short soak")
			}
			if t.Mode == "window" && v.RetainedBytes != uint64(t.WindowMiB)<<20 {
				return t, errors.New("window not filled")
			}
		}
	}
	if *extendedTrial {
		finishRSS()
		err = g.checkExtended(binary, &t)
	}
	if t.Mode == "turnover-kill" || t.Mode == "steady-kill" {
		finishRSS()
		if len(t.SampleFailures) > 0 {
			return t, errors.New("incomplete pre-kill samples")
		}
		err = g.kill(&t)
	}
	return t, err
}

func contiguous(offsets []uint64, prefix uint64) bool {
	seen := make([]bool, len(offsets))
	for _, n := range offsets {
		if n <= prefix || n-prefix > uint64(len(seen)) || seen[n-prefix-1] {
			return false
		}
		seen[n-prefix-1] = true
	}
	return true
}
