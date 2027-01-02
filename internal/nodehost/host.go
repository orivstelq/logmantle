// Package nodehost runs the process-time owner of a single consensus node.
package nodehost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"runtime/trace"
	"sync/atomic"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/peer"
	"github.com/orivstelq/logmantle/internal/storage"
	"go.etcd.io/raft/v3"
)

const OperationTimeout = 5 * time.Second

type initTransport struct{}

func (initTransport) Send(consensus.Packet) error {
	return errors.New("bootstrap unexpectedly emitted a peer packet")
}

// Initialize creates the fixed bootstrap prefix in a new or empty directory.
// The normal Start path always requires a published nonempty log.
func Initialize(cfg config.Config) error {
	r, err := cfg.Node()
	if err != nil {
		return err
	}
	if err := os.Mkdir(r.DataDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create data directory: %w", err)
	}
	lock, err := LockDirectory(r.DataDir)
	if err != nil {
		return err
	}
	defer lock.Close()
	files, err := lock.ReadDir(1)
	if len(files) != 0 {
		return errors.New("initialization requires an empty data directory")
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	n, err := consensus.Open(r.DataDir, consensus.Options{V2: true, Packed: r.PackedSnapshots == nil || *r.PackedSnapshots, Extended: r.Extended, Identity: cfg.Identity(), Transport: initTransport{}, Logger: logger()})
	if err != nil {
		return err
	}
	n.Stop()
	return nil
}

type action func(*consensus.Node, uint64) (consensus.Ticket, error)

type requestKind uint8

const (
	readRequest requestKind = iota
	appendRequest
	checkpointRequest
)

type request struct {
	queuedAt time.Time
	size     int
	ctx      context.Context
	run      action
	reply    chan accepted
	kind     requestKind
}

type accepted struct {
	ticket consensus.Ticket
	err    error
}

type Host struct {
	pacing lagPacer

	groupReady chan struct{}

	tickMS, tickDelayNS uint64
	extended            bool

	cluster         string
	appendBatchSize int
	closing         chan struct{}
	metrics         *nodeMetrics
	log             *slog.Logger
	streamEnabled   bool
	inbox           chan request
	lastTurn        atomic.Int64
	view            atomic.Pointer[consensus.Status]
	done            chan struct{}
	cancel          context.CancelFunc
	failure         error
	transport       *peer.Transport
}

func Start(ctx context.Context, cfg config.Config) (*Host, error) {
	return StartLogged(ctx, cfg, slog.New(slog.NewJSONHandler(io.Discard, nil)))
}

func StartLogged(ctx context.Context, cfg config.Config, events *slog.Logger) (*Host, error) {

	r, err := cfg.Node()
	if err != nil {
		return nil, err
	}
	lock, err := LockDirectory(r.DataDir)
	if err != nil {
		return nil, err
	}
	transport, err := peer.New(cfg.Identity(), r)
	if err != nil {
		lock.Close()
		return nil, err
	}
	stream, err := prepareStream(cfg.Identity(), r, transport)
	if err != nil {
		transport.Close()
		lock.Close()
		return nil, err
	}
	operator, err := prepareOperator(r.OperatorListen)
	if err != nil {
		stream.close()
		transport.Close()
		lock.Close()
		return nil, err
	}
	metrics := newMetrics()
	n, err := consensus.Open(r.DataDir, consensus.Options{
		V2: true, Packed: r.PackedSnapshots != nil && *r.PackedSnapshots, FollowPacked: r.PackedSnapshots == nil, Extended: r.Extended, SnapshotEntries: r.SnapshotEntries, ObserveSync: metrics.observeSync,
		Identity: cfg.Identity(), Transport: transport, RequireExisting: true, Logger: logger(),
	})
	if err != nil {
		operator.close()
		stream.close()
		transport.Close()
		lock.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	h := &Host{cluster: cfg.ClusterID, tickMS: uint64(r.TickMS), extended: r.Extended,
		appendBatchSize: *r.AppendBatchSize,
		groupReady:      make(chan struct{}, 1),
		inbox:           make(chan request, limits.Operations), done: make(chan struct{}),
		cancel: cancel, transport: transport, closing: make(chan struct{}), metrics: metrics, log: events, streamEnabled: stream != nil,
	}
	h.publish(n)
	metrics.attach(h)
	transport.Start(ctx)
	stream.start(h)
	operator.start(h)
	h.log.Info("node_started", "node", cfg.NodeID, "stream_enabled", stream != nil)
	go func() {
		defer close(h.done)
		defer lock.Close()
		defer transport.Close()
		defer stream.close()
		defer operator.close()
		defer cancel()
		h.failure = h.run(ctx, n, r.Tick(), stream.failures(), operator.failure)
		close(h.closing)
		if h.failure != nil {
			h.metrics.fatal.Inc()
			kind := "runtime"
			if errors.Is(h.failure, storage.ErrFailed) || errors.Is(h.failure, storage.ErrLimit) {
				kind = "storage"
			}
			h.log.Error("node_failure", "node", cfg.NodeID, "component", kind, "pending", n.Status().Pending)
		}
		h.log.Info("node_stopping", "node", cfg.NodeID, "pending", n.Status().Pending)
		n.Stop()
		h.publish(n)
	}()
	return h, nil
}

func logger() raft.Logger { return &raft.DefaultLogger{Logger: log.New(io.Discard, "", 0)} }

func (h *Host) run(ctx context.Context, n *consensus.Node, interval time.Duration, serviceFailure, operatorFailure <-chan error) error {
	start := time.Now()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	clients := make(map[uint64]context.Context)
	var peerStates [4]int32
	var lastLog [4]uint64
	// Under overlap a pending replication response can complete a
	// previous group before the next synchronous proposal write.
	// Always return to the full select after one preferred packet.
	preferred := false
	var round admissionRound
	wake := time.NewTimer(time.Hour)
	wake.Stop()
	defer wake.Stop()
	for ctx.Err() == nil {
		now := uint64(time.Since(start) / time.Millisecond)
		if err := n.Elapse(now); err != nil {
			return err
		}
		for id, client := range clients {
			if client.Err() != nil {
				n.Cancel(id)
				delete(clients, id)
			} else if !n.Tracking(id) {
				delete(clients, id)
			}
		}
		var err error
		requests := h.inbox
		var resume <-chan time.Time
		if h.extended {
			if delay := h.pacing.wait(time.Now(), h.view.Load()); delay > 0 {
				requests = nil
				wake.Reset(delay)
				resume = wake.C
			}
		}
		var filled <-chan struct{}
		// Do not defer the inbox for a lone or canceled operation.
		if requests != nil && len(clients) >= 2 {
			if delay := round.remaining(time.Now(), interval, h.view.Load(), h.appendBatchSize, len(requests)); delay > 0 {
				requests = nil
				filled = h.groupReady
				wake.Reset(delay)
				resume = wake.C
			}
		}
		if !preferred && h.appendBatchSize > 1 && len(requests) > 0 {
			select {
			case packet := <-h.transport.Inbox():
				preferred = true
				if err := n.Step(packet); err != nil && !errors.Is(err, consensus.ErrPeer) {
					return err
				}
				if err := h.drain(n); err != nil {
					return err
				}
				continue
			default:
			}
		}
		preferred = false
		select {
		case <-resume:
			continue
		case <-filled:
			continue
		case <-ctx.Done():
			return nil
		case failure := <-h.transport.Failure():
			return failure
		case failure := <-serviceFailure:
			return failure
		case failure := <-operatorFailure:
			return failure
		case scheduled := <-tick.C:
			h.tickDelayNS = max(h.tickDelayNS, uint64(max(0, time.Since(scheduled))))
			stats := h.transport.Stats()
			for id := uint64(1); id <= 3; id++ {
				if h.transport.Unreachable(id) {
					n.ReportUnreachable(id)
				}
				if state := stats.States[id]; state != peerStates[id] && (lastLog[id] == 0 || now >= lastLog[id]+1000) {
					h.log.Info("peer_delivery_changed", "node", h.Status().ID, "peer", id, "reachable", state == 1)
					peerStates[id], lastLog[id] = state, now
				}
			}
			err = n.Tick()
		case report := <-h.transport.Reports():
			n.FinishTransfer(report.Peer, report.Term, report.Index, report.Attempt, report.OK)
		case in := <-h.transport.Installations():
			if in.Context.Err() != nil {
				in.Done <- false
				continue
			}
			previous := n.Status()
			if in.File != nil {
				err = n.InstallStaged(in.Packet, in.File, in.Size)
				if err == nil {
					h.publish(n)
				}
			} else {
				err = n.Step(in.Packet)
			}
			if errors.Is(err, consensus.ErrPeer) {
				in.Done <- false
				continue
			}
			if err == nil && in.File == nil {
				err = h.drain(n)
			}
			state := n.Status()
			in.Done <- err == nil && state.Diagnostics.Installs > previous.Diagnostics.Installs && previous.Commit < in.Packet.Message.Snapshot.Metadata.Index && state.Commit >= in.Packet.Message.Snapshot.Metadata.Index && state.Term == in.Packet.Message.Term
			if err != nil {
				return err
			}
			continue
		case packet := <-h.transport.Inbox():
			err = n.Step(packet)
			if errors.Is(err, consensus.ErrPeer) {
				err = nil
			}
		case req := <-requests:
			err = h.admitBatch(ctx, n, req, start, clients)
		}
		if err != nil {
			return err
		}
		if err := h.drain(n); err != nil {
			return err
		}
	}
	return nil
}

func (h *Host) drain(n *consensus.Node) error {
	if err := n.Drain(); err != nil {
		return err
	}
	h.publish(n)
	return nil
}

// Only the owner receives from inbox. Snapshot the queued prefix before
// admission so new arrivals cannot extend the turn or delay a lone append.
func (h *Host) admitBatch(ctx context.Context, n *consensus.Node, req request, start time.Time, clients map[uint64]context.Context) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "group").End()
	}
	// Count the encoded command allowance as well as the payload.
	// A request crossing the byte budget starts a new Ready group in
	// this same bounded turn, so FIFO order survives without requeueing.
	remaining := min(len(h.inbox), h.appendBatchSize-1)
	for req.kind == appendRequest {
		used, items := req.size, 1
		more := false
		admit := func() {
			h.admit(n, req, start, clients)
			for remaining > 0 && ctx.Err() == nil {
				req = <-h.inbox
				remaining--
				if req.kind != appendRequest || used+req.size > limits.MessageBytes {
					more = true
					return
				}
				used += req.size
				items++
				h.admit(n, req, start, clients)
			}
		}
		if remaining == 0 {
			admit()
		} else {
			n.ProposeTogether(admit)
		}
		h.metrics.group(items, used)
		if !more {
			return nil
		}
		// A control request or byte boundary separates publication groups.
		if err := h.drain(n); err != nil {
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
	}
	h.admit(n, req, start, clients)
	return nil
}

func (h *Host) admit(n *consensus.Node, req request, start time.Time, clients map[uint64]context.Context) {
	if !req.queuedAt.IsZero() {
		h.metrics.age.Add(uint64(time.Since(req.queuedAt)))
		h.metrics.queuedBytes.Add(-int64(req.size))
	}
	a := accepted{err: req.ctx.Err()}
	if a.err == nil {
		deadline, _ := req.ctx.Deadline()
		deadlineTicks := uint64(max(time.Duration(0), deadline.Sub(start))/time.Millisecond) + 1
		a.ticket, a.err = req.run(n, deadlineTicks)
	}
	if req.kind != readRequest {
		outcome := "admitted"
		if a.err != nil {
			outcome = "rejected"
		}
		h.metrics.admission.WithLabelValues(outcome).Inc()
	}
	if a.err == nil {
		clients[a.ticket.ID] = req.ctx
	}
	req.reply <- a
}

func (h *Host) publish(n *consensus.Node) {
	v := n.Status()
	v.Diagnostics.ExpiredFrom, v.Diagnostics.ExpiredAt = h.pacing.expiredFrom, h.pacing.expiredAt
	v.Diagnostics.ExpiredOverrunNS = h.pacing.expiredOverrunNS
	v.Diagnostics.LagWaits, v.Diagnostics.LagExpirations = h.pacing.starts, h.pacing.expired
	v.Diagnostics.TickMS, v.Diagnostics.TickDelayNS = h.tickMS, h.tickDelayNS
	v.Diagnostics.AppendLimit = h.appendBatchSize
	h.lastTurn.Store(time.Now().UnixNano())
	if prev := h.view.Load(); prev != nil {
		v.PeakPending = max(prev.PeakPending, uint64(v.Pending))
	}
	old := h.view.Swap(&v)
	if old != nil && !v.Stopped && (old.Term != v.Term || old.Leader != v.Leader || old.IsLeader != v.IsLeader) {
		h.log.Info("leadership_changed", "node", v.ID, "term", v.Term, "leader", v.Leader, "is_leader", v.IsLeader)
	}
}

func (h *Host) Status() consensus.Status {
	v := *h.view.Load()
	v.Installing = h.transport != nil && h.transport.Installing()
	if h.transport != nil {
		v.Diagnostics.PeerRTT = h.transport.RoundTrips()
		v.Diagnostics.StagingBytes = h.transport.StagingBytes()
		v.Written.Snapshot += v.Diagnostics.StagingBytes
		v.Diagnostics.TransferSent, v.Diagnostics.TransferReceived, v.Diagnostics.TransferFailures = h.transport.TransferStats()
	}
	if h.metrics != nil {
		h.metrics.fill(&v.Diagnostics, len(h.inbox))
	}
	if ts := h.lastTurn.Load(); ts > 0 {
		v.Diagnostics.TurnAgeMS = uint64(max(0, time.Since(time.Unix(0, ts)).Milliseconds()))
	}
	return v
}
func (h *Host) PeerStats() peer.Stats { return h.transport.Stats() }
func (h *Host) Stop()                 { h.cancel() }
func (h *Host) Done() <-chan struct{} { return h.done }
func (h *Host) Wait() error {
	<-h.done
	return h.failure
}

func (h *Host) Append(ctx context.Context, payload string) (consensus.Result, error) {
	return h.doSized(ctx, appendRequest, len(payload)+56, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Append(payload, deadline)
	})
}

func (h *Host) Read(ctx context.Context, offset uint64) (consensus.Result, error) {
	return h.do(ctx, readRequest, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Read(offset, deadline)
	})
}

func (h *Host) do(ctx context.Context, kind requestKind, run action) (consensus.Result, error) {
	return h.doSized(ctx, kind, 0, run)
}
func (h *Host) doSized(ctx context.Context, kind requestKind, size int, run action) (consensus.Result, error) {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "operation").End()
	}
	ctx, cancel := context.WithTimeout(ctx, OperationTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return consensus.Result{}, err
	}
	req := request{queuedAt: time.Now(), size: size, ctx: ctx, run: run, kind: kind, reply: make(chan accepted, 1)}
	h.metrics.queuedBytes.Add(int64(size))
	select {
	case <-h.closing:
		h.metrics.queuedBytes.Add(-int64(size))
		return consensus.Result{}, consensus.ErrStopped
	case h.inbox <- req:
		depth := len(h.inbox)
		h.metrics.notePeak(depth)
		if h.appendBatchSize > 1 && depth >= h.appendBatchSize {
			select {
			case h.groupReady <- struct{}{}:
			default:
			}
		}
	default:
		h.metrics.queuedBytes.Add(-int64(size))
		if kind != readRequest {
			h.metrics.admission.WithLabelValues("rejected").Inc()
		}
		return consensus.Result{}, consensus.ErrCapacity
	}
	var admission accepted
	select {
	case admission = <-req.reply:
	case <-h.closing:
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, consensus.ErrStopped)
	case <-ctx.Done():
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, ctx.Err())
	}
	if admission.err != nil {
		return consensus.Result{}, admission.err
	}
	select {
	case result := <-admission.ticket.Done:
		return result, result.Err
	case <-ctx.Done():
		return consensus.Result{}, fmt.Errorf("%w: %w", consensus.ErrUnknown, ctx.Err())
	}
}
