package consensus

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime/trace"

	"github.com/orivstelq/logmantle/internal/limits"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

// Drain finishes each accepted Ready before obtaining the next. It stops at
// the first failing boundary and never advances an incompletely handled batch.
func (n *Node) Drain() error {
	// A single commit can expose a whole previous-term suffix. Application
	// batches advance a strictly increasing index within the bounded suffix.
	// Bound the remaining work separately so a long replay cannot trip the
	// guard against a RawNode that repeatedly signals Ready without applying.
	const maxNonApplyingBatches = 128
	nonApplying := 0
	for {
		if err := n.health(); err != nil {
			return err
		}
		n.reconcileLeadership()
		if !n.raw.HasReady() {
			n.queuedEntries, n.queuedBytes = 0, 0
			if n.options.V2 {
				if err := n.maybeCompact(); err != nil {
					return n.stop(err)
				}
			}
			return nil
		}
		batch := n.raw.Ready()
		if len(batch.CommittedEntries) == 0 {
			nonApplying++
			if nonApplying > maxNonApplyingBatches {
				return n.stop(errors.New("too many non-applying Ready batches in one turn"))
			}
		}
		if err := n.handleReady(batch); err != nil {
			return n.stop(err)
		}
		n.raw.Advance(batch)
	}
}

func (n *Node) handleReady(batch raft.Ready) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "Ready").End()
	}
	if !raft.IsEmptySnap(batch.Snapshot) {
		if !n.options.V2 {
			return ErrSnapshot
		}
		var state streamState
		var err error
		if n.options.Extended {
			if n.staged == nil || !n.staged.matches(batch.Snapshot) {
				return ErrSnapshot
			}
			state = n.staged.im.state
			err = n.disk.InstallStream(batch.Snapshot.Metadata, batch.Entries, batch.HardState, n.staged.source(n.staged.im.cluster))
		} else {
			state, err = validateStateSnapshot(batch.Snapshot, n.options.Identity.ClusterID)
			if err == nil {
				err = n.disk.Install(batch.Snapshot, batch.Entries, batch.HardState)
			}
		}
		if err != nil {
			return fmt.Errorf("install snapshot: %w", err)
		}
		published := batch.Snapshot
		if n.options.Packed {
			published.Data = nil
		}
		if err = n.view.ApplySnapshot(published); err != nil {
			return err
		}
		if err = n.view.publish(batch.Entries, batch.HardState); err != nil {
			return err
		}
		state.evictions = n.stream.evictions
		n.stream, n.applied = state, batch.Snapshot.Metadata.Index
		n.movePayloads(n.applied)
		if err = n.boundary(AfterPersist); err != nil {
			return err
		}
	} else if len(batch.Entries) != 0 || !raft.IsEmptyHardState(batch.HardState) {
		if err := n.disk.Save(batch.Entries, batch.HardState); err != nil {
			return fmt.Errorf("persist Ready: %w", err)
		}
		if err := n.view.publish(batch.Entries, batch.HardState); err != nil {
			return err
		}
		if err := n.boundary(AfterPersist); err != nil {
			return err
		}
	}
	n.noteElection(batch)
	for _, message := range batch.Messages {
		if message.Type == raftpb.MsgSnap {
			if message.Snapshot == nil || !n.options.V2 || !voter(message.To) {
				return ErrSnapshot
			}
			if _, streamed := n.options.Transport.(streamTransport); n.options.Packed && !streamed {
				// Resolve metadata outside RawNode, after dependent persistence.
				// Hand the transport owned portable bytes, never local paths.
				snap, err := n.disk.Snapshot()
				if err != nil {
					return err
				}
				meta := message.Snapshot.Metadata
				if meta.Index != snap.Metadata.Index || meta.Term != snap.Metadata.Term ||
					meta.ConfState.Equivalent(snap.Metadata.ConfState) != nil {
					return ErrSnapshot
				}
				message.Snapshot = &snap
			}
		} else if message.Snapshot != nil || message.Size() > limits.MessageBytes || !voter(message.To) {
			return errors.New("outbound message exceeds Raft bounds")
		}
		packet := Packet{ClusterID: n.options.Identity.ClusterID, Message: message}
		if err := n.dispatch(packet); err != nil {
			if !errors.Is(err, ErrDelivery) {
				return fmt.Errorf("release durable Raft message: %w", err)
			}
			if message.Type == raftpb.MsgSnap {
				n.raw.ReportSnapshot(message.To, raft.SnapshotFailure)
			}
		}
	}
	commit := n.disk.HardState().Commit
	if trace.IsEnabled() {
		trace.Logf(context.Background(), "durable", "voter=%d commit=%d", n.options.Identity.NodeID, commit)
	}
	for _, state := range batch.ReadStates {
		if err := n.noteReadState(state, commit); err != nil {
			return err
		}
	}
	for _, e := range batch.CommittedEntries {
		if e.Index > commit {
			return fmt.Errorf("apply index %d exceeds durable commit %d", e.Index, commit)
		}
		if err := n.apply(e, true); err != nil {
			return err
		}
	}
	if len(batch.CommittedEntries) != 0 {
		if err := n.boundary(AfterApply); err != nil {
			return err
		}
	}
	n.resolve()
	return n.health()
}

func (n *Node) boundary(phase Phase) error {
	if n.options.Boundary == nil {
		return nil
	}
	if err := n.options.Boundary(phase, n.Status()); err != nil {
		return fmt.Errorf("Ready phase %d: %w", phase, err)
	}
	return nil
}

func (n *Node) noteReadState(state raft.ReadState, commit uint64) error {
	if len(state.RequestCtx) != 16 {
		return errors.New("unexpected ReadIndex context")
	}
	term := binary.BigEndian.Uint64(state.RequestCtx[:8])
	id := binary.BigEndian.Uint64(state.RequestCtx[8:])
	op := n.operations[id]
	if op == nil || !op.read || op.term != term {
		return nil
	}
	if state.Index == 0 || state.Index > commit || op.index != 0 && state.Index != op.index {
		return errors.New("invalid ReadIndex barrier")
	}
	op.index = state.Index
	return nil
}

func (n *Node) apply(e raftpb.Entry, live bool) error {
	if trace.IsEnabled() {
		defer trace.StartRegion(context.Background(), "apply").End()
	}
	if e.Index != n.applied+1 {
		return fmt.Errorf("apply index %d after index %d", e.Index, n.applied)
	}
	switch {
	case e.Index <= 3:
		change, err := bootstrapChange(e, n.options.Identity.ClusterID)
		if err != nil {
			return err
		}
		if live {
			n.raw.ApplyConfChange(change)
		}
	case e.Type != raftpb.EntryNormal:
		return fmt.Errorf("unsupported committed membership entry at %d", e.Index)
	case len(e.Data) != 0:
		voter, request, result, err := n.stream.applyData(e)
		if err != nil {
			return fmt.Errorf("apply index %d: %w", e.Index, err)
		}
		op := n.operations[request]
		if voter == n.options.Identity.NodeID && op != nil && !op.read && op.term == e.Term {
			op.index, op.result = e.Index, result
		}
	}
	n.applied = e.Index
	return nil
}
