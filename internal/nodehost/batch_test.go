package nodehost

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/testkit"
)

func TestAppendBatchBoundAndSnapshot(t *testing.T) {
	for _, tc := range []struct{ limit, queued int }{
		{1, 3}, {3, 6}, {8, 0}, {8, 2}, {8, 9},
	} {
		queued := tc.queued
		h := &Host{appendBatchSize: tc.limit, metrics: newMetrics(), inbox: make(chan request, queued+1)}
		start := time.Now()
		clients := make(map[uint64]context.Context)
		next := 0
		makeRequest := func(i int) request {
			ctx, cancel := context.WithDeadline(t.Context(), start.Add(time.Second+time.Duration(i)*time.Millisecond))
			t.Cleanup(cancel)
			return request{kind: appendRequest, ctx: ctx, reply: make(chan accepted, 1),
				run: func(_ *consensus.Node, deadline uint64) (consensus.Ticket, error) {
					if next != i || deadline != uint64(1001+i) {
						t.Fatalf("request %d at position %d with deadline %d", i, next, deadline)
					}
					next++
					if i == 0 {
						// This arrival must wait even when the batch has space.
						h.inbox <- request{kind: appendRequest, ctx: ctx}
					}
					return consensus.Ticket{ID: uint64(i + 1)}, nil
				}}
		}
		for i := 1; i <= queued; i++ {
			h.inbox <- makeRequest(i)
		}
		if err := h.admitBatch(t.Context(), &consensus.Node{}, makeRequest(0), start, clients); err != nil {
			t.Fatal(err)
		}
		want := min(tc.limit, queued+1)
		if next != want || len(clients) != want || len(h.inbox) != queued+2-want {
			t.Fatalf("queued %d: ran %d, tracking %d, remaining %d", queued, next, len(clients), len(h.inbox))
		}
	}
}

func TestNetworkQueuedAppends(t *testing.T) {
	t.Run("omitted", func(t *testing.T) { testQueuedAppends(t, nil) })
	t.Run("single", func(t *testing.T) { testQueuedAppends(t, new(1)) })
	t.Run("enabled", func(t *testing.T) { testQueuedAppends(t, new(8)) })
}

func testQueuedAppends(t *testing.T, size *int) {
	cfgs, _ := testkit.Configs(t, "queued-appends")
	var nodes []*Host
	for _, cfg := range cfgs[1:] {
		cfg.Runtime.AppendBatchSize = size
		if err := Initialize(cfg); err != nil {
			t.Fatal(err)
		}
		h, err := Start(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			h.Stop()
			if err := h.Wait(); err != nil {
				t.Error(err)
			}
		})
		nodes = append(nodes, h)
	}
	var leader *Host
	wait(t, func() bool {
		for _, h := range nodes {
			if s := h.Status(); s.IsLeader && s.Commit >= 4 {
				leader = h
				return true
			}
		}
		return false
	})
	ctx, cancel := context.WithTimeout(t.Context(), OperationTimeout)
	defer cancel()
	expired, stop := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer stop()
	var first, proposed uint64
	produce := func(seq uint64) action {
		return func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
			if first == 0 {
				first = n.Status().Last
			}
			wantLast := first
			if size != nil && *size == 1 {
				wantLast += proposed
			}
			if got := n.Status().Last; got != wantLast {
				t.Errorf("before proposal %d, durable index %d, want %d", proposed+1, got, wantLast)
			}
			proposed++
			return n.Produce("actor", "writer", seq, []byte("payload"), deadline)
		}
	}
	requests := []request{
		{ctx: ctx, kind: appendRequest, run: produce(1)},
		{ctx: expired, kind: appendRequest, run: produce(2)},
		{ctx: ctx, kind: appendRequest, run: produce(1)},
		{ctx: ctx, kind: appendRequest, run: produce(2)},
		{ctx: ctx, kind: readRequest, run: func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
			if n.Status().Last != first+3 {
				t.Error("read admitted before draining appends")
			}
			return n.Read(1, deadline)
		}},
		{ctx: ctx, kind: appendRequest, run: func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
			return n.Append("legacy", deadline)
		}},
		{ctx: ctx, kind: checkpointRequest, run: func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
			if n.Status().Last != first+4 {
				t.Error("checkpoint admitted before draining legacy append")
			}
			return n.CommitCheckpoint("actor", "group", 3, deadline)
		}},
	}
	for i := range requests {
		requests[i].reply = make(chan accepted, 1)
	}
	// Enqueue from the owner so scheduling cannot split the input burst.
	leader.inbox <- request{ctx: ctx, reply: make(chan accepted, 1), run: func(*consensus.Node, uint64) (consensus.Ticket, error) {
		for _, req := range requests {
			leader.inbox <- req
		}
		return consensus.Ticket{}, consensus.ErrInvalid
	}}
	for i, req := range requests {
		var a accepted
		select {
		case a = <-req.reply:
		case <-ctx.Done():
			t.Fatalf("admission %d: %v", i, ctx.Err())
		}
		if i == 1 {
			if !errors.Is(a.err, context.DeadlineExceeded) {
				t.Fatalf("expired request: %v", a.err)
			}
			continue
		}
		if a.err != nil {
			t.Fatalf("admission %d: %v", i, a.err)
		}
		select {
		case r := <-a.ticket.Done:
			want := []uint64{1, 0, 1, 2, 1, 3, 3}
			if r.Err != nil || r.Offset != want[i] || r.Duplicate != (i == 2) || r.Index == 0 || r.Applied < r.Index {
				t.Fatalf("receipt %d: %+v", i, r)
			}
		case <-ctx.Done():
			t.Fatalf("receipt %d: %v", i, ctx.Err())
		}
	}
}
