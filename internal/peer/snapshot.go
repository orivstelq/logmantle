package peer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"io"
	"time"

	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/storage"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const chunkBytes = 128 << 10
const snapshotTimeout = 15 * time.Second

type Installation struct {
	Packet  consensus.Packet
	Done    chan bool
	Context context.Context
}
type snapshotAttempt struct {
	message raftpb.Message
	open    func() (*storage.SnapshotReader, error)
	id      uint64
}

type Delivery struct {
	Peer, Term, Index, Attempt uint64
	OK                         bool
}

func (t *Transport) Installations() <-chan Installation { return t.installations }
func (t *Transport) Reports() <-chan Delivery           { return t.reports }
func (t *Transport) TransferStats() (uint64, uint64, uint64) {
	return t.sent.Load(), t.received.Load(), t.failedTransfers.Load()
}
func (t *Transport) Installing() bool { return t.receiving.Load() }

func (t *Transport) transfer(ctx context.Context, r *route) {
	client := wire.NewPeerClient(r.conn)
	for {
		select {
		case <-ctx.Done():
			return
		case attempt := <-r.snapshots:
			m := attempt.message
			call, cancel := context.WithTimeout(ctx, snapshotTimeout)
			size, err := attempt.send(call, client, t.identity.ClusterID)
			cancel()
			if err != nil {
				t.drop(r)
				t.failedTransfers.Add(1)
			} else {
				t.sent.Add(uint64(size))
			}
			select {
			case <-ctx.Done():
				return
			case t.reports <- Delivery{m.To, m.Term, m.Snapshot.Metadata.Index, attempt.id, err == nil}:
			}
		}
	}
}

func (a snapshotAttempt) send(ctx context.Context, client wire.PeerClient, cluster string) (int, error) {
	if a.open == nil {
		return len(a.message.Snapshot.Data), sendSnapshot(ctx, client, cluster, a.message)
	}
	r, err := a.open()
	if err != nil {
		return 0, err
	}
	err = sendChunks(ctx, client, cluster, a.message, r, r.Size(), r.Digest())
	return r.Size(), errors.Join(err, r.Close())
}

func sendSnapshot(ctx context.Context, client wire.PeerClient, cluster string, m raftpb.Message) error {
	data := m.Snapshot.Data
	return sendChunks(ctx, client, cluster, m, bytes.NewReader(data), len(data), sha256.Sum256(data))
}

func sendChunks(ctx context.Context, client wire.PeerClient, cluster string, m raftpb.Message, r io.Reader, total int, sum [32]byte) error {
	out, err := client.Install(ctx)
	if err != nil {
		return err
	}
	snap := m.Snapshot
	for off := 0; off < total; off += chunkBytes {
		if err := ctx.Err(); err != nil {
			return err
		}
		c := &wire.SnapshotChunk{Offset: uint64(off), Data: make([]byte, min(chunkBytes, total-off))}
		if _, err := io.ReadFull(r, c.Data); err != nil {
			return err
		}
		if off == 0 {
			c.ClusterId, c.SenderId, c.DestinationId = cluster, m.From, m.To
			c.Index, c.Term, c.LeaderTerm = snap.Metadata.Index, snap.Metadata.Term, m.Term
			c.Total, c.Digest = uint64(total), sum[:]
		}
		if err := out.Send(c); err != nil {
			return err
		}
	}
	_, err = out.CloseAndRecv()
	return err
}

// Receive exactly one bounded image. The RPC waits for the owner to finish
// its Ready and publication barriers. It cannot grant replication credit.
func (t *Transport) Install(in wire.Peer_InstallServer) error {
	ctx := in.Context()
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > snapshotTimeout+time.Second {
		return status.Error(codes.InvalidArgument, "bounded deadline required")
	}
	if !t.receiving.CompareAndSwap(false, true) {
		return status.Error(codes.ResourceExhausted, "snapshot busy")
	}
	defer t.receiving.Store(false)
	first, err := in.Recv()
	if err != nil {
		return err
	}
	state, ok := rpcbound.TLSState(ctx)
	id := first.SenderId
	if !ok || first.ClusterId != t.identity.ClusterID || id < 1 || id > 3 || id == t.identity.NodeID || first.DestinationId != t.identity.NodeID ||
		!secure.DNSIdentity(state.PeerCertificates[0], secure.PeerName(t.identity.ClusterID, id), x509.ExtKeyUsageClientAuth) {
		return status.Error(codes.PermissionDenied, "invalid snapshot identity")
	}
	invalid := status.Error(codes.InvalidArgument, "invalid snapshot frame")
	if first.Total == 0 || first.Total > limits.SnapshotBytes || len(first.Digest) != 32 {
		return invalid
	}
	data := make([]byte, 0, int(first.Total))
	c := first
	for {
		if c.Offset != uint64(len(data)) || len(c.Data) != min(chunkBytes, int(first.Total)-len(data)) || len(c.ProtoReflect().GetUnknown()) != 0 {
			return invalid
		}
		if c != first && (c.SenderId != 0 || c.DestinationId != 0 || c.ClusterId != "" || c.Total != 0 || c.LeaderTerm != 0 || c.Term != 0 || c.Index != 0 || len(c.Digest) != 0) {
			return invalid
		}
		data = append(data, c.Data...)
		t.received.Add(uint64(len(c.Data)))
		c, err = in.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if len(data) == int(first.Total) {
			return invalid
		}
	}
	if len(data) != int(first.Total) || sha256.Sum256(data) != [32]byte(first.Digest) {
		return invalid
	}
	snap := &raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: first.Index, Term: first.Term, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
	packet := consensus.Packet{ClusterID: first.ClusterId, Message: raftpb.Message{From: id, To: first.DestinationId, Term: first.LeaderTerm, Type: raftpb.MsgSnap, Snapshot: snap}}
	if consensus.ValidatePacket(packet, t.identity) != nil {
		return invalid
	}
	ticket := Installation{Packet: packet, Context: ctx, Done: make(chan bool, 1)}
	select {
	case t.installations <- ticket:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case ok := <-ticket.Done:
		if !ok {
			return status.Error(codes.FailedPrecondition, "snapshot stale or rejected")
		}
		return in.SendAndClose(&wire.PeerAccepted{})
	}
}
