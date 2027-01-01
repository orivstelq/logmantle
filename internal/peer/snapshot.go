package peer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"errors"
	"io"
	"os"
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
	File    io.ReaderAt
	Size    int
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
			size, err := attempt.send(call, client, t.wireCluster())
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
func (t *Transport) StagingBytes() uint64 { return t.staging.Load() }

// A slash cannot occur in a cluster name. A mixed-mode peer is rejected
// even on the first heartbeat, before a retention change can commit.
func (t *Transport) wireCluster() string {
	if t.extended {
		return "LMS3/" + t.identity.ClusterID
	}
	return t.identity.ClusterID
}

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
	if !ok || first.ClusterId != t.wireCluster() || id < 1 || id > 3 || id == t.identity.NodeID || first.DestinationId != t.identity.NodeID ||
		!secure.DNSIdentity(state.PeerCertificates[0], secure.PeerName(t.identity.ClusterID, id), x509.ExtKeyUsageClientAuth) {
		return status.Error(codes.PermissionDenied, "invalid snapshot identity")
	}
	invalid := status.Error(codes.InvalidArgument, "invalid snapshot frame")
	limit := limits.SnapshotBytes
	if t.extended {
		limit = limits.ExtendedImage
	}
	if first.Total == 0 || first.Total > uint64(limit) || len(first.Digest) != 32 {
		return invalid
	}
	var file *os.File
	var data []byte
	if t.extended {
		file, err = os.CreateTemp("", "logmantle-incoming-*")
		if err != nil {
			return status.Error(codes.ResourceExhausted, "snapshot staging unavailable")
		}
		defer file.Close()
		// Only the open descriptor owns this scratch file. Neither a
		// crash nor a timed out peer leaves a named staging generation.
		if err = os.Remove(file.Name()); err != nil {
			return status.Error(codes.Internal, "cannot isolate staging")
		}
	} else {
		data = make([]byte, 0, int(first.Total))
	}
	h := sha256.New()
	received := 0
	c := first
	for {
		if c.Offset != uint64(received) || len(c.Data) != min(chunkBytes, int(first.Total)-received) || len(c.ProtoReflect().GetUnknown()) != 0 {
			return invalid
		}
		if c != first && (c.SenderId != 0 || c.DestinationId != 0 || c.ClusterId != "" || c.Total != 0 || c.LeaderTerm != 0 || c.Term != 0 || c.Index != 0 || len(c.Digest) != 0) {
			return invalid
		}
		if file != nil {
			count, err := file.Write(c.Data)
			t.staging.Add(uint64(count))
			if err != nil || count != len(c.Data) {
				return status.Error(codes.ResourceExhausted, "cannot stage snapshot")
			}
		} else {
			data = append(data, c.Data...)
		}
		h.Write(c.Data)
		received += len(c.Data)
		t.received.Add(uint64(len(c.Data)))
		c, err = in.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if received == int(first.Total) {
			return invalid
		}
	}
	if received != int(first.Total) || [32]byte(h.Sum(nil)) != [32]byte(first.Digest) {
		return invalid
	}
	if file != nil {
		data = h.Sum(nil)
	}
	snap := &raftpb.Snapshot{Data: data, Metadata: raftpb.SnapshotMetadata{Index: first.Index, Term: first.Term, ConfState: raftpb.ConfState{Voters: []uint64{1, 2, 3}}}}
	packet := consensus.Packet{ClusterID: t.identity.ClusterID, Message: raftpb.Message{From: id, To: first.DestinationId, Term: first.LeaderTerm, Type: raftpb.MsgSnap, Snapshot: snap}}
	if consensus.ValidatePacket(packet, t.identity) != nil {
		return invalid
	}
	ticket := Installation{Packet: packet, Context: ctx, Done: make(chan bool, 1)}
	if file != nil {
		ticket.File, ticket.Size = file, received
	}
	select {
	case t.installations <- ticket:
	case <-ctx.Done():
		return ctx.Err()
	}
	// The unbuffered handoff transferred a borrow to the owner.
	// Cancellation cannot close a file under InstallStaged.
	done := ctx.Done()
	if file != nil {
		done = nil
	}
	select {
	case <-done:
		return ctx.Err()
	case ok := <-ticket.Done:
		if !ok {
			return status.Error(codes.FailedPrecondition, "snapshot stale or rejected")
		}
		return in.SendAndClose(&wire.PeerAccepted{})
	}
}
