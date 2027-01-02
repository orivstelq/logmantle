package nodehost

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/orivstelq/logmantle/internal/config"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/peer"
	"github.com/orivstelq/logmantle/internal/rpcbound"
	"github.com/orivstelq/logmantle/internal/secure"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type streamServer struct {
	operator   string
	backupSlot chan struct{}
	wire.UnimplementedStreamServer
	cluster  string
	host     *Host
	server   *grpc.Server
	listener net.Listener
	failure  chan error
	done     chan struct{}
}

func prepareStream(id config.Config, r config.Runtime, transport *peer.Transport) (*streamServer, error) {
	if r.ClientTLS == nil {
		return nil, nil
	}
	material, err := secure.Load(*r.ClientTLS)
	if err != nil {
		return nil, err
	}
	if !transport.SeparateAuthority(material) {
		return nil, errors.New("stream and peer trust roots must use distinct keys")
	}
	name := secure.StreamServerName(id.ClusterID, id.NodeID)
	if !secure.DNSIdentity(material.Certificate.Leaf, name, x509.ExtKeyUsageServerAuth) {
		return nil, errors.New("stream listener certificate identity does not match the configured voter")
	}
	if err := material.VerifyLocal(name, x509.ExtKeyUsageServerAuth); err != nil {
		return nil, err
	}
	l, err := net.Listen("tcp", r.ClientListen)
	if err != nil {
		return nil, fmt.Errorf("bind stream listener: %w", err)
	}
	tlsConfig := material.Server()
	tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
		actor, ok := secure.StreamPrincipal(state.PeerCertificates[0], id.ClusterID)
		if !ok || !consensus.ValidPrincipal(actor) {
			return errors.New("invalid stream client certificate identity")
		}
		return nil
	}
	s := &streamServer{operator: r.OperatorPrincipal, backupSlot: make(chan struct{}, 1),
		cluster: id.ClusterID, listener: rpcbound.Limit(l, r.ClientConnections),
		server:  rpcbound.Server(tlsConfig, consensus.MaxStreamPayload+256, consensus.MaxFetchBytes, 8),
		failure: make(chan error, 1),
	}
	wire.RegisterStreamServer(s.server, s)
	return s, nil
}

func (s *streamServer) start(h *Host) {
	if s == nil {
		return
	}
	s.host = h
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.server.Serve(s.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			s.failure <- err
		}
	}()
}

func (s *streamServer) close() {
	if s == nil {
		return
	}
	if s.done == nil {
		s.server.Stop()
		s.listener.Close()
		return
	}
	graceful := make(chan struct{})
	go func() { s.server.GracefulStop(); close(graceful) }()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-graceful:
	case <-timer.C:
		s.server.Stop()
		<-graceful
	}
	<-s.done
}

func (s *streamServer) failures() <-chan error {
	if s == nil {
		return nil
	}
	return s.failure
}

func (s *streamServer) actor(ctx context.Context) (string, error) {
	state, ok := rpcbound.TLSState(ctx)
	if ok {
		actor, ok := secure.StreamPrincipal(state.PeerCertificates[0], s.cluster)
		if ok && consensus.ValidPrincipal(actor) {
			return actor, nil
		}
	}
	return "", status.Error(codes.Unauthenticated, "stream client authentication required")
}

func (s *streamServer) Append(ctx context.Context, req *wire.AppendRequest) (*wire.AppendReply, error) {
	actor, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	r, err := s.host.doSized(ctx, appendRequest, len(req.Payload)+256, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Produce(actor, req.Producer, req.Sequence, req.Payload, deadline)
	})
	s.host.metrics.observe("append", true, started, r, err)
	if err != nil {
		return nil, s.classify(err, true)
	}
	return &wire.AppendReply{Offset: r.Offset, Duplicate: r.Duplicate}, nil
}

func (s *streamServer) LookupReceipt(ctx context.Context, req *wire.AppendRequest) (*wire.AppendReply, error) {
	actor, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	r, err := s.host.do(ctx, readRequest, func(n *consensus.Node, d uint64) (consensus.Ticket, error) {
		return n.LookupReceipt(actor, req.Producer, req.Sequence, req.Payload, d)
	})
	s.host.metrics.observe("receipt", false, started, r, err)
	if err != nil {
		return nil, s.classify(err, false)
	}
	return &wire.AppendReply{Offset: r.Offset, Duplicate: true}, nil
}

func (s *streamServer) Fetch(ctx context.Context, req *wire.FetchRequest) (*wire.FetchReply, error) {
	if _, err := s.actor(ctx); err != nil {
		return nil, err
	}
	count, bytes := req.MaxRecords, req.MaxBytes
	if count == 0 {
		count = 64
	}
	if bytes == 0 {
		bytes = consensus.MaxFetchBytes
	}
	started := time.Now()
	r, err := s.host.do(ctx, readRequest, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.Fetch(req.Offset, int(count), int(bytes), deadline)
	})
	s.host.metrics.observe("fetch", false, started, r, err)
	if err != nil {
		return nil, s.classify(err, false)
	}
	return r.Page, nil
}

func (s *streamServer) CommitCheckpoint(ctx context.Context, req *wire.CommitCheckpointRequest) (*wire.CheckpointReply, error) {
	actor, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	r, err := s.host.do(ctx, checkpointRequest, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.CommitCheckpoint(actor, req.Group, req.Offset, deadline)
	})
	s.host.metrics.observe("checkpoint_commit", true, started, r, err)
	if err != nil {
		return nil, s.classify(err, true)
	}
	return &wire.CheckpointReply{Offset: r.Offset}, nil
}

func (s *streamServer) ReadCheckpoint(ctx context.Context, req *wire.ReadCheckpointRequest) (*wire.CheckpointReply, error) {
	actor, err := s.actor(ctx)
	if err != nil {
		return nil, err
	}
	started := time.Now()
	r, err := s.host.do(ctx, readRequest, func(n *consensus.Node, deadline uint64) (consensus.Ticket, error) {
		return n.ReadCheckpoint(actor, req.Group, deadline)
	})
	s.host.metrics.observe("checkpoint_read", false, started, r, err)
	if err != nil {
		return nil, s.classify(err, false)
	}
	return &wire.CheckpointReply{Offset: r.Offset}, nil
}

func (s *streamServer) classify(err error, mutation bool) error {
	kind, code, message := "unavailable", codes.Unavailable, "node unavailable"
	var leader, first, high uint64
	var expired *consensus.OffsetExpired
	switch {
	case errors.Is(err, consensus.ErrUnknown) && mutation:
		kind, code, message = "unknown_mutation", codes.Unavailable, "mutation outcome unknown"
	case errors.Is(err, consensus.ErrNotLeader):
		kind, code, message = "not_leader", codes.FailedPrecondition, "target is not the leader"
		leader = s.host.Status().Leader
	case errors.Is(err, consensus.ErrReadNotReady), errors.Is(err, consensus.ErrUnknown), errors.Is(err, context.DeadlineExceeded), errors.Is(err, consensus.ErrDeadline):
		kind, code, message = "quorum_unavailable", codes.Unavailable, "operation deadline or quorum barrier unavailable"
	case errors.Is(err, consensus.ErrInvalid):
		kind, code, message = "invalid_request", codes.InvalidArgument, "invalid stream request"
	case errors.Is(err, consensus.ErrCapacity), errors.Is(err, consensus.ErrPageBytes):
		kind, code, message = "resource_exhausted", codes.ResourceExhausted, "stream, operation or response limit reached"
	case errors.Is(err, consensus.ErrReceiptUnknown):
		kind, code, message = "receipt_unknown", codes.NotFound, "sequence not observed at read barrier"
	case errors.Is(err, consensus.ErrReceiptExpired):
		kind, code, message = "receipt_expired", codes.OutOfRange, "latest sequence supersedes requested receipt"
	case errors.Is(err, consensus.ErrSequence):
		kind, code, message = "sequence_rejected", codes.FailedPrecondition, "producer sequence rejected"
	case errors.Is(err, consensus.ErrConflict):
		kind, code, message = "retry_conflict", codes.AlreadyExists, "retry payload does not match"
	case errors.Is(err, consensus.ErrCheckpoint):
		kind, code, message = "checkpoint_rejected", codes.FailedPrecondition, "checkpoint regresses or exceeds the stream"
	case errors.As(err, &expired):
		first, high = expired.First, expired.High
		kind, code, message = "offset_expired", codes.OutOfRange, expired.Error()
	case errors.Is(err, consensus.ErrOffset):
		kind, code, message = "offset_out_of_range", codes.OutOfRange, "fetch offset beyond stream boundary"
	}
	summary := status.New(code, message)
	detailed, _ := summary.WithDetails(&wire.FailureDetail{Classification: kind, LeaderId: leader, FirstReadableOffset: first, HighWater: high})
	if detailed != nil {
		return detailed.Err()
	}
	return summary.Err()
}

func (s *streamServer) authorizeOperator(ctx context.Context) (string, error) {
	actor, err := s.actor(ctx)
	if err != nil {
		return "", err
	}
	if actor != s.operator {
		return "", status.Error(codes.PermissionDenied, "operator principal required")
	}
	return actor, nil
}

func (s *streamServer) SetRetention(ctx context.Context, req *wire.RetentionRequest) (*wire.RetentionReply, error) {
	actor, err := s.authorizeOperator(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.host.do(ctx, checkpointRequest, func(n *consensus.Node, d uint64) (consensus.Ticket, error) {
		return n.SetRetention(actor, req.MaxEvents, req.MaxBytes, d)
	})
	if err != nil {
		return nil, s.classify(err, true)
	}
	return &wire.RetentionReply{FirstReadableOffset: r.Offset, HighWater: r.High}, nil
}

func (s *streamServer) Backup(_ *wire.BackupRequest, out wire.Stream_BackupServer) error {
	ctx := out.Context()
	if _, err := s.authorizeOperator(ctx); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); !ok || time.Until(d) > 31*time.Second {
		return status.Error(codes.InvalidArgument, "backup deadline required (at most 30s)")
	}
	select {
	case s.backupSlot <- struct{}{}:
		defer func() { <-s.backupSlot }()
	default:
		return status.Error(codes.ResourceExhausted, "backup already running")
	}
	var point consensus.BackupStream
	defer point.Close()
	r, err := s.host.do(ctx, readRequest, func(n *consensus.Node, d uint64) (consensus.Ticket, error) { return n.BeginBackup(&point, d) })
	if err != nil {
		return s.classify(err, false)
	}
	if len(r.Image) == 0 {
		err := point.Send(func(off, total int, data []byte) error {
			return out.Send(&wire.BackupChunk{Offset: uint64(off), Total: uint64(total), Data: data})
		})
		if err = errors.Join(err, point.Close()); err != nil {
			return status.Error(codes.Internal, "backup stream failed")
		}
		return nil
	}
	for off := 0; off < len(r.Image); off += 128 << 10 {
		if err = out.Send(&wire.BackupChunk{Offset: uint64(off), Total: uint64(len(r.Image)), Data: r.Image[off:min(off+(128<<10), len(r.Image))]}); err != nil {
			return err
		}
	}
	return nil
}
