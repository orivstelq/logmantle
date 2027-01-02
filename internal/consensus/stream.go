package consensus

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/orivstelq/logmantle/internal/limits"
	"github.com/orivstelq/logmantle/internal/wire"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	MaxStreamPayload = limits.PayloadBytes - 256
	MaxProducers     = 1024
	MaxCheckpoints   = 1024
	MaxFetchRecords  = 128
	MaxFetchBytes    = 256 << 10
)

var (
	ErrReceiptUnknown = errors.New("no matching committed sequence yet")
	ErrReceiptExpired = errors.New("receipt superseded by a later sequence")
	ErrSequence       = errors.New("producer sequence is outside the supported next or retry window")
	ErrConflict       = errors.New("producer retry payload differs from the original event")
	ErrCheckpoint     = errors.New("checkpoint regresses or exceeds the stream boundary")
	ErrOffset         = errors.New("fetch offset exceeds the stream boundary")
	ErrPageBytes      = errors.New("fetch byte limit cannot hold the first event")
)

type streamKey struct{ actor, id string }
type producerState struct {
	sequence, offset uint64
	size             int
	digest           [32]byte
}

func (p producerState) matches(payload []byte) bool {
	return p.size == len(payload) && p.digest == sha256.Sum256(payload)
}

// LookupReceipt never proposes work, even if no receipt exists at the barrier.
func (n *Node) LookupReceipt(actor, producer string, seq uint64, payload []byte, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(producer, 64) || seq == 0 || len(payload) > MaxStreamPayload {
		return Ticket{}, ErrInvalid
	}
	size, digest := len(payload), sha256.Sum256(payload)
	return n.readBarrier(deadline, func() Result {
		p := n.stream.producers[streamKey{actor, producer}]
		switch {
		case seq > p.sequence:
			return Result{Err: ErrReceiptUnknown}
		case seq < p.sequence:
			return Result{Err: ErrReceiptExpired}
		case p.size != size || p.digest != digest:
			return Result{Err: ErrConflict}
		default:
			return Result{Found: true, Duplicate: true, Offset: p.offset}
		}
	})
}

type streamState struct {
	extended                     bool
	backing                      *payloadIndex
	evictions                    uint64
	expired, maxEvents, maxBytes uint64
	bytes                        int
	events                       []Event
	producers                    map[streamKey]producerState
	checkpoints                  map[streamKey]uint64
}

func ValidPrincipal(s string) bool {
	return validIdentifier(s, 48) && s[len(s)-1] != '-'
}

func validIdentifier(s string, maxSize int) bool {
	if len(s) == 0 || len(s) > maxSize {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

func retentionLimit(extended bool) int {
	if extended {
		return limits.ExtendedRetention
	}
	return limits.StorageBytes
}

func encodeMutation(cmd *wire.MutationV1) ([]byte, error) {
	return encodeFor(cmd, false)
}

func encodeFor(cmd *wire.MutationV1, extended bool) ([]byte, error) {
	if err := validateFor(cmd, extended); err != nil {
		return nil, err
	}
	return proto.MarshalOptions{Deterministic: true}.MarshalAppend([]byte{0, 1}, cmd)
}

func decodeMutation(data []byte) (*wire.MutationV1, error) {
	return decodeFor(data, false)
}

func decodeFor(data []byte, extended bool) (*wire.MutationV1, error) {
	if len(data) < 3 || len(data) > limits.PayloadBytes || data[0] != 0 || data[1] != 1 {
		return nil, errors.New("unsupported replicated command version")
	}
	cmd := new(wire.MutationV1)
	options := proto.UnmarshalOptions{DiscardUnknown: true, RecursionLimit: 4}
	if err := options.Unmarshal(data[2:], cmd); err != nil {
		return nil, fmt.Errorf("decode stream command: %w", err)
	}
	if err := validateFor(cmd, extended); err != nil {
		return nil, err
	}
	if err := canonical(data, cmd); err != nil {
		return nil, err
	}
	return cmd, nil
}

// A decoded command owns its payload. Only the temporary deterministic
// re-encoding may use these buffers. Never wait for a free buffer or
// retain more than two per process, even after a burst of large writes.
var canonicalBuffers = make(chan *[limits.PayloadBytes]byte, 2)

func canonical(data []byte, cmd *wire.MutationV1) error {
	var scratch *[limits.PayloadBytes]byte
	var dst []byte
	if len(data) >= 4096 {
		select {
		case scratch = <-canonicalBuffers:
		default:
			scratch = new([limits.PayloadBytes]byte)
		}
		dst = scratch[:0]
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.MarshalAppend(append(dst, 0, 1), cmd)
	if err == nil && !bytes.Equal(data, encoded) {
		err = errors.New("noncanonical stream command")
	}
	if scratch != nil {
		clear(scratch[:])
		select {
		case canonicalBuffers <- scratch:
		default:
		}
	}
	return err
}

func validateMutation(cmd *wire.MutationV1) error {
	return validateFor(cmd, false)
}

func validateFor(cmd *wire.MutationV1, extended bool) error {
	if !voter(cmd.Voter) || cmd.Request == 0 || !ValidPrincipal(cmd.Principal) {
		return ErrInvalid
	}
	switch op := cmd.Operation.(type) {
	case *wire.MutationV1_Append:
		if a := op.Append; a != nil && validIdentifier(a.Producer, 64) && a.Sequence != 0 && len(a.Payload) <= MaxStreamPayload {
			return nil
		}
	case *wire.MutationV1_Retention:
		if p := op.Retention; p != nil && p.MaxEvents <= limits.Entries && p.MaxBytes <= uint64(retentionLimit(extended)) {
			return nil
		}
	case *wire.MutationV1_Checkpoint:
		if c := op.Checkpoint; c != nil && validIdentifier(c.Group, 64) {
			return nil
		}
	}
	return ErrInvalid
}

// OffsetExpired reports the readable interval at the rejected fetch barrier.
type OffsetExpired struct{ First, High uint64 }

func (e *OffsetExpired) Error() string {
	return fmt.Sprintf("offset expired, first readable %d, high water %d", e.First, e.High)
}
func (s *streamState) first() uint64 { return s.expired + 1 }
func (s *streamState) high() uint64  { return s.expired + uint64(len(s.events)) }
func (s *streamState) overPolicy() bool {
	return s.maxEvents > 0 && uint64(len(s.events)) > s.maxEvents || s.maxBytes > 0 && uint64(s.bytes) > s.maxBytes
}
func (s *streamState) canAppend(size int) bool {
	// A single configured limit can evict enough data to fit the other
	// hard ceiling. Check the prospective suffix before rejecting it.
	count, total := len(s.events)+1, s.bytes+size
	if count <= limits.Entries && total <= retentionLimit(s.extended) {
		return true
	}
	if s.maxBytes != 0 && uint64(total) > s.maxBytes {
		return true
	}
	if s.maxEvents != 0 && uint64(count) > s.maxEvents && len(s.events) > 0 {
		return total-s.payloadSize(s.events[0]) <= retentionLimit(s.extended)
	}
	return false
}
func (s *streamState) trim() {
	for s.overPolicy() {
		s.bytes -= s.payloadSize(s.events[0])
		if s.backing != nil {
			delete(s.backing.locations, s.events[0].Index)
		}
		s.events[0] = Event{}
		s.events = s.events[1:]
		s.expired++
	}
}

func (s *streamState) addEvent(index uint64, payload string) Result {
	if !s.canAppend(len(payload)) {
		return Result{Index: index, Err: ErrCapacity}
	}
	s.bytes += len(payload)
	s.events = append(s.events, Event{Index: index, Payload: payload})
	s.trim()
	return Result{Offset: s.high(), Payload: payload, Found: true, Index: index}
}

func (s *streamState) apply(index uint64, cmd *wire.MutationV1) Result {
	if p := cmd.GetRetention(); p != nil {
		s.maxEvents, s.maxBytes = p.MaxEvents, p.MaxBytes
		s.trim()
		return Result{Index: index, Offset: s.first(), High: s.high()}
	}
	if a := cmd.GetAppend(); a != nil {
		key := streamKey{cmd.Principal, a.Producer}
		prior, existing := s.producers[key]
		if existing && a.Sequence == prior.sequence {
			if !prior.matches(a.Payload) {
				return Result{Err: ErrConflict, Index: index}
			}
			return Result{Offset: prior.offset, Payload: string(a.Payload), Found: true, Index: index, Duplicate: true}
		}
		if a.Sequence != prior.sequence+1 {
			return Result{Err: ErrSequence, Index: index}
		}
		if !existing && len(s.producers) >= MaxProducers {
			return Result{Err: ErrCapacity, Index: index}
		}
		if s.producers == nil {
			s.producers = make(map[streamKey]producerState)
		}
		result := s.addEvent(index, string(a.Payload))
		if result.Err != nil {
			return result
		}
		if existing {
			s.evictions++
		}
		s.producers[key] = producerState{sequence: a.Sequence, offset: result.Offset, size: len(a.Payload), digest: sha256.Sum256(a.Payload)}
		return result
	}
	c := cmd.GetCheckpoint()
	key := streamKey{cmd.Principal, c.Group}
	prior, existing := s.checkpoints[key]
	if c.Offset < prior || c.Offset > s.high() {
		return Result{Err: ErrCheckpoint, Index: index}
	}
	if c.Offset != prior {
		if !existing && len(s.checkpoints) >= MaxCheckpoints {
			return Result{Err: ErrCapacity, Index: index}
		}
		if s.checkpoints == nil {
			s.checkpoints = make(map[streamKey]uint64)
		}
		s.checkpoints[key] = c.Offset
	}
	return Result{Offset: c.Offset, Index: index}
}

// applyData interprets command bytes independently of proposal correlation.
// An empty normal entry is Raft bookkeeping.
func (s *streamState) applyData(e raftpb.Entry) (uint64, uint64, Result, error) {
	if len(e.Data) == 0 || e.Type != raftpb.EntryNormal {
		return 0, 0, Result{}, nil
	}
	if e.Data[0] != 0 {
		a, err := decodeAppend(e.Data)
		if err != nil {
			return 0, 0, Result{}, err
		}
		return a.node, a.request, s.addEvent(e.Index, a.payload), nil
	}
	cmd, err := decodeFor(e.Data, s.extended)
	if err != nil {
		return 0, 0, Result{}, err
	}
	return cmd.Voter, cmd.Request, s.apply(e.Index, cmd), nil
}

// ProjectEvents reconstructs the events from the applied prefix. Individual
// mutation commands can be rejected or deduplicated during replay.
func ProjectEvents(entries []raftpb.Entry) ([]Event, error) {
	var state streamState
	// Diagnostics keep a complete trace for the simulator even when the
	// application deletes a prefix. This is never used for client reads.
	var history []Event
	for _, e := range entries {
		_, _, r, err := state.applyData(e)
		if err != nil {
			return nil, err
		}
		if r.Found && !r.Duplicate {
			history = append(history, Event{Index: e.Index, Payload: r.Payload})
		}
	}
	return history, nil
}

func (n *Node) Produce(actor, producer string, sequence uint64, payload []byte, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(producer, 64) || sequence == 0 || len(payload) > MaxStreamPayload {
		return Ticket{}, ErrInvalid
	}
	if !n.stream.canAppend(len(payload)) {
		if err := n.health(); err != nil {
			return Ticket{}, err
		}
		if !n.Status().IsLeader {
			return Ticket{}, ErrNotLeader
		}
		return Ticket{}, ErrCapacity
	}
	return n.mutate(&wire.MutationV1{Principal: actor, Operation: &wire.MutationV1_Append{
		Append: &wire.ProducerAppend{Producer: producer, Sequence: sequence, Payload: payload},
	}}, deadline)
}

func (n *Node) SetRetention(actor string, events, bytes, deadline uint64) (Ticket, error) {
	if !n.options.V2 || !ValidPrincipal(actor) || events > limits.Entries || bytes > uint64(retentionLimit(n.options.Extended)) {
		return Ticket{}, ErrInvalid
	}
	return n.mutate(&wire.MutationV1{Principal: actor, Operation: &wire.MutationV1_Retention{Retention: &wire.RetentionPolicy{MaxEvents: events, MaxBytes: bytes}}}, deadline)
}
func (n *Node) CommitCheckpoint(actor, group string, offset, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(group, 64) {
		return Ticket{}, ErrInvalid
	}
	return n.mutate(&wire.MutationV1{Principal: actor, Operation: &wire.MutationV1_Checkpoint{
		Checkpoint: &wire.CheckpointCommit{Group: group, Offset: offset},
	}}, deadline)
}

func (n *Node) mutate(cmd *wire.MutationV1, deadline uint64) (Ticket, error) {
	op, err := n.admit(deadline)
	if err != nil {
		return Ticket{}, err
	}
	cmd.Voter, cmd.Request = n.options.Identity.NodeID, n.sequence
	data, err := encodeFor(cmd, n.options.Extended)
	if err != nil {
		return Ticket{}, err
	}
	return n.propose(op, data)
}

func (n *Node) ReadCheckpoint(actor, group string, deadline uint64) (Ticket, error) {
	if !ValidPrincipal(actor) || !validIdentifier(group, 64) {
		return Ticket{}, ErrInvalid
	}
	return n.readBarrier(deadline, func() Result { return Result{Offset: n.stream.checkpoints[streamKey{actor, group}]} })
}

func (n *Node) Fetch(offset uint64, count, byteLimit int, deadline uint64) (Ticket, error) {
	if offset == 0 || count < 1 || count > MaxFetchRecords || byteLimit < 32 || byteLimit > MaxFetchBytes {
		return Ticket{}, ErrInvalid
	}
	return n.readBarrier(deadline, func() Result { return n.fetchApplied(offset, count, byteLimit) })
}

func (n *Node) fetchApplied(offset uint64, count, byteLimit int) Result {
	high, first := n.stream.high(), n.stream.first()
	if offset < first {
		return Result{Err: &OffsetExpired{first, high}}
	}
	if offset > high+1 {
		return Result{Err: ErrOffset}
	}
	reply := &wire.FetchReply{FirstReadableOffset: first, HighWater: high, NextOffset: offset}
	eventBytes := 0
	for i := offset; i <= high && len(reply.Events) < count; i++ {
		event := n.stream.events[i-first]
		payload, err := n.stream.payload(event)
		if err != nil {
			return Result{Err: err}
		}
		e := &wire.Event{Offset: i, Payload: payload}
		nextBytes := eventBytes + protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(e))
		header := &wire.FetchReply{FirstReadableOffset: first, HighWater: high, NextOffset: i + 1}
		if nextBytes+proto.Size(header) > byteLimit {
			if len(reply.Events) == 0 {
				return Result{Err: ErrPageBytes}
			}
			break
		}
		reply.NextOffset = i + 1
		reply.Events = append(reply.Events, e)
		eventBytes = nextBytes
	}
	return Result{Page: reply}
}
