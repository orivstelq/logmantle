package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/orivstelq/logmantle/internal/streamclient"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Synthetic IDs are unique within a fresh group. Actor and payload are
// constant for a trial. Keep observations separate from applied effects.
type attempt struct {
	Worker, Sequence, Channel int
	StartNS, EndNS            int64
	Outcome                   string
	Offset                    uint64
}
type accounting struct {
	Issued, Receipts, Rejected, Unknown, Pending int
	ChannelMax                                   []int
	Outstanding                                  float64
}
type startup struct {
	Stage                          string
	LaunchNS, ReadyNS, ConstructNS int64
	BarrierNS                      []int64
	WarmIssued                     int
}

func (g *trialGroup) probe(s *startup) error {
	// grpc.NewClient is lazy. A successful operator readiness check alone
	// does not exercise the stream authority or any client's connection.
	s.Stage = "authenticated-fetch"
	for i, c := range g.clients {
		ctx, cancel := context.WithTimeout(g.ctx, 3*time.Second)
		start := time.Now()
		page, err := c.Fetch(ctx, &wire.FetchRequest{Offset: 1, MaxRecords: 1})
		s.BarrierNS = append(s.BarrierNS, time.Since(start).Nanoseconds())
		cancel()
		if err != nil {
			return fmt.Errorf("channel %d readiness: %w", i, err)
		}
		if page.HighWater != 0 || len(page.Events) != 0 {
			return errors.New("benchmark requires an empty group")
		}
	}
	s.Stage = "warmup"
	return nil
}

func classify(err error) string {
	if err == nil {
		return "receipt"
	}
	s, _ := status.FromError(err)
	if s.Code() == codes.PermissionDenied || s.Code() == codes.Unauthenticated {
		return "rejected"
	}
	for _, v := range s.Details() {
		if f, ok := v.(*wire.FailureDetail); ok {
			switch f.Classification {
			case "invalid_request", "sequence_rejected", "retry_conflict", "not_leader":
				return "rejected"
			}
		}
	}
	return "unknown"
}

// Only the separate control workload pays to generate varying bytes.
func (g *trialGroup) trialPayload(worker, seq int) []byte {
	if !*controlBytes {
		return g.payload
	}
	out := make([]byte, len(g.payload))
	var input [32]byte
	binary.BigEndian.PutUint64(input[:], 42)
	binary.BigEndian.PutUint64(input[8:], uint64(worker))
	binary.BigEndian.PutUint64(input[16:], uint64(seq))
	for i := 0; i < len(out); i += sha256.Size {
		binary.BigEndian.PutUint64(input[24:], uint64(i/sha256.Size))
		digest := sha256.Sum256(input[:])
		copy(out[i:], digest[:])
	}
	return out
}

// Reuse the fixed, immutable producer names across calls. Payloads,
// sequence numbers, deadlines and owner-to-channel assignment do not change.
var trialNames = func() [73]string {
	var names [73]string
	for worker := range names {
		names[worker] = fmt.Sprintf("producer-%d", worker)
	}
	return names
}()

var errSlotClosed = errors.New("slot closed before RPC")

func (g *trialGroup) issue(w, seq int, origin time.Time) (attempt, error) {
	return g.issueBefore(w, seq, origin, 0)
}

func (g *trialGroup) issueBefore(w, seq int, origin time.Time, latestNS int64) (attempt, error) {
	ctx, cancel := context.WithTimeout(g.ctx, 3*time.Second)
	defer cancel()
	req := &wire.AppendRequest{Producer: trialNames[w], Sequence: uint64(seq), Payload: g.trialPayload(w, seq)}
	a := attempt{Worker: w, Sequence: seq, Channel: w % len(g.clients), StartNS: time.Since(origin).Nanoseconds()}
	// Building a request and acquiring a deadline may itself cross
	// the slot boundary. Reject locally before calling the client.
	if latestNS != 0 && a.StartNS > latestNS {
		return a, errSlotClosed
	}
	r, err := g.clients[a.Channel].Append(ctx, req)
	a.EndNS = time.Since(origin).Nanoseconds()
	a.Outcome = classify(err)
	if err != nil {
		return a, streamclient.Outcome(err, true)
	}
	a.Offset = r.Offset
	if r.Offset == 0 || r.Duplicate {
		return a, errors.New("unexpected append receipt")
	}
	return a, nil
}

func (g *trialGroup) warm(t *trialResult, w, seq int) error {
	if t.Startup.WarmIssued >= 8192 {
		return errors.New("warmup history limit reached")
	}
	t.Startup.WarmIssued++
	a, err := g.issue(w, seq, g.start)
	t.WarmHistory = append(t.WarmHistory, a)
	if err == nil {
		t.Warm++
	} else {
		// The failed warmup still consumes its producer identity. Preserve
		// it separately from the number of measured calls.
		t.Failed = append(t.Failed, failure{Worker: w, Sequence: seq, ElapsedNS: a.EndNS - a.StartNS,
			Err: a.Outcome, Code: uint32(status.Code(err)), DetailHash: sha256.Sum256([]byte(err.Error()))})
	}
	return err
}

// Fold closed-open intervals after the run. No accounting lock or file
// write is on the service path. Count channel occupancy at the RPC boundary.
func account(history []attempt, channels int, cutoff int64) (accounting, error) {
	type edge struct {
		at    int64
		delta int
	}
	points := make([][]edge, channels)
	a := accounting{ChannelMax: make([]int, channels)}
	if cutoff <= 0 {
		return a, errors.New("invalid observation cutoff")
	}
	var service float64
	for _, v := range history {
		if v.StartNS < 0 || v.StartNS > cutoff || v.Channel < 0 || v.Channel >= channels || v.Sequence < 1 || v.Worker < 0 || v.EndNS != 0 && v.EndNS < v.StartNS {
			return a, errors.New("invalid attempt interval")
		}
		a.Issued++
		end := v.EndNS
		if end == 0 || end > cutoff {
			a.Pending++
			end = cutoff
		} else {
			switch v.Outcome {
			case "receipt":
				a.Receipts++
			case "unknown":
				a.Unknown++
			case "rejected":
				a.Rejected++
			default:
				return a, errors.New("unclassified terminal result")
			}
		}
		if end > v.StartNS {
			service += float64(end - v.StartNS)
			points[v.Channel] = append(points[v.Channel], edge{v.StartNS, 1}, edge{end, -1})
		}
	}
	a.Outstanding = service / float64(cutoff)
	for i, changes := range points {
		slices.SortFunc(changes, func(x, y edge) int {
			if x.at != y.at {
				return cmp.Compare(x.at, y.at)
			}
			return x.delta - y.delta
		})
		count := 0
		for _, e := range changes {
			count += e.delta
			a.ChannelMax[i] = max(a.ChannelMax[i], count)
		}
	}
	return a, nil
}
