package sim

import (
	"maps"
	"slices"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/orivstelq/logmantle/internal/consensus"
	"github.com/orivstelq/logmantle/internal/wire"
	"google.golang.org/protobuf/proto"
)

type modelOutput struct {
	receipt   *Receipt
	rejection string
	ambiguous bool
}

type modelKey struct{ actor, id string }
type modelProducer struct{ sequence, offset uint64 }
type modelState struct {
	first        uint64
	count, bytes int
	events       []string
	producers    map[modelKey]modelProducer
	checkpoints  map[modelKey]uint64
}

func (s modelState) transition(op Operation) (modelState, modelOutput) {
	value := &Receipt{}
	out := modelOutput{receipt: value}
	deny := func(kind string) (modelState, modelOutput) { return s, modelOutput{rejection: kind} }
	switch op.Kind {
	case "retention":
		s.count, s.bytes = op.Count, op.Bytes
	case "append":
		s.events = append(slices.Clone(s.events), op.Payload)
		value.Offset, value.Payload, value.Found = uint64(len(s.events)), op.Payload, true
	case "receipt":
		p := s.producers[modelKey{op.Actor, op.Producer}]
		if op.Sequence > p.sequence {
			return deny("absent")
		}
		if op.Sequence < p.sequence {
			return deny("expired")
		}
		if p.offset == 0 || s.events[p.offset-1] != op.Payload {
			return deny("conflict")
		}
		value.Offset, value.Found, value.Duplicate = p.offset, true, true
	case "produce":
		key := modelKey{op.Actor, op.Producer}
		prior, existing := s.producers[key]
		if existing && op.Sequence == prior.sequence {
			if s.events[prior.offset-1] != op.Payload {
				return deny("conflict")
			}
			value.Offset, value.Payload, value.Found, value.Duplicate = prior.offset, op.Payload, true, true
			break
		}
		if op.Sequence != prior.sequence+1 {
			return deny("sequence")
		}
		if !existing && len(s.producers) >= consensus.MaxProducers {
			return deny("capacity")
		}
		s.events = append(slices.Clone(s.events), op.Payload)
		s.producers = maps.Clone(s.producers)
		value.Offset, value.Payload, value.Found = uint64(len(s.events)), op.Payload, true
		s.producers[key] = modelProducer{op.Sequence, value.Offset}
	case "read":
		value.Offset = op.Offset
		if op.Offset >= max(1, s.first) && op.Offset <= uint64(len(s.events)) {
			value.Payload, value.Found = s.events[op.Offset-1], true
		}
	case "checkpoint":
		key := modelKey{op.Actor, op.Group}
		prior, existing := s.checkpoints[key]
		if op.Offset < prior || op.Offset > uint64(len(s.events)) {
			return deny("checkpoint")
		}
		if op.Offset != prior {
			if !existing && len(s.checkpoints) >= consensus.MaxCheckpoints {
				return deny("capacity")
			}
			s.checkpoints = maps.Clone(s.checkpoints)
			s.checkpoints[key] = op.Offset
		}
		value.Offset = op.Offset
	case "read-checkpoint":
		value.Offset = s.checkpoints[modelKey{op.Actor, op.Group}]
	case "fetch":
		page := &wire.FetchReply{FirstReadableOffset: max(1, s.first), HighWater: uint64(len(s.events)), NextOffset: op.Offset}
		if op.Offset > 0 && op.Offset < page.FirstReadableOffset {
			return deny("offset-expired")
		}
		if op.Offset == 0 || op.Offset > page.HighWater+1 {
			return deny("offset")
		}
		for i := op.Offset; i <= page.HighWater && len(page.Events) < op.Count; i++ {
			page.Events = append(page.Events, &wire.Event{Offset: i, Payload: []byte(s.events[i-1])})
			page.NextOffset = i + 1
			if proto.Size(page) > op.Bytes {
				page.Events = page.Events[:len(page.Events)-1]
				page.NextOffset = i
				if len(page.Events) == 0 {
					return deny("page-bytes")
				}
				break
			}
		}
		value.Page = page
	default:
		return deny("unsupported")
	}
	// The model deliberately retains every byte. Recompute the readable
	// suffix backwards independently from production prefix eviction.
	if s.count > 0 || s.bytes > 0 {
		total := 0
		for i := len(s.events) - 1; i >= 0; i-- {
			total += len(s.events[i])
			if s.count > 0 && len(s.events)-i > s.count || s.bytes > 0 && total > s.bytes {
				s.first = max(s.first, uint64(i+2))
				break
			}
		}
	}
	if op.Kind == "retention" {
		value.Offset = max(1, s.first)
	}
	return s, out
}

func checkHistory(history []Operation) string {
	if len(history) > maxHistory {
		return "inconclusive"
	}
	var terminal int64
	ambiguous := 0
	for _, op := range history {
		terminal = max(terminal, op.Invoked, op.Returned)
	}
	operations := make([]porcupine.Operation, 0, len(history))
	for _, op := range history {
		item := porcupine.Operation{ClientId: op.ID, Call: op.Invoked, Input: op, Return: op.Returned}
		switch op.Outcome {
		case success:
			if op.Result == nil {
				return "illegal"
			}
			item.Output = modelOutput{receipt: op.Result}
		case unknown, pending:
			if op.Kind != "append" && op.Kind != "produce" && op.Kind != "checkpoint" && op.Kind != "retention" {
				continue
			}
			ambiguous++
			if ambiguous > maxAmbiguousAppends {
				return "inconclusive"
			}
			item.Return = terminal + 1
			item.Output = modelOutput{ambiguous: true}
		case rejected:
			if op.Semantic == "" {
				continue
			}
			item.Output = modelOutput{rejection: op.Semantic}
		default:
			return "illegal"
		}
		operations = append(operations, item)
	}
	model := porcupine.NondeterministicModel{
		Init: func() []any {
			return []any{modelState{producers: map[modelKey]modelProducer{}, checkpoints: map[modelKey]uint64{}}}
		},
		Equal: func(a, b any) bool {
			x, y := a.(modelState), b.(modelState)
			return x.first == y.first && x.count == y.count && x.bytes == y.bytes && slices.Equal(x.events, y.events) && maps.Equal(x.producers, y.producers) && maps.Equal(x.checkpoints, y.checkpoints)
		},
		Step: func(state, input, output any) []any {
			s, op, actual := state.(modelState), input.(Operation), output.(modelOutput)
			next, expected := s.transition(op)
			if actual.ambiguous {
				return []any{s, next}
			}
			if actual.rejection != "" {
				if actual.rejection == expected.rejection {
					return []any{next}
				}
				return nil
			}
			if expected.receipt == nil {
				return nil
			}
			got, want := actual.receipt, expected.receipt
			if got.Offset == want.Offset && got.Payload == want.Payload && got.Found == want.Found && got.Duplicate == want.Duplicate && proto.Equal(got.Page, want.Page) {
				return []any{next}
			}
			return nil
		},
	}
	switch porcupine.CheckOperationsTimeout(model.ToModel(), operations, time.Second) {
	case porcupine.Ok:
		return "ok"
	case porcupine.Illegal:
		return "illegal"
	default:
		return "inconclusive"
	}
}
