package consensus

import (
	"github.com/orivstelq/logmantle/internal/storage"
)

type payloadRange struct {
	start, size int
}

type payloadIndex struct {
	disk      *storage.Store
	index     uint64
	locations map[uint64]payloadRange
}

func (s *streamState) payloadSize(event Event) int {
	if s.backing != nil {
		if loc, ok := s.backing.locations[event.Index]; ok {
			return loc.size
		}
	}
	return len(event.Payload)
}

func (s *streamState) payload(event Event) ([]byte, error) {
	if s.backing != nil {
		if loc, ok := s.backing.locations[event.Index]; ok {
			data := make([]byte, loc.size)
			if err := s.backing.disk.ReadPacked(s.backing.index, loc.start, data); err != nil {
				return nil, err
			}
			return data, nil
		}
	}
	return []byte(event.Payload), nil
}

// Called only after verifying the complete portable image and publishing
// the generation on disk. The uncheckpointed suffix remains in memory.
func (n *Node) movePayloads(index uint64) {
	if !n.options.Packed {
		return
	}
	s := &n.stream
	p := &payloadIndex{disk: n.disk, index: index, locations: make(map[uint64]payloadRange, len(s.events))}
	pos := imageHeader(n.options.Identity.ClusterID)
	for i, e := range s.events {
		size := s.payloadSize(e)
		p.locations[e.Index] = payloadRange{start: pos + 16, size: size}
		pos += 16 + size
		s.events[i].Payload = ""
	}
	s.backing = p
}

func imageHeader(cluster string) int {
	return len(stateMagic) + 8 + len(cluster) + 9*8
}
