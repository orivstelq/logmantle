package consensus

import (
	"bytes"
	"testing"
)

// The compact byte locations must reconstruct the same portable stream,
// including empty events, high indexes and a partial first group.
func FuzzPackedPayloadLocations(f *testing.F) {
	f.Add([]byte("one"), uint8(0), false)
	f.Add([]byte{}, uint8(63), true)
	f.Add([]byte{0, 1, 255}, uint8(64), true)
	f.Fuzz(func(t *testing.T, data []byte, start uint8, extended bool) {
		if len(data) > 16384 {
			return
		}
		var n Node
		n.options.Packed = true
		n.options.Identity.ClusterID = "locations"
		s := &n.stream
		s.extended, s.expired = extended, uint64(start)
		const generation = uint64(1<<40 + 100)
		for i := range 67 {
			p := string(data[:len(data)*i/66])
			s.events = append(s.events, Event{Index: generation - 67 + uint64(i), Payload: p})
			s.bytes += len(p)
		}
		var original, rebuilt bytes.Buffer
		sink := func(dst *bytes.Buffer) func(uint64, []byte) error {
			return func(_ uint64, b []byte) error {
				_, err := dst.Write(b)
				return err
			}
		}
		if err := s.emitImage("locations", generation, 1, nil, sink(&original)); err != nil {
			t.Fatal(err)
		}
		n.movePayloads(generation)
		read := func(index uint64, pos int, dst []byte) error {
			if index != generation || pos < 0 || pos > original.Len()-len(dst) {
				t.Fatal("invalid image range")
			}
			copy(dst, original.Bytes()[pos:])
			return nil
		}
		if err := s.emitImage("locations", generation, 1, read, sink(&rebuilt)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(original.Bytes(), rebuilt.Bytes()) {
			t.Fatal("payload locations changed portable bytes")
		}
	})
}
