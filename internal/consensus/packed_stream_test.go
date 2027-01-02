package consensus

import (
	"bytes"
	"errors"
	"testing"
)

func TestPackedPortableEquivalence(t *testing.T) {
	for _, n := range []int{0, 1, 63, 64, 65, 129, 2048} {
		for _, expired := range []uint64{0, 1, 62, 63, 64, 1037} {
			s := streamState{expired: expired}
			for i := range n {
				s.addEvent(expired+4+uint64(i), string(bytes.Repeat([]byte{byte(i), 0, 255}, i%67)))
			}
			index := expired + uint64(n) + 4
			original := s.encodeState("test", index, 2)
			var got []byte
			var last uint64
			err := s.emitImage("test", index, 2, nil, func(key uint64, part []byte) error {
				if len(got) == 0 && key != 0 || len(got) > 0 && key <= last {
					t.Fatal("bad part key", key)
				}
				last = key
				got = append(got, part...)
				return nil
			})
			if err != nil || !bytes.Equal(got, original.Data) {
				t.Fatal(n, expired, err)
			}
			if _, err := decodeState(got); err != nil {
				t.Fatal(n, expired, err)
			}
			stop := errors.New("sink closed")
			err = s.emitImage("test", index, 2, nil, func(uint64, []byte) error { return stop })
			if !errors.Is(err, stop) {
				t.Fatal("lost write error", err)
			}
		}
	}
}
