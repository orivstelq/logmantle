package main

import "testing"

func TestAcknowledgedSuffix(t *testing.T) {
	for _, tt := range []struct {
		offsets []uint64
		valid   bool
	}{
		{[]uint64{10, 11, 9}, true}, {[]uint64{9, 9}, false}, {[]uint64{8}, false}, {[]uint64{10}, false}, {[]uint64{0}, false},
	} {
		if contiguous(tt.offsets, 8) != tt.valid {
			t.Fatalf("incorrect suffix verdict for %v", tt.offsets)
		}
	}
}
