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

func TestAccountIntervals(t *testing.T) {
	rows := []attempt{
		{Sequence: 1, StartNS: 1, EndNS: 6, Outcome: "unknown"},
		{Sequence: 1, StartNS: 6, EndNS: 9, Outcome: "receipt", Offset: 1},
		{Worker: 1, Sequence: 1, StartNS: 3, EndNS: 4, Outcome: "rejected"},
		{Channel: 1, Worker: 2, Sequence: 1, StartNS: 9, EndNS: 11, Outcome: "receipt", Offset: 2},
	}
	a, err := account(rows, 2, 10)
	if err != nil || a.Issued != 4 || a.Receipts != 1 || a.Pending != 1 || a.Rejected != 1 || a.Unknown != 1 || a.Outstanding != 1 || a.ChannelMax[0] != 2 || a.ChannelMax[1] != 1 {
		t.Fatal(a, err)
	}
	rows[1].EndNS = 4
	if _, err = account(rows, 2, 10); err == nil {
		t.Fatal("invalid interval accepted")
	}
}
