package main

import "time"

// Slot numbers are assigned by worker and stride before issuance. Each
// value in [0, budget) can be charged once, including in-flight requests.
func pairBudget(size, warm int) int {
	if size < 1 || warm < 0 {
		return 0
	}
	if size < 16384 {
		return 2048
	}
	return max(0, min(2048, (30<<20)/size-warm))
}

func exhausted(capacity, attempts int, supplement bool) bool {
	want := 2048
	if supplement {
		want = 512
	}
	return capacity < want && attempts >= capacity
}

type missedSlot struct {
	Slot                int
	AvailableNS, WakeNS int64
}

func awaitSlot(start, intended time.Time, slot, rate int) (missedSlot, bool) {
	available := time.Now()
	if available.Before(intended) {
		time.Sleep(time.Until(intended))
	}
	now := time.Now()
	m := missedSlot{slot, available.Sub(start).Nanoseconds(), now.Sub(start).Nanoseconds()}
	return m, now.Sub(intended) > time.Second/time.Duration(rate)
}
