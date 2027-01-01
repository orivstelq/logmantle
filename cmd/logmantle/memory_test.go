package main

import (
	"math"
	"os"
	"runtime/debug"
	"testing"
)

func TestNodeMemory(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "off")
	previous := debug.SetMemoryLimit(math.MaxInt64)
	defer debug.SetMemoryLimit(previous)
	check := func(extended bool, want int64) {
		t.Helper()
		before := debug.SetMemoryLimit(-1)
		restore := nodeMemory(extended)
		got := debug.SetMemoryLimit(-1)
		restore()
		if got != want || debug.SetMemoryLimit(-1) != before {
			t.Fatal("unexpected target or restore", before, got, want)
		}
	}
	check(true, math.MaxInt64)
	if err := os.Unsetenv("GOMEMLIMIT"); err != nil {
		t.Fatal(err)
	}
	check(false, math.MaxInt64)
	check(true, 52<<20)
	debug.SetMemoryLimit(80 << 20)
	check(true, 80<<20)
}
