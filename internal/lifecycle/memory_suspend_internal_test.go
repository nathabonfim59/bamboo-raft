package lifecycle

import (
	"math"
	"testing"
	"time"
)

// TestSuspendBudget: the stop's budget, the 30 s settle and 1 s per started
// GiB of the type's RAM.
func TestSuspendBudget(t *testing.T) {
	for _, tc := range []struct {
		mib  uint64
		want time.Duration
	}{
		{0, stopVMBudget + 30*time.Second},
		{512, stopVMBudget + 31*time.Second},
		{1024, stopVMBudget + 31*time.Second},
		{1025, stopVMBudget + 32*time.Second},
		{16384, stopVMBudget + 46*time.Second},
	} {
		if got := suspendBudget(tc.mib); got != tc.want {
			t.Errorf("suspendBudget(%d MiB) = %s, want %s", tc.mib, got, tc.want)
		}
	}
}

// TestMemorySizeBytes: a node's uint64 size never wraps negative in the
// store's bigint.
func TestMemorySizeBytes(t *testing.T) {
	for _, tc := range []struct {
		in   uint64
		want int64
	}{
		{0, 0},
		{1 << 30, 1 << 30},
		{math.MaxInt64, math.MaxInt64},
		{math.MaxInt64 + 1, math.MaxInt64},
		{math.MaxUint64, math.MaxInt64},
	} {
		if got := memorySizeBytes(tc.in); got != tc.want {
			t.Errorf("memorySizeBytes(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}
}
