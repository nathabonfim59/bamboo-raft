package outbound

import (
	"testing"
	"time"
)

// TestAddressTimeout: an equal share of the time left, with a floor, and never
// more than what is left.
func TestAddressTimeout(t *testing.T) {
	for _, tt := range []struct {
		left      time.Duration
		remaining int
		want      time.Duration
	}{
		{5 * time.Second, 1, 5 * time.Second},
		{5 * time.Second, 2, 2500 * time.Millisecond},
		{30 * time.Second, 3, 10 * time.Second},
		{5 * time.Second, 10, 2 * time.Second},                // the floor
		{1500 * time.Millisecond, 3, 1500 * time.Millisecond}, // less than the floor is left
		{0, 2, 0},
		{-time.Second, 2, -time.Second},
	} {
		if got := addressTimeout(tt.left, tt.remaining); got != tt.want {
			t.Errorf("addressTimeout(%v, %d) = %v, want %v", tt.left, tt.remaining, got, tt.want)
		}
	}
}
