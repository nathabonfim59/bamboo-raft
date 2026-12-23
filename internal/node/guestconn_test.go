package node

import (
	"testing"
	"time"

	"google.golang.org/grpc/backoff"
)

// TestGuestConnectParams pins how the guest connection reconnects: gRPC's
// default backoff schedule but at most 5 s between attempts, so health sees a
// recovered agent again within about one probe period (the default MaxDelay is
// 120 s), and gRPC's own 20 s minimum connect timeout.
func TestGuestConnectParams(t *testing.T) {
	p := guestConnectParams
	if p.Backoff.MaxDelay <= 0 || p.Backoff.MaxDelay > 5*time.Second {
		t.Errorf("Backoff.MaxDelay = %v, want at most 5s", p.Backoff.MaxDelay)
	}
	d := backoff.DefaultConfig
	if p.Backoff.BaseDelay != d.BaseDelay || p.Backoff.Multiplier != d.Multiplier || p.Backoff.Jitter != d.Jitter {
		t.Errorf("Backoff = %+v, want gRPC's schedule (%+v) with only MaxDelay capped", p.Backoff, d)
	}
	if p.MinConnectTimeout != 20*time.Second {
		t.Errorf("MinConnectTimeout = %v, want gRPC's default 20s", p.MinConnectTimeout)
	}
}
