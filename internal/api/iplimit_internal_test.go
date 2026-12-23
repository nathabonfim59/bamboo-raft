package api

import (
	"net/netip"
	"testing"
	"time"
)

// TestIPEntryBoundedSize proves one address making 10,000 requests keeps a
// constant-size entry: the ring always holds exactly one counter per second
// of the window, no matter how many hits land inside it.
func TestIPEntryBoundedSize(t *testing.T) {
	now := time.Unix(1765500000, 0)
	l, err := NewIPLimiter(IPLimiterOptions{Limit: 10000, Tracked: 10, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	addr := netip.MustParseAddr("203.0.113.5")
	for range 10000 {
		if _, _, ok := l.admit(addr); !ok {
			t.Fatal("request under the limit was refused")
		}
	}
	entry, ok := l.entries[addr]
	if !ok {
		t.Fatal("address not tracked")
	}
	e := entry.Value.(*ipEntry)
	if len(e.buckets) != ipWindowSeconds || len(e.secs) != ipWindowSeconds {
		t.Fatalf("ring = %d/%d buckets, want exactly %d", len(e.buckets), len(e.secs), ipWindowSeconds)
	}
	if got := e.used(now.Unix()); got != 10000 {
		t.Errorf("used = %d, want 10000", got)
	}
	// The ring wraps instead of growing: after the window slides the same
	// fixed arrays keep counting.
	now = now.Add(IPRateLimitWindow + time.Second)
	for range 10000 {
		l.admit(addr)
	}
	if len(e.buckets) != ipWindowSeconds || len(e.secs) != ipWindowSeconds {
		t.Fatalf("ring changed size: %d/%d", len(e.buckets), len(e.secs))
	}
	if got := e.used(now.Unix()); got != 10000 {
		t.Errorf("used after wrap = %d, want 10000", got)
	}
}
