// The node's self-fence watchdog: a node that has not heard from the server
// for its bound stops every running VM, so the control plane can move the
// sandboxes without a split-brain node still writing their disks (D12).

package main

import (
	"context"
	"sync/atomic"
	"time"
)

// fenceTickInterval is how often the watchdog compares the link's silence
// with its bound. One second bounds how late a fence fires after the bound.
const fenceTickInterval = time.Second

// fenceConfig configures the self-fence watchdog.
type fenceConfig struct {
	// Seconds is Info's self_fence_seconds: 0 disables the watchdog, any
	// other valid value stops every running VM after that much silence.
	Seconds uint32
	// LastContact is the link's last-contact clock (Unix nanoseconds of the
	// last byte read from the server, see nodelink.DialConfig.LastContact).
	// The command seeds it with process start, so a node that never
	// connects fences at start+Seconds.
	LastContact *atomic.Int64
	// Fence stops every running VM; it is *node.Manager.Fence.
	Fence func(context.Context, uint32)
	// Now is the clock seam for tests; nil uses time.Now. The ticker itself
	// comes from a real one-second ticker, which testing/synctest's bubble
	// drives on its fake clock.
	Now func() time.Time
}

// watchSelfFence runs the self-fence watchdog until ctx ends. It fires when
// now - LastContact >= Seconds and it has not fired for that exact
// LastContact value yet: a read from the server moves the value and re-arms
// it, so one uninterrupted silence produces exactly one fence.
func watchSelfFence(ctx context.Context, cfg fenceConfig) {
	if cfg.Seconds == 0 || cfg.LastContact == nil || cfg.Fence == nil {
		return
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	// Never-connected process: the caller normally seeds the clock, but a
	// zero value must mean "silent since now", not "silent since 1970".
	cfg.LastContact.CompareAndSwap(0, now().UnixNano())

	bound := int64(cfg.Seconds) * int64(time.Second)
	ticker := time.NewTicker(fenceTickInterval)
	defer ticker.Stop()
	fired := int64(-1)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		last := cfg.LastContact.Load()
		if last == fired {
			continue
		}
		silent := now().UnixNano() - last
		if silent < bound {
			continue
		}
		fired = last
		cfg.Fence(ctx, uint32(silent/int64(time.Second)))
	}
}
