package main

import (
	"context"
	"log/slog"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
)

// startSocket serves guest calls on the unix socket at path (empty: disabled)
// beside the vsock service. A socket that fails is logged and nothing else:
// the node must keep reaching the guest. The returned stop closes the socket
// and waits for it to be removed.
func startSocket(ctx context.Context, svc *guest.Service, path string, log *slog.Logger) (stop func()) {
	if path == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := svc.ServeSocket(ctx, path); err != nil {
			log.Error("guest-call socket failed", "err", err)
		}
	})
	return func() {
		cancel()
		wg.Wait()
	}
}
