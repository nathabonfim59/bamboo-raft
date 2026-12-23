package main

import (
	"log/slog"
	"net"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
)

// healthListenAddr is where the health listener listens: every address, so the
// node reaches it on the guest's, on a port the kernel picks and Ping reports.
const healthListenAddr = "0.0.0.0:0"

// startHealth starts svc's health listener on addr and returns the function
// that stops it. A listener that cannot be opened is logged and leaves Ping's
// health_port 0: the agent runs on without it.
func startHealth(svc *guest.Service, addr string, log *slog.Logger) (stop func()) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Error("health listener failed", "err", err)
		return func() {}
	}
	return svc.StartHealth(ln)
}
