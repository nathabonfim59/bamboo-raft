package main

import (
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// healthCmdService is a service with temporary roots and a fake freezer.
func healthCmdService(t *testing.T) *guest.Service {
	t.Helper()
	svc, err := guest.New(guest.Config{
		HomeRoot: t.TempDir(),
		TmpRoot:  t.TempDir(),
		Freezer:  &mainTestFreezer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := svc.Shutdown(t.Context()); err != nil {
			t.Logf("shutdown: %v", err)
		}
	})
	return svc
}

func healthCmdPort(t *testing.T, svc *guest.Service) uint32 {
	t.Helper()
	resp, err := svc.Ping(t.Context(), &guestv1.PingRequest{})
	if err != nil {
		t.Fatal(err)
	}
	return resp.GetHealthPort()
}

func TestHealthStartOnEveryAddress(t *testing.T) {
	svc := healthCmdService(t)
	stop := startHealth(svc, healthListenAddr, slog.New(slog.DiscardHandler))
	defer stop()
	port := healthCmdPort(t, svc)
	if port == 0 {
		t.Fatal("health_port = 0 after startHealth")
	}
	conn, err := net.Dial("tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(port))))
	if err != nil {
		t.Fatalf("dial the health port: %v", err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "ok\n" {
		t.Fatalf("health answer %q, %v; want %q", got, err, "ok\n")
	}
}

func TestHealthListenFailureIsNotFatal(t *testing.T) {
	svc := healthCmdService(t)
	var logs syncLogBuffer
	// 203.0.113.1 is a documentation address no interface holds.
	stop := startHealth(svc, "203.0.113.1:0", slog.New(slog.NewTextHandler(&logs, nil)))
	stop()
	if port := healthCmdPort(t, svc); port != 0 {
		t.Fatalf("health_port = %d after a failed listen, want 0", port)
	}
	if out := logs.String(); !strings.Contains(out, "health listener failed") {
		t.Fatalf("the failure was not logged: %q", out)
	}
}
