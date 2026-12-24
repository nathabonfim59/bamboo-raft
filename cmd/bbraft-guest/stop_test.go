package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// TestStartProcessDuringStop: while the agent stops, a StartProcess either
// works completely or is refused UNAVAILABLE before it created anything. It
// never fails with an internal error because the service closed its process
// directory before the gRPC server had stopped.
func TestStartProcessDuringStop(t *testing.T) {
	for round := range 10 {
		t.Run("", func(t *testing.T) {
			log := slog.New(slog.DiscardHandler)
			svc, err := guest.New(guest.Config{Log: log, UID: os.Getuid(), GID: os.Getgid(), HomeRoot: t.TempDir(), TmpRoot: t.TempDir(), Freezer: &mainTestFreezer{}, NoSetGroups: true})
			if err != nil {
				t.Fatal(err)
			}
			sock := filepath.Join(t.TempDir(), "g.sock")
			ln, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			srv := grpc.NewServer()
			svc.Register(srv)
			go srv.Serve(ln)
			conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			c := guestv1.NewGuestClient(conn)

			var wg sync.WaitGroup
			var mu sync.Mutex
			var internal []error
			started := make(chan struct{})
			for i := range 8 {
				wg.Go(func() {
					<-started
					for j := range 5 {
						ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
						p, err := c.StartProcess(ctx, &guestv1.StartProcessRequest{ProcessId: uint32(1 + i*5 + j), Command: "sleep 0.01"})
						cancel()
						code := status.Code(err)
						if err == nil && p.GetPid() == 0 {
							mu.Lock()
							internal = append(internal, status.Error(codes.Internal, "OK without a pid"))
							mu.Unlock()
						}
						// A closed connection is the server's end, not the service's.
						if err != nil && code != codes.Unavailable {
							mu.Lock()
							internal = append(internal, err)
							mu.Unlock()
						}
					}
				})
			}
			close(started)
			time.Sleep(time.Duration(round) * time.Millisecond)
			stopAgent(svc, srv, log)
			wg.Wait()
			for _, err := range internal {
				t.Errorf("StartProcess during the stop: %v; want OK or UNAVAILABLE", err)
			}
		})
	}
}

// TestStopOrder: the service's roots stay open until the gRPC server has
// stopped, and a start that comes meanwhile is refused UNAVAILABLE. A running
// stream holds the stop open, so the window between the two is observable.
func TestStopOrder(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	home := t.TempDir()
	svc, err := guest.New(guest.Config{Log: log, UID: os.Getuid(), GID: os.Getgid(), HomeRoot: home, TmpRoot: t.TempDir(), Freezer: &mainTestFreezer{}, NoSetGroups: true})
	if err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	svc.Register(srv)
	go srv.Serve(ln)
	conn, err := grpc.NewClient("unix://"+sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := guestv1.NewGuestClient(conn)
	ctx := t.Context()
	p, err := c.StartProcess(ctx, &guestv1.StartProcessRequest{ProcessId: 1, Command: "sleep 30"})
	if err != nil || p.Pid == 0 {
		t.Fatalf("StartProcess = %v, %v", p, err)
	}
	stream, err := c.AttachProcess(ctx, &guestv1.AttachProcessRequest{ProcessId: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil { // attached: the stream is open
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	go func() { stopAgent(svc, srv, log); close(stopped) }()

	deadline := time.Now().Add(10 * time.Second)
	for id := uint32(100); ; id++ {
		_, err := svc.StartProcess(ctx, &guestv1.StartProcessRequest{ProcessId: id, Command: "true"})
		if status.Code(err) == codes.Unavailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("StartProcess never became UNAVAILABLE: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	select {
	case <-stopped:
		t.Fatal("the stop ended before the running stream did")
	default:
	}
	if _, err := svc.StatFile(ctx, &guestv1.StatFileRequest{Path: "/home/user"}); err != nil {
		t.Errorf("StatFile while the server is still stopping: %v; the roots must stay open until it has stopped", err)
	}
	// The end of the process ends the stream, and with it the stop. Not by
	// svc.KillProcess: the server does not wait for a call made around it, so
	// the roots could close under it.
	if err := syscall.Kill(-int(p.Pid), syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopped:
	case <-time.After(15 * time.Second):
		t.Fatal("the stop never ended")
	}
	if _, err := svc.StatFile(ctx, &guestv1.StatFileRequest{Path: "/home/user"}); err == nil {
		t.Error("StatFile after the stop works: the roots were not closed")
	}
}
