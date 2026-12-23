package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// deafGuest is a guest that answers the calls of the node's follower with an
// error, for ever.
type deafGuest struct{ guestv1.GuestServer }

func (deafGuest) GetProcess(context.Context, *guestv1.GetProcessRequest) (*nodev1.ProcessOutput, error) {
	return nil, status.Error(codes.Unavailable, "deaf")
}

func (deafGuest) AttachProcess(*guestv1.AttachProcessRequest, grpc.ServerStreamingServer[nodev1.ProcessEvent]) error {
	return status.Error(codes.Unavailable, "deaf")
}

// unconfRead is what ReadCommandOutput answers for a command's stdout.
func unconfRead(m *Manager, sandbox, command string) (*nodev1.ReadCommandOutputResponse, codes.Code) {
	r, err := m.ReadCommandOutput(context.Background(), &nodev1.ReadCommandOutputRequest{
		SandboxId: sandbox, CommandId: command, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT})
	return r, status.Code(err)
}

// unconfRestart makes the journal of a detached process whose start was never
// recorded (the node died between the guest's answer and the journal's start),
// restarts the node over the same VM and guest and returns it. inGuest says
// whether the guest knows the process.
func unconfRestart(t *testing.T, inGuest bool, wrap func(guestv1.GuestServer) guestv1.GuestServer, tweak func(*Config)) *capVM {
	t.Helper()
	e := capSetup(t, harnessOptions{})
	if inGuest {
		v, err := e.h.mg.lookup(e.id)
		if err != nil {
			t.Fatal(err)
		}
		v.mu.Lock()
		client := v.client
		v.mu.Unlock()
		if _, err := client.StartProcess(t.Context(), &guestv1.StartProcessRequest{ProcessId: 2, Command: "echo late; " + capWait("go") + "echo end"}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { e.touch("go") })
	}
	meta, err := e.h.mg.store.ReadVM(e.id)
	if err != nil {
		t.Fatal(err)
	}
	guestOf := e.h.dialer.guest[meta.VsockCID]
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.h.mg.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	// The journal of the process whose start was never recorded.
	restartPlantJournals(t, e.h.dataDir, restartBoot(t), restartPlant{sandbox: e.id, command: "late", process: 2})
	if wrap != nil {
		guestOf = wrap(guestOf)
	}
	e.h = restartAdopt(t, e.h, map[string]guestv1.GuestServer{e.id: guestOf}, nil, tweak)
	return e
}

// TestRestartUnconfirmedStart: the node restarts with a detached process whose
// start its journal never recorded. ReadCommandOutput answers UNAVAILABLE
// until that is settled, and the answer then is:
//   - the guest knows the process: the follower starts the journal, bytes come;
//   - the guest does not know it: NOT_FOUND (the start never reached it);
//   - the guest never answers: LOST, truncated, 10 minutes after the journal
//     was made (here a few seconds), and the read is OK and done.
func TestRestartUnconfirmedStart(t *testing.T) {
	t.Run("known", func(t *testing.T) {
		e := unconfRestart(t, true, nil, nil)
		waitFor(t, "the journal to be read", func() bool {
			r, code := unconfRead(e.h.mg, e.id, "late")
			return code == codes.OK && string(r.GetData()) == "late\n"
		})
		if _, started := e.journal("late").Started(); !started {
			t.Error("the journal was read but never started")
		}
		e.touch("go")
		if f := e.end("late"); f.GetStatus() != capExited || f.GetTruncated() {
			t.Errorf("late ended %v, want EXITED", f)
		}
	})
	t.Run("unknown", func(t *testing.T) {
		e := unconfRestart(t, false, nil, nil)
		waitFor(t, "NOT_FOUND once the follower abandoned the journal", func() bool {
			_, code := unconfRead(e.h.mg, e.id, "late")
			return code == codes.NotFound
		})
	})
	t.Run("never answers", func(t *testing.T) {
		const bound = 4 * time.Second
		e := unconfRestart(t, true, func(g guestv1.GuestServer) guestv1.GuestServer { return deafGuest{g} },
			func(cfg *Config) { cfg.unconfirmedEvery, cfg.unconfirmedBound = 100*time.Millisecond, bound })
		e.touch("go") // the process runs after all, and ends; the node can't see it
		j := e.journal("late")
		young := func() bool { return time.Since(j.Created()) < bound }
		// Only what is expected before the bound depends on the age.
		if before := young(); before {
			_, code := unconfRead(e.h.mg, e.id, "late")
			if young() && code != codes.Unavailable {
				t.Errorf("before the bound: %v, want Unavailable", code)
			}
		}
		waitFor(t, "the journal to end", j.Ended)
		if age := time.Since(j.Created()); age < bound {
			t.Errorf("ended at %v, before the bound %v", age, bound)
		}
		e.wantEnd("late", capLost, true)
		r, code := unconfRead(e.h.mg, e.id, "late")
		if code != codes.OK || !r.GetDone() {
			t.Errorf("after the bound: %v, %v; want OK and done", r, code)
		}
	})
}

// TestReadOutputUnlistedSandbox: through the node's RPC, a sandbox whose
// journal directory can't be listed when the node starts answers UNAVAILABLE,
// not NOT_FOUND, for its commands and for any id of it.
func TestReadOutputUnlistedSandbox(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root lists any directory")
	}
	id := ids.Sandbox()
	dir := ""
	h := newHarness(t, harnessOptions{
		prepare: func(t *testing.T, dataDir, _ string) {
			restartPlantJournals(t, dataDir, restartBoot(t), restartPlant{sandbox: id, command: "kept", process: 1, started: true})
			dir = filepath.Join(dataDir, outputDir, id)
			if err := os.Chmod(dir, 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(dir, 0o700) }) // so that the temporary directory can go
		},
	})
	for _, cmd := range []string{"kept", "never"} {
		if _, code := unconfRead(h.mg, id, cmd); code != codes.Unavailable {
			t.Errorf("%s: %v, want Unavailable", cmd, code)
		}
	}
	if _, code := unconfRead(h.mg, ids.Sandbox(), "kept"); code != codes.NotFound {
		t.Errorf("another sandbox: %v, want NotFound", code)
	}
}

// TestUnconfirmedUnresolvedVM: a VM whose ownership restart could not resolve
// has no follower and no proof that its process is gone; a detached journal
// whose start is not confirmed still ends LOST once it is unconfirmedBound
// old. A started one stays open (a start in flight is TestUnconfirmedGuards).
func TestUnconfirmedUnresolvedVM(t *testing.T) {
	id := ids.Sandbox()
	h := newHarness(t, harnessOptions{
		fallback: pingOnlyGuest{},
		prepare: func(t *testing.T, dataDir, imageDir string) {
			prepareVM(t, dataDir, imageDir, id, 30, 0)
			restartPlantJournals(t, dataDir, restartBoot(t),
				restartPlant{sandbox: id, command: "proc", process: 1, started: true},
				restartPlant{sandbox: id, command: "late", process: 2},
			)
		},
		findProcess: func(storage.VMMeta) (*pinnedProc, error) { return nil, errors.New("two processes claim this vm") },
		configure: func(cfg *Config) {
			cfg.unconfirmedEvery, cfg.unconfirmedBound = 50*time.Millisecond, 2*time.Second
		},
	})
	m := h.mg
	j, _ := m.output.store.Get(id, "late")
	young := func() bool { return time.Since(j.Created()) < 2*time.Second }
	// Only what is expected before the bound depends on the age.
	if young() {
		_, code := unconfRead(m, id, "late")
		if young() && code != codes.Unavailable {
			t.Errorf("before the bound: %v, want Unavailable", code)
		}
	}
	waitFor(t, "the unconfirmed journal to end", func() bool {
		j, _ := m.output.store.Get(id, "late")
		return j.Ended()
	})
	restartWant(t, m, id, "late", fateLost)
	if r, code := unconfRead(m, id, "late"); code != codes.OK || !r.GetDone() {
		t.Errorf("after the bound: %v, %v; want OK and done", r, code)
	}
	restartWant(t, m, id, "proc", fateOpen) // started: only its VM's end ends it
}

// holdGuest holds back the guest's Exec and StartProcess until hold is closed.
type holdGuest struct {
	guestv1.GuestServer
	hold chan struct{}
}

func (g *holdGuest) StartProcess(ctx context.Context, req *guestv1.StartProcessRequest) (*nodev1.Process, error) {
	select {
	case <-g.hold:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.GuestServer.StartProcess(ctx, req)
}

func (g *holdGuest) Exec(req *guestv1.ExecRequest, st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	select {
	case <-g.hold:
	case <-st.Context().Done():
		return st.Context().Err()
	}
	return g.GuestServer.Exec(req, st)
}

// unconfHeld makes a VM whose guest holds back its starts, with a bound of
// 300 ms looked at every 50 ms.
func unconfHeld(t *testing.T) (*capVM, func()) {
	t.Helper()
	hold := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(hold) }) }
	e := capSetup(t, harnessOptions{
		wrapGuest: func(g guestv1.GuestServer) guestv1.GuestServer { return &holdGuest{GuestServer: g, hold: hold} },
		configure: func(cfg *Config) {
			cfg.unconfirmedEvery, cfg.unconfirmedBound = 50*time.Millisecond, 300*time.Millisecond
		},
	})
	t.Cleanup(release)
	return e, release
}

// unconfWaitHeld waits until the journal of cmd exists and then for much
// longer than the bound, and reports whether it still has no end.
func unconfWaitHeld(e *capVM, cmd string) (open bool) {
	e.t.Helper()
	waitFor(e.t, "the journal of "+cmd, func() bool { _, ok := e.h.mg.output.store.Get(e.id, cmd); return ok })
	j := e.journal(cmd)
	time.Sleep(1500 * time.Millisecond) // five times the bound, thirty looks
	return !j.Ended()
}

// TestUnconfirmedGuards: endUnconfirmed leaves alone a start that is in
// flight, and an Exec, however old their journals are.
func TestUnconfirmedGuards(t *testing.T) {
	t.Run("start in flight", func(t *testing.T) {
		e, release := unconfHeld(t)
		type result struct {
			p   *nodev1.Process
			err error
		}
		got := make(chan result, 1)
		go func() {
			p, err := e.h.mg.StartProcess(t.Context(), e.startReq(1, "held", "echo hi"))
			got <- result{p, err}
		}()
		if !unconfWaitHeld(e, "held") {
			t.Error("the journal of a start in flight ended after the bound")
		}
		release()
		r := <-got
		if r.err != nil {
			t.Fatalf("StartProcess: %v", r.err)
		}
		e.reap(r.p)
		e.wantEnd("held", capExited, false)
		e.wantOutput("held", outjournal.Stdout, "hi\n")
	})
	t.Run("Exec", func(t *testing.T) {
		e, release := unconfHeld(t)
		x := e.exec(e.execReq("held", "echo hi"), nil)
		if !unconfWaitHeld(e, "held") {
			t.Error("the journal of an Exec ended after the bound")
		}
		release()
		if err := x.wait(t); err != nil {
			t.Fatal(err)
		}
		e.wantEnd("held", capExited, false)
		e.wantOutput("held", outjournal.Stdout, "hi\n")
	})
}

// TestUnconfirmedClockSetBack: a journal made "in the future", as when the wall
// clock was set back after it, ends all the same.
func TestUnconfirmedClockSetBack(t *testing.T) {
	id := ids.Sandbox()
	h := newHarness(t, harnessOptions{
		fallback: pingOnlyGuest{},
		prepare: func(t *testing.T, dataDir, imageDir string) {
			prepareVM(t, dataDir, imageDir, id, 30, 0)
			store, err := outjournal.Open(outjournal.Options{
				Dir: filepath.Join(dataDir, outputDir), MaxBytes: 1 << 30, MaxSandboxBytes: 1 << 28,
				BootID: restartBoot(t), Log: quietLog(),
				Now: func() time.Time { return time.Now().Add(24 * time.Hour) },
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Create(outjournal.Spec{Sandbox: id, Command: "late", ProcessID: 2}); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
		},
		findProcess: func(storage.VMMeta) (*pinnedProc, error) { return nil, errors.New("two processes claim this vm") },
		configure: func(cfg *Config) {
			cfg.unconfirmedEvery, cfg.unconfirmedBound = 50*time.Millisecond, 2*time.Second
		},
	})
	j, _ := h.mg.output.store.Get(id, "late")
	if time.Until(j.Created()) < time.Hour {
		t.Fatalf("the journal was made at %v, not in the future", j.Created())
	}
	waitFor(t, "the journal of the future to end", j.Ended)
	restartWant(t, h.mg, id, "late", fateLost)
}
