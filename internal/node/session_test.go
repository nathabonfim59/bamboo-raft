// Ready sessions (session.go): one per READY period, ended at every exit
// from READY with a cause wrapping errSessionEnded, and replaced by a new
// session (higher gen) at every return to READY. These tests run on the fake
// launcher and the in-process guest; no goroutine belongs to a session yet.

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// sessionOf returns the record's stored session (nil when none) and the
// record's session counter.
func sessionOf(t *testing.T, m *Manager, id string) (*readySession, uint64) {
	t.Helper()
	m.mu.Lock()
	v := m.vms[id]
	m.mu.Unlock()
	if v == nil {
		return nil, 0
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.session, v.sessionGen
}

// sessionLive requires the live session readySession returns for id, with a
// guest client and no open streams.
func sessionLive(t *testing.T, m *Manager, id string) *readySession {
	t.Helper()
	s, err := m.readySession(id)
	if err != nil {
		t.Fatalf("readySession(%s): %v", id, err)
	}
	if s.Err() != nil {
		t.Fatalf("readySession(%s) returned an ended session: %v", id, s.Err())
	}
	select {
	case <-s.Done():
		t.Fatalf("readySession(%s): Done is closed on a live session", id)
	default:
	}
	if s.sandboxID != id || s.client == nil || s.streams.Load() != 0 {
		t.Fatalf("session = {sandbox %q, client %v, streams %d}, want {%q, set, 0}", s.sandboxID, s.client, s.streams.Load(), id)
	}
	return s
}

// sessionEnded requires s to be done with a cause matching want.
func sessionEnded(t *testing.T, s *readySession, want error) {
	t.Helper()
	select {
	case <-s.Done():
	case <-time.After(5 * time.Second):
		t.Fatalf("session %d of %s is still live, want ended with %v", s.gen, s.sandboxID, want)
	}
	if err := s.Err(); !errors.Is(err, want) || !errors.Is(err, errSessionEnded) {
		t.Fatalf("session %d of %s ended with %v, want %v", s.gen, s.sandboxID, err, want)
	}
}

// sessionWantCode requires err to carry code.
func sessionWantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("error = %v (code %s), want %s", err, got, want)
	}
}

// TestReadySessionLifecycle: a READY VM has one live session; each way out
// of READY ends it with its reason, and readySession then answers like ready.
func TestReadySessionLifecycle(t *testing.T) {
	cases := []struct {
		name string
		// leave moves the VM out of READY.
		leave func(t *testing.T, h *harness, id string)
		cause error
		// code is readySession's code afterwards.
		code codes.Code
		// restart, when set, brings the VM back to READY.
		restart func(t *testing.T, h *harness, id string)
	}{
		{
			name: "stop",
			leave: func(t *testing.T, h *harness, id string) {
				if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
					t.Fatalf("StopVM: %v", err)
				}
			},
			cause: errSessionStopped,
			code:  codes.FailedPrecondition,
			restart: func(t *testing.T, h *harness, id string) {
				if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
					t.Fatalf("StartVM: %v", err)
				}
			},
		},
		{
			name:  "delete",
			leave: func(t *testing.T, h *harness, id string) { h.delete(id) },
			cause: errSessionDeleted,
			code:  codes.NotFound,
		},
		{
			name: "qemu exits",
			leave: func(t *testing.T, h *harness, id string) {
				h.launcher.lastProcess().exit(errors.New("qemu: exited"))
				waitFor(t, "FAILED state", func() bool {
					vm, err := h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
					return err == nil && vm.GetState() == nodev1.VMState_VM_STATE_FAILED
				})
			},
			cause: errSessionFailed,
			code:  codes.FailedPrecondition,
		},
		{
			name: "shutdown",
			leave: func(t *testing.T, h *harness, id string) {
				if err := h.mg.Shutdown(t.Context()); err != nil {
					t.Fatalf("Shutdown: %v", err)
				}
			},
			cause: errSessionShutdown,
			// The record stays READY for the next node process to adopt,
			// but its guest connection is gone.
			code: codes.FailedPrecondition,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			first := sessionLive(t, h.mg, id)
			if first.gen != 1 {
				t.Fatalf("first session gen = %d, want 1", first.gen)
			}

			tc.leave(t, h, id)
			sessionEnded(t, first, tc.cause)
			if s, _ := sessionOf(t, h.mg, id); s != nil {
				t.Fatalf("record still stores session %d after %s", s.gen, tc.name)
			}
			_, err := h.mg.readySession(id)
			sessionWantCode(t, err, tc.code)

			if tc.restart == nil {
				return
			}
			tc.restart(t, h, id)
			second := sessionLive(t, h.mg, id)
			if second.gen <= first.gen || second == first {
				t.Fatalf("session after restart gen = %d, want a new one above %d", second.gen, first.gen)
			}
			if first.Err() == nil {
				t.Fatal("the first session came back to life")
			}
		})
	}
}

// TestReadySessionBootFailureHasNone: a boot that never reaches READY never
// stores a session.
func TestReadySessionBootFailureHasNone(t *testing.T) {
	h := newHarness(t, harnessOptions{launcher: &fakeLauncher{failOnce: errors.New("qemu refused to start")}})
	id := ids.Sandbox()
	_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id,
		Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 256, DiskGib: defaultTestBaseGiB},
	})
	sessionWantCode(t, err, codes.Internal)
	if s, gen := sessionOf(t, h.mg, id); s != nil || gen != 0 {
		t.Fatalf("failed boot stored session %v (gen %d)", s, gen)
	}
	_, err = h.mg.readySession(id)
	sessionWantCode(t, err, codes.FailedPrecondition)
}

// TestReadySessionUnknown: an unknown or malformed id is NOT_FOUND.
func TestReadySessionUnknown(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	for _, id := range []string{ids.Sandbox(), "not-a-sandbox", ""} {
		_, err := h.mg.readySession(id)
		sessionWantCode(t, err, codes.NotFound)
	}
}

// TestReadySessionReset: a reset ends the session at its claim (BOOTING) and
// a new one with a higher gen starts once the reset VM is READY.
func TestReadySessionReset(t *testing.T) {
	env := resetvmSetup(t, resetvmOptions{})
	env.create()
	first := sessionLive(t, env.h.mg, env.id)

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	env.h.mg.beforeResetGate = func() {
		entered <- struct{}{}
		<-release
	}
	done := make(chan error, 1)
	go func() {
		_, err := env.h.mg.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: env.id})
		done <- err
	}()
	<-entered
	// Claimed: BOOTING, and the READY period is over.
	sessionEnded(t, first, errSessionReset)
	_, err := env.h.mg.readySession(env.id)
	sessionWantCode(t, err, codes.FailedPrecondition)
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("ResetVM: %v", err)
	}

	second := sessionLive(t, env.h.mg, env.id)
	if second.gen <= first.gen {
		t.Fatalf("session after reset gen = %d, want above %d", second.gen, first.gen)
	}
	if second.client == first.client {
		t.Fatal("the reset session kept the pre-reset guest client")
	}
}

// TestReadySessionAbortedResetRearms: a reset canceled before it touched the
// guest puts READY back with the old connection and a new session.
func TestReadySessionAbortedResetRearms(t *testing.T) {
	env := resetvmSetup(t, resetvmOptions{})
	env.create()
	first := sessionLive(t, env.h.mg, env.id)

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	env.h.mg.beforeResetGate = func() {
		entered <- struct{}{}
		<-release
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := env.h.mg.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: env.id})
		done <- err
	}()
	<-entered
	sessionEnded(t, first, errSessionReset)
	cancel()
	sessionWantCode(t, <-done, codes.Canceled)
	close(release)

	resetvmWaitState(t, env.h.mg, env.id, nodev1.VMState_VM_STATE_READY)
	second := sessionLive(t, env.h.mg, env.id)
	if second.gen <= first.gen {
		t.Fatalf("session after the aborted reset gen = %d, want above %d", second.gen, first.gen)
	}
	if second.client != first.client {
		t.Fatal("the aborted reset replaced the guest client it never touched")
	}
	if got := env.dialCount(); got != 1 {
		t.Fatalf("guest dials = %d, want only the boot's", got)
	}
}

// TestReadySessionFailedDeleteRearms: DeleteVM's fence ends the session; a
// delete that fails before detaching the guest lifts the fence and the
// still-READY VM gets a new session.
func TestReadySessionFailedDeleteRearms(t *testing.T) {
	h := newHarness(t, harnessOptions{launcher: &fakeLauncher{stopErr: errors.New("still running")}})
	id := ids.Sandbox()
	h.create(id, nil)
	first := sessionLive(t, h.mg, id)

	fenced := false
	h.mg.beforeDeleteRemove = func() {
		fenced = true
		sessionEnded(t, first, errSessionDeleted)
		if s, _ := sessionOf(t, h.mg, id); s != nil {
			t.Errorf("fenced record stores session %d", s.gen)
		}
		_, err := h.mg.readySession(id)
		if status.Code(err) != codes.NotFound {
			t.Errorf("readySession while fenced = %v, want NOT_FOUND", err)
		}
	}
	_, err := h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id})
	sessionWantCode(t, err, codes.Internal)
	if !fenced {
		t.Fatal("the delete never reached its removal step")
	}
	h.mg.beforeDeleteRemove = nil

	if vm := resetvmState(t, h.mg, id); vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("state after the failed delete = %s, want READY", vm.GetState())
	}
	second := sessionLive(t, h.mg, id)
	if second.gen <= first.gen || second.client != first.client {
		t.Fatalf("session after the failed delete = gen %d (same client %t), want a new gen above %d on the same client",
			second.gen, second.client == first.client, first.gen)
	}

	h.launcher.lastProcess().setStopErr(nil)
	h.delete(id)
	sessionEnded(t, second, errSessionDeleted)
}

// TestReadySessionHelpers covers the helpers' edge rules directly: leave is
// idempotent, enter replaces a stored session, setStateLocked refuses READY
// and rearm only starts a session for a servable READY record.
func TestReadySessionHelpers(t *testing.T) {
	parent, cancelParent := context.WithCancel(t.Context())
	defer cancelParent()
	v := &vm{id: ids.Sandbox(), state: nodev1.VMState_VM_STATE_READY}
	v.mu.Lock()
	defer v.mu.Unlock()

	// No client: rearm does nothing.
	v.rearmReadyLocked(parent)
	if v.session != nil {
		t.Fatal("rearm started a session without a guest client")
	}

	v.client = sessionFakeClient{}
	first := v.enterReadyLocked(parent, 0)
	second := v.enterReadyLocked(parent, 0)
	sessionEnded(t, first, errSessionReplaced)
	if v.session != second || second.gen != first.gen+1 {
		t.Fatalf("enter stored gen %d, want %d", v.session.gen, first.gen+1)
	}

	// setStateLocked(READY) is refused: the session ends, the state stays.
	v.state = nodev1.VMState_VM_STATE_BOOTING
	v.setStateLocked(nodev1.VMState_VM_STATE_READY, errSessionFailed)
	if v.state != nodev1.VMState_VM_STATE_BOOTING || v.session != nil {
		t.Fatalf("setStateLocked(READY) published %s with session %v", vmStateName(v.state), v.session)
	}
	sessionEnded(t, second, errSessionFailed)
	v.leaveReadyLocked(errSessionStopped) // idempotent
	if !errors.Is(second.Err(), errSessionFailed) {
		t.Fatalf("a second leave changed the cause to %v", second.Err())
	}

	// rearm refuses a non-READY or deleting record.
	v.rearmReadyLocked(parent)
	v.state = nodev1.VMState_VM_STATE_READY
	v.deleting = true
	v.rearmReadyLocked(parent)
	if v.session != nil {
		t.Fatal("rearm started a session for a BOOTING or deleting record")
	}
	v.deleting = false
	v.rearmReadyLocked(parent)
	third := v.session
	if third == nil || third.Err() != nil {
		t.Fatal("rearm did not start a session for a servable READY record")
	}

	// detach ends the session and clears the connection.
	if conn := v.detachGuestLocked(errSessionStopped); conn != nil || v.client != nil {
		t.Fatalf("detach left conn %v client %v", conn, v.client)
	}
	sessionEnded(t, third, errSessionStopped)

	// A session's context is a child of the manager's.
	v.client = sessionFakeClient{}
	fourth := v.enterReadyLocked(parent, 0)
	cancelParent()
	select {
	case <-fourth.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the session outlived its parent context")
	}
}

// sessionFakeClient is a stand-in guest client for the helper test; it is
// never called.
type sessionFakeClient struct{ guestv1.GuestClient }

// TestNormalizePhase3 covers the manager's Phase 3 defaults and bounds.
func TestNormalizePhase3(t *testing.T) {
	cases := []struct {
		name string
		in   Config
		want Config
		bad  bool
	}{
		{
			name: "defaults",
			want: Config{PortStreamsPerVM: 256, PortStreams: 4096, PortMark: 0x6262, HealthInterval: 15 * time.Second},
		},
		{
			name: "per-node default follows a larger per-vm cap",
			in:   Config{PortStreamsPerVM: 5000},
			want: Config{PortStreamsPerVM: 5000, PortStreams: 5000, PortMark: 0x6262, HealthInterval: 15 * time.Second},
		},
		{
			name: "explicit",
			in:   Config{PortStreamsPerVM: 1, PortStreams: 1, PortMark: 7, HealthInterval: 5 * time.Minute},
			want: Config{PortStreamsPerVM: 1, PortStreams: 1, PortMark: 7, HealthInterval: 5 * time.Minute},
		},
		{name: "per-vm over max", in: Config{PortStreamsPerVM: MaxPortStreamsPerVM + 1}, bad: true},
		{name: "per-node below per-vm", in: Config{PortStreamsPerVM: 10, PortStreams: 9}, bad: true},
		{name: "per-node over max", in: Config{PortStreams: MaxPortStreams + 1}, bad: true},
		{name: "health below min", in: Config{HealthInterval: time.Second - 1}, bad: true},
		{name: "health negative", in: Config{HealthInterval: -time.Second}, bad: true},
		{name: "health over max", in: Config{HealthInterval: MaxHealthInterval + 1}, bad: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.in
			err := normalizePhase3(&cfg)
			if tc.bad {
				if err == nil {
					t.Fatalf("normalizePhase3(%+v) accepted a bad value", tc.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("normalizePhase3(%+v): %v", tc.in, err)
			}
			got := [4]any{cfg.PortStreamsPerVM, cfg.PortStreams, cfg.PortMark, cfg.HealthInterval}
			want := [4]any{tc.want.PortStreamsPerVM, tc.want.PortStreams, tc.want.PortMark, tc.want.HealthInterval}
			if got != want {
				t.Fatalf("normalizePhase3(%+v) = %v, want %v", tc.in, got, want)
			}
		})
	}
}
