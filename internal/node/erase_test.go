package node

// The fence of an erase (quiesce, work.go): calls held in the middle are ended
// or waited for, none of them leaves anything of the sandbox afterwards, and
// DeleteVM keeps its own waits.

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// eraseChain is the chain the snapshots of these tests write.
const eraseChain = "01890a5d-ac96-774b-bcce-b302099a8057"

// eraseNames lists what below the data directory has the id in its name.
func eraseNames(t *testing.T, h *harness, id string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(h.dataDir, func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err == nil && strings.Contains(d.Name(), id) {
			out = append(out, path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// eraseCtx bounds an erase that has nothing to wait for.
func eraseCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// eraseHalf quiesces the sandbox and erases its journals, which is all that
// the fence has to keep still.
func eraseHalf(t *testing.T, h *harness, id string) (lift func()) {
	t.Helper()
	lift, err := h.mg.quiesce(eraseCtx(t), id)
	if err != nil {
		t.Fatalf("quiesce: %v", err)
	}
	if left, err := h.mg.output.store.Erase(eraseCtx(t), id); err != nil || left != 0 {
		t.Fatalf("erase the journals = %d, %v", left, err)
	}
	return lift
}

// eraseStill checks that nothing of the sandbox is there, now and a moment
// later, and that the registry is empty once the fence is gone.
func eraseStill(t *testing.T, h *harness, id string, lift func()) {
	t.Helper()
	for range 2 {
		if names := eraseNames(t, h, id); len(names) != 0 {
			t.Errorf("left or written after the fence: %v", names)
		}
		time.Sleep(100 * time.Millisecond)
	}
	lift()
	waitFor(t, "an empty registry", func() bool { return workLeft(&h.mg.work) == 0 })
}

func eraseWait(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(15 * time.Second):
		t.Fatal("the held call did not return")
		return nil
	}
}

func eraseReached(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(15 * time.Second):
		t.Fatal("the call never reached its hold")
	}
}

// erasePutStore holds every Put until its context ends, like a store that does
// not answer.
type erasePutStore struct {
	objstore.Store
	once    sync.Once
	entered chan struct{}
	puts    atomic.Int64
}

func (s *erasePutStore) PutIfAbsent(ctx context.Context, _ string, _ io.Reader, _ int64) error {
	s.puts.Add(1)
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return ctx.Err()
}

// erasePutStream is a PutFile whose caller stops sending after the header.
type erasePutStream struct {
	grpc.ServerStream
	ctx     context.Context
	first   *nodev1.PutFileRequest
	waiting chan struct{}
	release chan struct{}
}

func (s *erasePutStream) Context() context.Context { return s.ctx }

func (s *erasePutStream) Recv() (*nodev1.PutFileRequest, error) {
	if first := s.first; first != nil {
		s.first = nil
		return first, nil
	}
	close(s.waiting)
	<-s.release
	return nil, status.Error(codes.Canceled, "the caller left")
}

func (s *erasePutStream) SendAndClose(*nodev1.PutFileResponse) error { return nil }

// TestEraseHeldCalls holds one call in the middle and erases its sandbox. The
// erase returns, the call ends with its code, and nothing is written later,
// not even when the hold goes.
func TestEraseHeldCalls(t *testing.T) {
	type held struct {
		h    *harness
		id   string
		done <-chan error
		// release lets go of a hold that only its caller can end.
		release func()
		check   func(t *testing.T)
	}
	background := func(f func() error) <-chan error {
		done := make(chan error, 1)
		go func() { done <- f() }()
		return done
	}
	tests := []struct {
		name  string
		code  codes.Code
		stage func(t *testing.T) held
	}{
		{"CreateVM in its boot", codes.Aborted, func(t *testing.T) held {
			h, id := newHarness(t, harnessOptions{launcher: &fakeLauncher{block: true}}), ids.Sandbox()
			done := background(func() error {
				_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: snapshotResources(1)})
				return err
			})
			waitFor(t, "the boot", func() bool { return h.launcher.count() == 1 })
			return held{h: h, id: id, done: done}
		}},
		{"Exec whose caller does not read", codes.Unavailable, func(t *testing.T) held {
			e := capSetup(t, harnessOptions{})
			reached, release := make(chan struct{}), make(chan struct{})
			once, free := sync.OnceFunc(func() { close(reached) }), sync.OnceFunc(func() { close(release) })
			t.Cleanup(free)
			x := e.exec(e.execReq("cmd-1", "echo up; "+capWait("go")), func(*nodev1.ExecEvent) error {
				once()
				<-release
				return nil
			})
			eraseReached(t, reached)
			return held{h: e.h, id: e.id, done: x.done, release: free}
		}},
		{"StartProcess", codes.NotFound, func(t *testing.T) held {
			g, reached := &capGuest{}, make(chan struct{})
			g.start = func(ctx context.Context, _ func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
				close(reached)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			done := background(func() error {
				_, err := e.h.mg.StartProcess(t.Context(), e.startReq(7, "cmd-1", "true"))
				return err
			})
			eraseReached(t, reached)
			return held{h: e.h, id: e.id, done: done}
		}},
		{"StartProcess whose caller left", codes.Canceled, func(t *testing.T) held {
			g, reached := &capGuest{}, make(chan struct{})
			g.start = func(ctx context.Context, _ func(context.Context) (*nodev1.Process, error)) (*nodev1.Process, error) {
				close(reached)
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			e := capSetup(t, harnessOptions{wrapGuest: g.wrap})
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				_, err := e.h.mg.StartProcess(ctx, e.startReq(7, "cmd-1", "true"))
				done <- err
			}()
			eraseReached(t, reached)
			cancel()
			waitFor(t, "the caller to leave", func() bool { return len(done) == 1 })
			if workLeft(&e.h.mg.work) != 1 {
				t.Error("the start left the registry with its caller")
			}
			return held{h: e.h, id: e.id, done: done}
		}},
		{"PutFile whose caller does not send", codes.Canceled, func(t *testing.T) held {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			s := &erasePutStream{ctx: t.Context(), waiting: make(chan struct{}), release: make(chan struct{}),
				first: &nodev1.PutFileRequest{Part: &nodev1.PutFileRequest_Header_{Header: &nodev1.PutFileRequest_Header{
					SandboxId: id, Path: "late.txt",
				}}}}
			free := sync.OnceFunc(func() { close(s.release) })
			t.Cleanup(free)
			done := background(func() error { return h.mg.PutFile(s) })
			eraseReached(t, s.waiting)
			return held{h: h, id: id, done: done, release: free}
		}},
		{"SnapshotVM in its upload", codes.Aborted, func(t *testing.T) held {
			store := &erasePutStore{Store: memstore.New(), entered: make(chan struct{})}
			env := snapvmSetup(t, func(cfg *Config) { cfg.Store = store })
			env.h.mg.work.putWait = 300 * time.Millisecond
			done := background(func() error { _, err := env.snapshot(t, 1, eraseChain, nil); return err })
			eraseReached(t, store.entered)
			return held{h: env.h, id: env.id, done: done, check: func(t *testing.T) {
				puts := store.puts.Load()
				time.Sleep(100 * time.Millisecond)
				if n := store.puts.Load(); n != puts {
					t.Errorf("%d Puts began after the fence", n-puts)
				}
			}}
		}},
		{"SnapshotVM of a stopped VM", codes.Aborted, func(t *testing.T) held {
			env := snapvmStoppedSetup(t)
			env.disk.block, env.disk.entered = true, make(chan struct{})
			done := background(func() error {
				_, err := env.h.mg.SnapshotVM(t.Context(), &nodev1.SnapshotVMRequest{SandboxId: maintTestID, ChainId: eraseChain, Generation: 1})
				return err
			})
			eraseReached(t, env.disk.entered)
			return held{h: env.h, id: maintTestID, done: done, check: func(t *testing.T) {
				// Cut off like under DeleteVM: killed, not asked to quit.
				env.fq.mu.Lock()
				defer env.fq.mu.Unlock()
				if slices.Contains(env.fq.commands, "quit") {
					t.Error("the maintenance QEMU was asked to quit")
				}
			}}
		}},
		{"SaveSnapshot", codes.NotFound, func(t *testing.T) held {
			reached := make(chan struct{})
			h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
				cfg.afterSnapshotFreeze = func(ctx context.Context) error {
					close(reached)
					<-ctx.Done()
					return ctx.Err()
				}
			}})
			id := ids.Sandbox()
			h.create(id, nil)
			done := background(func() error { return saveSnapshot(t.Context(), h.mg, id, "held") })
			eraseReached(t, reached)
			return held{h: h, id: id, done: done, check: func(t *testing.T) {
				if _, _, frozen := h.freezer.state(); frozen {
					t.Error("the guest stayed frozen")
				}
				stages, err := filepath.Glob(filepath.Join(h.dataDir, "snapshots", "staging", "*"))
				if err != nil || len(stages) != 0 || infoHasSnapshot(t, h.mg, "held") {
					t.Errorf("the snapshot left %v, %v", stages, err)
				}
			}}
		}},
		{"ApplyEnvironment", codes.NotFound, func(t *testing.T) held {
			e, _ := envTestSetup(t, true, true)
			entered, hold := make(chan struct{}, 1), make(chan struct{})
			t.Cleanup(func() { close(hold) })
			e.guests.latest().set(func(g *envTestGuest) { g.entered, g.hold = entered, hold })
			req := envRequest(1)
			req.OpenIngress = true
			done := background(func() error { _, err := e.apply(t, t.Context(), req); return err })
			eraseReached(t, entered)
			return held{h: e.h, id: e.id, done: done}
		}},
		{"StopVM behind another operation", codes.NotFound, func(t *testing.T) held {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			v, err := h.mg.lookup(id)
			if err != nil {
				t.Fatal(err)
			}
			if err := acquireVMOperation(t.Context(), v); err != nil {
				t.Fatal(err)
			}
			done := background(func() error {
				_, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id})
				return err
			})
			waitFor(t, "StopVM", func() bool { return workLeft(&h.mg.work) == 1 })
			// The other operation ends only once StopVM was cut off.
			out := make(chan error, 1)
			go func() {
				out <- <-done
				releaseVMOperation(v)
			}()
			return held{h: h, id: id, done: out}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.stage(t)
			lift := eraseHalf(t, c.h, c.id)
			if c.release != nil {
				c.release()
			}
			if err := eraseWait(t, c.done); status.Code(err) != tt.code {
				t.Errorf("the held call = %v, want %v", err, tt.code)
			}
			if c.check != nil {
				c.check(t)
			}
			eraseStill(t, c.h, c.id, lift)
		})
	}
}

// eraseWithin runs quiesce on ctx and fails the test by name when it has not
// returned a few seconds after ctx ended: a wait that ignores its context.
func eraseWithin(t *testing.T, h *harness, ctx context.Context, id, what string) (lift func(), err error) {
	t.Helper()
	type result struct {
		lift func()
		err  error
	}
	res := make(chan result, 1)
	go func() {
		lift, err := h.mg.quiesce(ctx, id)
		res <- result{lift, err}
	}()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case r := <-res:
		return r.lift, r.err
	case <-ctx.Done():
	case <-timer.C:
		t.Fatalf("quiesce did not return: %s", what)
	}
	select {
	case r := <-res:
		return r.lift, r.err
	case <-time.After(3 * time.Second):
		t.Fatalf("quiesce did not end with its context: %s", what)
		return nil, nil
	}
}

// eraseBlocked starts a quiesce and checks that it waits, then releases what
// it waits for and returns the lift.
func eraseBlocked(t *testing.T, h *harness, id string, release func()) (lift func()) {
	t.Helper()
	short, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	if _, err := eraseWithin(t, h, short, id, "it does not wait for the held call"); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("quiesce under a held call = %v, want DEADLINE_EXCEEDED", err)
	}
	if h.mg.work.fenced(id) {
		t.Error("a failed quiesce left its fence")
	}
	type result struct {
		lift func()
		err  error
	}
	res := make(chan result, 1)
	go func() {
		lift, err := eraseWithin(t, h, eraseCtx(t), id, "after the held call ended")
		res <- result{lift, err}
	}()
	waitFor(t, "the fence", func() bool { return h.mg.work.fenced(id) })
	time.Sleep(50 * time.Millisecond)
	if len(res) != 0 {
		t.Fatalf("quiesce returned under a held call: %v", (<-res).err)
	}
	release()
	r := <-res
	if r.err != nil {
		t.Fatalf("quiesce: %v", r.err)
	}
	return r.lift
}

// TestEraseWaitsForWork: work that can't be cancelled is waited for, within the
// caller's context.
func TestEraseWaitsForWork(t *testing.T) {
	t.Run("a journal being made", func(t *testing.T) {
		e := capSetup(t, harnessOptions{})
		v, err := e.h.mg.lookup(e.id)
		if err != nil {
			t.Fatal(err)
		}
		v.mu.Lock() // the Exec is in the registry and not admitted yet
		unlock := sync.OnceFunc(v.mu.Unlock)
		t.Cleanup(unlock) // before the harness's: a failed test must let it shut down
		x := e.exec(e.execReq("cmd-1", "true"), nil)
		waitFor(t, "the Exec in the registry", func() bool { return workLeft(&e.h.mg.work) == 1 })
		lift := eraseBlocked(t, e.h, e.id, unlock)
		_ = x.wait(t)
		if left, err := e.h.mg.output.store.Erase(eraseCtx(t), e.id); err != nil || left != 0 {
			t.Fatalf("erase the journals = %d, %v", left, err)
		}
		eraseStill(t, e.h, e.id, lift)
	})
	t.Run("PublishPort", func(t *testing.T) {
		e := rawPortSetup(t, rawPortPool, harnessOptions{})
		id := e.create()
		hold, reached, release := rawPortGate(t)
		e.net.mu.Lock()
		e.net.holdPublish = hold
		e.net.mu.Unlock()
		done := make(chan error, 1)
		go func() {
			_, err := e.h.mg.PublishPort(t.Context(), &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 80, Protocol: nodev1.Protocol_PROTOCOL_TCP})
			done <- err
		}()
		rawPortAwait(t, reached)
		lift := eraseBlocked(t, e.h, id, release)
		sessionWantCode(t, eraseWait(t, done), codes.NotFound)
		if _, ok := e.h.mg.networkAllocation(id); ok {
			t.Error("the sandbox has a network allocation")
		}
		eraseStill(t, e.h, id, lift)
	})
	t.Run("a self-fence", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.create(id, nil)
		gate, entered := make(chan struct{}), make(chan struct{}, 1)
		h.launcher.lastProcess().stageStop(gate, entered)
		done := make(chan struct{})
		go func() { defer close(done); h.mg.Fence(t.Context(), 60) }()
		eraseReached(t, entered)
		lift := eraseBlocked(t, h, id, func() {
			// The self-fence has the process handle: until it is done nothing
			// proves that QEMU is gone, so its disk must still be there.
			if len(eraseNames(t, h, id)) == 0 {
				t.Error("the disk was removed under a live process")
			}
			close(gate)
		})
		eraseReached(t, done)
		eraseStill(t, h, id, lift)
	})
	t.Run("a create without a record", func(t *testing.T) {
		var block atomic.Bool
		block.Store(true)
		entered, release := make(chan struct{}), make(chan struct{})
		h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
			cfg.snapshotOptions.Copy = blockingTestCopy(entered, release, &block)
		}})
		source, child := ids.Sandbox(), ids.Sandbox()
		h.create(source, nil)
		saved, created := make(chan error, 1), make(chan error, 1)
		go func() { saved <- saveSnapshot(t.Context(), h.mg, source, "pinned") }()
		eraseReached(t, entered)
		go func() {
			_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: child, FromSnapshot: "pinned", Resources: snapshotResources(1)})
			created <- err
		}()
		waitFor(t, "the create", func() bool {
			h.mg.mu.Lock()
			defer h.mg.mu.Unlock()
			return h.mg.creating[child] == 1
		})
		lift := eraseBlocked(t, h, child, func() { close(release) })
		sessionWantCode(t, eraseWait(t, created), codes.Aborted)
		if err := eraseWait(t, saved); err != nil {
			t.Errorf("another sandbox's SaveSnapshot: %v", err)
		}
		eraseStill(t, h, child, lift)
	})
}

// TestEraseRefusesNewWork: with the fence up and the VM still there, a boot is
// ABORTED and every call that writes is NOT_FOUND, also after a DeleteVM of the
// id; afterwards the VM works as before.
func TestEraseRefusesNewWork(t *testing.T) {
	e := capSetup(t, harnessOptions{configure: func(cfg *Config) { cfg.Store = memstore.New() }})
	m, id, ctx := e.h.mg, e.id, t.Context()
	stopped := ids.Sandbox()
	e.h.create(stopped, nil)
	if _, err := m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: stopped, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	calls := eraseCalls(m)
	lift := workFence(t, &m.work, id)
	liftStopped := workFence(t, &m.work, stopped)
	for name, call := range calls {
		want := codes.NotFound
		if name == "CreateVM" {
			want = codes.Aborted
		}
		if err := call(ctx, id); status.Code(err) != want {
			t.Errorf("%s under the fence = %v, want %v", name, err, want)
		}
	}
	_, err := m.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: stopped})
	sessionWantCode(t, err, codes.Aborted)
	unknown := ids.Sandbox()
	liftUnknown := workFence(t, &m.work, unknown)
	// DeleteVM answers for an unknown id at once. It must not open the way for
	// a create while the erase still removes things.
	e.h.delete(unknown)
	sessionWantCode(t, calls["CreateVM"](ctx, unknown), codes.Aborted)
	liftUnknown()
	lift()
	liftStopped()
	if err := e.exec(e.execReq("cmd-1", "true"), nil).wait(t); err != nil {
		t.Errorf("Exec after the fence: %v", err)
	}
	if err := calls["CreateVM"](ctx, unknown); err != nil {
		t.Errorf("CreateVM after the fence: %v", err)
	}
}

// eraseCalls are the calls that look at the fence, by name.
func eraseCalls(m *Manager) map[string]func(context.Context, string) error {
	return map[string]func(context.Context, string) error{
		"CreateVM": func(ctx context.Context, id string) error {
			_, err := m.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: snapshotResources(1)})
			return err
		},
		"StopVM": func(ctx context.Context, id string) error {
			_, err := m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id})
			return err
		},
		"ResetVM": func(ctx context.Context, id string) error {
			_, err := m.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id})
			return err
		},
		"SnapshotVM": func(ctx context.Context, id string) error {
			_, err := m.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: id, ChainId: eraseChain, Generation: 1})
			return err
		},
		"SaveSnapshot": func(ctx context.Context, id string) error { return saveSnapshot(ctx, m, id, "s") },
		"ApplyEnvironment": func(ctx context.Context, id string) error {
			req := envRequest(1)
			req.SandboxId = id
			_, err := m.ApplyEnvironment(ctx, req)
			return err
		},
		"Exec": func(ctx context.Context, id string) error {
			return m.Exec(&nodev1.ExecRequest{SandboxId: id, CommandId: "c", Command: "true", Capture: &nodev1.Capture{Enabled: true}}, &capStream{ctx: ctx})
		},
		"StartProcess": func(ctx context.Context, id string) error {
			_, err := m.StartProcess(ctx, &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 1, CommandId: "c", Command: "true", Capture: &nodev1.Capture{Enabled: true}})
			return err
		},
	}
}

// TestEraseWorkLeavesOnErrors: a call that finds no VM, or that is refused,
// leaves nothing in the registry.
func TestEraseWorkLeavesOnErrors(t *testing.T) {
	e := rawPortSetup(t, rawPortPool, harnessOptions{})
	m, ctx := e.h.mg, t.Context()
	calls := eraseCalls(m)
	delete(calls, "CreateVM")
	calls["PublishPort"] = func(ctx context.Context, id string) error {
		_, err := m.PublishPort(ctx, &nodev1.PublishPortRequest{SandboxId: id, GuestPort: 80})
		return err
	}
	calls["UnpublishPort"] = func(ctx context.Context, id string) error {
		_, err := m.UnpublishPort(ctx, &nodev1.UnpublishPortRequest{SandboxId: id})
		return err
	}
	stopped := e.create()
	if _, err := m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: stopped, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	for name, call := range calls {
		for _, id := range []string{ids.Sandbox(), "", "../x", stopped} {
			if name == "SaveSnapshot" && id == stopped || name == "StopVM" && id == stopped {
				continue // these succeed
			}
			if err := call(ctx, id); err == nil {
				t.Errorf("%s(%q) succeeded", name, id)
			}
			if n := workLeft(&m.work); n != 0 {
				t.Fatalf("%s(%q) left %d ids in the registry", name, id, n)
			}
		}
	}
}

// TestEraseAfterDeleteWaitsForUpload: a Put that DeleteVM cut off counts for
// the erase that follows at once.
func TestEraseAfterDeleteWaitsForUpload(t *testing.T) {
	store := &erasePutStore{Store: memstore.New(), entered: make(chan struct{})}
	env := snapvmSetup(t, func(cfg *Config) { cfg.Store = store })
	const hold = 700 * time.Millisecond
	env.h.mg.work.putWait = hold
	done := make(chan error, 1)
	go func() { _, err := env.snapshot(t, 1, eraseChain, nil); done <- err }()
	eraseReached(t, store.entered)
	begin := time.Now()
	env.h.delete(env.id)
	if d := time.Since(begin); d >= hold {
		t.Errorf("DeleteVM took %s: it must not wait for the store", d)
	}
	sessionWantCode(t, eraseWait(t, done), codes.Aborted)
	short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := env.h.mg.quiesce(short, env.id); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("erase right after the delete = %v, want DEADLINE_EXCEEDED", err)
	}
	lift := eraseHalf(t, env.h, env.id)
	if d := time.Since(begin); d < hold {
		t.Errorf("the erase answered %s after the upload was cut off, want at least %s", d, hold)
	}
	eraseStill(t, env.h, env.id, lift)
}

// eraseAnswerStore answers every Put with err.
type eraseAnswerStore struct {
	objstore.Store
	err  error
	puts int
}

func (s *eraseAnswerStore) PutIfAbsent(context.Context, string, io.Reader, int64) error {
	s.puts++
	return s.err
}

// TestUploadStore: which ends of a Put an erase has to wait for, and no Put
// once the call is cut off.
func TestUploadStore(t *testing.T) {
	id := ids.Sandbox()
	for _, tt := range []struct {
		name  string
		err   error
		noted bool
	}{
		{"stored", nil, false},
		{"exists", objstore.ErrExists, false},
		{"cancelled", context.Canceled, true},
		{"transport", errors.New("connection reset"), true},
	} {
		inner := &eraseAnswerStore{err: tt.err}
		m := &Manager{cfg: Config{Store: inner}}
		err := m.uploadStore(id).PutIfAbsent(t.Context(), "k", strings.NewReader(""), 0)
		if !errors.Is(err, tt.err) || workLeft(&m.work) != map[bool]int{true: 1}[tt.noted] {
			t.Errorf("%s: %v, noted %d", tt.name, err, workLeft(&m.work))
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		m = &Manager{cfg: Config{Store: inner}}
		if err := m.uploadStore(id).PutIfAbsent(ctx, "k", strings.NewReader(""), 0); !errors.Is(err, context.Canceled) {
			t.Errorf("%s: Put of a cancelled call = %v", tt.name, err)
		}
		if inner.puts != 1 || workLeft(&m.work) != 0 {
			t.Errorf("%s: a cancelled call began a Put", tt.name)
		}
	}
}

// TestEraseFailureLeavesVM: a quiesce that fails lifts the fence, keeps the VM
// and can be repeated; afterwards the id can be used again.
func TestEraseFailureLeavesVM(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	proc := h.launcher.lastProcess()
	proc.setStopErr(errors.New("injected"))
	_, err := h.mg.quiesce(eraseCtx(t), id)
	sessionWantCode(t, err, codes.Internal)
	if _, err := h.mg.lookup(id); err != nil || len(eraseNames(t, h, id)) == 0 {
		t.Fatalf("the VM is gone under a live process: %v", err)
	}
	proc.setStopErr(nil)
	eraseStill(t, h, id, eraseHalf(t, h, id))
	h.create(id, nil)
	execWorks(t, h, id)
	// Unknown ids are fenced like any other.
	other := ids.Sandbox()
	eraseStill(t, h, other, eraseHalf(t, h, other))
}

// TestSelfFenceDuringErase: a self-fence waits for an erase instead of leaving
// the VM out: one that is still there afterwards is stopped.
func TestSelfFenceDuringErase(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	lift := workFence(t, &h.mg.work, id)
	done := make(chan struct{})
	go func() { defer close(done); h.mg.Fence(t.Context(), 60) }()
	select {
	case <-done:
		t.Fatal("the self-fence left out a VM that runs")
	case <-time.After(100 * time.Millisecond):
	}
	lift()
	eraseReached(t, done)
	if vm, _ := fenceState(t, h.mg, id); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() == 0 {
		t.Errorf("after the erase the VM is %s, fenced at %d", vm.GetState(), vm.GetFencedAtUnixMs())
	}
}

// TestDeleteKeepsItsWaits: none of DeleteVM's three waits ends with its caller,
// as before, and all of them end with an erase's.
func TestDeleteKeepsItsWaits(t *testing.T) {
	remove := func(m *Manager, ctx context.Context, id string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
			done <- err
		}()
		return done
	}
	still := func(t *testing.T, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			t.Fatalf("DeleteVM ended with its caller: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Run("boot cleanup and joined delete", func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
			// A disk tool that does not end with its context.
			cfg.Imager.(*fakeImager).createHook = func(ctx context.Context) error {
				close(entered)
				<-release
				return ctx.Err()
			}
		}})
		id := ids.Sandbox()
		created := make(chan error, 1)
		go func() {
			_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: snapshotResources(1)})
			created <- err
		}()
		eraseReached(t, entered)
		t.Cleanup(free) // before the harness's: a failed test must let it shut down
		v, err := h.mg.lookup(id)
		if err != nil {
			t.Fatal(err)
		}
		// The erase first: its wait for the boot ends with its context.
		short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := eraseWithin(t, h, short, id, "its wait for the boot's cleanup"); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("quiesce = %v, want DEADLINE_EXCEEDED", err)
		}
		ctx, leave := context.WithCancel(t.Context())
		defer leave()
		owner := remove(h.mg, ctx, id)
		waitFor(t, "DeleteVM at the boot's cleanup", func() bool {
			v.mu.Lock()
			defer v.mu.Unlock()
			return v.deleting && len(v.snapshotGate) == 0
		})
		joined := remove(h.mg, ctx, id)
		waitFor(t, "the second DeleteVM", func() bool {
			v.mu.Lock()
			defer v.mu.Unlock()
			return v.deleteWaiters == 1
		})
		short, cancel = context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if _, err := eraseWithin(t, h, short, id, "its wait for the joined delete"); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("quiesce that joins a delete = %v, want DEADLINE_EXCEEDED", err)
		}
		leave()
		still(t, owner)
		still(t, joined)
		free()
		for _, done := range []<-chan error{owner, joined} {
			if err := eraseWait(t, done); err != nil {
				t.Errorf("DeleteVM: %v", err)
			}
		}
		_ = eraseWait(t, created)
	})
	t.Run("creates without a record", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		h.mg.mu.Lock()
		h.mg.creating[id]++
		h.mg.mu.Unlock()
		ctx, leave := context.WithCancel(t.Context())
		defer leave()
		done := remove(h.mg, ctx, id)
		waitFor(t, "the fence", func() bool {
			h.mg.mu.Lock()
			defer h.mg.mu.Unlock()
			return h.mg.fence[id] != nil
		})
		leave()
		still(t, done)
		h.mg.createDone(id)
		if err := eraseWait(t, done); err != nil {
			t.Errorf("DeleteVM: %v", err)
		}
	})
}

// TestEraseAfterRestartWaitsForUpload: a snapshot that a crash cut off may
// have left an upload the store still carries out. After the restart its
// sandbox's erase waits as for any upload without an answer.
func TestEraseAfterRestartWaitsForUpload(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	cut, other := ids.Sandbox(), ids.Sandbox()
	for _, id := range []string{cut, other} {
		h.create(id, nil)
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.mg.store.SetSnapshotInProgress(cut); err != nil {
		t.Fatal(err)
	}
	if err := h.mg.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	const hold = 700 * time.Millisecond
	cfg := h.mg.cfg
	cfg.unansweredPutWait = hold
	// New notes the upload while it starts: the wait is counted from before.
	noted := time.Now()
	m, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New after the crash: %v", err)
	}
	begin := time.Now()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	h.mg = m
	lift := eraseHalf(t, h, other)
	if d := time.Since(begin); d >= hold {
		t.Errorf("a sandbox without a cut snapshot waited %s", d)
	}
	eraseStill(t, h, other, lift)
	lift = eraseHalf(t, h, cut)
	if d := time.Since(noted); d < hold {
		t.Errorf("the erase answered %s after the restart, want at least %s", d, hold)
	}
	eraseStill(t, h, cut, lift)
}

// TestEraseAfterRestartUnreadableState: a phase 2 state the restart can't
// read may hide a cut-off snapshot, so its sandbox's erase waits too.
func TestEraseAfterRestartUnreadableState(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if err := h.mg.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dataDir, "vms", id, "phase2.json"), []byte("not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	const hold = 700 * time.Millisecond
	cfg := h.mg.cfg
	cfg.unansweredPutWait = hold
	// New notes the upload while it starts: the wait is counted from before.
	noted := time.Now()
	m, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New after the crash: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	h.mg = m
	lift := eraseHalf(t, h, id)
	if d := time.Since(noted); d < hold {
		t.Errorf("the erase answered %s after the restart, want at least %s", d, hold)
	}
	eraseStill(t, h, id, lift)
}
