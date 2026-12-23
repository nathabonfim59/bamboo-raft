package node

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// restartBoot is this host's boot id: what journals of this boot carry.
func restartBoot(t *testing.T) string {
	t.Helper()
	boot, err := storage.HostBootID()
	if err != nil {
		t.Fatal(err)
	}
	return boot
}

// restartPlant is a journal that a previous node process left behind.
type restartPlant struct {
	sandbox, command string
	process          uint32 // 0: an Exec
	started          bool
}

// restartPlantJournals writes journals into dataDir's output directory as a
// node process of the host boot boot would have left them: each holds "abc" on
// stdout and no end. A started one says that its command ran.
func restartPlantJournals(t *testing.T, dataDir, boot string, plants ...restartPlant) {
	t.Helper()
	store, err := outjournal.Open(outjournal.Options{
		Dir:             filepath.Join(dataDir, outputDir),
		MaxBytes:        1 << 30,
		MaxSandboxBytes: 1 << 28,
		BootID:          boot,
		Log:             quietLog(),
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range plants {
		j, err := store.Create(outjournal.Spec{Sandbox: p.sandbox, Command: p.command, ProcessID: p.process})
		if err != nil {
			t.Fatal(err)
		}
		if p.started {
			j.Start(time.Now())
			j.Append(outjournal.Stdout, []byte("abc"))
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

// restartFate is what settleJournals does with a journal.
type restartFate int

const (
	fateOpen    restartFate = iota // no end: someone else ends it
	fateLost                       // LOST, truncated, with its prefix
	fateRemoved                    // never started: gone
)

func (f restartFate) String() string { return [...]string{"open", "LOST", "removed"}[f] }

// restartWant checks the fate of one journal of the manager's store.
func restartWant(t *testing.T, m *Manager, sandbox, command string, want restartFate) {
	t.Helper()
	j, ok := m.output.store.Get(sandbox, command)
	if want == fateRemoved {
		if ok {
			t.Errorf("%s/%s still has a journal; want it removed", sandbox, command)
		}
		return
	}
	if !ok {
		t.Errorf("%s/%s has no journal; want %v", sandbox, command, want)
		return
	}
	end := j.Status().End
	switch {
	case want == fateOpen && j.Ended():
		t.Errorf("%s/%s ended %v; want it open", sandbox, command, end)
	case want == fateLost && !j.Ended():
		t.Errorf("%s/%s has no end; want LOST", sandbox, command)
	case want == fateLost:
		// The end is synced with the next flush: ask the journal itself.
		if st, trunc := restartEnd(j); st != nodev1.CommandStatus_COMMAND_STATUS_LOST || !trunc {
			t.Errorf("%s/%s ended %v truncated %v; want LOST, truncated", sandbox, command, st, trunc)
		}
	}
}

// restartEnd waits for the synced end of a journal.
func restartEnd(j *outjournal.Journal) (nodev1.CommandStatus, bool) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if f := j.Status().End; f != nil {
			return f.GetStatus(), f.GetTruncated()
		}
		time.Sleep(5 * time.Millisecond)
	}
	return nodev1.CommandStatus_COMMAND_STATUS_UNSPECIFIED, false
}

// restartPrefix checks that a journal that was ended still holds its output.
func restartPrefix(t *testing.T, m *Manager, sandbox, command string) {
	t.Helper()
	r, err := m.output.store.Read(sandbox, command, outjournal.Stdout, 0, 100)
	if err != nil || string(r.Data) != "abc" {
		t.Errorf("%s/%s holds %q, %v; want its prefix abc", sandbox, command, r.Data, err)
	}
}

// TestSettleJournalsRows: every row of the restart table (output_restart.go),
// on a manager whose VM records are put in the states recovery leaves them in.
func TestSettleJournalsRows(t *testing.T) {
	ready, unresolved, stopUnproven, failed, stopped, ghost, quarantined :=
		ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox()
	h := newHarness(t, harnessOptions{})
	m := h.mg
	alive := h.create(ids.Sandbox(), nil) // a VM with a live fake QEMU, borrowed below
	v, err := m.lookup(alive.GetSandboxId())
	if err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()

	add := func(id string, state nodev1.VMState, edit func(*vm)) {
		nv := &vm{id: id, state: state, bootDone: make(chan struct{})}
		close(nv.bootDone)
		if edit != nil {
			edit(nv)
		}
		m.mu.Lock()
		m.vms[id] = nv
		m.mu.Unlock()
	}
	add(ready, nodev1.VMState_VM_STATE_READY, nil)
	add(unresolved, nodev1.VMState_VM_STATE_FAILED, func(v *vm) { v.ownershipUnresolved = true })
	add(stopUnproven, nodev1.VMState_VM_STATE_FAILED, func(v *vm) { v.process = proc })
	add(failed, nodev1.VMState_VM_STATE_FAILED, nil)
	add(stopped, nodev1.VMState_VM_STATE_STOPPED, nil)
	m.mu.Lock()
	m.quarantined[quarantined] = struct{}{}
	m.mu.Unlock()

	// Every sandbox has the same four journals of this boot.
	all := []string{ready, unresolved, stopUnproven, failed, stopped, ghost, quarantined}
	for _, id := range all {
		for _, p := range []restartPlant{
			{id, "exec", 0, true}, {id, "exec-unstarted", 0, false},
			{id, "proc", 1, true}, {id, "proc-unstarted", 2, false},
		} {
			j, err := m.output.store.Create(outjournal.Spec{Sandbox: p.sandbox, Command: p.command, ProcessID: p.process})
			if err != nil {
				t.Fatal(err)
			}
			if p.started {
				j.Start(time.Now())
				j.Append(outjournal.Stdout, []byte("abc"))
			}
		}
	}

	m.settleJournals()

	for _, tc := range []struct {
		name, id string
		detached restartFate // of both detached journals of this boot
	}{
		{"adopted and READY", ready, fateOpen},
		{"ownership unresolved", unresolved, fateOpen},
		{"stop not proven", stopUnproven, fateOpen},
		{"FAILED", failed, fateLost},
		{"STOPPED", stopped, fateLost},
		{"no VM record", ghost, fateLost},
		{"quarantined", quarantined, fateLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restartWant(t, m, tc.id, "exec", fateLost)
			restartPrefix(t, m, tc.id, "exec")
			restartWant(t, m, tc.id, "exec-unstarted", fateRemoved)
			restartWant(t, m, tc.id, "proc", tc.detached)
			restartWant(t, m, tc.id, "proc-unstarted", tc.detached)
			if tc.detached == fateLost {
				restartPrefix(t, m, tc.id, "proc")
			}
		})
	}
	t.Run("idempotent", func(t *testing.T) {
		m.settleJournals()
		restartWant(t, m, failed, "proc", fateLost)
		restartWant(t, m, ready, "proc", fateOpen)
	})
}

// restartAdopt reopens h's data directory with every VM named in live adopted
// as it is (its fake QEMU "still runs", its guest is the old one) and every
// other VM gone. Each call gets its own process handle and QMP peer.
func restartAdopt(t *testing.T, h *harness, live map[string]guestv1.GuestServer, unresolved map[string]bool, tweak ...func(*Config)) *harness {
	t.Helper()
	var fallback guestv1.GuestServer
	pinned := map[string]*pinnedProc{}
	qmps := map[string]*fakeQMPServer{}
	for id, g := range live {
		fallback = g // the fake dialer serves one guest for every CID
		pinned[id], _ = pinnedHelper(t)
		qmps[id] = startFakeQMP(t, id)
	}
	return stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", func(cfg *Config) {
		cfg.findProcess = func(meta storage.VMMeta) (*pinnedProc, error) {
			if unresolved[meta.SandboxID] {
				return nil, errors.New("two processes claim this vm")
			}
			return pinned[meta.SandboxID], nil
		}
		cfg.verifyProc = func(ctx context.Context, _ *pinnedProc, meta storage.VMMeta) (*qmp.Client, error) {
			return qmp.Dial(ctx, qmps[meta.SandboxID].path, quietLog())
		}
		for _, f := range tweak {
			if f != nil {
				f(cfg)
			}
		}
	}, fallback)
}

// TestRestartFollowsAdoptedProcesses: the node restarts, the VM is adopted and
// READY, and its detached processes are followed from where their journals
// end, also one whose start was never recorded. An Exec of the old process
// ends LOST. A second restart changes nothing.
func TestRestartFollowsAdoptedProcesses(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	e.start(e.startReq(1, "proc", "echo up; "+capWait("go")+"echo done"))
	e.waitSize("proc", 3)
	// A process whose journal never recorded its start: the node died between
	// the guest's answer and the journal's start.
	if _, err := e.h.mg.output.store.Create(outjournal.Spec{Sandbox: e.id, Command: "late", ProcessID: 2}); err != nil {
		t.Fatal(err)
	}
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
	t.Cleanup(func() { e.touch("go") }) // a failed test leaves no process behind
	x := e.execUp("exec")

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
	wantCode(t, x.wait(t), codes.Unavailable)
	if j := e.journal("late"); j.Ended() {
		t.Fatal("the journal of the late process ended with the node")
	}
	if _, started := e.journal("late").Started(); started {
		t.Fatal("the late process's journal recorded a start")
	}

	for round := 1; round <= 2; round++ {
		h := restartAdopt(t, e.h, map[string]guestv1.GuestServer{e.id: guestOf}, nil)
		e.h = h
		if state, _ := stopStartVMState(t, h.mg, e.id); state != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("round %d: the VM is %s, want READY", round, state)
		}
		e.wantEnd("exec", capLost, true)
		e.wantOutput("exec", outjournal.Stdout, "up\n")
		waitFor(t, "the follower to start the late journal", func() bool {
			_, started := e.journal("late").Started()
			return started
		})
		for _, cmd := range []string{"proc", "late"} {
			if e.journal(cmd).Ended() {
				t.Fatalf("round %d: %s ended before its process did", round, cmd)
			}
		}
		if round == 1 {
			continue
		}
		e.touch("go")
		if f := e.end("proc"); f.GetStatus() != capExited || f.GetTruncated() {
			t.Errorf("proc ended %v, want EXITED", f)
		}
		if f := e.end("late"); f.GetStatus() != capExited || f.GetTruncated() {
			t.Errorf("late ended %v, want EXITED", f)
		}
		// No gap and no repeat across two restarts.
		e.wantOutput("proc", outjournal.Stdout, "up\ndone\n")
		e.wantOutput("late", outjournal.Stdout, "late\nend\n")
		e.wantEnd("exec", capLost, true) // still the first end
	}
}

// restartUnresolved is a restarted node whose VM it could not resolve: its
// journals of detached processes are left open until a path proves the process
// gone. gone flips the proof on.
func restartUnresolved(t *testing.T) (h *harness, id string, gone *atomic.Bool) {
	t.Helper()
	id, gone = ids.Sandbox(), new(atomic.Bool)
	h = newHarness(t, harnessOptions{
		fallback: pingOnlyGuest{},
		prepare: func(t *testing.T, dataDir, imageDir string) {
			prepareVM(t, dataDir, imageDir, id, 30, 0)
			// Journals of another host boot go first: opening the store with
			// this boot's id would end the started ones of the next batch.
			restartPlantJournals(t, dataDir, "another-host-boot",
				restartPlant{sandbox: id, command: "ob", process: 3, started: true},
				restartPlant{sandbox: id, command: "ob-unstarted", process: 4},
				restartPlant{sandbox: id, command: "ob-exec"},
			)
			restartPlantJournals(t, dataDir, restartBoot(t),
				restartPlant{sandbox: id, command: "exec", started: true},
				restartPlant{sandbox: id, command: "proc", process: 1, started: true},
				restartPlant{sandbox: id, command: "late", process: 2},
			)
		},
		findProcess: func(storage.VMMeta) (*pinnedProc, error) {
			if gone.Load() {
				return nil, nil
			}
			return nil, errors.New("two processes claim this vm")
		},
	})
	return h, id, gone
}

// TestRestartUnresolvedEndsWhenProven: a journal of a detached process of a VM
// that restart could not resolve stays open, and StopVM and DeleteVM end it
// once the process is proven gone, each on its own.
func TestRestartUnresolvedEndsWhenProven(t *testing.T) {
	for _, tc := range []struct {
		name string
		do   func(*testing.T, *Manager, string) error
	}{
		{"StopVM", func(t *testing.T, m *Manager, id string) error {
			_, err := m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1})
			return err
		}},
		{"DeleteVM", func(t *testing.T, m *Manager, id string) error {
			_, err := m.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id})
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, id, gone := restartUnresolved(t)
			m := h.mg
			restartWant(t, m, id, "exec", fateLost)
			restartWant(t, m, id, "proc", fateOpen)
			restartWant(t, m, id, "late", fateOpen)
			// Journals of another host boot end whatever their VM is: a
			// started one by the store, one that never started by settleJournals.
			restartWant(t, m, id, "ob", fateLost)
			restartPrefix(t, m, id, "ob")
			restartWant(t, m, id, "ob-unstarted", fateLost)
			restartWant(t, m, id, "ob-exec", fateRemoved)

			// The process is not proven gone: the operation is refused and
			// nothing ends.
			if err := tc.do(t, m, id); err == nil {
				t.Fatalf("%s of an unresolved VM succeeded", tc.name)
			}
			restartWant(t, m, id, "proc", fateOpen)
			restartWant(t, m, id, "late", fateOpen)

			gone.Store(true)
			if err := tc.do(t, m, id); err != nil {
				t.Fatalf("%s after the proof: %v", tc.name, err)
			}
			for _, cmd := range []string{"proc", "late"} {
				j, ok := m.output.store.Get(id, cmd)
				if !ok {
					t.Fatalf("%s lost its journal", cmd)
				}
				if st, trunc := restartEnd(j); st != capStopped || !trunc {
					t.Errorf("%s ended %v truncated %v after %s; want STOPPED, truncated", cmd, st, trunc, tc.name)
				}
			}
			restartPrefix(t, m, id, "proc")
		})
	}
}

// TestRestartWatcherEndsLeftJournals: a VM's journal that nobody holds in
// memory, left by the old process, gets its end from the exit watcher when the
// VM's QEMU dies.
func TestRestartWatcherEndsLeftJournals(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	j, err := h.mg.output.store.Create(outjournal.Spec{Sandbox: id, Command: "proc", ProcessID: 5})
	if err != nil {
		t.Fatal(err)
	}
	j.Start(time.Now())
	j.Append(outjournal.Stdout, []byte("abc"))
	// No session started after it, so nothing follows it: only the watcher can
	// end it.
	h.launcher.lastProcess().exit(errors.New("qemu killed"))
	if st, trunc := restartEnd(j); st != capLost || !trunc {
		t.Errorf("ended %v truncated %v; want LOST, truncated", st, trunc)
	}
}

// TestRestartKeepsEndsOfStoppedAndDeleted: what StopVM's drain, DeleteVM or the
// shutdown recorded stays, across a restart that finds the VM FAILED or gone.
func TestRestartKeepsEndsOfStoppedAndDeleted(t *testing.T) {
	t.Run("StopVM drain cut by the shutdown", func(t *testing.T) {
		g := &capGuest{}
		e, _ := capReset(t, resetvmOptions{wrapGuest: g.wrap})
		e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
		e.waitSize("cmd", 3)
		g.set(func() {
			g.get = func(ctx context.Context, _ *guestv1.GetProcessRequest, _ func() (*nodev1.ProcessOutput, error)) (*nodev1.ProcessOutput, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
		})
		stopped := make(chan error, 1)
		go func() {
			_, err := e.h.mg.StopVM(context.Background(), &nodev1.StopVMRequest{SandboxId: e.id, GraceSeconds: 1})
			stopped <- err
		}()
		resetvmWaitState(t, e.h.mg, e.id, nodev1.VMState_VM_STATE_STOPPING)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := errors.Join(e.h.mg.Shutdown(ctx), <-stopped); err != nil {
			t.Fatal(err)
		}
		e.h = restartAdopt(t, e.h, nil, nil) // the VM's process is gone
		e.wantEnd("cmd", capStopped, true)
	})
	t.Run("DeleteVM", func(t *testing.T) {
		e := capSetup(t, harnessOptions{})
		e.start(e.startReq(1, "cmd", "echo up; "+capWait("go")))
		e.waitSize("cmd", 3)
		e.h.delete(e.id)
		e.wantEnd("cmd", capStopped, true)
		e.h = restartAdopt(t, e.h, nil, nil)
		e.wantEnd("cmd", capStopped, true)
		e.wantOutput("cmd", outjournal.Stdout, "up\n")
	})
}

// TestRestartJournalsJailed: the same table under the jailer's recovery: a VM
// whose retained jail record no manifest claims is unresolved and keeps its
// detached journals open; FAILED and STOPPED ones end them LOST.
func TestRestartJournalsJailed(t *testing.T) {
	unresolved, failed, stopped := ids.Sandbox(), ids.Sandbox(), ids.Sandbox()
	fj := newFakeJail(t)
	fj.records[unresolved] = jailRecord(unresolved, uuid.NewV7().String(), 0)
	j := newJailedHarness(t, jailedOptions{jail: fj, prepare: func(t *testing.T, dataDir, imageDir string) {
		jailPrepare(t, dataDir, imageDir, unresolved, nil)
		jailPrepare(t, dataDir, imageDir, failed, jailIntent(t, failed, uuid.NewV7().String()))
		jailPrepare(t, dataDir, imageDir, stopped, func(s *storage.Store) {
			if err := s.CommitStopped(stopped, time.Now().UnixMilli()); err != nil {
				t.Fatal(err)
			}
		})
		for _, id := range []string{unresolved, failed, stopped} {
			restartPlantJournals(t, dataDir, restartBoot(t),
				restartPlant{sandbox: id, command: "exec", started: true},
				restartPlant{sandbox: id, command: "exec-unstarted"},
				restartPlant{sandbox: id, command: "proc", process: 1, started: true},
				restartPlant{sandbox: id, command: "proc-unstarted", process: 2},
			)
		}
	}})
	for _, tc := range []struct {
		name, id string
		detached restartFate
	}{
		{"unresolved jail record", unresolved, fateOpen},
		{"launch intent without a record: FAILED", failed, fateLost},
		{"STOPPED", stopped, fateLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restartWant(t, j.mg, tc.id, "exec", fateLost)
			restartWant(t, j.mg, tc.id, "exec-unstarted", fateRemoved)
			restartWant(t, j.mg, tc.id, "proc", tc.detached)
			restartWant(t, j.mg, tc.id, "proc-unstarted", tc.detached)
		})
	}
	if !j.unresolved(unresolved) {
		t.Fatal("the VM with a foreign jail record is not unresolved")
	}
}

// --- an empty env on StartVM -------------------------------------------------

// startEnvValues are the planted fake values; no real secret appears here.
var startEnvValues = []string{"fake-value-alpha-0001", "fake-value-beta-0002"}

// startEnvFindings returns the files of a VM's directory, except its disk,
// that contain one of the values. It names files, never the values.
func startEnvFindings(t *testing.T, dir string) []string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || d.Type()&fs.ModeSymlink != 0 || d.Name() == "disk.qcow2" {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		for _, v := range startEnvValues {
			if bytes.Contains(raw, []byte(v)) {
				rel, _ := filepath.Rel(dir, p)
				found = append(found, rel)
				break
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// TestStartEmptyEnvLeavesNoValue: StartVM with an empty env leaves none of the
// old values in the VM's directory, also not in the temporary file of a
// manifest write that crashed. A start that fails and is reverted puts the old
// env back, as the VM's own env, and the next start with an empty env clears
// it again.
func TestStartEmptyEnvLeavesNoValue(t *testing.T) {
	setup := func(t *testing.T) (*harness, string) {
		h := newHarness(t, harnessOptions{})
		id := ids.Sandbox()
		_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
			SandboxId: id,
			Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB},
			Env:       map[string]string{"FAKE_A": startEnvValues[0], "FAKE_B": startEnvValues[1]},
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := startEnvFindings(t, h.mg.store.VMDir(id)); len(got) == 0 {
			t.Fatal("the planted values are not in the VM's directory: the test searches nothing")
		}
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
			t.Fatal(err)
		}
		return h, id
	}
	start := func(t *testing.T, h *harness, id string) error {
		_, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
		return err
	}
	wantClean := func(t *testing.T, h *harness, id string) {
		t.Helper()
		if got := startEnvFindings(t, h.mg.store.VMDir(id)); len(got) != 0 {
			t.Errorf("old env values survive in %v", got)
		}
	}

	t.Run("plain", func(t *testing.T) {
		h, id := setup(t)
		if err := start(t, h, id); err != nil {
			t.Fatal(err)
		}
		wantClean(t, h, id)
	})
	t.Run("leftover temporary manifest", func(t *testing.T) {
		h, id := setup(t)
		dir := h.mg.store.VMDir(id)
		raw, err := os.ReadFile(filepath.Join(dir, "vm.json"))
		if err != nil {
			t.Fatal(err)
		}
		// What a crash between the write and the rename of a manifest leaves.
		if err := os.WriteFile(filepath.Join(dir, "vm.json.tmp"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		if got := startEnvFindings(t, dir); !slices.Contains(got, "vm.json.tmp") {
			t.Fatalf("the leftover is not found by the search: %v", got)
		}
		if err := start(t, h, id); err != nil {
			t.Fatal(err)
		}
		wantClean(t, h, id)
	})
	t.Run("reverted start", func(t *testing.T) {
		// The first manifest write of a start fails: the start is reverted.
		var fail atomic.Bool
		h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
			cfg.snapshotOptions.Rename = func(root *os.Root, old, new string) error {
				if fail.CompareAndSwap(true, false) {
					return errors.New("injected rename failure")
				}
				return root.Rename(old, new)
			}
		}})
		id := ids.Sandbox()
		if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
			SandboxId: id,
			Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB},
			Env:       map[string]string{"FAKE_A": startEnvValues[0], "FAKE_B": startEnvValues[1]},
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
			t.Fatal(err)
		}
		fail.Store(true)
		if err := start(t, h, id); err == nil {
			t.Fatal("the start did not fail")
		}
		// What is on disk after the revert is the VM's own env from before the
		// start: still there, and the VM is STOPPED.
		meta, err := h.mg.store.ReadVM(id)
		if err != nil {
			t.Fatal(err)
		}
		if meta.Env["FAKE_A"] != startEnvValues[0] || !meta.Stopped() {
			t.Fatalf("after the revert: env %d entries, stopped %v; want the old env and STOPPED", len(meta.Env), meta.Stopped())
		}
		if got := startEnvFindings(t, h.mg.store.VMDir(id)); !slices.Equal(got, []string{"vm.json"}) {
			t.Errorf("after the revert the values are in %v; want only vm.json", got)
		}
		// The next start, with an empty env, clears it.
		if err := start(t, h, id); err != nil {
			t.Fatal(err)
		}
		wantClean(t, h, id)
	})
	t.Run("failed launch", func(t *testing.T) {
		// A launch that fails after the manifest was replaced leaves the
		// replacement: no old value.
		h, id := setup(t)
		keptFailNextLaunch(h)
		if err := start(t, h, id); err == nil {
			t.Fatal("the start did not fail")
		}
		wantClean(t, h, id)
	})
	t.Run("directory written by the previous version", func(t *testing.T) {
		// Every version since the first writes the env as "env" in vm.json and
		// replaces it through vm.json.tmp: a directory it left, with a
		// crashed write beside the manifest, is the one tested here, started
		// by a new node process.
		h, id := setup(t)
		dir := h.mg.store.VMDir(id)
		raw, err := os.ReadFile(filepath.Join(dir, "vm.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "vm.json.tmp"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
		h = stopStartReopen(t, h, "", nil, nil)
		if err := start(t, h, id); err != nil {
			t.Fatal(err)
		}
		wantClean(t, h, id)
	})
}

// TestRestartOtherBootOfAdoptedVM: journals of another host boot whose command
// never started end although their VM is adopted and READY: nothing of that
// boot lives, so no follower may take them.
func TestRestartOtherBootOfAdoptedVM(t *testing.T) {
	id := ids.Sandbox()
	pinned, _ := pinnedHelper(t)
	qmpSrv := startFakeQMP(t, id)
	h := newHarness(t, harnessOptions{
		fallback: pingOnlyGuest{},
		prepare: func(t *testing.T, dataDir, imageDir string) {
			prepareVM(t, dataDir, imageDir, id, 7, 0)
			restartPlantJournals(t, dataDir, "another-host-boot",
				restartPlant{sandbox: id, command: "ob", process: 3, started: true},
				restartPlant{sandbox: id, command: "ob-unstarted", process: 4},
				restartPlant{sandbox: id, command: "ob-exec"},
			)
		},
		findProcess: func(storage.VMMeta) (*pinnedProc, error) { return pinned, nil },
		verifyProc: func(ctx context.Context, _ *pinnedProc, _ storage.VMMeta) (*qmp.Client, error) {
			return qmp.Dial(ctx, qmpSrv.path, quietLog())
		},
	})
	if state, _ := stopStartVMState(t, h.mg, id); state != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the VM is %s, want READY", state)
	}
	restartWant(t, h.mg, id, "ob", fateLost)
	restartWant(t, h.mg, id, "ob-unstarted", fateLost)
	restartWant(t, h.mg, id, "ob-exec", fateRemoved)
}

// restartCollectServer serves only CollectOutput, from the node's journal
// store through a real gRPC stream.
type restartCollectServer struct {
	nodev1.UnimplementedNodeServer
	store *outjournal.Store
}

func (s restartCollectServer) CollectOutput(stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent]) error {
	return s.store.Collect(stream)
}

// restartCollectClient is a NodeClient for CollectOutput of the node's store.
func restartCollectClient(t *testing.T, store *outjournal.Store) nodev1.NodeClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	nodev1.RegisterNodeServer(srv, restartCollectServer{store: store})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return nodev1.NewNodeClient(conn)
}

// TestRestartCollectorRightAfterNew: a collector that connects at once after
// New sees every command once, from the first byte, each with its right end:
// the one that ended before the restart, the Exec the restart lost, and the
// followed processes that go on and end later.
func TestRestartCollectorRightAfterNew(t *testing.T) {
	e := capSetup(t, harnessOptions{})
	e.start(e.startReq(1, "proc", "echo up; "+capWait("go")+"echo done"))
	e.waitSize("proc", 3)
	e.start(e.startReq(2, "fin", "echo finished; exit 4"))
	if f := e.end("fin"); f.GetStatus() != capExited {
		t.Fatalf("fin ended %v", f)
	}
	t.Cleanup(func() { e.touch("go") })
	x := e.execUp("exec")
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
	wantCode(t, x.wait(t), codes.Unavailable)

	h := restartAdopt(t, e.h, map[string]guestv1.GuestServer{e.id: guestOf}, nil)
	e.h = h
	// The collector comes before anything else is done with the new node.
	server := newOutkServer()
	for _, cmd := range []string{"proc", "fin", "exec"} {
		server.dropWhenDone(e.id, cmd)
	}
	sess := server.collect(t, restartCollectClient(t, h.mg.output.store))
	defer sess.stop()
	if state, _ := stopStartVMState(t, h.mg, e.id); state != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the VM is %s, want READY", state)
	}
	want := func(cmd string, status nodev1.CommandStatus, truncated bool, out string) {
		t.Helper()
		got := server.waitFinished(t, e.id, cmd, 30*time.Second)
		if f := got.finished; f.GetStatus() != status || f.GetTruncated() != truncated {
			t.Errorf("%s ended %v, want %v truncated %v", cmd, f, status, truncated)
		}
		if string(got.data[0]) != out {
			t.Errorf("%s output %q, want %q", cmd, got.data[0], out)
		}
	}
	want("fin", capExited, false, "finished\n")
	want("exec", capLost, true, "up\n")
	if c, ok := server.get(e.id, "proc"); ok && c.finished != nil {
		t.Fatal("proc ended before its process did")
	}
	e.touch("go")
	want("proc", capExited, false, "up\ndone\n")
	if errs := server.failures(); len(errs) > 0 {
		t.Errorf("the stream broke its own rules: %v", errs)
	}
}
