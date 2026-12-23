package node

import (
	"os/exec"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestJournalSuspendedSurvivesRestart: a node restart leaves the suspended
// journal of a STOPPED VM that holds memory open (the snapshot still holds the
// process).
func TestJournalSuspendedSurvivesRestart(t *testing.T) {
	e := memSetup(t, nil)
	c := &capVM{t: t, h: e.h, id: e.id}
	c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
	c.waitSize("proc", 3)
	mk, _ := e.key(e.id)
	if vm := e.suspend(e.id, mk); vm.Memory == nil {
		t.Fatalf("no memory: %q", vm.MemoryRefused)
	}
	h2 := stopStartReopen(t, e.h, "", e.memConfigure, nil)
	got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: e.id})
	if err != nil || got.Memory == nil {
		t.Fatalf("after restart: %v %v", got, err)
	}
	c2 := &capVM{t: t, h: h2, id: e.id}
	j := c2.journal("proc")
	if j.Ended() || !j.Suspended() {
		t.Fatalf("after a restart the suspended journal: ended %v suspended %v; the snapshot still holds the process", j.Ended(), j.Suspended())
	}
}

// jrnStart makes a resume env with a detached command "proc" running in its VM.
func jrnStart(t *testing.T) (*resumeEnv, *capVM) {
	t.Helper()
	r := resumeSetup(t, nil)
	c := &capVM{t: t, h: r.h, id: r.id}
	c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
	c.waitSize("proc", 3)
	return r, c
}

// jrnSuspend suspends the env's VM into a snapshot and returns its key.
func jrnSuspend(t *testing.T, r *resumeEnv, c *capVM) *nodev1.MemoryKey {
	t.Helper()
	mk, _ := r.key(r.id)
	if vm := r.suspend(r.id, mk); vm.Memory == nil {
		t.Fatalf("no memory kept: %q", vm.MemoryRefused)
	}
	if j := c.journal("proc"); !j.Suspended() {
		t.Fatal("the journal is not suspended by SuspendVM")
	}
	return mk
}

// jrnRestart reopens the node of r on the same data directory; the old guest
// stays reachable as the fallback guest (the process lives in the snapshot).
func jrnRestart(t *testing.T, r *resumeEnv, qemuExe string, adjust func(*Config)) *capVM {
	t.Helper()
	var old guestv1.GuestServer
	r.h.dialer.mu.Lock()
	for _, g := range r.h.dialer.guest {
		old = g
	}
	r.h.dialer.mu.Unlock()
	r.h = stopStartReopen(t, r.h, qemuExe, func(cfg *Config) {
		r.memConfigure(cfg)
		if adjust != nil {
			adjust(cfg)
		}
	}, old)
	return &capVM{t: t, h: r.h, id: r.id}
}

// TestEraseEndsSuspended: every way a snapshot is erased ends the suspended
// journals of its commands LOST, truncated, at that moment.
func TestEraseEndsSuspended(t *testing.T) {
	cases := []struct {
		name string
		// erase does it and returns the capVM that reads the journal after it.
		erase func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM
	}{
		{"DropMemory", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			resp, err := r.h.mg.DropMemory(t.Context(), &nodev1.DropMemoryRequest{SandboxId: r.id, MemoryId: mk.MemoryId})
			if err != nil || !resp.Dropped {
				t.Fatalf("DropMemory = %v, %v", resp, err)
			}
			return c
		}},
		{"DiskBoot", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			r.start(&nodev1.StartVMRequest{SandboxId: r.id}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
			return c
		}},
		{"DeleteVM", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			if _, err := r.h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: r.id}); err != nil {
				t.Fatal(err)
			}
			return c
		}},
		{"StartCheckBudgetZero", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			return jrnRestart(t, r, "", func(cfg *Config) { cfg.MemorySnapshotsMax = 0 })
		}},
		{"StartCheckQEMUVersion", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			return jrnRestart(t, r, "", func(cfg *Config) { cfg.QemuVersion = "newer" })
		}},
		{"CutLoad", func(t *testing.T, r *resumeEnv, c *capVM, mk *nodev1.MemoryKey) *capVM {
			if err := r.h.mg.store.WriteResumeLaunchIntent(r.id, r.meta(r.id).Machine, mk.MemoryId); err != nil {
				t.Fatal(err)
			}
			return jrnRestart(t, r, "/nonexistent/qemu-system-x86_64", nil)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r, c := jrnStart(t)
			mk := jrnSuspend(t, r, c)
			c = tc.erase(t, r, c, mk)
			if tc.name == "DeleteVM" {
				// The journal of a deleted VM is read through the store.
				// DeleteVM records the end before it returns; the store's
				// syncer makes it durable a moment later, and only then does
				// Status show it (Status().End is the synced end): so the end
				// is asked of the journal at once and its synced form waited
				// for, never read from Status at once.
				if j := c.journal("proc"); !j.Ended() {
					t.Fatal("DeleteVM returned before it ended the suspended journal")
				}
			}
			c.wantEnd("proc", capLost, true)
		})
	}
	t.Run("CutSave", func(t *testing.T) {
		r, c := jrnStart(t)
		mk, _ := r.key(r.id)
		// What a SuspendVM cut by a node restart leaves: the journal marked,
		// the saving mark, and the file; the VM never reached STOPPED.
		if err := c.journal("proc").Suspend(); err != nil {
			t.Fatal(err)
		}
		if err := r.h.mg.store.MarkSaving(r.id, mk.MemoryId); err != nil {
			t.Fatal(err)
		}
		f, err := r.h.mg.store.CreateMemoryFile(r.id, mk.MemoryId)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("cut")); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		c = jrnRestart(t, r, "/nonexistent/qemu-system-x86_64", nil)
		c.wantEnd("proc", capLost, true)
	})
	t.Run("AdoptedRestartRule", func(t *testing.T) {
		r, c := jrnStart(t)
		if err := c.journal("proc").Suspend(); err != nil {
			t.Fatal(err)
		}
		adoptRestartRuleKill(t, r, func(m *storage.VMMeta) {
			m.Saving = &storage.SavingRecord{MemoryID: "mem_x"}
		})
		c.wantEnd("proc", capLost, true)
	})
}

// adoptRestartRuleKill makes the node adopt a live stand-in QEMU whose record
// carries the mark that mark sets, as a restarted node finds it: the restart
// rule kills it and settles the VM STOPPED without memory.
func adoptRestartRuleKill(t *testing.T, r *resumeEnv, mark func(*storage.VMMeta)) {
	t.Helper()
	child := exec.Command("sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = child.Wait() // killed: the exit status says nothing more
		close(exited)
	}()
	t.Cleanup(func() {
		_ = child.Process.Kill()
		<-exited
	})
	pinned, err := pinProc(child.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	meta := r.meta(r.id)
	mark(&meta)
	f, err := r.h.mg.store.CreateMemoryFile(r.id, "mem_x")
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	srv := bitmapFakeQMP(t, r.id)
	srv.startPaused = true
	client, err := qmp.Dial(t.Context(), srv.path, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	r.h.mg.mu.Lock()
	delete(r.h.mg.vms, r.id)
	r.h.mg.mu.Unlock()
	r.h.mg.adoptRef(t.Context(), meta, pinned, client, jailer.Ref{})
	select {
	case <-exited:
	case <-time.After(10 * time.Second):
		t.Fatal("the QEMU with a cut memory step still runs")
	}
}

// TestJournalResumeAfterRestart: a node restart, then a resume from the
// snapshot: the suspended journal is followed on from its end, so the bytes
// the command writes after the resume continue what it wrote before the
// suspend (no gap, no repeat). The byte-for-byte version on a real guest is
// TestKVMMemoryRestart.
func TestJournalResumeAfterRestart(t *testing.T) {
	r, c := jrnStart(t)
	mk := jrnSuspend(t, r, c)
	c = jrnRestart(t, r, "", nil)
	// The resume's launch keeps the guest of the suspended boot: its RAM is in
	// the snapshot, as the old guest service stands for here.
	l := r.h.launcher
	l.mu.Lock()
	boot := l.onStart
	l.onStart = func(cfg qemu.Config) {
		if !cfg.Incoming {
			boot(cfg)
		}
	}
	l.mu.Unlock()
	r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	if j := c.journal("proc"); j.Suspended() || j.Ended() {
		t.Fatalf("after the resume: suspended %v ended %v", j.Suspended(), j.Ended())
	}
	c.touch("go")
	c.wantEnd("proc", capExited, false)
	c.wantOutput("proc", outjournal.Stdout, "up\ndown\n")
}
