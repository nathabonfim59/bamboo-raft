package node

import (
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestLeadReviewSuspendWritesSavingMark: while a SuspendVM's save runs, vm.json
// carries the saving mark, so a node restarted at that moment kills the paused
// QEMU instead of adopting it (memoryRestartRefusal). The restart tests plant
// the mark by hand; this one proves the suspend itself writes it, and that the
// STOPPED commit removes it. Found by the M2 review: with MarkSaving removed
// from runSave every other test still passed.
func TestLeadReviewSuspendWritesSavingMark(t *testing.T) {
	e := memSetup(t, nil)
	mk, _ := e.key(e.id)
	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	e.helper.mu.Lock()
	e.helper.gate, e.helper.entered = gate, entered
	e.helper.mu.Unlock()

	type result struct {
		vm  *nodev1.VM
		err error
	}
	done := make(chan result, 1)
	go func() {
		vm, err := e.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: e.id, Memory: mk, GraceSeconds: 1})
		done <- result{vm, err}
	}()
	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		close(gate)
		t.Fatal("the save never reached the helper")
	}
	during, readErr := e.h.mg.store.ReadVM(e.id)
	close(gate)
	r := <-done
	if readErr != nil {
		t.Fatalf("read vm.json during the save: %v", readErr)
	}
	if during.Saving == nil || during.Saving.MemoryID != mk.GetMemoryId() {
		t.Fatalf("vm.json during the save has saving mark %+v, want memory id %s", during.Saving, mk.GetMemoryId())
	}
	if r.err != nil {
		t.Fatalf("SuspendVM: %v", r.err)
	}
	if r.vm.GetMemory().GetMemoryId() != mk.GetMemoryId() {
		t.Fatalf("SuspendVM kept memory %v, want %s", r.vm.GetMemory(), mk.GetMemoryId())
	}
	after, err := e.h.mg.store.ReadVM(e.id)
	if err != nil {
		t.Fatal(err)
	}
	if after.Saving != nil {
		t.Fatalf("vm.json after the suspend still has saving mark %+v", after.Saving)
	}
}
