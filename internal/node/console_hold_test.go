package node

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// TestConsoleHoldEnds: a held console is not read, and each end of the hold
// also ends its reader once QEMU is gone or the node stops. A delete waits for
// that reader (joinConsole), a node's stop too.
func TestConsoleHoldEnds(t *testing.T) {
	for _, tt := range []struct {
		name string
		end  func(t *testing.T, h *harness, proc *fakeProcess, reads *consoleReads, release func())
	}{
		{"released", func(t *testing.T, _ *harness, proc *fakeProcess, reads *consoleReads, release func()) {
			release()
			if !reads.soon() {
				t.Error("a released console is not read")
			}
			proc.exit(nil)
		}},
		{"QEMU dies", func(_ *testing.T, _ *harness, proc *fakeProcess, _ *consoleReads, _ func()) {
			proc.exit(errors.New("killed"))
		}},
		{"the node stops", func(t *testing.T, h *harness, _ *fakeProcess, _ *consoleReads, _ func()) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := h.mg.Shutdown(ctx); err != nil {
				t.Errorf("Shutdown waits for a held console: %v", err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var reads consoleReads
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			h.mg.consoleConnect = reads.connect // read by the next attach only
			v, proc := &vm{id: id}, newFakeProcess()
			t.Cleanup(func() { proc.exit(nil) })
			held := make(chan struct{})
			if err := h.mg.attachConsole(t.Context(), v, proc, held); err != nil {
				t.Fatal(err)
			}
			select {
			case <-reads.last():
				t.Fatal("a held console is read")
			case <-time.After(100 * time.Millisecond):
			}
			tt.end(t, h, proc, &reads, func() { close(held) })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := v.joinConsole(ctx); err != nil {
				t.Fatalf("a held console's reader goes on after its end: %v", err)
			}
		})
	}
}
