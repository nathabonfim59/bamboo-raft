package agentrunner

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestShutdownClosesHarnesses checks that the agent server's shutdown calls
// Close once on an adapter that implements io.Closer, after its run ended,
// that an error of Close does not stop the shutdown, and that an adapter
// without Close is left alone.
func TestShutdownClosesHarnesses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		ch := &closeHarness{fakeHarness: newFakeHarness(agentwire.ProviderClaude, true), closeErr: errors.New("boom")}
		plain := newFakeHarness(agentwire.ProviderCodex, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{ch, plain}})
		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderClaude)
		tr := coreNextTurn(t, ch.fakeHarness)
		ch.turnOpen = func() bool {
			tr.mu.Lock()
			defer tr.mu.Unlock()
			return !tr.closed
		}

		e.stop()

		ch.mu.Lock()
		defer ch.mu.Unlock()
		if ch.closes != 1 {
			t.Fatalf("Close calls = %d, want 1", ch.closes)
		}
		if ch.openSeen {
			t.Fatal("Close was called while the run's turn was still open")
		}
		coreNoSecrets(t, e, "do the work")
	})
}
