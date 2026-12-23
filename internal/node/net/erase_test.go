package nodenet

import (
	"os"
	"path/filepath"
	"testing"
)

// TestLeftovers: a sandbox's TAP, state file and a temporary file of it are
// each counted, read from the host; Release removes all three, and a TAP
// of its name that is not its own still counts.
func TestLeftovers(t *testing.T) {
	cfg := netTestConfig(t)
	m, runner, _ := netTestManager(t, cfg)
	const id = "bx_abcdefgh"
	lease, err := m.Setup(t.Context(), id, false)
	if err != nil {
		t.Fatalf("Setup: %v", err)
	}
	lease.Close()
	tmp := filepath.Join(cfg.StateDir, tmpPrefix+stateName(id))
	if err := os.WriteFile(tmp, []byte(id), 0o600); err != nil {
		t.Fatal(err)
	}
	if n, err := m.Leftovers(t.Context(), id); err != nil || n != 3 {
		t.Fatalf("Leftovers = %d, %v; want 3", n, err)
	}
	if err := m.Release(t.Context(), id); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if n, err := m.Leftovers(t.Context(), id); err != nil || n != 0 {
		t.Fatalf("Leftovers after Release = %d, %v; want 0", n, err)
	}
	runner.mu.Lock()
	runner.links[tapFor(id)] = netTestLink{Kind: "tun", Alias: "foreign"}
	runner.mu.Unlock()
	if n, err := m.Leftovers(t.Context(), id); err != nil || n != 1 {
		t.Fatalf("Leftovers with a foreign TAP of the name = %d, %v; want 1", n, err)
	}
	if _, err := m.Leftovers(t.Context(), "../x"); err == nil {
		t.Fatal("an invalid id was accepted")
	}
}
