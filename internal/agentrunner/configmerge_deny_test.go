package agentrunner

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestConfigMergeAllSkipsDenied: a harness that BBRAFT_AGENTS_DENY disables,
// in the sandbox environment or in the agent server's own, gets no file from
// the merges made for every harness (the agent server's start and each
// hello), not even the computer entry on an image with the desktop; the
// other harnesses still get theirs. Claude Code's file never comes from those
// merges, even with no deny list known yet (the agent server's start at
// boot, before the sandbox environment reaches the guest). Before the fix, a
// sandbox denying Claude Code got a ~/.claude.json anyway.
func TestConfigMergeAllSkipsDenied(t *testing.T) {
	const (
		claudeFile = ".claude.json"
		piFile     = ".pi/agent/mcp.json"
		ocFile     = ".config/opencode/opencode.json"
	)
	tests := []struct {
		name       string
		sandboxEnv []string
		processEnv []string
		absent     []string
		present    []string
	}{
		{"sandbox environment", []string{"PATH=/usr/bin", DenyEnv + "=claude,pi"}, []string{"PATH=/usr/bin"},
			[]string{claudeFile, piFile}, []string{ocFile}},
		{"agent server environment", []string{"PATH=/usr/bin"}, []string{"PATH=/usr/bin", DenyEnv + "=Claude-Code,PI"},
			[]string{claudeFile, piFile}, []string{ocFile}},
		{"no deny list yet", []string{"PATH=/usr/bin"}, []string{"PATH=/usr/bin"},
			[]string{claudeFile}, []string{piFile, ocFile}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := coreStart(t, newFakeControlPlane(), "", Options{
					Harnesses:  []Harness{newFakeHarness(agentwire.ProviderOpenCode, true)},
					LoadEnv:    func() ([]string, error) { return tt.sandboxEnv, nil },
					ProcessEnv: func() []string { return tt.processEnv },
				})
				unit := filepath.Join(t.TempDir(), "bbraft-desktop.service")
				if err := os.WriteFile(unit, []byte("[Unit]\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				e.r.cfg.mu.Lock()
				e.r.cfg.desktopUnit = unit
				e.r.cfg.mu.Unlock()

				e.r.mergeConfigAll()
				e.r.welcome(agentwire.HelloResponse{OK: true, MaxParallel: 1})
				synctest.Wait()

				for _, f := range tt.absent {
					if _, err := os.Stat(filepath.Join(e.dir, f)); !errors.Is(err, fs.ErrNotExist) {
						t.Errorf("~/%s: stat err = %v, want not exist", f, err)
					}
				}
				for _, f := range tt.present {
					if _, err := os.Stat(filepath.Join(e.dir, f)); err != nil {
						t.Errorf("~/%s, a harness not denied: %v", f, err)
					}
				}
			})
		})
	}
}
