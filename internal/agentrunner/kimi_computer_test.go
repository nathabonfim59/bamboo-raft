package agentrunner

import (
	"os"
	"path/filepath"
	"testing"
)

// TestKimiComputerServer: on an image with the desktop, session/new names
// the computer-use server in mcpServers, in ACP's stdio form; the rig's
// other tests (no desktop) send an empty list.
func TestKimiComputerServer(t *testing.T) {
	r := newKimiRig(t)
	unit := filepath.Join(t.TempDir(), "bbraft-desktop.service")
	if err := os.WriteFile(unit, []byte("[Unit]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r.k.desktop = unit
	claudeDrain(t, r.start(r.spec(claudeTestPrompt, "m0b-stdin__kimi-acp-stdout")))
	sn := r.find("session/new")
	servers, ok := sn.Params["mcpServers"].([]any)
	if !ok || len(servers) != 1 {
		t.Fatalf("session/new mcpServers = %v, want the computer server", sn.Params["mcpServers"])
	}
	srv, _ := servers[0].(map[string]any)
	args, _ := srv["args"].([]any)
	env, envOK := srv["env"].([]any)
	if srv["name"] != "computer" || srv["command"] != ComputerCommand ||
		len(args) != 2 || args[0] != "mcp" || args[1] != "computer" || !envOK || len(env) != 0 {
		t.Fatalf("computer server = %v", srv)
	}
}
