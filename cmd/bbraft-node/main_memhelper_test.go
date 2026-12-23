package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
)

// TestMainDispatchesMemHelperFirst: the real main runs the memory helper
// before it parses flags, environment or credentials. The helper answers on
// its status descriptor (an empty request is refused, or hardening fails
// unprivileged); a main that did not dispatch it would write no status.
func TestMainDispatchesMemHelperFirst(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token-never-read")
	reqR, reqW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reqR.Close()
	stR, stW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stR.Close()
	if err := reqW.Close(); err != nil { // an empty request
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], memhelper.HelperArg, strconv.Itoa(os.Getpid()))
	cmd.Env = []string{mainEnv + "=1", "BBRAFT_NODE_TOKEN_FILE=" + token, "BBRAFT_NODE_NETWORK_MODE=bogus"}
	cmd.ExtraFiles = []*os.File{reqR, stW}
	out, err := cmd.CombinedOutput()
	_ = stW.Close()
	status, rerr := io.ReadAll(stR)
	if rerr != nil {
		t.Fatal(rerr)
	}
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("main with the memory helper selector = %v (%s), want exit 1", err, out)
	}
	if !strings.Contains(string(status), `"ok":false`) {
		t.Fatalf("the memory helper wrote no status: %q (output %s)", status, out)
	}
	if strings.Contains(string(out), "flag") || strings.Contains(string(out), "network-mode") || strings.Contains(string(out), "token") {
		t.Fatalf("main parsed flags, environment or credentials before the memory helper: %s", out)
	}
}
