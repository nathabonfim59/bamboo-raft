package cli

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Shell ids the tests use: the form shell-init makes.
const (
	shellTestA = "s000123401234501234"
	shellTestB = "s000987609876509876"
)

// shellTestEnv builds an agent CLI environment whose BBRAFT_SHELL is shell.
func shellTestEnv(t *testing.T, f *agentCLIFake, dir, shell string) *cliTestEnv {
	t.Helper()
	return agentCLINew(t, f, dir, func(o *Options) {
		base := o.Getenv
		o.Getenv = func(key string) string {
			if key == shellIDEnv {
				return shell
			}
			return base(key)
		}
	})
}

// TestShellIDValidation: BBRAFT_SHELL becomes a file name, so only the form
// shell-init makes is a shell id; anything else is no id, never a path.
func TestShellIDValidation(t *testing.T) {
	cases := []struct {
		name  string
		value string
		ok    bool
		warn  bool
	}{
		{"generated", shellTestA, true, false},
		{"longest", strings.Repeat("a", 64), true, false},
		{"empty", "", false, false},
		{"parent directory", "../x", false, true},
		{"parent directory long", "../../../../../../../../tmp/evil", false, true},
		{"absolute path", "/etc/passwd", false, true},
		{"absolute path long", "/tmp/aaaaaaaaaaaaaaaaaaaaaaaa", false, true},
		{"too long", strings.Repeat("a", 65), false, true},
		{"too short", "abc123", false, true},
		{"upper case", "S000123401234501234", false, true},
		{"dash", "s0001234-01234501234", false, true},
		{"dot", "s0001234.01234501234", false, true},
		{"slash", "s0001234/01234501234", false, true},
		{"newline", "s000123401234501234\n", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, func(http.ResponseWriter, *http.Request) {}, func(o *Options) {
				base := o.Getenv
				o.Getenv = func(key string) string {
					if key == shellIDEnv {
						return tc.value
					}
					return base(key)
				}
			})
			got := env.app.shellID()
			if (got != "") != tc.ok || (tc.ok && got != tc.value) {
				t.Errorf("shellID() = %q, want ok=%v", got, tc.ok)
			}
			// Asked again: the warning is printed once.
			env.app.shellID()
			warnings := strings.Count(env.stderr.String(), shellIDEnv)
			if tc.warn && warnings != 1 {
				t.Errorf("%d warnings on stderr (%q), want exactly 1", warnings, env.stderr)
			}
			if !tc.warn && warnings != 0 {
				t.Errorf("unexpected warning %q", env.stderr)
			}
			if strings.Contains(env.stderr.String(), tc.value) && tc.value != "" {
				t.Errorf("the value is echoed on stderr: %q", env.stderr)
			}
		})
	}
}

// TestShellIDNeverEscapesTheStateDirectory: a hostile BBRAFT_SHELL falls back
// to the per-user state and writes nothing outside shells/.
func TestShellIDNeverEscapesTheStateDirectory(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "config")
	f := &agentCLIFake{convID: "c1"}
	env := shellTestEnv(t, f, config, "../../escaped")
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if !strings.Contains(env.stderr.String(), "ignoring "+shellIDEnv) {
		t.Errorf("no warning: %q", env.stderr)
	}
	if _, err := os.Stat(filepath.Join(config, agentStateFile)); err != nil {
		t.Errorf("the per-user state was not used: %v", err)
	}
	if _, err := os.Stat(filepath.Join(config, shellsDirName)); err == nil {
		t.Error("a shells directory was created for an invalid id")
	}
	var found []string
	_ = filepath.WalkDir(dir, func(p string, _ os.DirEntry, _ error) error {
		if strings.Contains(p, "escaped") {
			found = append(found, p)
		}
		return nil
	})
	if len(found) != 0 {
		t.Errorf("files named after the hostile value: %v", found)
	}
}

// TestShellsKeepSeparateConversations: two shells prompting one sandbox keep
// their own threads, in files of mode 0600 under a 0700 directory, and the
// per-user file is not touched.
func TestShellsKeepSeparateConversations(t *testing.T) {
	dir := t.TempDir()
	f := &agentCLIFake{}
	prompt := func(shell, convID string, args ...string) {
		t.Helper()
		f.convID = convID
		e := shellTestEnv(t, f, dir, shell)
		if status := e.run(t, append([]string{"prompt", cliTestSandboxID, "--detach"}, args...)...); status != 0 {
			t.Fatalf("%s %v: exit status = %d, stderr = %s", shell, args, status, e.stderr)
		}
	}
	last := func() any { return f.promptBodies[len(f.promptBodies)-1]["conversationId"] }

	prompt(shellTestA, "cA", "one")
	prompt(shellTestB, "cB", "one")
	prompt(shellTestA, "cA", "two")
	if got := last(); got != "cA" {
		t.Errorf("shell A continued %v, want cA", got)
	}
	prompt(shellTestB, "cB", "two")
	if got := last(); got != "cB" {
		t.Errorf("shell B continued %v, want cB", got)
	}
	prompt(shellTestA, "cA2", "--new", "three")
	prompt(shellTestB, "cB", "three")
	if got := last(); got != "cB" {
		t.Errorf("--new in shell A moved shell B to %v", got)
	}
	prompt(shellTestA, "cA2", "four")
	if got := last(); got != "cA2" {
		t.Errorf("shell A after --new continued %v, want cA2", got)
	}
	prompt(shellTestA, "cA2", "--resume", "current", "five")
	if got := last(); got != "cA2" {
		t.Errorf("--resume current in shell A sent %v, want cA2", got)
	}

	// steer without --convo steers this shell's conversation.
	f.steerBody = agentCLISteered("native")
	for shell, want := range map[string]string{shellTestA: "cA2", shellTestB: "cB"} {
		e := shellTestEnv(t, f, dir, shell)
		if status := e.run(t, "steer", cliTestSandboxID, "go"); status != 0 {
			t.Fatalf("steer in %s: status %d, stderr = %s", shell, status, e.stderr)
		}
		if got := f.steerBodies[len(f.steerBodies)-1]["conversation"]; got != want {
			t.Errorf("steer in %s sent %v, want %s", shell, got, want)
		}
	}

	if _, err := os.Stat(filepath.Join(dir, agentStateFile)); err == nil {
		t.Error("the per-user agent-state.json was written in a shell with the setup")
	}
	info, err := os.Stat(filepath.Join(dir, shellsDirName))
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("shells directory: %v, %v; want mode 0700", info, err)
	}
	for _, shell := range []string{shellTestA, shellTestB} {
		info, err := os.Stat(filepath.Join(dir, shellsDirName, shell+".json"))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("state file of %s: %v, %v; want mode 0600", shell, info, err)
		}
	}
	if matches, _ := filepath.Glob(filepath.Join(dir, shellsDirName, ".tmp-*")); len(matches) != 0 {
		t.Errorf("temporary files left: %v", matches)
	}
}

// TestNoShellFallsBackToPerUserState: without a shell id the conversation is
// remembered per user and sandbox, as before, and no shells directory exists.
func TestNoShellFallsBackToPerUserState(t *testing.T) {
	dir := t.TempDir()
	f := &agentCLIFake{convID: "c1"}
	for range 2 {
		e := shellTestEnv(t, f, dir, "")
		if status := e.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 0 {
			t.Fatalf("exit status = %d, stderr = %s", status, e.stderr)
		}
		if e.stderr.Len() != 0 {
			t.Errorf("unexpected stderr %q", e.stderr)
		}
	}
	if got := f.promptBodies[1]["conversationId"]; got != "c1" {
		t.Errorf("second prompt sent %v, want the remembered c1", got)
	}
	if _, err := os.Stat(filepath.Join(dir, agentStateFile)); err != nil {
		t.Errorf("agent-state.json: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, shellsDirName)); err == nil {
		t.Error("shells directory created without a shell id")
	}
}

// TestCurrentSandbox: new makes the sandbox current for its own shell only;
// another shell, and a run without the setup, refuse `current` before any
// request.
func TestCurrentSandbox(t *testing.T) {
	dir := t.TempDir()
	var infoCalls int
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == api.PathSandboxes:
			cliTestWriteJSON(t, w, http.StatusAccepted, api.NewCreateSandboxResponse(
				api.CreateProvisioning, new(3600), cliTestSandbox(cliTestSandboxID, api.StateReady)))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sandboxes/"+cliTestSandboxID:
			infoCalls++
			cliTestWriteJSON(t, w, http.StatusOK, api.NewSandboxInfoResponse(cliTestSandbox(cliTestSandboxID, api.StateReady)))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
	envFor := func(shell string) *cliTestEnv {
		return cliTestNew(t, handler, func(o *Options) {
			o.ConfigDir = dir
			// Human mode: failures go to stderr, not to stdout as JSON.
			o.IsTTY = func(io.Writer) bool { return true }
			base := o.Getenv
			o.Getenv = func(key string) string {
				if key == shellIDEnv {
					return shell
				}
				return base(key)
			}
		})
	}

	// Nothing created yet in A.
	e := envFor(shellTestA)
	if status := e.run(t, "info", "current"); status != 1 || !strings.Contains(e.stderr.String(), "no sandbox was created or forked in this shell") {
		t.Errorf("before new: status %d, stderr %q", status, e.stderr)
	}

	e = envFor(shellTestA)
	if status := e.run(t, "new"); status != 0 {
		t.Fatalf("new: status %d, stderr %q", status, e.stderr)
	}
	e = envFor(shellTestA)
	if status := e.run(t, "info", "current"); status != 0 {
		t.Fatalf("info current: status %d, stderr %q", status, e.stderr)
	}
	if infoCalls != 1 {
		t.Errorf("info requests = %d, want 1 (for the resolved id)", infoCalls)
	}

	for name, shell := range map[string]string{"another shell": shellTestB, "no shell": ""} {
		infoCalls = 0
		e = envFor(shell)
		status := e.run(t, "info", "current")
		if status != 1 || infoCalls != 0 {
			t.Errorf("%s: status %d, %d requests", name, status, infoCalls)
		}
	}
	e = envFor("")
	e.run(t, "info", "current")
	if !strings.Contains(e.stderr.String(), "shell-init") || !strings.Contains(e.stderr.String(), "pass the sandbox id") {
		t.Errorf("no-shell message = %q", e.stderr)
	}
}

// TestCurrentInSeveralCommands: the sandbox position of each listed command
// takes `current`.
func TestCurrentInSeveralCommands(t *testing.T) {
	dir := t.TempDir()
	f := &agentCLIFake{convID: "c1", steerBody: agentCLISteered("native")}
	setup := shellTestEnv(t, f, dir, shellTestA)
	setup.app.setCurrentSandbox(t.Context(), cliTestSandboxID)

	for _, args := range [][]string{
		{"prompt", "current", "--detach", "x"},
		{"steer", "current", "go"},
		{"interrupt", "current"},
		{"conversations", "current"},
	} {
		e := shellTestEnv(t, f, dir, shellTestA)
		if status := e.run(t, args...); status != 0 {
			t.Errorf("%v: status %d, stderr %q", args, status, e.stderr)
		}
	}
	if f.promptCount != 1 || len(f.steerBodies) != 1 || len(f.interrupts) != 1 {
		t.Errorf("prompts %d, steers %d, interrupts %d; want 1 each", f.promptCount, len(f.steerBodies), len(f.interrupts))
	}
}

// TestDeadShellStatesArePruned: files of shells unused for a long time are
// removed when another shell writes; recent ones and the writer's own stay.
func TestDeadShellStatesArePruned(t *testing.T) {
	dir := t.TempDir()
	shells := filepath.Join(dir, shellsDirName)
	if err := os.MkdirAll(shells, 0o700); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-shellStateMaxAge - time.Hour)
	write := func(name string, mtime time.Time) {
		t.Helper()
		p := filepath.Join(shells, name)
		if err := os.WriteFile(p, []byte(`{"current":"bx_x"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	write("sdead00000000000000.json", old)
	write(".tmp-leftover", old)
	write("srecent0000000000000.json", time.Now().Add(-time.Hour))
	write("notes.txt", old)

	f := &agentCLIFake{convID: "c1"}
	e := shellTestEnv(t, f, dir, shellTestA)
	if status := e.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 0 {
		t.Fatalf("status %d, stderr %q", status, e.stderr)
	}
	exists := func(name string) bool {
		_, err := os.Stat(filepath.Join(shells, name))
		return err == nil
	}
	for name, want := range map[string]bool{
		"sdead00000000000000.json":  false,
		".tmp-leftover":             false,
		"srecent0000000000000.json": true,
		"notes.txt":                 true,
		shellTestA + ".json":        true,
	} {
		if got := exists(name); got != want {
			t.Errorf("%s exists = %v, want %v", name, got, want)
		}
	}
}

// TestShellStateFileCountIsBounded: past maxShellStateFiles the least recently
// used files go.
func TestShellStateFileCountIsBounded(t *testing.T) {
	dir := t.TempDir()
	shells := filepath.Join(dir, shellsDirName)
	if err := os.MkdirAll(shells, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := range maxShellStateFiles + 5 {
		p := filepath.Join(shells, "s"+strings.Repeat("0", 10)+string(rune('a'+i/26))+string(rune('a'+i%26))+"xxxxx.json")
		if err := os.WriteFile(p, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		mtime := time.Now().Add(-time.Duration(maxShellStateFiles+10-i) * time.Minute)
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	f := &agentCLIFake{convID: "c1"}
	e := shellTestEnv(t, f, dir, shellTestA)
	if status := e.run(t, "prompt", cliTestSandboxID, "--detach", "x"); status != 0 {
		t.Fatalf("status %d, stderr %q", status, e.stderr)
	}
	entries, err := os.ReadDir(shells)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > maxShellStateFiles {
		t.Errorf("%d shell files kept, want at most %d", len(entries), maxShellStateFiles)
	}
	if _, err := os.Stat(filepath.Join(shells, shellTestA+".json")); err != nil {
		t.Errorf("the writer's own file was pruned: %v", err)
	}
}

// TestShellInit prints a line for each shell that sets BBRAFT_SHELL, and the id
// it generates is accepted as a shell id.
func TestShellInit(t *testing.T) {
	for _, shell := range []string{"bash", "zsh", "fish"} {
		e := cliTestNew(t, func(http.ResponseWriter, *http.Request) {}, nil)
		if status := e.run(t, "shell-init", shell); status != 0 {
			t.Fatalf("%s: status %d, stderr %q", shell, status, e.stderr)
		}
		out := e.stdout.String()
		if !strings.Contains(out, shellIDEnv) || strings.Count(out, "\n") != 1 {
			t.Errorf("%s: output %q", shell, out)
		}
	}
	e := cliTestNew(t, func(http.ResponseWriter, *http.Request) {}, nil)
	if status := e.run(t, "shell-init", "tcsh"); status != 2 {
		t.Errorf("unknown shell: status %d, want 2", status)
	}
	// The format the snippets print: 's' and 17 digits.
	if !validShellID("s" + strings.Repeat("0", 7) + strings.Repeat("1", 5) + strings.Repeat("2", 5)) {
		t.Error("the generated form is not a valid shell id")
	}
}
