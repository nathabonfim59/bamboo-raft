package cli

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// forwardTestAPI answers the two requests of a dial. Each field may be changed
// between dials from inside the process runner.
type forwardTestAPI struct {
	t *testing.T

	mu       sync.Mutex
	state    api.SandboxState
	endpoint string
	hostKey  string
	// getStatus, when not zero, makes the sandbox read fail with that status.
	getStatus int
	// policies, when not nil, answers the read of the sandbox's policies; nil is
	// a server without the route.
	policies []api.SandboxPolicyInfo

	requests atomic.Int32
	installs atomic.Int32
}

func forwardTestNewAPI(t *testing.T) *forwardTestAPI {
	return &forwardTestAPI{t: t, state: api.StateReady, endpoint: "203.0.113.5:22", hostKey: sshTestHostKey(8)}
}

func (f *forwardTestAPI) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *forwardTestAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Method == http.MethodGet && r.URL.Path == "/api/bbraft/sandboxes/"+sshTestSandboxID+"/policies" {
		if f.policies == nil {
			cliTestWriteJSON(f.t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "not found"))
			return
		}
		cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
			"ok": true, "type": api.TypeSandboxPolicies, "policies": f.policies,
		})
		return
	}
	f.requests.Add(1)
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sandboxes/"+sshTestSandboxID:
		if f.getStatus != 0 {
			cliTestWriteJSON(f.t, w, f.getStatus, cliTestErrorEnvelope(f.getStatus, "test_failure", "test failure"))
			return
		}
		cliTestWriteJSON(f.t, w, http.StatusOK, map[string]any{
			"ok":      true,
			"type":    api.TypeSandboxInfo,
			"sandbox": cliTestSandbox(sshTestSandboxID, f.state),
		})
	case r.Method == http.MethodPost && r.URL.Path == "/api/v1/sandboxes/"+sshTestSandboxID+"/sshkey":
		f.installs.Add(1)
		cliTestWriteJSON(f.t, w, http.StatusOK, sshTestResponse(nil, &f.endpoint, f.hostKey))
	default:
		f.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

// forwardTestRun is one recorded ssh run, with the pin file as it was while the
// child "ran".
type forwardTestRun struct {
	command        ProcessCommand
	knownHostsPath string
	knownHosts     string
}

// forwardTestEnv is a forward command with a fake clock and process runner.
type forwardTestEnv struct {
	*cliTestEnv
	api  *forwardTestAPI
	home string

	runs   []forwardTestRun
	delays []time.Duration
	clock  time.Time

	// onRun decides each run's outcome; n counts from zero. nil exits 0.
	onRun func(n int) (int, error)
	// onSleep may cancel; the sleep still returns the context error.
	onSleep func(n int)
	// probe stands in for the local bind check; nil means every address is free.
	probe func(address string) error
}

func forwardTestNew(t *testing.T, tty bool) *forwardTestEnv {
	t.Helper()
	env := &forwardTestEnv{api: forwardTestNewAPI(t), home: sshTestHome(t), clock: time.Unix(1_000_000, 0)}
	runner := func(_ context.Context, command ProcessCommand) (int, error) {
		path := strings.Trim(sshTestOptionValue(t, command.Args, "UserKnownHostsFile="), `"`)
		n := len(env.runs)
		env.runs = append(env.runs, forwardTestRun{
			command:        command,
			knownHostsPath: path,
			knownHosts:     sshTestReadFile(t, path),
		})
		if env.onRun == nil {
			return 0, nil
		}
		return env.onRun(n)
	}
	env.cliTestEnv = cliTestNew(t, env.api.ServeHTTP, func(options *Options) {
		previous := options.Getenv
		options.Getenv = func(key string) string {
			if key == "HOME" {
				return env.home
			}
			return previous(key)
		}
		options.RunProcess = runner
		options.IsTTY = func(io.Writer) bool { return tty }
	})
	// Swap the registered command for one with the fake clock.
	for _, cmd := range env.app.root.Commands() {
		if cmd.Name() == "forward" {
			env.app.root.RemoveCommand(cmd)
		}
	}
	env.app.AddCommand(forwardCommand(env.app, forwardTiming{
		sleep: func(ctx context.Context, d time.Duration) error {
			env.delays = append(env.delays, d)
			if env.onSleep != nil {
				env.onSleep(len(env.delays) - 1)
			}
			return ctx.Err()
		},
		now: func() time.Time { return env.clock },
		probe: func(address string) error {
			if env.probe == nil {
				return nil
			}
			return env.probe(address)
		},
	}))
	return env
}

// forwardTestArgs is the expected argv for the default endpoint.
func forwardTestArgs(env *forwardTestEnv, run forwardTestRun, portArgs []string, forwards []string, destination string) []string {
	args := []string{
		"-N", "-T",
		"-o", "ExitOnForwardFailure=yes",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=3",
		"-o", "BatchMode=yes",
		"-o", "ControlPath=none",
		"-i", filepath.Join(env.home, ".ssh", sshKeyFileName),
	}
	args = append(args, portArgs...)
	args = append(args, sshPinArgs(run.knownHostsPath, sshTestSandboxID)...)
	args = append(args, forwards...)
	return append(args, destination)
}

func TestForwardArgv(t *testing.T) {
	tests := []struct {
		name        string
		flags       []string
		endpoint    string
		portArgs    []string
		forwards    []string
		destination string
		// warning is what standard error must contain; empty means no warning.
		warning string
	}{
		{
			name:        "local both ports, different",
			flags:       []string{"--remote", "3000", "--local", "8080"},
			forwards:    []string{"-L", "127.0.0.1:8080:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "local, only remote given",
			flags:       []string{"--remote", "3000"},
			forwards:    []string{"-L", "127.0.0.1:3000:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "local, only local given",
			flags:       []string{"--local", "8080"},
			forwards:    []string{"-L", "127.0.0.1:8080:localhost:8080"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "reverse both ports, different",
			flags:       []string{"--reverse", "--remote", "5432", "--local", "5433"},
			forwards:    []string{"-R", "127.0.0.1:5432:localhost:5433"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "reverse, only remote given",
			flags:       []string{"--reverse", "--remote", "5432"},
			forwards:    []string{"-R", "127.0.0.1:5432:localhost:5432"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "reverse, only local given",
			flags:       []string{"--reverse", "--local", "5433"},
			forwards:    []string{"-R", "127.0.0.1:5433:localhost:5433"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "flags in any order",
			flags:       []string{"--local", "8080", "--reverse", "--remote", "3000"},
			forwards:    []string{"-R", "127.0.0.1:3000:localhost:8080"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "IPv6 bind with brackets",
			flags:       []string{"--remote", "3000", "--bind", "[::1]"},
			forwards:    []string{"-L", "[::1]:3000:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "IPv6 bind without brackets",
			flags:       []string{"--remote", "3000", "--local", "8080", "--bind", "::1"},
			forwards:    []string{"-L", "[::1]:8080:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "localhost bind",
			flags:       []string{"--remote", "3000", "--bind", "localhost"},
			forwards:    []string{"-L", "localhost:3000:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "127.0.0.2 is loopback too",
			flags:       []string{"--remote", "3000", "--bind", "127.0.0.2"},
			forwards:    []string{"-L", "127.0.0.2:3000:localhost:3000"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "star bind warns about other machines",
			flags:       []string{"--remote", "3000", "--local", "8080", "--bind", "*"},
			forwards:    []string{"-L", "*:8080:localhost:3000"},
			destination: "user@203.0.113.5",
			warning:     "other machines can reach port 8080 on this machine",
		},
		{
			name:        "0.0.0.0 bind warns",
			flags:       []string{"--remote", "3000", "--bind", "0.0.0.0"},
			forwards:    []string{"-L", "0.0.0.0:3000:localhost:3000"},
			destination: "user@203.0.113.5",
			warning:     "other machines can reach port 3000 on this machine",
		},
		{
			name:        "IPv6 any bind warns",
			flags:       []string{"--remote", "3000", "--bind", "[::]"},
			forwards:    []string{"-L", "[::]:3000:localhost:3000"},
			destination: "user@203.0.113.5",
			warning:     "other machines can reach",
		},
		{
			name:        "reverse star bind warns about the SSH server",
			flags:       []string{"--reverse", "--remote", "5432", "--local", "5433", "--bind", "*"},
			forwards:    []string{"-R", "*:5432:localhost:5433"},
			destination: "user@203.0.113.5",
			warning:     "the sandbox's SSH server normally refuses it (GatewayPorts no",
		},
		{
			name:        "reverse loopback IPv6 bind does not warn",
			flags:       []string{"--reverse", "--remote", "5432", "--bind", "::1"},
			forwards:    []string{"-R", "[::1]:5432:localhost:5432"},
			destination: "user@203.0.113.5",
		},
		{
			name:        "IPv6 endpoint with a forwarded ssh port",
			flags:       []string{"--remote", "3000", "--local", "8080"},
			endpoint:    "[2001:db8::5]:2222",
			portArgs:    []string{"-p", "2222"},
			forwards:    []string{"-L", "127.0.0.1:8080:localhost:3000"},
			destination: "user@[2001:db8::5]",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			if tc.endpoint != "" {
				env.api.endpoint = tc.endpoint
			}
			if status := env.run(t, append([]string{"forward", sshTestSandboxID}, tc.flags...)...); status != 0 {
				t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
			}
			if len(env.runs) != 1 {
				t.Fatalf("runs = %d, want 1", len(env.runs))
			}
			command := env.runs[0].command
			want := forwardTestArgs(env, env.runs[0], tc.portArgs, tc.forwards, tc.destination)
			if command.Path != "ssh" || !slices.Equal(command.Args, want) {
				t.Fatalf("command = %s %q, want ssh %q", command.Path, command.Args, want)
			}
			if command.Foreground || command.Stdin != nil {
				t.Fatalf("child takes the terminal: foreground=%v stdin=%v", command.Foreground, command.Stdin)
			}
			stderr, stdout := env.stderr.String(), env.stdout.String()
			if tc.warning == "" {
				if strings.Contains(stderr, "warning") {
					t.Fatalf("stderr = %q, want no warning", stderr)
				}
			} else if strings.Count(stderr, "warning") != 1 || !strings.Contains(stderr, tc.warning) {
				t.Fatalf("stderr = %q, want one warning containing %q", stderr, tc.warning)
			}
			if strings.Contains(stdout, "warning") {
				t.Fatalf("stdout = %q, a warning belongs on stderr", stdout)
			}
		})
	}
}

// TestForwardPinMatchesSSH runs both commands against the same sandbox and
// compares the key, the endpoint, the pin options and the pinned line.
func TestForwardPinMatchesSSH(t *testing.T) {
	env := forwardTestNew(t, false)
	env.api.endpoint = "203.0.113.5:2222"
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 0 {
		t.Fatalf("forward exit status = %d; stdout=%q", status, env.stdout.String())
	}
	var ssh forwardTestRun
	sshEnv := sshTestApp(t, env.api.ServeHTTP, env.home, func(_ context.Context, command ProcessCommand) (int, error) {
		ssh.command = command
		ssh.knownHostsPath = strings.Trim(sshTestOptionValue(t, command.Args, "UserKnownHostsFile="), `"`)
		ssh.knownHosts = sshTestReadFile(t, ssh.knownHostsPath)
		return 0, nil
	})
	if status := sshEnv.run(t, "ssh", sshTestSandboxID, "true"); status != 0 {
		t.Fatalf("ssh exit status = %d; stderr=%q", status, sshEnv.stderr.String())
	}
	forward := env.runs[0]

	// The shared part of an argv: from -i through the pin options, with the
	// per-invocation file name replaced.
	shared := func(run forwardTestRun) []string {
		start := slices.Index(run.command.Args, "-i")
		end := slices.Index(run.command.Args, "UpdateHostKeys=no")
		if start < 0 || end < start {
			t.Fatalf("no key and pin options in %q", run.command.Args)
		}
		out := slices.Clone(run.command.Args[start : end+1])
		for i := range out {
			out[i] = strings.ReplaceAll(out[i], run.knownHostsPath, "KNOWN_HOSTS")
		}
		return out
	}
	if got, want := shared(forward), shared(ssh); !slices.Equal(got, want) {
		t.Fatalf("forward key and pin = %q, ssh = %q", got, want)
	}
	if forward.knownHosts != ssh.knownHosts || forward.knownHosts == "" {
		t.Fatalf("known hosts = %q, ssh = %q", forward.knownHosts, ssh.knownHosts)
	}
	if !slices.Contains(forward.command.Args, "user@203.0.113.5") || !slices.Contains(ssh.command.Args, "user@203.0.113.5") {
		t.Fatalf("destinations differ: %q and %q", forward.command.Args, ssh.command.Args)
	}
}

func TestForwardRedialsFiveTimesThenFails(t *testing.T) {
	env := forwardTestNew(t, true)
	env.onRun = func(int) (int, error) { return 255, nil }
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}
	if !slices.Equal(env.delays, want) {
		t.Fatalf("delays = %v, want %v", env.delays, want)
	}
	if len(env.runs) != 6 {
		t.Fatalf("runs = %d, want the first dial and 5 redials", len(env.runs))
	}
	if got := env.stderr.String(); !strings.Contains(got, "forward: connection lost after 5 retries") {
		t.Fatalf("stderr = %q", got)
	}
}

func TestForwardRedialThenCleanExit(t *testing.T) {
	env := forwardTestNew(t, true)
	env.onRun = func(n int) (int, error) {
		if n < 2 {
			return 255, nil
		}
		return 0, nil
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
	if len(env.runs) != 3 || len(env.delays) != 2 {
		t.Fatalf("runs = %d, delays = %v", len(env.runs), env.delays)
	}
}

func TestForwardBackoffResetsAfterLongRun(t *testing.T) {
	tests := []struct {
		name   string
		lasted time.Duration
		want   []int // delays in seconds
	}{
		{name: "over a minute resets", lasted: 61 * time.Second, want: []int{1, 2, 1, 2, 4, 8, 16}},
		{name: "exactly a minute does not", lasted: 60 * time.Second, want: []int{1, 2, 4, 8, 16}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.onRun = func(n int) (int, error) {
				if n == 2 {
					env.clock = env.clock.Add(tc.lasted)
				}
				return 255, nil
			}
			if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			var got []int
			for _, d := range env.delays {
				got = append(got, int(d/time.Second))
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("delays = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestForwardRedialAsksTheAPIAgain restarts the sandbox between two dials: the
// second must use the new endpoint and host key, and no pin file may remain.
func TestForwardRedialAsksTheAPIAgain(t *testing.T) {
	env := forwardTestNew(t, true)
	newHostKey := sshTestHostKey(9)
	env.onRun = func(n int) (int, error) {
		if n == 0 {
			env.api.set(func() {
				env.api.endpoint = "203.0.113.77:2200"
				env.api.hostKey = newHostKey
			})
			return 255, nil
		}
		// The first dial's pin is gone before the second runs.
		if _, err := os.Stat(env.runs[0].knownHostsPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("first pin file still exists during the redial: %v", err)
		}
		return 0, nil
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
	if len(env.runs) != 2 || env.api.installs.Load() != 2 {
		t.Fatalf("runs = %d, key installs = %d, want 2 and 2", len(env.runs), env.api.installs.Load())
	}
	second := env.runs[1]
	want := forwardTestArgs(env, second, []string{"-p", "2200"}, []string{"-L", "127.0.0.1:8080:localhost:3000"}, "user@203.0.113.77")
	if !slices.Equal(second.command.Args, want) {
		t.Fatalf("second args = %q, want %q", second.command.Args, want)
	}
	if second.knownHosts == env.runs[0].knownHosts {
		t.Fatalf("second dial kept the old host key: %q", second.knownHosts)
	}
	forwardTestNoPinFiles(t, env)
}

// forwardTestNoPinFiles checks that every run's pin file was removed.
func forwardTestNoPinFiles(t *testing.T, env *forwardTestEnv) {
	t.Helper()
	for i, run := range env.runs {
		if _, err := os.Stat(run.knownHostsPath); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("pin file of run %d still exists: %v", i, err)
		}
	}
}

func TestForwardRemovesPinFiles(t *testing.T) {
	tests := []struct {
		name  string
		onRun func(int) (int, error)
	}{
		{name: "clean exit"},
		{name: "retries exhausted", onRun: func(int) (int, error) { return 255, nil }},
		{name: "ssh cannot start", onRun: func(int) (int, error) { return 0, errors.New("no ssh") }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// A private TMPDIR shows every leftover, recorded or not.
			tmp := t.TempDir()
			env := forwardTestNew(t, true)
			t.Setenv("TMPDIR", tmp)
			env.onRun = tc.onRun
			env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080")
			if len(env.runs) == 0 {
				t.Fatal("ssh never ran")
			}
			left, err := filepath.Glob(filepath.Join(tmp, "bbraft-known-hosts-*"))
			if err != nil || len(left) != 0 {
				t.Fatalf("leftover pin files = %v, err = %v", left, err)
			}
			forwardTestNoPinFiles(t, env)
		})
	}
}

func TestForwardCancellationExitsZero(t *testing.T) {
	tests := []struct {
		name      string
		setup     func(env *forwardTestEnv, cancel context.CancelFunc)
		wantRuns  int
		wantSleep int
	}{
		{
			name:  "before the first dial",
			setup: func(_ *forwardTestEnv, cancel context.CancelFunc) { cancel() },
		},
		{
			name: "while ssh runs",
			setup: func(env *forwardTestEnv, cancel context.CancelFunc) {
				env.onRun = func(int) (int, error) {
					cancel()
					return 0, context.Canceled
				}
			},
			wantRuns: 1,
		},
		{
			name: "ssh reports a failure status as it is cancelled",
			setup: func(env *forwardTestEnv, cancel context.CancelFunc) {
				env.onRun = func(int) (int, error) {
					cancel()
					return 255, nil
				}
			},
			wantRuns: 1,
		},
		{
			name: "during the backoff",
			setup: func(env *forwardTestEnv, cancel context.CancelFunc) {
				env.onRun = func(int) (int, error) { return 255, nil }
				env.onSleep = func(int) { cancel() }
			},
			wantRuns:  1,
			wantSleep: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			tc.setup(env, cancel)
			status := env.runContext(ctx, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080")
			if status != 0 {
				t.Fatalf("exit status = %d, want 0; stderr=%q", status, env.stderr.String())
			}
			if len(env.runs) != tc.wantRuns || len(env.delays) != tc.wantSleep {
				t.Fatalf("runs = %d, sleeps = %d, want %d and %d", len(env.runs), len(env.delays), tc.wantRuns, tc.wantSleep)
			}
			if env.stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want none", env.stderr.String())
			}
			forwardTestNoPinFiles(t, env)
		})
	}
}

func TestForwardStartFailureDoesNotRetry(t *testing.T) {
	env := forwardTestNew(t, true)
	env.onRun = func(int) (int, error) {
		return 0, &CLIError{Code: "process_start_failed", Message: "the external program is not installed"}
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if len(env.runs) != 1 || len(env.delays) != 0 {
		t.Fatalf("runs = %d, delays = %v", len(env.runs), env.delays)
	}
}

// TestForwardLocalBindErrorFailsAtOnce holds a real port: the command must fail
// before any API request or dial, with no redial, naming the address.
func TestForwardLocalBindErrorFailsAtOnce(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	address := held.Addr().String()
	env := forwardTestNew(t, true)
	env.probe = forwardProbeListen
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", port, "--bind", host, "--json"); status != 1 {
		t.Fatalf("exit status = %d, want 1; stdout=%q", status, env.stdout.String())
	}
	if len(env.runs) != 0 || len(env.delays) != 0 || env.api.requests.Load() != 0 {
		t.Fatalf("runs = %d, delays = %v, requests = %d, want none", len(env.runs), env.delays, env.api.requests.Load())
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["event"] != "error" || lines[0]["code"] != codeForwardBind {
		t.Fatalf("events = %v, want one %s error", lines, codeForwardBind)
	}
	if got, _ := lines[0]["error"].(string); !strings.Contains(got, address) || !strings.Contains(got, "in use") {
		t.Fatalf("error = %q, want it to name %s and say in use", got, address)
	}
}

func TestForwardLocalBindErrors(t *testing.T) {
	tests := []struct {
		name  string
		flag  []string
		probe error
		want  string
	}{
		{
			name: "permission denied",
			flag: []string{"--local", "80"}, probe: syscall.EACCES,
			want: "forward: cannot listen on 127.0.0.1:80 (permission denied)",
		},
		{
			name: "cannot assign address",
			flag: []string{"--local", "8080", "--bind", "2001:db8::1"}, probe: syscall.EADDRNOTAVAIL,
			want: "forward: cannot listen on [2001:db8::1]:8080 (cannot assign requested address)",
		},
		{
			name: "address in use",
			flag: []string{"--local", "8080"}, probe: syscall.EADDRINUSE,
			want: "forward: cannot listen on 127.0.0.1:8080 (address already in use)",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.probe = func(string) error {
				return &net.OpError{Op: "listen", Net: "tcp", Err: os.NewSyscallError("bind", tc.probe)}
			}
			if status := env.run(t, append([]string{"forward", sshTestSandboxID, "--remote", "3000"}, tc.flag...)...); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if len(env.runs) != 0 || len(env.delays) != 0 {
				t.Fatalf("runs = %d, delays = %v, want none", len(env.runs), env.delays)
			}
			if got := env.stderr.String(); !strings.Contains(got, tc.want) {
				t.Fatalf("stderr = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestForwardReverseIsNotProbed: with --reverse the listener is in the sandbox,
// so nothing is bound on this machine.
func TestForwardReverseIsNotProbed(t *testing.T) {
	env := forwardTestNew(t, true)
	env.probe = func(address string) error {
		t.Errorf("probed %s", address)
		return syscall.EADDRINUSE
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--reverse", "--remote", "5432", "--local", "5433"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
}

func TestForwardProbeAddress(t *testing.T) {
	tests := []struct {
		flags []string
		want  string
	}{
		{[]string{"--local", "8080"}, "127.0.0.1:8080"},
		{[]string{"--remote", "3000"}, "127.0.0.1:3000"},
		{[]string{"--remote", "3000", "--local", "8080", "--bind", "localhost"}, "localhost:8080"},
		{[]string{"--local", "8080", "--bind", "::1"}, "[::1]:8080"},
		{[]string{"--local", "8080", "--bind", "[::1]"}, "[::1]:8080"},
		{[]string{"--local", "8080", "--bind", "*"}, ":8080"},
	}
	for _, tc := range tests {
		t.Run(strings.Join(tc.flags, " "), func(t *testing.T) {
			env := forwardTestNew(t, true)
			var probed []string
			env.probe = func(address string) error {
				probed = append(probed, address)
				return nil
			}
			if status := env.run(t, append([]string{"forward", sshTestSandboxID}, tc.flags...)...); status != 0 {
				t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
			}
			if !slices.Equal(probed, []string{tc.want}) {
				t.Fatalf("probed %q, want %q", probed, tc.want)
			}
		})
	}
}

func TestForwardBindIsLoopback(t *testing.T) {
	tests := map[string]bool{
		"127.0.0.1": true, "127.0.0.2": true, "127.255.255.254": true, "::1": true, "localhost": true,
		"::ffff:127.0.0.1": true,
		"0.0.0.0":          false, "::": false, "*": false, "203.0.113.5": false, "2001:db8::1": false,
	}
	for bind, want := range tests {
		if got := forwardBindIsLoopback(bind); got != want {
			t.Errorf("forwardBindIsLoopback(%q) = %v, want %v", bind, got, want)
		}
	}
}

// TestForwardSSHStderrClassifiesTheExit: a local bind failure on a later dial is
// final; every other ssh failure is dialed again.
func TestForwardSSHStderrClassifiesTheExit(t *testing.T) {
	tests := []struct {
		name   string
		stderr string
		lasted time.Duration
		fatal  bool
		// detail is what the fatal message must carry from ssh's output.
		detail string
	}{
		{name: "address in use", stderr: "bind [127.0.0.1]:8080: Address already in use\nchannel_setup_fwd_listener_tcpip: cannot listen to port: 8080\nCould not request local forwarding.\n", fatal: true, detail: "ssh: bind [127.0.0.1]:8080: Address already in use"},
		{name: "privileged port", stderr: "bind [127.0.0.1]:80: Permission denied\nCould not request local forwarding.\n", fatal: true, detail: "ssh: bind [127.0.0.1]:80: Permission denied"},
		{name: "cannot listen", stderr: "channel_setup_fwd_listener_tcpip: cannot listen to port: 8080\n", fatal: true, detail: "ssh: channel_setup_fwd_listener_tcpip: cannot listen to port: 8080"},
		{name: "could not request", stderr: "Could not request local forwarding.\n", fatal: true, detail: "ssh: Could not request local forwarding."},
		// One address bound and ssh keeps running: a later loss is not a bind error.
		{name: "partial ipv6 bind then reset", stderr: "bind [::1]:8080: Cannot assign requested address\nConnection reset by peer\n", lasted: 30 * time.Second},
		{name: "bind line alone", stderr: "bind [127.0.0.1]:8080: Address already in use\n"},
		{name: "connection reset", stderr: "Connection reset by peer\n"},
		{name: "connection refused", stderr: "ssh: connect to host 203.0.113.5 port 22: Connection refused\n"},
		{name: "timeout", stderr: "client_loop: send disconnect: Broken pipe\nConnection timed out\n"},
		{name: "auth denied is not a bind error", stderr: "user@203.0.113.5: Permission denied (publickey).\n"},
		{name: "remote forward refused", stderr: "Error: remote port forwarding failed for listen port 5432\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.onRun = func(n int) (int, error) {
				// Only the first run says anything and lasts; the redials of the
				// non-fatal cases then fail silently and at once.
				if n == 0 {
					env.clock = env.clock.Add(tc.lasted)
					if _, err := io.WriteString(env.runs[n].command.Stderr, tc.stderr); err != nil {
						t.Error(err)
					}
				}
				return 255, nil
			}
			status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080")
			if status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			got := env.stderr.String()
			if !tc.fatal {
				if len(env.runs) != 6 || len(env.delays) != 5 || !strings.Contains(got, "connection lost after 5 retries") {
					t.Fatalf("runs = %d, delays = %v, stderr = %q, want the redials", len(env.runs), env.delays, got)
				}
				return
			}
			if len(env.runs) != 1 || len(env.delays) != 0 {
				t.Fatalf("runs = %d, delays = %v, want one run and no redial", len(env.runs), env.delays)
			}
			if !strings.Contains(got, "forward: cannot listen on 127.0.0.1:8080") || !strings.Contains(got, "("+tc.detail+")") {
				t.Fatalf("stderr = %q, want the listen address and %q", got, tc.detail)
			}
		})
	}
}

func TestForwardRefusesSandboxThatIsNotRunning(t *testing.T) {
	for _, state := range []api.SandboxState{api.StateArchived, api.StateArchiving, api.StateProvisioning, api.StateError} {
		t.Run(string(state), func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.api.state = state
			if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if len(env.runs) != 0 || len(env.delays) != 0 || env.api.installs.Load() != 0 {
				t.Fatalf("runs = %d, delays = %v, key installs = %d, want none", len(env.runs), env.delays, env.api.installs.Load())
			}
			got := env.stderr.String()
			if !strings.Contains(got, "is not running") || !strings.Contains(got, string(state)) {
				t.Fatalf("stderr = %q", got)
			}
			if env.stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want no forwarding line", env.stdout.String())
			}
		})
	}
}

func TestForwardAcceptsRunningStates(t *testing.T) {
	for _, state := range []api.SandboxState{api.StateReady, api.StateIdle, api.StateRunning} {
		t.Run(string(state), func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.api.state = state
			if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 0 || len(env.runs) != 1 {
				t.Fatalf("exit status = %d, runs = %d; stderr=%q", status, len(env.runs), env.stderr.String())
			}
		})
	}
}

// TestForwardRedialAPIFailures covers what the API can say between two dials.
func TestForwardRedialAPIFailures(t *testing.T) {
	tests := []struct {
		name       string
		change     func(f *forwardTestAPI)
		wantSleeps int
		wantStderr string
	}{
		{
			name:       "sandbox stopped",
			change:     func(f *forwardTestAPI) { f.state = api.StateArchived },
			wantSleeps: 1,
			wantStderr: "is not running",
		},
		{
			name:       "sandbox gone",
			change:     func(f *forwardTestAPI) { f.getStatus = http.StatusNotFound },
			wantSleeps: 1,
			wantStderr: "404",
		},
		{
			name:       "server unavailable uses up the retries",
			change:     func(f *forwardTestAPI) { f.getStatus = http.StatusServiceUnavailable },
			wantSleeps: 5,
			wantStderr: "connection lost after 5 retries",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.onRun = func(int) (int, error) {
				env.api.set(func() { tc.change(env.api) })
				return 255, nil
			}
			if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
				t.Fatalf("exit status = %d, want 1", status)
			}
			if len(env.runs) != 1 || len(env.delays) != tc.wantSleeps {
				t.Fatalf("runs = %d, delays = %v, want 1 run and %d sleeps", len(env.runs), env.delays, tc.wantSleeps)
			}
			if got := env.stderr.String(); !strings.Contains(got, tc.wantStderr) {
				t.Fatalf("stderr = %q, want %q", got, tc.wantStderr)
			}
		})
	}
}

// TestForwardRedialsAfterAPIOutage loses the API together with the connection
// and gets both back.
func TestForwardRedialsAfterAPIOutage(t *testing.T) {
	env := forwardTestNew(t, true)
	env.onRun = func(n int) (int, error) {
		if n == 0 {
			env.api.set(func() { env.api.getStatus = http.StatusBadGateway })
			return 255, nil
		}
		return 0, nil
	}
	env.onSleep = func(n int) {
		if n == 1 {
			env.api.set(func() { env.api.getStatus = 0 })
		}
	}
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
	if len(env.runs) != 2 || len(env.delays) != 2 {
		t.Fatalf("runs = %d, delays = %v, want 2 and 2", len(env.runs), env.delays)
	}
}

func TestForwardFirstDialAPIFailureDoesNotRetry(t *testing.T) {
	env := forwardTestNew(t, true)
	env.api.getStatus = http.StatusServiceUnavailable
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if len(env.runs) != 0 || len(env.delays) != 0 {
		t.Fatalf("runs = %d, delays = %v, want none", len(env.runs), env.delays)
	}
}

func TestForwardUsageErrorsMakeNoRequest(t *testing.T) {
	id := sshTestSandboxID
	tests := []struct {
		name string
		args []string
	}{
		{name: "no forward", args: []string{id}},
		{name: "only bind", args: []string{id, "--bind", "127.0.0.1"}},
		{name: "only reverse", args: []string{id, "--reverse"}},
		{name: "no sandbox", args: []string{"--remote", "3000", "--local", "8080"}},
		{name: "bad sandbox id", args: []string{"nope", "--remote", "3000", "--local", "8080"}},
		{name: "extra argument", args: []string{id, "true", "--remote", "3000", "--local", "8080"}},
		{name: "empty remote", args: []string{id, "--remote", ""}},
		{name: "empty local", args: []string{id, "--local", ""}},
		{name: "remote zero", args: []string{id, "--remote", "0"}},
		{name: "local zero", args: []string{id, "--local", "0"}},
		{name: "remote too high", args: []string{id, "--remote", "65536"}},
		{name: "local too high", args: []string{id, "--local", "65536"}},
		{name: "signed port", args: []string{id, "--remote", "+80"}},
		{name: "negative port", args: []string{id, "--remote", "-80"}},
		{name: "port with text", args: []string{id, "--remote", "80a"}},
		{name: "comma list", args: []string{id, "--remote", "3000,3001"}},
		{name: "empty bind", args: []string{id, "--remote", "3000", "--bind", ""}},
		{name: "bind host name", args: []string{id, "--remote", "3000", "--bind", "example.com"}},
		{name: "bind option", args: []string{id, "--remote", "3000", "--bind", "-oProxyCommand=x"}},
		{name: "bind unclosed bracket", args: []string{id, "--remote", "3000", "--bind", "[::1"}},
		{name: "bind bracketed IPv4", args: []string{id, "--remote", "3000", "--bind", "[127.0.0.1]"}},
		{name: "bind IPv6 zone", args: []string{id, "--remote", "3000", "--bind", "fe80::1%eth0"}},
		{name: "bind bracketed IPv6 zone", args: []string{id, "--remote", "3000", "--bind", "[::1%x]"}},
		{name: "bind with port", args: []string{id, "--remote", "3000", "--bind", "127.0.0.1:80"}},
		{name: "remote twice", args: []string{id, "--remote", "3000", "--remote", "3001"}},
		{name: "local twice", args: []string{id, "--local", "8080", "--local", "8081", "--remote", "3000"}},
		{name: "bind twice", args: []string{id, "--remote", "3000", "--bind", "::1", "--bind", "127.0.0.1"}},
		{name: "reverse twice", args: []string{id, "--remote", "3000", "--reverse", "--reverse"}},
		{name: "old local spec", args: []string{id, "--local", "8080:localhost:3000"}},
		{name: "old remote spec", args: []string{id, "--remote", "5432:localhost:5433"}},
		{name: "old spec with bind", args: []string{id, "--local", "127.0.0.1:8080:localhost:3000"}},
		{name: "old spec other host", args: []string{id, "--local", "8080:db.example.com:5432"}},
		{name: "old spec garbage", args: []string{id, "--local", "a:b"}},
		{name: "old spec beside a good flag", args: []string{id, "--remote", "3000", "--local", "8080:localhost:3000"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			if status := env.run(t, append([]string{"forward"}, tc.args...)...); status != 2 {
				t.Fatalf("exit status = %d, want 2; stderr=%q", status, env.stderr.String())
			}
			if env.api.requests.Load() != 0 || len(env.runs) != 0 {
				t.Fatalf("requests = %d, runs = %d, want none", env.api.requests.Load(), len(env.runs))
			}
		})
	}
}

// TestForwardOldSpecMessage: the spec syntax is gone, and the error says what to
// write instead, with the user's own ports in the right direction.
func TestForwardOldSpecMessage(t *testing.T) {
	tests := []struct {
		name  string
		flags []string
		want  string
	}{
		{"local", []string{"--local", "8080:localhost:3000"}, "write --remote 3000 --local 8080"},
		{"local with bind", []string{"--local", "127.0.0.1:8080:localhost:3000"}, "write --remote 3000 --local 8080 --bind 127.0.0.1"},
		{"local IPv6 target", []string{"--local", "8080:[::1]:3000"}, "write --remote 3000 --local 8080"},
		{"local with star bind", []string{"--local", "*:8080:localhost:3000"}, "write --remote 3000 --local 8080 --bind '*'"},
		{"remote", []string{"--remote", "5432:localhost:5433"}, "write --reverse --remote 5432 --local 5433"},
		{"remote with bind", []string{"--remote", "localhost:5432:127.0.0.1:5433"}, "write --reverse --remote 5432 --local 5433 --bind localhost"},
		{"other target host", []string{"--local", "8080:db.example.com:5432"}, "db.example.com has no new form"},
		{"other target host, remote", []string{"--remote", "5432:203.0.113.9:5432"}, "203.0.113.9 has no new form"},
		{"garbage", []string{"--remote", "a:b"}, "--remote PORT [--local PORT] [--bind ADDR] [--reverse]"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			if status := env.run(t, append([]string{"forward", sshTestSandboxID}, tc.flags...)...); status != 2 {
				t.Fatalf("exit status = %d, want 2", status)
			}
			got := env.stderr.String()
			if !strings.Contains(got, "old spec syntax") || !strings.Contains(got, tc.want) {
				t.Fatalf("stderr = %q, want the old-spec error saying %q", got, tc.want)
			}
		})
	}
}

func TestForwardHumanOutput(t *testing.T) {
	tests := []struct {
		name  string
		flags []string
		want  string
	}{
		{"local", []string{"--remote", "3000", "--local", "8080"}, "forwarding this machine 127.0.0.1:8080 -> sandbox localhost:3000\n"},
		{"reverse", []string{"--reverse", "--remote", "5432", "--local", "5433"}, "forwarding sandbox 127.0.0.1:5432 -> this machine localhost:5433\n"},
		{"IPv6 bind", []string{"--remote", "3000", "--bind", "[::1]"}, "forwarding this machine [::1]:3000 -> sandbox localhost:3000\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := forwardTestNew(t, true)
			env.onRun = func(n int) (int, error) {
				if n == 0 {
					return 255, nil
				}
				return 0, nil
			}
			if status := env.run(t, append([]string{"forward", sshTestSandboxID}, tc.flags...)...); status != 0 {
				t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
			}
			want := tc.want + "connection lost (ssh exited with status 255); redial 1/5 in 1s\n"
			if got := env.stdout.String(); got != want {
				t.Fatalf("stdout = %q, want %q", got, want)
			}
		})
	}
}

func TestForwardJSONOutput(t *testing.T) {
	env := forwardTestNew(t, true)
	env.onRun = func(int) (int, error) { return 255, nil }
	if status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--local", "8080", "--json"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	lines := cliTestJSONLines(t, env.stdout)
	var events []string
	for _, line := range lines {
		events = append(events, line["event"].(string))
	}
	want := []string{"forwarding", "redial", "redial", "redial", "redial", "redial", "error"}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
	first := lines[0]
	if first["id"] != sshTestSandboxID || first["reverse"] != false ||
		first["listen"] != "127.0.0.1:8080" || first["localPort"] != float64(8080) || first["remotePort"] != float64(3000) {
		t.Fatalf("forwarding event = %v", first)
	}
	if len(first) != 6 {
		t.Fatalf("forwarding event has members %v, want event, id, reverse, listen, localPort, remotePort", first)
	}
	if redial := lines[5]; redial["attempt"] != float64(5) || redial["maxAttempts"] != float64(5) || redial["delaySeconds"] != float64(16) {
		t.Fatalf("last redial event = %v", redial)
	}
	if last := lines[6]; last["code"] != "connection_lost" || last["error"] != "forward: connection lost after 5 retries" {
		t.Fatalf("error event = %v", last)
	}
}

func TestForwardJSONReverseEvent(t *testing.T) {
	env := forwardTestNew(t, true)
	if status := env.run(t, "forward", sshTestSandboxID, "--reverse", "--remote", "5432", "--local", "5433", "--bind", "::1", "--json"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 {
		t.Fatalf("events = %v, want one", lines)
	}
	first := lines[0]
	if first["event"] != "forwarding" || first["reverse"] != true || first["listen"] != "[::1]:5432" ||
		first["localPort"] != float64(5433) || first["remotePort"] != float64(5432) {
		t.Fatalf("forwarding event = %v", first)
	}
}

// TestForwardHelpNamesTheValues: the flags take one value each, so help shows
// PORT and ADDR, not the type of a repeatable flag.
func TestForwardHelpNamesTheValues(t *testing.T) {
	env := forwardTestNew(t, true)
	if status := env.run(t, "forward", "--help"); status != 0 {
		t.Fatalf("exit status = %d; stderr=%q", status, env.stderr.String())
	}
	got := env.stdout.String()
	for _, want := range []string{"--remote PORT", "--local PORT", "--bind ADDR", "'*'"} {
		if !strings.Contains(got, want) {
			t.Errorf("help lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "stringArray") {
		t.Errorf("help shows stringArray:\n%s", got)
	}
}

// TestForwardIsRegistered guards the one line in NewApp, which the other tests
// replace with a fake clock.
func TestForwardIsRegistered(t *testing.T) {
	env := cliTestNew(t, forwardTestNewAPI(t).ServeHTTP, nil)
	cmd, _, err := env.app.root.Find([]string{"forward"})
	if err != nil || cmd.Name() != "forward" {
		t.Fatalf("forward command not registered: %v", err)
	}
}

// TestForwardDenied: a policy that denies forwarding ends the command before a key
// is added or ssh runs, and one that allows it changes nothing.
func TestForwardDenied(t *testing.T) {
	for _, allowed := range []bool{false, true} {
		env := forwardTestNew(t, false)
		env.api.policies = []api.SandboxPolicyInfo{
			{Feature: "another", Source: "install"},
			{Feature: api.FeatureSSHForwarding, Allowed: allowed, Source: "organization"},
		}
		status := env.run(t, "forward", sshTestSandboxID, "--remote", "3000", "--json")
		output := env.stdout.String() + env.stderr.String()
		if allowed {
			if status != 0 || len(env.runs) != 1 {
				t.Errorf("allowed: status %d after %d ssh runs, want 0 after 1: %s", status, len(env.runs), output)
			}
			continue
		}
		if status == 0 || !strings.Contains(output, codeForwardDenied) || !strings.Contains(output, "organization") {
			t.Errorf("denied: status %d, output %s; want %s naming the organization", status, output, codeForwardDenied)
		}
		if n := env.api.installs.Load(); n != 0 || len(env.runs) != 0 {
			t.Errorf("denied: %d keys added and %d ssh runs, want none", n, len(env.runs))
		}
	}
}
