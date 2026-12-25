package cli

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// viewForwardTestEnv is a server without an edge domain, a recorded ssh and a
// recorded browser opener.
type viewForwardTestEnv struct {
	*cliTestEnv

	mu     sync.Mutex
	bodies []map[string]any
	ssh    [][]string
	opened []string

	// provisioning is how many start calls answer that the view is starting.
	provisioning int
	// port is what the started answer carries.
	port int
	// openCode is the opener's exit status.
	openCode int
	// probe stands in for the local bind check; nil means the port is free.
	probe func(string) error
	// listening, when not nil, is closed by ssh once its tunnel "listens".
	listening chan struct{}
	// openDone, when not nil, keeps ssh running until the opener ended.
	openDone chan struct{}
}

func viewForwardTestNew(t *testing.T, port int, tty bool) *viewForwardTestEnv {
	t.Helper()
	env := &viewForwardTestEnv{port: port}
	home := sshTestHome(t)
	access := forwardTestNewAPI(t)
	handler := func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/bbraft/sandboxes/"+sshTestSandboxID+"/desktop/start":
			body := cliTestRequestBody(t, r)
			env.mu.Lock()
			env.bodies = append(env.bodies, body)
			starting := len(env.bodies) <= env.provisioning
			env.mu.Unlock()
			if starting {
				cliTestWriteJSON(t, w, http.StatusOK, desktopTestProvisioningResponse)
				return
			}
			view, _ := body["view"].(string)
			cliTestWriteJSON(t, w, http.StatusOK, api.DesktopStartedResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypeDesktopStarted}, View: view, Port: env.port,
			})
		case strings.HasSuffix(r.URL.Path, "/desktop"), strings.HasSuffix(r.URL.Path, "/browser"):
			t.Errorf("the hosted view was asked for: %s", r.URL.Path)
			http.NotFound(w, r)
		default:
			access.ServeHTTP(w, r)
		}
	}
	runner := func(ctx context.Context, command ProcessCommand) (int, error) {
		if base := filepath.Base(command.Path); base == "xdg-open" || base == "open" {
			env.mu.Lock()
			env.opened = append(env.opened, command.Args...)
			env.mu.Unlock()
			if env.openDone != nil {
				defer close(env.openDone)
			}
			return env.openCode, nil
		}
		env.mu.Lock()
		env.ssh = append(env.ssh, command.Args)
		env.mu.Unlock()
		if env.listening != nil {
			close(env.listening)
		}
		if env.openDone != nil {
			select {
			case <-env.openDone:
			case <-ctx.Done():
			}
		}
		return 0, nil
	}
	env.cliTestEnv = cliTestNew(t, handler, func(options *Options) {
		previous := options.Getenv
		options.Getenv = func(key string) string {
			if key == "HOME" {
				return home
			}
			return previous(key)
		}
		options.RunProcess = runner
		options.IsTTY = func(io.Writer) bool { return tty }
	})
	timing := forwardTiming{
		sleep: func(ctx context.Context, _ time.Duration) error { return ctx.Err() },
		now:   time.Now,
		probe: func(address string) error {
			if env.probe == nil {
				return nil
			}
			return env.probe(address)
		},
		waitListen: func(ctx context.Context, _ string) error {
			select {
			case <-env.listening:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	for _, cmd := range env.app.root.Commands() {
		if cmd.Name() == "desktop" || cmd.Name() == "browser" {
			env.app.root.RemoveCommand(cmd)
		}
	}
	env.app.AddCommand(desktopCommand(env.app, timing))
	env.app.AddCommand(browserCommand(env.app, timing))
	return env
}

// TestViewForward starts the view, waiting while it is provisioning, prints
// the local address and runs ssh with the view's port.
func TestViewForward(t *testing.T) {
	for _, tt := range []struct {
		name    string
		args    []string
		port    int
		body    map[string]any
		url     string
		forward string
	}{
		{
			name: "desktop", args: []string{"desktop"}, port: 6080,
			body: map[string]any{"view": "desktop"},
			url:  "http://127.0.0.1:6080/vnc.html?autoconnect=1&resize=remote", forward: "127.0.0.1:6080:localhost:6080",
		},
		{
			name: "desktop on another local port", args: []string{"desktop", "--local", "7000"}, port: 6080,
			body: map[string]any{"view": "desktop"},
			url:  "http://127.0.0.1:7000/vnc.html?autoconnect=1&resize=remote", forward: "127.0.0.1:7000:localhost:6080",
		},
		{
			name: "browser with a profile", args: []string{"browser", "--profile", "/home/user/p"}, port: 6081,
			body: map[string]any{"view": "browser", "chromeProfileDir": "/home/user/p"},
			url:  "http://127.0.0.1:6081/vnc.html?autoconnect=1&resize=remote", forward: "127.0.0.1:6081:localhost:6081",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			env := viewForwardTestNew(t, tt.port, true)
			env.provisioning = 2
			args := append([]string{tt.args[0], sshTestSandboxID, "--forward"}, tt.args[1:]...)
			if status := env.run(t, args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if len(env.bodies) != 3 {
				t.Fatalf("start calls = %d, want 3", len(env.bodies))
			}
			for _, body := range env.bodies {
				if len(body) != len(tt.body) || body["view"] != tt.body["view"] || body["chromeProfileDir"] != tt.body["chromeProfileDir"] {
					t.Errorf("body = %v, want %v", body, tt.body)
				}
			}
			if first, _, _ := strings.Cut(env.stdout.String(), "\n"); first != tt.url {
				t.Errorf("first line = %q, want %q", first, tt.url)
			}
			if len(env.ssh) != 1 {
				t.Fatalf("ssh runs = %d, want 1", len(env.ssh))
			}
			if i := slices.Index(env.ssh[0], "-L"); i < 0 || env.ssh[0][i+1] != tt.forward {
				t.Errorf("ssh args = %q, want -L %s", env.ssh[0], tt.forward)
			}
			if len(env.opened) != 0 {
				t.Errorf("a browser was opened without --open: %q", env.opened)
			}
		})
	}
}

func TestViewForwardJSON(t *testing.T) {
	env := viewForwardTestNew(t, 6080, false)
	if status := env.run(t, "desktop", sshTestSandboxID, "--forward", "--json"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 2 || lines[0]["event"] != "view" || lines[0]["view"] != "desktop" || lines[0]["id"] != sshTestSandboxID ||
		lines[0]["url"] != "http://127.0.0.1:6080/vnc.html?autoconnect=1&resize=remote" || lines[1]["event"] != "forwarding" {
		t.Fatalf("lines = %v", lines)
	}
}

// TestViewForwardOpen opens the browser once, with the local address, and only
// after the tunnel listens. A browser that does not start leaves the tunnel up.
func TestViewForwardOpen(t *testing.T) {
	for _, code := range []int{0, 3} {
		env := viewForwardTestNew(t, 6080, true)
		env.openCode = code
		env.listening, env.openDone = make(chan struct{}), make(chan struct{})
		if status := env.run(t, "desktop", sshTestSandboxID, "--forward", "--open"); status != 0 {
			t.Fatalf("opener status %d: exit status = %d, stderr = %s", code, status, env.stderr)
		}
		if want := []string{"http://127.0.0.1:6080/vnc.html?autoconnect=1&resize=remote"}; !slices.Equal(env.opened, want) {
			t.Errorf("opened = %q, want %q", env.opened, want)
		}
	}
}

// TestViewForwardPortInUse fails before an address is printed or ssh runs.
func TestViewForwardPortInUse(t *testing.T) {
	env := viewForwardTestNew(t, 6080, true)
	env.probe = func(address string) error {
		if address != "127.0.0.1:6080" {
			t.Errorf("probed %q", address)
		}
		return errors.New("address already in use")
	}
	if status := env.run(t, "desktop", sshTestSandboxID, "--forward"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if env.stdout.Len() != 0 || len(env.ssh) != 0 || !strings.Contains(env.stderr.String(), "address already in use") {
		t.Errorf("stdout = %q, ssh runs = %d, stderr = %q", env.stdout, len(env.ssh), env.stderr)
	}
}

func TestViewForwardWaitTimeout(t *testing.T) {
	for command, want := range map[string]string{"desktop": "desktop still starting", "browser": "browser view still starting"} {
		env := viewForwardTestNew(t, 6080, true)
		env.provisioning = 1 << 30
		if status := env.run(t, command, sshTestSandboxID, "--forward", "--wait", "30ms"); status != 1 {
			t.Fatalf("%s: exit status = %d, want 1", command, status)
		}
		if !strings.Contains(env.stderr.String(), want) || len(env.ssh) != 0 {
			t.Errorf("%s: stderr = %q, ssh runs = %d", command, env.stderr, len(env.ssh))
		}
	}
}

// TestForwardWaitListen returns once a listener is there, and with the
// context's error when none comes.
func TestForwardWaitListen(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	if err := forwardWaitListen(t.Context(), l.Addr().String()); err != nil {
		t.Errorf("a listening address: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := forwardWaitListen(ctx, l.Addr().String()); !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled wait: %v, want context.Canceled", err)
	}
}
