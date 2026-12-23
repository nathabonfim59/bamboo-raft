package main

import (
	"bytes"
	"context"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// callTestDir is a short temp directory for unix socket paths.
func callTestDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gc")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// callTestAgent serves handler on a unix socket, standing in for the agent.
func callTestAgent(t *testing.T, handler http.HandlerFunc) string {
	t.Helper()
	path := filepath.Join(callTestDir(t), "guest.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return path
}

func TestCallOutput(t *testing.T) {
	type request struct{ method, uri, body, headers string }
	seen := make(chan request, 1)
	socket := callTestAgent(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var headers bytes.Buffer
		r.Header.Write(&headers)
		seen <- request{r.Method, r.URL.RequestURI(), string(body), headers.String()}
		if r.URL.Path == "/fail" {
			w.Header().Set(guestcall.CodeHeader, "UNAVAILABLE")
			w.WriteHeader(http.StatusServiceUnavailable)
			io.WriteString(w, `{"code":"UNAVAILABLE","message":"no channel to the node"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"ok":true}`)
	})
	bodyFile := filepath.Join(t.TempDir(), "body.json")
	if err := os.WriteFile(bodyFile, []byte(`{"from":"file"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	const created = `{"status":201,"contentType":"application/json","body":"eyJvayI6dHJ1ZX0="}` + "\n"

	for _, tt := range []struct {
		name  string
		args  []string
		stdin string
		want  request
		out   string
	}{
		{
			name: "platform answer",
			args: []string{"GET", "/api/v1/sandboxes/self?x=1", "-socket", socket},
			want: request{method: "GET", uri: "/api/v1/sandboxes/self?x=1"},
			out:  created,
		},
		{
			name: "failure",
			args: []string{"DELETE", "/fail", "-socket", socket},
			want: request{method: "DELETE", uri: "/fail"},
			out:  `{"code":"UNAVAILABLE","message":"no channel to the node"}` + "\n",
		},
		{
			name:  "body from stdin",
			args:  []string{"POST", "/x", "-body-file", "-", "-socket", socket},
			stdin: `{"from":"stdin"}`,
			want:  request{method: "POST", uri: "/x", body: `{"from":"stdin"}`},
			out:   created,
		},
		{
			// The exact form the node runs, plus -socket for the test.
			name:  "node form: flags after the operands",
			args:  []string{"POST", "/x", "-body-file", "-", "-sandbox-id", "bx_ignored", "-socket", socket},
			stdin: `{"from":"node"}`,
			want:  request{method: "POST", uri: "/x", body: `{"from":"node"}`},
			out:   created,
		},
		{
			name:  "node form: flags before the operands",
			args:  []string{"-body-file", "-", "-sandbox-id", "bx_ignored", "-socket", socket, "POST", "/x"},
			stdin: `{"from":"node"}`,
			want:  request{method: "POST", uri: "/x", body: `{"from":"node"}`},
			out:   created,
		},
		{
			name: "node form with no body",
			args: []string{"GET", "/x", "-body-file", "-", "-socket", socket},
			want: request{method: "GET", uri: "/x"},
			out:  created,
		},
		{
			name: "body from a file, flags first, sandbox id ignored",
			args: []string{"-socket", socket, "-sandbox-id", "bx_ignored", "-body-file=" + bodyFile, "POST", "/x"},
			want: request{method: "POST", uri: "/x", body: `{"from":"file"}`},
			out:  created,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := callMain(tt.args, strings.NewReader(tt.stdin), &stdout, &stderr); code != 0 {
				t.Fatalf("exit %d: %s", code, &stderr)
			}
			if stdout.String() != tt.out {
				t.Errorf("stdout %q, want %q", &stdout, tt.out)
			}
			got := <-seen
			if got.method != tt.want.method || got.uri != tt.want.uri || got.body != tt.want.body {
				t.Errorf("agent got %+v, want %+v", got, tt.want)
			}
			if strings.Contains(got.headers+got.uri+got.body, "bx_ignored") {
				t.Errorf("the sandbox id was forwarded: %+v", got)
			}
		})
	}
}

func TestCallLocalErrors(t *testing.T) {
	socket := callTestAgent(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/huge":
			w.Write(make([]byte, guestcall.MaxBody+1))
		case "/garbled":
			w.Header().Set(guestcall.CodeHeader, "INTERNAL")
			io.WriteString(w, "not json")
		case "/cut":
			w.Header().Set("Content-Length", "10")
			io.WriteString(w, "abc")
		}
	})
	missing := filepath.Join(t.TempDir(), "missing.sock")
	for name, args := range map[string][]string{
		"socket missing":     {"GET", "/x", "-socket", missing},
		"no operands":        {"-socket", socket},
		"no path":            {"GET", "-socket", socket},
		"extra operand":      {"GET", "/x", "/y", "-socket", socket},
		"unknown flag":       {"GET", "/x", "-nope"},
		"relative path":      {"GET", "x", "-socket", socket},
		"bad method":         {"G T", "/x", "-socket", socket},
		"body file missing":  {"GET", "/x", "-body-file", missing, "-socket", socket},
		"body file unusable": {"GET", "/x", "-body-file", t.TempDir(), "-socket", socket},
		"response too large": {"GET", "/huge", "-socket", socket},
		"response cut short": {"GET", "/cut", "-socket", socket},
		"garbled failure":    {"GET", "/garbled", "-socket", socket},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := callMain(args, strings.NewReader(""), &stdout, &stderr); code != 1 {
				t.Errorf("exit %d, want 1", code)
			}
			if stdout.Len() != 0 || stderr.Len() == 0 {
				t.Errorf("stdout %q, stderr %q", &stdout, &stderr)
			}
		})
	}
}

// TestCallMainHelper runs the real main() in a subprocess.
func TestCallMainHelper(t *testing.T) {
	socket := os.Getenv("BBRAFT_GUEST_CALL_HELPER_SOCKET")
	if socket == "" {
		return
	}
	os.Args = []string{"bbraft-guest", "call", "GET", "/x", "-socket", socket}
	main()
}

// `call` is dispatched by main before the agent's startup: it prints only the
// answer, with none of the agent's logs or flag parsing.
func TestMainDispatchesCall(t *testing.T) {
	socket := callTestAgent(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, "hi")
	})
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCallMainHelper$")
	cmd.Env = append(os.Environ(), "BBRAFT_GUEST_CALL_HELPER_SOCKET="+socket)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v: %s", err, &stderr)
	}
	if want := `{"status":200,"contentType":"text/plain","body":"aGk="}` + "\n"; stdout.String() != want || stderr.Len() != 0 {
		t.Fatalf("stdout %q, stderr %q", &stdout, &stderr)
	}
}

func TestParseFlagsSocket(t *testing.T) {
	for _, tt := range []struct {
		name string
		env  *string
		args []string
		want string
	}{
		{name: "default", want: guestcall.DefaultSocket},
		{name: "env", env: new("/x/a.sock"), want: "/x/a.sock"},
		{name: "flag beats env", env: new("/x/a.sock"), args: []string{"-guest.socket=/x/b.sock"}, want: "/x/b.sock"},
		{name: "empty flag disables", args: []string{"-guest.socket="}, want: ""},
		{name: "empty env disables", env: new(""), want: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.env != nil {
				t.Setenv("BBRAFT_GUEST_SOCKET", *tt.env)
			}
			f, err := parseFlags(tt.args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if f.socket != tt.want {
				t.Fatalf("socket %q, want %q", f.socket, tt.want)
			}
		})
	}
}

func TestStartSocket(t *testing.T) {
	var logs syncLogBuffer
	log := slog.New(slog.NewTextHandler(&logs, nil))
	svc, err := guest.New(guest.Config{
		HomeRoot: t.TempDir(),
		TmpRoot:  t.TempDir(),
		Freezer:  &mainTestFreezer{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { shutdownThaw(svc, log) })

	t.Run("disabled", func(t *testing.T) {
		startSocket(t.Context(), svc, "", log)()
		if out := logs.String(); out != "" {
			t.Fatalf("logged %q", out)
		}
	})
	t.Run("serves until stopped", func(t *testing.T) {
		path := filepath.Join(callTestDir(t), "guest.sock")
		stop := startSocket(t.Context(), svc, path, log)
		defer stop()
		// No node is connected, so the agent answers the call itself.
		var stdout, stderr bytes.Buffer
		deadline := time.Now().Add(10 * time.Second)
		for callMain([]string{"GET", "/x", "-socket", path}, nil, &stdout, &stderr) != 0 {
			if time.Now().After(deadline) {
				t.Fatalf("socket never answered: %s", &stderr)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if !strings.Contains(stdout.String(), `"code":"UNAVAILABLE"`) {
			t.Fatalf("stdout %q", &stdout)
		}
		stop()
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("socket left behind: %v", err)
		}
	})
	// A socket that cannot be served is logged; startSocket neither fails nor
	// blocks the agent's startup.
	t.Run("failure is only logged", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, nil, fs.FileMode(0o600)); err != nil {
			t.Fatal(err)
		}
		stop := startSocket(t.Context(), svc, filepath.Join(file, "guest.sock"), log)
		stop() // waits for the serving goroutine, so the log line is there
		if out := logs.String(); !strings.Contains(out, "guest-call socket failed") {
			t.Fatalf("log %q", out)
		}
	})
}
