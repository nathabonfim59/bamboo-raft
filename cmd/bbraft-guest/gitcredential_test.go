package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/cgi"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

const (
	gitCredToken = "planted-git-token-7731"
	gitCredUser  = "x-access-token"
)

// gitCredApply puts an environment in force in the store at dir, with or
// without git access.
func gitCredApply(t *testing.T, dir string, gitAccess bool) {
	t.Helper()
	home := t.TempDir()
	svc, err := guest.New(guest.Config{UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true, HomeRoot: home, TmpRoot: home,
		Freezer: sessionNoFreezer{}, EnvDir: dir, EnvMounter: sessionStoreDir{}})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Shutdown(context.Background())
	ping, err := svc.Ping(t.Context(), &guestv1.PingRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{
		Revision: ping.GetEnvironmentRevision() + 1, Env: map[string]string{"X": "y"}, GitCredentials: gitAccess}); err != nil {
		t.Fatal(err)
	}
}

// gitCredCall is one request the fake agent received.
type gitCredCall struct {
	Method, Path, ContentType, Body string
}

// gitCredAgent is a fake agent: an HTTP server on a unix socket.
type gitCredAgent struct {
	socket string
	mu     sync.Mutex
	calls  []gitCredCall
}

// gitCredAnswer is what the fake agent replies.
type gitCredAnswer struct {
	status int
	code   string // CodeHeader
	body   string
	hang   bool
}

func newGitCredAgent(t *testing.T, answer func(gitCredCall) gitCredAnswer) *gitCredAgent {
	t.Helper()
	a := &gitCredAgent{socket: filepath.Join(t.TempDir(), "agent.sock")}
	ln, err := net.Listen("unix", a.socket)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		call := gitCredCall{r.Method, r.URL.Path, r.Header.Get("Content-Type"), string(body)}
		a.mu.Lock()
		a.calls = append(a.calls, call)
		a.mu.Unlock()
		ans := answer(call)
		if ans.hang {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		if ans.code != "" {
			w.Header().Set(guestcall.CodeHeader, ans.code)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ans.status)
		io.WriteString(w, ans.body)
	})}
	go srv.Serve(ln)
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return a
}

func (a *gitCredAgent) got() []gitCredCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]gitCredCall(nil), a.calls...)
}

func gitCredOK(user, password string) string {
	return fmt.Sprintf(`{"ok":true,"type":"git_credential","username":%q,"password":%q}`, user, password)
}

const gitCredEndpoint = "/api/bbraft/sandboxes/self/git-credential"

func TestGitCredentialHelper(t *testing.T) {
	const gitInput = "protocol=https\nhost=git.example.test\npath=owner/repo.git\n\n"
	good := gitCredAnswer{status: 200, body: gitCredOK(gitCredUser, gitCredToken)}
	wantGood := "username=" + gitCredUser + "\npassword=" + gitCredToken + "\n"
	const unreachable = gitCredentialUnreachable + "\n"

	tests := []struct {
		name     string
		args     []string // after the program name; -store and -socket are added
		stdin    string
		set      string // "", "none", "off", "broken": the environment in force; "" is with git access
		answer   gitCredAnswer
		noAgent  bool
		timeout  time.Duration
		wantOut  string
		wantErr  string
		wantCall string // the exact request body; "" none made
		wantCode int
	}{
		{name: "get with a path", stdin: gitInput, answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "get without a path", stdin: "protocol=https\nhost=git.example.test\n\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test"}`},
		{name: "get with a port", stdin: "protocol=https\nhost=git.example.test:8443\n\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test:8443"}`},
		{name: "ends at EOF", stdin: "protocol=https\nhost=git.example.test", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test"}`},
		{name: "ignores other keys", stdin: "username=u\npassword=p\nwwwauth[]=Basic\nprotocol=https\nhost=git.example.test\nurl=x\n\nhost=other\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test"}`},
		{name: "flags after the operation", args: []string{"get"}, stdin: gitInput, answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},

		{name: "store", args: []string{"store"}, stdin: gitInput + "username=a\npassword=b\n", answer: good},
		{name: "erase", args: []string{"erase"}, stdin: gitInput, answer: good},
		{name: "unknown operation", args: []string{"capability"}, stdin: gitInput, answer: good},
		{name: "http", stdin: "protocol=http\nhost=git.example.test\n\n", answer: good},
		{name: "ssh", stdin: "protocol=ssh\nhost=git.example.test\n\n", answer: good},
		{name: "no protocol", stdin: "host=git.example.test\n\n", answer: good},
		{name: "no host", stdin: "protocol=https\n\n", answer: good},
		{name: "empty host", stdin: "protocol=https\nhost=\n\n", answer: good},
		{name: "line without =", stdin: "protocol=https\nhost=git.example.test\nbroken\n\n", answer: good},
		{name: "NUL", stdin: "protocol=https\nhost=git.example.test\x00x\n\n", answer: good},
		{name: "input over 64 KiB", stdin: "protocol=https\nhost=git.example.test\nx=" + strings.Repeat("a", 64<<10) + "\n\n", answer: good},
		{name: "empty input", stdin: "", answer: good},
		{name: "a second protocol", stdin: "protocol=http\nprotocol=https\nhost=git.example.test\n\n", answer: good},
		{name: "a second host", stdin: "protocol=https\nhost=evil.example.test\nhost=git.example.test\n\n", answer: good},
		{name: "a second path", stdin: gitInput[:len(gitInput)-1] + "path=owner/other.git\n\n", answer: good},
		{name: "the same host twice", stdin: "protocol=https\nhost=git.example.test\nhost=git.example.test\n\n", answer: good},
		{name: "an empty path before another", stdin: "protocol=https\nhost=git.example.test\npath=\npath=x\n\n", answer: good},
		{name: "carriage return after the host", stdin: "protocol=https\nhost=git.example.test\r\n\n", answer: good},
		{name: "carriage return line", stdin: "protocol=https\nhost=git.example.test\n\r\n", answer: good},
		{name: "tab in the path", stdin: "protocol=https\nhost=git.example.test\npath=a\tb\n\n", answer: good},
		{name: "DEL in the host", stdin: "protocol=https\nhost=git.example.test\x7f\n\n", answer: good},
		{name: "escape in another value", stdin: "protocol=https\nhost=git.example.test\nusername=\x1b[2J\n\n", answer: good},
		{name: "control character in a key", stdin: "protocol=https\nhost=git.example.test\nx\x01y=z\n\n", answer: good},
		{name: "control character in wwwauth", stdin: "protocol=https\nhost=git.example.test\nwwwauth[]=Basic\x08\n\n", answer: good},
		{name: "keys that git repeats", stdin: "capability[]=authtype\ncapability[]=state\nprotocol=https\nhost=git.example.test\nwwwauth[]=Basic realm=\"a\"\nwwwauth[]=Negotiate\n\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test"}`},
		{name: "tab in wwwauth", stdin: "protocol=https\nhost=git.example.test\nwwwauth[]=Basic\trealm=\"a\"\n\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test"}`},
		{name: "not ASCII", stdin: "protocol=https\nhost=git.example.test\npath=h\u00e9\n\n", answer: good, wantOut: wantGood,
			wantCall: `{"protocol":"https","host":"git.example.test","path":"hé"}`},

		{name: "no set", set: "none", stdin: gitInput, answer: good},
		{name: "git access off", set: "off", stdin: gitInput, answer: good},
		{name: "broken set", set: "broken", stdin: gitInput, answer: good},

		{name: "refused 403", stdin: gitInput, answer: gitCredAnswer{status: 403, body: `{"ok":false}`},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "not found 404", stdin: gitInput, answer: gitCredAnswer{status: 404, body: gitCredOK("u", "p")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "server error 500", stdin: gitInput, answer: gitCredAnswer{status: 500, body: gitCredOK("u", "p")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "201 is not 200", stdin: gitInput, answer: gitCredAnswer{status: 201, body: gitCredOK("u", "p")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "not ok", stdin: gitInput, answer: gitCredAnswer{status: 200, body: `{"ok":false,"type":"git_credential","username":"u","password":"p"}`},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "another type", stdin: gitInput, answer: gitCredAnswer{status: 200, body: `{"ok":true,"type":"sandbox.error","username":"u","password":"p"}`},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "empty password", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u", "")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "newline in the password", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u", "p\nhost=evil.example.test")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "newline in the username", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u\npassword=x", "p")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "carriage return", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u", "p\rq")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "NUL in a value", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u", "p\x00q")},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "malformed answer", stdin: gitInput, answer: gitCredAnswer{status: 200, body: `{"ok":true,`},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "answer over 64 KiB", stdin: gitInput, answer: gitCredAnswer{status: 200, body: gitCredOK("u", strings.Repeat("p", 64<<10))},
			wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},

		{name: "agent-made failure", stdin: gitInput, answer: gitCredAnswer{status: 503, code: "UNAVAILABLE", body: `{"code":"UNAVAILABLE","message":"no channel to git.example.test"}`},
			wantErr: unreachable, wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "agent-made failure with a 200", stdin: gitInput, answer: gitCredAnswer{status: 200, code: "INTERNAL", body: gitCredOK("u", "p")},
			wantErr: unreachable, wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
		{name: "agent missing", stdin: gitInput, noAgent: true, wantErr: unreachable},
		{name: "agent hangs", stdin: gitInput, answer: gitCredAnswer{hang: true}, timeout: 300 * time.Millisecond,
			wantErr: unreachable, wantCall: `{"protocol":"https","host":"git.example.test","path":"owner/repo.git"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := filepath.Join(t.TempDir(), "env")
			switch tt.set {
			case "":
				gitCredApply(t, store, true)
			case "off":
				gitCredApply(t, store, false)
			case "broken":
				gitCredApply(t, store, true)
				sessionBreak(t, store)
			}
			agent := newGitCredAgent(t, func(gitCredCall) gitCredAnswer { return tt.answer })
			socket := agent.socket
			if tt.noAgent {
				socket = filepath.Join(t.TempDir(), "none.sock")
			}
			args := append([]string{"-store", store, "-socket", socket}, tt.args...)
			if len(tt.args) == 0 {
				args = append(args, "get")
			}
			if tt.name == "flags after the operation" {
				args = []string{"get", "-store", store, "-socket", socket}
			}
			timeout := cmpOr(tt.timeout, 10*time.Second)
			var stdout, stderr bytes.Buffer
			start := time.Now()
			code := gitCredentialRun(args, strings.NewReader(tt.stdin), &stdout, &stderr, timeout)
			if took := time.Since(start); took > timeout+5*time.Second {
				t.Errorf("took %v", took)
			}
			if code != tt.wantCode || stdout.String() != tt.wantOut || stderr.String() != tt.wantErr {
				t.Errorf("exit %d, stdout %q, stderr %q; want %d, %q, %q", code, stdout.String(), stderr.String(), tt.wantCode, tt.wantOut, tt.wantErr)
			}
			calls := agent.got()
			if tt.wantCall == "" {
				if len(calls) != 0 {
					t.Errorf("made a call: %+v", calls)
				}
			} else if len(calls) != 1 || calls[0] != (gitCredCall{"POST", gitCredEndpoint, "application/json", tt.wantCall}) {
				t.Errorf("calls %+v, want one with %s", calls, tt.wantCall)
			}
			// Nothing from the request or the answer on stderr.
			for _, secret := range []string{gitCredToken, "git.example.test", "owner/repo.git", "evil.example.test"} {
				if strings.Contains(stderr.String(), secret) {
					t.Errorf("stderr holds %q", secret)
				}
			}
		})
	}
}

func cmpOr(d, def time.Duration) time.Duration {
	if d != 0 {
		return d
	}
	return def
}

func TestGitCredentialUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"get", "store"}, {"-nope", "get"}} {
		var stdout, stderr bytes.Buffer
		if code := gitCredentialRun(args, strings.NewReader(""), &stdout, &stderr, time.Second); code == 0 || stdout.Len() != 0 {
			t.Errorf("%q: exit %d, stdout %q", args, code, stdout.String())
		}
	}
}

// gitCredGit runs the real git for the tests below. The system configuration
// is the image's own, with only the program (and the flags that point it at
// the test's store and agent) replaced.
type gitCredGit struct {
	t                    *testing.T
	home, system, global string
	bin                  string
}

func newGitCredGit(t *testing.T, bin, store, socket string) *gitCredGit {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	image, err := os.ReadFile("../../images/mkosi.extra/etc/gitconfig")
	if err != nil {
		t.Fatal(err)
	}
	const program = "/usr/local/bin/bbraft-guest"
	if strings.Count(string(image), program) != 1 {
		t.Fatalf("the image's gitconfig does not name %s once", program)
	}
	g := &gitCredGit{t: t, home: t.TempDir(), bin: bin}
	dir := t.TempDir()
	g.system, g.global = filepath.Join(dir, "system"), filepath.Join(dir, "global")
	// The program and the two flags, which the subcommand takes anywhere.
	const helper = program + " git-credential"
	if strings.Count(string(image), helper) != 1 {
		t.Fatalf("the image's gitconfig does not run %q once", helper)
	}
	replaced := strings.Replace(string(image), helper, bin+" git-credential -store "+store+" -socket "+socket, 1)
	if err := os.WriteFile(g.system, []byte(replaced), 0o600); err != nil {
		t.Fatal(err)
	}
	return g
}

func (g *gitCredGit) run(stdin string, args ...string) (stdout, stderr string, code int, took time.Duration) {
	g.t.Helper()
	ctx, cancel := context.WithTimeout(g.t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = g.home
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + g.home, "GIT_CONFIG_SYSTEM=" + g.system, "GIT_CONFIG_GLOBAL=" + g.global,
		"GIT_TERMINAL_PROMPT=0", "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test"}
	cmd.Stdin = strings.NewReader(stdin)
	var out, errs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errs
	cmd.WaitDelay = time.Second
	start := time.Now()
	if err := cmd.Run(); err != nil && (cmd.ProcessState == nil || ctx.Err() != nil) {
		g.t.Fatalf("git %q: %v\n%s", args, err, errs.String())
	}
	return out.String(), errs.String(), cmd.ProcessState.ExitCode(), time.Since(start)
}

func TestGitCredentialFill(t *testing.T) {
	bin := sessionBuild(t)
	store := filepath.Join(t.TempDir(), "env")
	gitCredApply(t, store, true)
	agent := newGitCredAgent(t, func(gitCredCall) gitCredAnswer {
		return gitCredAnswer{status: 200, body: gitCredOK(gitCredUser, gitCredToken)}
	})
	g := newGitCredGit(t, bin, store, agent.socket)
	const input = "protocol=https\nhost=git.example.test\npath=owner/repo.git\n\n"

	out, stderr, code, _ := g.run(input, "credential", "fill")
	if code != 0 || !strings.Contains(out, "username="+gitCredUser+"\n") || !strings.Contains(out, "password="+gitCredToken+"\n") {
		t.Fatalf("fill: exit %d, stdout %q, stderr %q", code, out, stderr)
	}
	// Without useHttpPath git sends no path: the call has none.
	calls := agent.got()
	if len(calls) != 1 || calls[0].Body != `{"protocol":"https","host":"git.example.test"}` {
		t.Errorf("calls %+v", calls)
	}
	if _, _, code, _ := g.run(strings.TrimSuffix(input, "\n")+"username=x\npassword=y\n\n", "credential", "approve"); code != 0 {
		t.Errorf("approve: exit %d", code)
	}
	if _, _, code, _ := g.run(input, "credential", "reject"); code != 0 {
		t.Errorf("reject: exit %d", code)
	}
	gitCredNoLeak(t, g.home, gitCredToken)

	t.Run("http is not asked", func(t *testing.T) {
		before := len(agent.got())
		if _, _, code, _ := g.run("protocol=http\nhost=git.example.test\n\n", "credential", "fill"); code == 0 {
			t.Error("fill for http succeeded")
		}
		if len(agent.got()) != before {
			t.Error("a call was made for http")
		}
	})
	t.Run("git access off", func(t *testing.T) {
		gitCredApply(t, store, false)
		before := len(agent.got())
		if out, _, code, _ := g.run(input, "credential", "fill"); code == 0 || strings.Contains(out, gitCredToken) {
			t.Errorf("fill: exit %d, stdout %q", code, out)
		}
		if len(agent.got()) != before {
			t.Error("a call was made without git access")
		}
		gitCredApply(t, store, true)
	})
	t.Run("the system helper is asked first", func(t *testing.T) {
		if err := os.WriteFile(g.global, []byte("[credential]\n\thelper = !printf 'username=other\\npassword=other\\n'\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(g.global)
		out, _, code, _ := g.run(input, "credential", "fill")
		if code != 0 || !strings.Contains(out, "password="+gitCredToken) || strings.Contains(out, "other") {
			t.Errorf("exit %d, stdout %q", code, out)
		}
	})
	t.Run("an empty helper turns it off", func(t *testing.T) {
		if err := os.WriteFile(g.global, []byte("[credential]\n\thelper =\n\thelper = !printf 'username=other\\npassword=other\\n'\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(g.global)
		before := len(agent.got())
		out, _, code, _ := g.run(input, "credential", "fill")
		if code != 0 || !strings.Contains(out, "password=other") || strings.Contains(out, gitCredToken) {
			t.Errorf("exit %d, stdout %q", code, out)
		}
		if len(agent.got()) != before {
			t.Error("the system helper was asked")
		}
	})
	t.Run("git's own store helper writes the token", func(t *testing.T) {
		if err := os.WriteFile(g.global, []byte("[credential]\n\thelper = store\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(g.global)
		if out, stderr, code, _ := g.run(input, "credential", "fill"); code != 0 || !strings.Contains(out, gitCredToken) {
			t.Fatalf("fill: exit %d, %q, %q", code, out, stderr)
		}
		if _, _, code, _ := g.run(strings.TrimSuffix(input, "\n")+"username="+gitCredUser+"\npassword="+gitCredToken+"\n\n", "credential", "approve"); code != 0 {
			t.Fatalf("approve: exit %d", code)
		}
		saved, err := os.ReadFile(filepath.Join(g.home, ".git-credentials"))
		if err != nil || !strings.Contains(string(saved), gitCredToken) {
			t.Errorf("~/.git-credentials: %q, %v", saved, err)
		}
	})
}

// gitCredNoLeak fails when a file under dir holds secret.
func gitCredNoLeak(t *testing.T, dir, secret string) {
	t.Helper()
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if err == nil && bytes.Contains(data, []byte(secret)) {
			t.Errorf("%s holds the token", path)
		}
		return err
	})
	if err != nil {
		t.Error(err)
	}
}

// gitCredRepo is a bare repository with one commit, served over https with
// Basic authentication by git http-backend.
func gitCredServer(t *testing.T) (url, caFile, host string) {
	t.Helper()
	gitPath, err := exec.LookPath("git")
	if err != nil {
		t.Skip("no git")
	}
	root := t.TempDir()
	work := filepath.Join(root, "work")
	env := append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.test", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.test",
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	for _, args := range [][]string{
		{"init", "-q", "-b", "main", work},
		{"-C", work, "commit", "-q", "--allow-empty", "-m", "first"},
		{"clone", "-q", "--bare", work, filepath.Join(root, "srv", "owner", "repo.git")},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %q: %v\n%s", args, err, out)
		}
	}
	backend := &cgi.Handler{Path: gitPath, Args: []string{"http-backend"}, Root: "/", Env: []string{
		"GIT_PROJECT_ROOT=" + filepath.Join(root, "srv"), "GIT_HTTP_EXPORT_ALL=1", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null"}}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != gitCredUser || password != gitCredToken {
			w.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// http-backend reads these as the authenticated user.
		r.Header.Del("Authorization")
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	ca := filepath.Join(root, "ca.pem")
	cert := srv.Certificate()
	if _, err := x509.ParseCertificate(cert.Raw); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv.URL + "/owner/repo.git", ca, strings.TrimPrefix(srv.URL, "https://")
}

func TestGitCredentialClone(t *testing.T) {
	bin := sessionBuild(t)
	url, ca, host := gitCredServer(t)
	store := filepath.Join(t.TempDir(), "env")
	gitCredApply(t, store, true)

	for _, tt := range []struct {
		name   string
		answer gitCredAnswer
		wantOK bool
	}{
		{"right token", gitCredAnswer{status: 200, body: gitCredOK(gitCredUser, gitCredToken)}, true},
		{"wrong token", gitCredAnswer{status: 200, body: gitCredOK(gitCredUser, "not-the-"+gitCredToken)}, false},
		{"refused", gitCredAnswer{status: 403, body: `{"ok":false}`}, false},
		{"agent failure", gitCredAnswer{status: 503, code: "UNAVAILABLE", body: `{"code":"UNAVAILABLE","message":"x"}`}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			agent := newGitCredAgent(t, func(c gitCredCall) gitCredAnswer {
				if !strings.Contains(c.Body, `"host":"`+host+`"`) {
					return gitCredAnswer{status: 400, body: `{"ok":false}`}
				}
				return tt.answer
			})
			g := newGitCredGit(t, bin, store, agent.socket)
			dest := filepath.Join(g.home, "clone")
			_, stderr, code, took := g.run("", "-c", "http.sslCAInfo="+ca, "clone", "-q", url, dest)
			if took > 20*time.Second {
				t.Errorf("took %v", took)
			}
			if (code == 0) != tt.wantOK {
				t.Fatalf("exit %d, want success %v; stderr %q", code, tt.wantOK, stderr)
			}
			if tt.wantOK {
				if _, err := os.Stat(filepath.Join(dest, ".git", "HEAD")); err != nil {
					t.Error(err)
				}
			}
			if len(agent.got()) == 0 {
				t.Error("the helper never asked")
			}
			for _, secret := range []string{gitCredToken} {
				if strings.Contains(stderr, secret) {
					t.Errorf("stderr holds the token: %q", stderr)
				}
				gitCredNoLeak(t, g.home, secret)
			}
		})
	}
}
