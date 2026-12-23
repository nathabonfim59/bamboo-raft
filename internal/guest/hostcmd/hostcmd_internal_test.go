package hostcmd

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// hostcmdRequest is one request recorded by the fake agent socket server.
type hostcmdRequest struct {
	method string
	path   string
	body   string
}

// hostcmdFake serves plain HTTP on a unix socket and records requests the
// way the guest agent receives them.
type hostcmdFake struct {
	mu       sync.Mutex
	requests []hostcmdRequest
}

func (f *hostcmdFake) add(r hostcmdRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r)
}

func (f *hostcmdFake) got() []hostcmdRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]hostcmdRequest(nil), f.requests...)
}

// hostcmdServe starts an HTTP server on a unix socket under t.TempDir; the
// returned env func points BBRAFT_GUEST_SOCKET at it.
func hostcmdServe(t *testing.T, respond http.HandlerFunc) (*hostcmdFake, func(string) string) {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "guest.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	fake := &hostcmdFake{}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		fake.add(hostcmdRequest{r.Method, r.URL.RequestURI(), string(body)})
		respond(w, r)
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Shutdown(context.Background()) })
	env := func(k string) string {
		if k == socketEnv {
			return sock
		}
		return ""
	}
	return fake, env
}

// hostcmdReply is one canned response for hostcmdSeq.
type hostcmdReply struct {
	status int
	header map[string]string
	body   string
}

// hostcmdJSON replies a fixed JSON body with a status.
func hostcmdJSON(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, body)
	}
}

// hostcmdSeq pops one reply per request; extra requests get a 500 marker.
func hostcmdSeq(replies ...hostcmdReply) http.HandlerFunc {
	var mu sync.Mutex
	i := 0
	return func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if i >= len(replies) {
			w.WriteHeader(500)
			io.WriteString(w, "unexpected request")
			return
		}
		rep := replies[i]
		i++
		for k, v := range rep.header {
			w.Header().Set(k, v)
		}
		w.WriteHeader(rep.status)
		io.WriteString(w, rep.body)
	}
}

// hostcmdRun invokes Main with the given args/env and captures output.
func hostcmdRun(args []string, env func(string) string) (int, string, string) {
	var out, errOut bytes.Buffer
	code := Main(args, &out, &errOut, env)
	return code, out.String(), errOut.String()
}

// hostcmdRunDeps invokes run with injected deps for the retry/timeout tests.
func hostcmdRunDeps(args []string, env func(string) string, d deps) (int, string, string) {
	var out, errOut bytes.Buffer
	code := run(args, &out, &errOut, env, d)
	return code, out.String(), errOut.String()
}

const hostcmdHosted = `{"ok":true,"type":"port.hosted","port":3000,"url":"https://p3000.example.test/","isProtected":true,"access":"private","localhost":false}`

// Checklist 1 + 8: `host <port>` POSTs the exact body and prints the URL,
// and flags work before or after the port.
func TestHostPostsExactBody(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantBody string
	}{
		{"plain", []string{"3000"}, `{"port":3000,"public":false,"localhost":false}`},
		{"public-before", []string{"--public", "3000"}, `{"port":3000,"public":true,"localhost":false}`},
		{"public-after", []string{"3000", "--public"}, `{"port":3000,"public":true,"localhost":false}`},
		{"private", []string{"3000", "--private"}, `{"port":3000,"public":false,"localhost":false}`},
		{"localhost", []string{"3000", "--localhost"}, `{"port":3000,"public":false,"localhost":true}`},
		{"title", []string{"3000", "--title", "web"}, `{"port":3000,"public":false,"localhost":false,"title":"web"}`},
		{"all-interspersed", []string{"--title", "api", "8080", "--public", "--localhost"}, `{"port":8080,"public":true,"localhost":true,"title":"api"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, env := hostcmdServe(t, hostcmdJSON(200, hostcmdHosted))
			code, out, errOut := hostcmdRun(tt.args, env)
			if code != 0 {
				t.Fatalf("exit = %d, stderr=%q", code, errOut)
			}
			if out != "https://p3000.example.test/\n" {
				t.Fatalf("stdout = %q", out)
			}
			reqs := fake.got()
			if len(reqs) != 1 {
				t.Fatalf("requests = %d", len(reqs))
			}
			r := reqs[0]
			if r.method != "POST" || r.path != "/api/v1/sandboxes/self/host" {
				t.Fatalf("request = %s %s", r.method, r.path)
			}
			if r.body != tt.wantBody {
				t.Fatalf("body = %q, want %q", r.body, tt.wantBody)
			}
		})
	}
}

// Checklist 2: --json prints the response body as received, on every command.
func TestJSONPassthrough(t *testing.T) {
	hosted := `{"ok":true,"type":"port.hosted","port":3000,"url":"https://p3000.example.test/","isProtected":true,"access":"private","localhost":false}`
	list := `{"ok":true,"type":"hosts.list","sandboxId":"bx_2k7m9p4q","hosts":[]}`
	hidden := `{"ok":true,"type":"port.hidden","sandboxId":"bx_2k7m9p4q","port":3000,"hidden":true}`
	for _, tt := range []struct {
		name string
		args []string
		body string
	}{
		{"host", []string{"3000", "--json"}, hosted},
		{"list", []string{"list", "--json"}, list},
		{"hide", []string{"hide", "3000", "--json"}, hidden},
		{"url", []string{"url", "3000", "--json"}, hosted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, env := hostcmdServe(t, hostcmdJSON(200, tt.body))
			code, out, errOut := hostcmdRun(tt.args, env)
			if code != 0 {
				t.Fatalf("exit = %d, stderr=%q", code, errOut)
			}
			if out != tt.body+"\n" {
				t.Fatalf("stdout = %q, want %q", out, tt.body+"\n")
			}
		})
	}
}

// Checklist 3: `host list` line format, (gated), (localhost), empty list,
// and the printed URLs never carry an access token.
func TestListFormat(t *testing.T) {
	body := `{"ok":true,"type":"hosts.list","sandboxId":"bx_2k7m9p4q","hosts":[` +
		`{"port":3000,"title":"web","access":"private","isProtected":true,"localhost":false,"url":"https://a-3000.example.test/","createdAt":"2026-12-11T10:00:00Z","updatedAt":"2026-12-11T10:00:00Z"},` +
		`{"port":5173,"title":null,"access":"public","isProtected":false,"localhost":true,"url":"https://a-5173.example.test/","createdAt":"2026-12-11T10:05:00Z","updatedAt":"2026-12-11T10:06:00Z"},` +
		`{"port":8080,"title":"both","access":"private","isProtected":true,"localhost":true,"url":"https://a-8080.example.test/","createdAt":"2026-12-11T10:10:00Z","updatedAt":"2026-12-11T10:10:00Z"}` +
		`]}`
	fake, env := hostcmdServe(t, hostcmdJSON(200, body))
	code, out, errOut := hostcmdRun([]string{"list"}, env)
	if code != 0 {
		t.Fatalf("exit = %d, stderr=%q", code, errOut)
	}
	want := "3000  https://a-3000.example.test/  web (gated)\n" +
		"5173  https://a-5173.example.test/  - (localhost)\n" +
		"8080  https://a-8080.example.test/  both (gated) (localhost)\n"
	if out != want {
		t.Fatalf("stdout = %q, want %q", out, want)
	}
	if strings.Contains(out, "_token") {
		t.Fatalf("list output leaks an access token: %q", out)
	}
	reqs := fake.got()
	if len(reqs) != 1 || reqs[0].method != "GET" || reqs[0].path != "/api/bbraft/sandboxes/self/hosts" {
		t.Fatalf("requests = %+v", reqs)
	}
}

func TestListEmpty(t *testing.T) {
	_, env := hostcmdServe(t, hostcmdJSON(200, `{"ok":true,"type":"hosts.list","sandboxId":"bx_2k7m9p4q","hosts":[]}`))
	code, out, errOut := hostcmdRun([]string{"list"}, env)
	if code != 0 {
		t.Fatalf("exit = %d, stderr=%q", code, errOut)
	}
	if out != "No hosted ports.\n" {
		t.Fatalf("stdout = %q", out)
	}
}

// Checklist 4: `host url` retries 503, 409 and agent UNAVAILABLE every
// second until the edge answers, and gives up after 60 s with exit 1.
func TestURLRetriesUntilReady(t *testing.T) {
	apiError := func(status int, code string) hostcmdReply {
		return hostcmdReply{status: status,
			body: `{"ok":false,"type":"sandbox.error","status":` + strconv.Itoa(status) + `,"code":"` + code + `","message":"not ready"}`}
	}
	tests := []struct {
		name    string
		replies []hostcmdReply
	}{
		{"503-then-ok", []hostcmdReply{
			apiError(503, "edge_not_ready"),
			{status: 200, body: hostcmdHosted},
		}},
		{"409-then-ok", []hostcmdReply{
			apiError(409, "sandbox_not_ready"),
			{status: 200, body: hostcmdHosted},
		}},
		{"agent-unavailable-then-ok", []hostcmdReply{
			{status: 503,
				header: map[string]string{guestcall.CodeHeader: "UNAVAILABLE"},
				body:   `{"code":"UNAVAILABLE","message":"no channel to the node"}`},
			{status: 200, body: hostcmdHosted},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, env := hostcmdServe(t, hostcmdSeq(tt.replies...))
			d := deps{now: time.Now, sleep: func(time.Duration) {}}
			code, out, errOut := hostcmdRunDeps([]string{"url", "3000"}, env, d)
			if code != 0 {
				t.Fatalf("exit = %d, stderr=%q", code, errOut)
			}
			if out != "https://p3000.example.test/\n" {
				t.Fatalf("stdout = %q", out)
			}
			reqs := fake.got()
			if len(reqs) != 2 {
				t.Fatalf("requests = %d, want 2", len(reqs))
			}
			for _, r := range reqs {
				if r.method != "POST" || r.path != "/api/v1/sandboxes/self/host" {
					t.Fatalf("request = %s %s", r.method, r.path)
				}
			}
		})
	}
}

func TestURLGivesUpAfterWindow(t *testing.T) {
	fake, env := hostcmdServe(t, hostcmdJSON(503, `{"ok":false,"type":"sandbox.error","status":503,"code":"edge_not_ready","message":"edge not ready"}`))
	cur := time.Now()
	sleeps := 0
	d := deps{
		now:   func() time.Time { return cur },
		sleep: func(dur time.Duration) { cur = cur.Add(dur); sleeps++ },
	}
	code, _, errOut := hostcmdRunDeps([]string{"url", "3000"}, env, d)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if errOut != "host: edge_not_ready: edge not ready\n" {
		t.Fatalf("stderr = %q", errOut)
	}
	if got := len(fake.got()); got != 60 {
		t.Fatalf("attempts = %d, want 60", got)
	}
	if sleeps != 60 {
		t.Fatalf("sleeps = %d, want 60", sleeps)
	}
}

func TestURLStopsOnFatalError(t *testing.T) {
	fake, env := hostcmdServe(t, hostcmdJSON(404, `{"ok":false,"type":"sandbox.error","status":404,"code":"not_found","message":"Sandbox not found."}`))
	d := deps{now: time.Now, sleep: func(time.Duration) { t.Error("slept on a fatal error") }}
	code, _, errOut := hostcmdRunDeps([]string{"url", "3000"}, env, d)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if errOut != "host: not_found: Sandbox not found.\n" {
		t.Fatalf("stderr = %q", errOut)
	}
	if got := len(fake.got()); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

// Checklist 5: `host hide <port>` DELETEs and prints the message.
func TestHideDeletesPort(t *testing.T) {
	fake, env := hostcmdServe(t, hostcmdJSON(200, `{"ok":true,"type":"port.hidden","sandboxId":"bx_2k7m9p4q","port":3000,"hidden":true}`))
	code, out, errOut := hostcmdRun([]string{"hide", "3000"}, env)
	if code != 0 {
		t.Fatalf("exit = %d, stderr=%q", code, errOut)
	}
	if out != "Port 3000 hidden.\n" {
		t.Fatalf("stdout = %q", out)
	}
	reqs := fake.got()
	if len(reqs) != 1 || reqs[0].method != "DELETE" || reqs[0].path != "/api/bbraft/sandboxes/self/hosts/3000" {
		t.Fatalf("requests = %+v", reqs)
	}
}

// Checklist 6: usage errors exit 2; help prints usage on stdout, exit 0.
func TestUsageErrors(t *testing.T) {
	for _, args := range [][]string{
		{"abc"},
		{"0"},
		{"70000"},
		{"-1"},
		{"3000", "--private", "--public"},
		{"3000", "4000"},
		{"3000", "--", "4000"},
		{"list", "extra"},
		{"list", "extra", "--json"},
		{"url"},
		{"url", "abc"},
		{"url", "3000", "--private", "--public"},
		{"hide"},
		{"hide", "99999"},
		{"--not-a-flag", "3000"},
		{"3000", "--not-a-flag"},
		{"nope"},
	} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			_, env := hostcmdServe(t, hostcmdJSON(200, "{}"))
			code, out, errOut := hostcmdRun(args, env)
			if code != 2 {
				t.Fatalf("exit = %d, want 2 (stderr=%q)", code, errOut)
			}
			if !strings.Contains(errOut, "Usage: host") {
				t.Fatalf("stderr missing usage: %q", errOut)
			}
			if out != "" {
				t.Fatalf("stdout = %q", out)
			}
		})
	}
}

func TestHelpPrintsUsage(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-h"},
		{"--help"},
	} {
		name := "bare"
		if len(args) > 0 {
			name = args[0]
		}
		t.Run(name, func(t *testing.T) {
			_, env := hostcmdServe(t, hostcmdJSON(200, "{}"))
			code, out, errOut := hostcmdRun(args, env)
			if code != 0 {
				t.Fatalf("exit = %d, want 0", code)
			}
			if !strings.HasPrefix(out, "Usage: host") {
				t.Fatalf("stdout = %q", out)
			}
			if errOut != "" {
				t.Fatalf("stderr = %q", errOut)
			}
		})
	}
}

// Checklist 7: API errors exit 1 with `host: <code>: <message>`; agent
// failures print the gRPC code; a missing socket prints its path.
func TestAPIErrorLine(t *testing.T) {
	_, env := hostcmdServe(t, hostcmdJSON(404, `{"ok":false,"type":"sandbox.error","status":404,"code":"not_found","message":"Sandbox not found."}`))
	code, _, errOut := hostcmdRun([]string{"3000"}, env)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if errOut != "host: not_found: Sandbox not found.\n" {
		t.Fatalf("stderr = %q", errOut)
	}
}

func TestAgentFailureLine(t *testing.T) {
	_, env := hostcmdServe(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(guestcall.CodeHeader, "UNAVAILABLE")
		w.WriteHeader(503)
		io.WriteString(w, `{"code":"UNAVAILABLE","message":"no channel to the node"}`)
	})
	code, _, errOut := hostcmdRun([]string{"3000"}, env)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if errOut != "host: UNAVAILABLE: no channel to the node\n" {
		t.Fatalf("stderr = %q", errOut)
	}
}

func TestSocketMissingLine(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "missing.sock")
	env := func(k string) string {
		if k == socketEnv {
			return sock
		}
		return ""
	}
	code, _, errOut := hostcmdRun([]string{"3000"}, env)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.HasPrefix(errOut, "host: guest agent socket "+sock+": ") {
		t.Fatalf("stderr = %q", errOut)
	}
	if strings.Contains(errOut, "http://") || strings.Contains(errOut, "/api/") {
		t.Fatalf("socket error leaks request details: %q", errOut)
	}
}

// A request the agent accepts but never answers hits the per-request
// timeout and reports it as a socket failure.
func TestRequestTimeoutLine(t *testing.T) {
	_, env := hostcmdServe(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	code, _, errOut := hostcmdRunDeps([]string{"3000"}, env, deps{
		now: time.Now, sleep: func(time.Duration) {}, timeout: 50 * time.Millisecond,
	})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	sock := env(socketEnv)
	if errOut != "host: guest agent socket "+sock+": request timed out\n" {
		t.Fatalf("stderr = %q", errOut)
	}
}

// Edge paths: malformed success bodies, an agent failure with an unreadable
// body and a non-JSON error body still produce one-line failures.
func TestFailureEdgePaths(t *testing.T) {
	for _, tt := range []struct {
		name    string
		args    []string
		reply   hostcmdReply
		wantErr string
	}{
		{"invalid-hosted-body", []string{"3000"},
			hostcmdReply{status: 200, body: `{"ok":true,"type":"port.hosted"}`},
			"host: invalid response\n"},
		{"agent-failure-unreadable", []string{"3000"},
			hostcmdReply{status: 503,
				header: map[string]string{guestcall.CodeHeader: "INTERNAL"},
				body:   `not json`},
			"host: INTERNAL: not json\n"},
		{"non-json-error", []string{"3000"},
			hostcmdReply{status: 500, body: `oops`},
			"host: HTTP 500\n"},
		{"bad-list-body", []string{"list"},
			hostcmdReply{status: 200, body: `not json`},
			"host: "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, env := hostcmdServe(t, hostcmdSeq(tt.reply))
			code, _, errOut := hostcmdRun(tt.args, env)
			if code != 1 {
				t.Fatalf("exit = %d, want 1", code)
			}
			if !strings.HasPrefix(errOut, tt.wantErr) {
				t.Fatalf("stderr = %q, want prefix %q", errOut, tt.wantErr)
			}
		})
	}
}

// Checklist 9: the argv[0] dispatch helper.
func TestIsHostInvocation(t *testing.T) {
	for _, tt := range []struct {
		argv0 string
		want  bool
	}{
		{"host", true},
		{"/usr/local/bin/host", true},
		{"./host", true},
		{"bbraft-guest", false},
		{"/usr/local/bin/bbraft-guest", false},
		{"hostname", false},
		{"", false},
	} {
		if got := IsHostInvocation(tt.argv0); got != tt.want {
			t.Errorf("IsHostInvocation(%q) = %t, want %t", tt.argv0, got, tt.want)
		}
	}
}
