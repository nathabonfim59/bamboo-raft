package cli

import (
	"encoding/json/v2"
	"net/url"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestHistoryListQuery checks the query string each option makes.
func TestHistoryListQuery(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want url.Values
	}{
		{"none", nil, url.Values{}},
		{"mode repeated", []string{"--mode", "sync", "--mode", "process"}, url.Values{"mode": {"sync,process"}}},
		{"mode list", []string{"--mode", "commands,process"}, url.Values{"mode": {"commands,process"}}},
		{"query and limit", []string{"-q", "echo", "--limit", "5"}, url.Values{"q": {"echo"}, "limit": {"5"}}},
		{"cursor", []string{"--cursor", "after-3"}, url.Values{"cursor": {"after-3"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			e := newHistCLIEnv(t, f, false, "", nil)
			if code := e.run(t, append([]string{"history", "list", histSandbox, "--json"}, tc.args...)...); code != 0 {
				t.Fatalf("exit %d, stderr %q stdout %q", code, e.stderr.String(), e.stdout.String())
			}
			reqs := f.requests()
			if len(reqs) != 1 {
				t.Fatalf("%d requests, want 1", len(reqs))
			}
			got, err := url.ParseQuery(reqs[0].Query)
			if err != nil {
				t.Fatal(err)
			}
			if got.Encode() != tc.want.Encode() {
				t.Errorf("query %q, want %q", got.Encode(), tc.want.Encode())
			}
		})
	}
}

// TestHistoryListRefusals checks that what the server would refuse is refused
// here, as a usage error, before any request.
func TestHistoryListRefusals(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"unknown mode", []string{"--mode", "bogus"}},
		{"mode among good ones", []string{"--mode", "sync,bogus"}},
		{"limit zero", []string{"--limit", "0"}},
		{"limit negative", []string{"--limit", "-3"}},
		{"limit over", []string{"--limit", "101"}},
		{"query too long", []string{"-q", strings.Repeat("é", 201)}},
		{"query invalid UTF-8", []string{"-q", "a\xffb"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			e := newHistCLIEnv(t, f, true, "", nil)
			if code := e.run(t, append([]string{"history", "list", histSandbox}, tc.args...)...); code != 2 {
				t.Errorf("exit %d, want 2; stderr %q", code, e.stderr.String())
			}
			if n := len(f.requests()); n != 0 {
				t.Errorf("%d requests were sent", n)
			}
		})
	}
	// The limit of 200 characters counts characters, not bytes.
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "-q", strings.Repeat("é", 200)); code != 0 {
		t.Errorf("200 two-byte characters: exit %d, stderr %q", code, e.stderr.String())
	}
}

func TestHistoryGroupNeedsASubcommand(t *testing.T) {
	for _, group := range []string{"history", "telemetry"} {
		e := newHistCLIEnv(t, newHistCLIFake(t), true, "", nil)
		if code := e.run(t, group); code != 2 {
			t.Errorf("%s: exit %d, want 2", group, code)
		}
	}
}

// TestHistoryListText checks the table and the line that gives the next cursor.
func TestHistoryListText(t *testing.T) {
	f := newHistCLIFake(t)
	f.commands[1].Command = "printf '\x1b]0;owned\x07'"
	f.commands[1].OutputTruncated = true
	f.commands[2].ExitCode, f.commands[2].Signal, f.commands[2].Status = nil, new("SIGKILL"), "killed"
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "--limit", "3"); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	out := e.stdout.String()
	for _, want := range []string{"ID", "MODE", "STATUS", "EXIT", "STARTED", "DURATION", "OUT", "COMMAND",
		histCommandID(0), "make " + histPlantCommand + "…", "1.5s", "10/3", "10/3+", "SIGKILL", "2026-11-08T12:00:00Z"} {
		if !strings.Contains(out, want) {
			t.Errorf("table lacks %q:\n%s", want, out)
		}
	}
	if strings.ContainsAny(out, "\x1b\x07") {
		t.Errorf("a control character reached the terminal:\n%q", out)
	}
	if !strings.Contains(out, `printf '\x1b]0;owned\x07'`) {
		t.Errorf("the escaped command is not shown:\n%s", out)
	}
	if strings.Contains(out, "second line") {
		t.Errorf("the table shows more than the first line:\n%s", out)
	}
	if got := e.stderr.String(); got != "more: --cursor after-3\n" {
		t.Errorf("stderr %q", got)
	}
}

func TestHistoryListEmptyAndLast(t *testing.T) {
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "-q", "no such text"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if got := e.stdout.String(); got != "no commands\n" || e.stderr.Len() != 0 {
		t.Errorf("stdout %q stderr %q", got, e.stderr.String())
	}
	e = newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "--cursor", "after-40", "--limit", "10"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if e.stderr.Len() != 0 {
		t.Errorf("the last page gave a cursor: %q", e.stderr.String())
	}
}

func TestHistoryListAllFollowsThePages(t *testing.T) {
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, false, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "--all", "--json", "--limit", "20", "-q", "e"); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	var resp api.CommandListResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil {
		t.Fatalf("answer: %v", err)
	}
	want := len(f.commands) // every command line holds an "e"
	if len(resp.Commands) != want || resp.NextCursor != nil {
		t.Errorf("%d commands and cursor %v, want %d and none", len(resp.Commands), resp.NextCursor, want)
	}
	reqs := f.requests()
	if len(reqs) != 3 {
		t.Fatalf("%d requests, want 3", len(reqs))
	}
	for i, r := range reqs {
		q, _ := url.ParseQuery(r.Query)
		if q.Get("q") != "e" || q.Get("limit") != "20" {
			t.Errorf("request %d lost an option: %q", i, r.Query)
		}
	}
	if q, _ := url.ParseQuery(reqs[2].Query); q.Get("cursor") != "after-40" {
		t.Errorf("third request cursor %q", q.Get("cursor"))
	}
}

func TestHistoryListAllStopsOnARepeatedCursor(t *testing.T) {
	f := newHistCLIFake(t)
	f.cursorLoop = true
	e := newHistCLIEnv(t, f, false, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "--all"); code != 1 {
		t.Fatalf("exit %d, want 1", code)
	}
	if !strings.Contains(e.stdout.String(), `"code":"invalid_response"`) {
		t.Errorf("stdout %q", e.stdout.String())
	}
	if n := len(f.requests()); n > 4 {
		t.Errorf("%d requests: the loop was not cut", n)
	}
}

func TestHistoryListJSONIsTheAnswer(t *testing.T) {
	f := newHistCLIFake(t)
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "list", histSandbox, "--json", "--limit", "2"); code != 0 {
		t.Fatalf("exit %d", code)
	}
	var resp api.CommandListResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if resp.Type != api.TypeCommandList || len(resp.Commands) != 2 || resp.NextCursor == nil || *resp.NextCursor != "after-2" {
		t.Errorf("answer %+v", resp)
	}
	if e.stderr.Len() != 0 {
		t.Errorf("stderr %q", e.stderr.String())
	}
}

func TestHistoryShow(t *testing.T) {
	f := newHistCLIFake(t)
	f.commands[0].OutputTruncated = true
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "show", histSandbox, histCommandID(0)); code != 0 {
		t.Fatalf("exit %d: %s", code, e.stderr.String())
	}
	out := e.stdout.String()
	for _, want := range []string{"id: " + histCommandID(0), "status: exited", "exit code: 0", "output truncated: yes",
		"stdout bytes: 10", "command:\nmake " + histPlantCommand + "\nsecond line\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("show lacks %q:\n%s", want, out)
		}
	}
	e = newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "show", histSandbox, histCommandID(0), "--json"); code != 0 {
		t.Fatalf("json exit %d", code)
	}
	var resp api.CommandInfoResponse
	if err := json.Unmarshal(e.stdout.Bytes(), &resp); err != nil || resp.Command.CommandID != histCommandID(0) {
		t.Errorf("json answer %q (%v)", e.stdout.String(), err)
	}
}

func TestHistoryShowEscapesControlCharacters(t *testing.T) {
	f := newHistCLIFake(t)
	f.commands[0].Command = "echo \x1b[2J\u009b\u202e"
	f.commands[0].Cwd = new("/tmp/\x1b[31m")
	e := newHistCLIEnv(t, f, true, "", nil)
	if code := e.run(t, "history", "show", histSandbox, histCommandID(0)); code != 0 {
		t.Fatalf("exit %d", code)
	}
	if out := e.stdout.String(); strings.ContainsAny(out, "\x1b\u009b\u202e") {
		t.Errorf("a control character was printed raw: %q", out)
	}
	if !strings.Contains(e.stdout.String(), `echo \x1b[2J\u{9b}\u{202e}`) {
		t.Errorf("escaped command missing: %q", e.stdout.String())
	}
}

func TestHistoryErrors(t *testing.T) {
	cases := []struct {
		name string
		args []string
		off  bool
		code string
	}{
		{"unknown command", []string{"history", "show", histSandbox, "cmd_missing"}, false, "not_found"},
		{"unknown sandbox", []string{"history", "list", "bx_99999999"}, false, "not_found"},
		{"monitoring off list", []string{"history", "list", histSandbox}, true, "monitoring_off"},
		{"monitoring off show", []string{"history", "show", histSandbox, histCommandID(0)}, true, "monitoring_off"},
		{"monitoring off output", []string{"history", "output", histSandbox, histCommandID(0)}, true, "monitoring_off"},
		{"monitoring off ps", []string{"ps", histSandbox}, true, "monitoring_off"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHistCLIFake(t)
			f.monitoringOff = tc.off
			e := newHistCLIEnv(t, f, false, "", nil)
			if code := e.run(t, append(tc.args, "--json")...); code != 1 {
				t.Fatalf("exit %d, want 1", code)
			}
			lines := cliTestJSONLines(t, e.stdout)
			if len(lines) != 1 || lines[0]["event"] != "error" || lines[0]["code"] != tc.code {
				t.Errorf("stdout %q", e.stdout.String())
			}
			e = newHistCLIEnv(t, f, true, "", nil)
			if code := e.run(t, tc.args...); code != 1 {
				t.Fatalf("text exit %d, want 1", code)
			}
			if e.stdout.Len() != 0 || !strings.HasPrefix(e.stderr.String(), "bbraft: ") {
				t.Errorf("stdout %q stderr %q", e.stdout.String(), e.stderr.String())
			}
		})
	}
}

func TestEscapeControl(t *testing.T) {
	cases := []struct {
		in, want string
		keepNL   bool
	}{
		{"plain é text", "plain é text", false},
		{"a\nb", `a\nb`, false},
		{"a\nb", "a\nb", true},
		{"a\r\tb", `a\r\tb`, false},
		{"\x1b[31m", `\x1b[31m`, false},
		{"\x7f", `\x7f`, false},
		{"\u009b", `\u{9b}`, false},
		{"\xff", `\xff`, false},
		{"a\u2028b", `a\u{2028}b`, false},
		{"\u202etxt", `\u{202e}txt`, false},
		{"ok \ufffd", "ok \ufffd", false},
	}
	for _, tc := range cases {
		if got := escapeControl(tc.in, tc.keepNL); got != tc.want {
			t.Errorf("escapeControl(%q, %v) = %q, want %q", tc.in, tc.keepNL, got, tc.want)
		}
	}
}
