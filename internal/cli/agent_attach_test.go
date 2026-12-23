package cli

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
)

func TestCleanAttachmentBase(t *testing.T) {
	cases := []struct{ in, want string }{
		{"shot.png", "shot.png"},
		{"/home/me/My Shot (1).png", "My_Shot__1_.png"},
		{"../../etc/passwd", "passwd"},
		{`C:\Users\me\..\evil.png`, "evil.png"},
		{".hidden", "hidden"},
		{"...", "file"},
		{"dir/", "file"},
		{"a$(touch x).txt", "a__touch_x_.txt"},
		{"naïve.png", "na_ve.png"},
		{"-rf", "-rf"},
		{strings.Repeat("a", 200) + ".png", strings.Repeat("a", maxAttachmentBaseBytes-4) + ".png"},
	}
	for _, tc := range cases {
		got := cleanAttachmentBase(tc.in)
		if got != tc.want {
			t.Errorf("cleanAttachmentBase(%q) = %q, want %q", tc.in, got, tc.want)
		}
		if strings.ContainsAny(got, "/\\") || strings.HasPrefix(got, ".") || len(got) > maxAttachmentBaseBytes {
			t.Errorf("cleanAttachmentBase(%q) = %q is not a safe name", tc.in, got)
		}
	}
}

func TestPlanAttachments(t *testing.T) {
	dir := t.TempDir()
	write := func(name string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := write("shot.png")
	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	b := filepath.Join(dir, "sub", "..", "shot.png") // the same file, another spelling
	link := filepath.Join(dir, "link.png")
	if err := os.Symlink(a, link); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 18, 10, 30, 0, 0, time.UTC)

	plan, err := planAttachments([]string{a, a, b, link}, now)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, item := range plan {
		if !strings.HasPrefix(item.name, "20261218T103000-") || strings.ContainsAny(item.name, "/\\") {
			t.Errorf("name %q", item.name)
		}
		if seen[item.name] {
			t.Errorf("name %q repeated: names collide", item.name)
		}
		seen[item.name] = true
		if path.Dir(item.guestPath()) != "/home/user/attachments" {
			t.Errorf("guest path %q escapes the attachments directory", item.guestPath())
		}
	}
	if !strings.HasSuffix(plan[3].name, "-link.png") {
		t.Errorf("a link is named by what the user gave: %q", plan[3].name)
	}
	if want, err := filepath.EvalSymlinks(a); err != nil || plan[3].local != want {
		t.Errorf("a link is staged as the file it points at: %q", plan[3].local)
	}

	for name, paths := range map[string][]string{
		"missing":   {filepath.Join(dir, "missing.png")},
		"directory": {dir},
		"empty":     {""},
		"nul":       {"a\x00b"},
		"too many":  make([]string, maxAttachments+1),
	} {
		_, err := planAttachments(paths, now)
		if _, ok := err.(*UsageError); !ok {
			t.Errorf("%s: err = %v, want a usage error", name, err)
		}
		if err != nil && strings.Contains(err.Error(), dir) {
			t.Errorf("%s: the error names the local directory: %v", name, err)
		}
	}
}

func TestPromptWithAttachments(t *testing.T) {
	plan := []attachment{{name: "n1-a.png"}, {name: "n2-b.txt"}}
	got := promptWithAttachments("look", plan)
	want := "look\n\nAttached files (on this sandbox):\n- /home/user/attachments/n1-a.png\n- /home/user/attachments/n2-b.txt"
	if got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
	if promptWithAttachments("look", nil) != "look" {
		t.Error("no attachments changed the text")
	}
}

// TestPromptAttach: the files are pushed (one tar, extracted into
// ~/attachments) before the prompt is queued, and the prompt names them.
func TestPromptAttach(t *testing.T) {
	capture := new(pushTestCapture)
	upload := httptest.NewServer(pushTestTarHandler(t, capture, http.StatusNoContent))
	t.Cleanup(upload.Close)
	pushHandler := pushTestAPIHandler(t, capture, upload.URL, 0)
	f := &agentCLIFake{convID: "c1"}
	var order []string
	handler := func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/prompt") {
			order = append(order, "prompt")
			f.handler(w, r)
			return
		}
		order = append(order, "push")
		pushHandler(w, r)
	}
	f.t = t
	env := cliTestNew(t, handler, nil)

	src := t.TempDir()
	first := filepath.Join(src, "My Shot.png")
	second := filepath.Join(src, "notes.txt")
	for p, body := range map[string]string{first: "PNGDATA", second: "NOTES"} {
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	status := env.run(t, "prompt", cliTestSandboxID, "--detach", "--attach", first, "--image", second, "what is this")
	if status != 0 {
		t.Fatalf("status %d, stderr %q", status, env.stderr)
	}
	if capture.pushTestURLCalls() != 1 || capture.pushTestUploads() != 1 {
		t.Errorf("upload url requests %d, uploads %d; want one tar", capture.pushTestURLCalls(), capture.pushTestUploads())
	}
	var extract string
	for _, command := range capture.pushTestCommands() {
		if strings.Contains(command, "tar -xf") {
			extract = command
		}
	}
	if !strings.Contains(extract, "/home/user/attachments") {
		t.Errorf("extraction command %q does not target ~/attachments", extract)
	}
	entries := capture.pushTestEntries()
	if len(entries) != 2 {
		t.Fatalf("tar entries = %v, want 2 files", entries)
	}
	bodies := map[string]string{}
	for name, entry := range entries {
		if strings.ContainsAny(name, "/\\") || strings.HasPrefix(name, ".") {
			t.Errorf("tar entry %q is not a plain file name", name)
		}
		bodies[name[strings.LastIndex(name, "-")+1:]] = string(entry.Body)
	}
	if bodies["My_Shot.png"] != "PNGDATA" || bodies["notes.txt"] != "NOTES" {
		t.Errorf("tar bodies by base name = %v", bodies)
	}
	if len(order) < 3 || order[len(order)-1] != "prompt" {
		t.Errorf("request order = %v: the prompt must come after the upload", order)
	}
	prompt, _ := f.promptBodies[0]["prompt"].(string)
	if !strings.HasPrefix(prompt, "what is this\n\nAttached files (on this sandbox):\n- /home/user/attachments/") {
		t.Errorf("prompt text = %q", prompt)
	}
	for name := range entries {
		if !strings.Contains(prompt, "/home/user/attachments/"+name) {
			t.Errorf("prompt does not name %q: %q", name, prompt)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(os.TempDir(), "bbraft-attach-*")); len(left) != 0 {
		// Another test could run at the same time; only ours would hold our names.
		for _, p := range left {
			if _, err := os.Stat(filepath.Join(p, "My_Shot.png")); err == nil {
				t.Errorf("staging directory left behind: %s", p)
			}
		}
	}
	pushTestAssertOutputNoSecret(t, env)
}

// TestPromptAttachRefusals: a bad path is a usage error before any request.
func TestPromptAttachRefusals(t *testing.T) {
	f := &agentCLIFake{convID: "c1"}
	var requests int
	f.t = t
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		f.handler(w, r)
	}, nil)
	status := env.run(t, "prompt", cliTestSandboxID, "--detach", "--attach", filepath.Join(t.TempDir(), "missing.png"), "x")
	if status != 2 || requests != 0 {
		t.Errorf("status %d, %d requests; want 2 and none", status, requests)
	}
}

// TestPromptAttachUploadFailureSendsNoPrompt: when the upload fails the prompt
// is not queued.
func TestPromptAttachUploadFailureSendsNoPrompt(t *testing.T) {
	capture := new(pushTestCapture)
	upload := httptest.NewServer(pushTestTarHandler(t, capture, http.StatusInternalServerError))
	t.Cleanup(upload.Close)
	pushHandler := pushTestAPIHandler(t, capture, upload.URL, 0)
	f := &agentCLIFake{convID: "c1"}
	f.t = t
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/prompt") {
			f.handler(w, r)
			return
		}
		pushHandler(w, r)
	}, nil)
	file := filepath.Join(t.TempDir(), "a.png")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if status := env.run(t, "prompt", cliTestSandboxID, "--detach", "--attach", file, "x"); status != 1 {
		t.Errorf("status %d, want 1", status)
	}
	if f.promptCount != 0 {
		t.Errorf("%d prompts queued after a failed upload", f.promptCount)
	}
	pushTestAssertOutputNoSecret(t, env)
}

func TestCheckAgentProviderName(t *testing.T) {
	for _, ok := range []string{"codex", "claude-code", "kimi_code", "Prime.1"} {
		if err := checkAgentProviderName(ok); err != nil {
			t.Errorf("%q refused: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "-rf", "a b", "a;b", "$(x)", "a/b", "a\nb", strings.Repeat("a", 65)} {
		if err := checkAgentProviderName(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// TestAgentsInstall: the exec request runs bbraft-agents install in the
// sandbox, streamed, and the installer's exit status is the command's.
func TestAgentsInstall(t *testing.T) {
	cases := []struct {
		name     string
		exitCode int
		stderr   string
	}{
		{"installed", 0, ""},
		{"unknown provider", 2, ""},
		{"denied", 3, "refused by BBRAFT_AGENTS_DENY"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got api.CommandRequest
			var requests int
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/sandboxes/"+cliTestSandboxID+"/commands" {
					t.Errorf("unexpected path %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				requests++
				raw, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(raw, &got); err != nil {
					t.Errorf("decode: %v", err)
				}
				frames := `{"type":"started"}` + "\n"
				if tc.stderr != "" {
					frames += `{"type":"stderr","data":"` + tc.stderr + `\n"}` + "\n"
				}
				frames += `{"type":"exit","exitCode":` + string(rune('0'+tc.exitCode)) + `,"success":` + map[bool]string{true: "true", false: "false"}[tc.exitCode == 0] + `,"timedOut":false}` + "\n"
				execTestWriteRaw(t, w, http.StatusOK, compat.NDJSONMediaType, frames)
			}, func(o *Options) { o.IsTTY = func(io.Writer) bool { return true } })
			status := env.run(t, "agents", "install", cliTestSandboxID, "codex")
			if status != tc.exitCode {
				t.Errorf("status %d, want %d; stderr %q", status, tc.exitCode, env.stderr)
			}
			if requests != 1 || got.Command != "bbraft-agents install codex" {
				t.Errorf("%d requests, command %q", requests, got.Command)
			}
			if got.Stream == nil || !*got.Stream {
				t.Error("the install output is not streamed")
			}
			if tc.stderr != "" && !strings.Contains(env.stderr.String(), tc.stderr) {
				t.Errorf("the installer's message is not shown: %q", env.stderr)
			}
		})
	}

	t.Run("bad provider", func(t *testing.T) {
		var requests int
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { requests++ }, nil)
		if status := env.run(t, "agents", "install", cliTestSandboxID, "x; rm -rf ~"); status != 2 || requests != 0 {
			t.Errorf("status %d, %d requests; want 2 and none", status, requests)
		}
	})
}
