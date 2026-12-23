package cli

import (
	"encoding/base64"
	"encoding/json/v2"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// sandboxEnvTestNew runs `bbraft new` against a fake that records the create body
// and answers a ready sandbox.
func sandboxEnvTestNew(t *testing.T, stdin string, args ...string) (status int, body map[string]any, env *cliTestEnv, hits int64) {
	t.Helper()
	var count atomic.Int64
	env = cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if r.Method == http.MethodPost && r.URL.Path == api.PathSandboxes {
			body = lifecycleTestDecodeBody(t, r)
			cliTestWriteJSON(t, w, http.StatusAccepted, api.NewCreateSandboxResponse(
				api.CreateProvisioning, new(3600), cliTestSandbox(cliTestSandboxID, api.StateReady)))
			return
		}
		t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}, func(o *Options) { o.Stdin = strings.NewReader(stdin) })
	status = envCLIRun(t, env, nil, append([]string{"new"}, args...)...)
	return status, body, env, count.Load()
}

// TestNewEnvironmentFlags proves the flags of `new` and what each sends.
func TestNewEnvironmentFlags(t *testing.T) {
	t.Run("nothing given sends none of the members", func(t *testing.T) {
		status, body, _, _ := sandboxEnvTestNew(t, "")
		if status != 0 {
			t.Fatal(status)
		}
		for _, key := range []string{"environment", "noEnv", "monitoring", "snapshots", "setupScript", "files"} {
			if _, ok := body[key]; ok {
				t.Errorf("%s is in the body %v", key, body)
			}
		}
	})
	t.Run("environment, monitoring and snapshots", func(t *testing.T) {
		status, body, _, _ := sandboxEnvTestNew(t, "", "--environment", "staging", "--monitoring=false", "--snapshots=false")
		if status != 0 {
			t.Fatal(status)
		}
		if body["environment"] != "staging" || body["monitoring"] != false || body["snapshots"] != false {
			t.Errorf("body = %v", body)
		}
	})
	t.Run("monitoring=true is sent when given", func(t *testing.T) {
		_, body, _, _ := sandboxEnvTestNew(t, "", "--monitoring")
		if body["monitoring"] != true {
			t.Errorf("body = %v", body)
		}
	})
	t.Run("no-env", func(t *testing.T) {
		_, body, _, _ := sandboxEnvTestNew(t, "", "--no-env")
		if body["noEnv"] != true {
			t.Errorf("body = %v", body)
		}
	})
	t.Run("setup script from a file and from stdin", func(t *testing.T) {
		script := "echo " + envPlantScript + "\n"
		_, body, env, _ := sandboxEnvTestNew(t, "", "--setup-script-file", envCLIWrite(t, "s.sh", script))
		if body["setupScript"] != script {
			t.Errorf("body = %v", body)
		}
		_ = env
		_, body, _, _ = sandboxEnvTestNew(t, script, "--setup-script-file", "-")
		if body["setupScript"] != script {
			t.Errorf("stdin: body = %v", body)
		}
	})
	t.Run("files: text as utf8, binary as base64, content only in the body", func(t *testing.T) {
		text := envCLIWrite(t, "a.txt", envPlantLocal)
		bin := envCLIWrite(t, "b.bin", "\xff\x00\x01")
		status, body, env, _ := sandboxEnvTestNew(t, "",
			"--file", "/home/user/a/../a.txt="+text, "--file", "/tmp/b.bin="+bin)
		if status != 0 {
			t.Fatalf("status = %d, stderr %q", status, env.stderr.String())
		}
		files := body["files"].([]any)
		if len(files) != 2 {
			t.Fatalf("files = %v", files)
		}
		a, b := files[0].(map[string]any), files[1].(map[string]any)
		if a["path"] != "/home/user/a.txt" || a["content"] != envPlantLocal || a["encoding"] != nil {
			t.Errorf("text file = %v", a)
		}
		if b["path"] != "/tmp/b.bin" || b["encoding"] != "base64" || b["content"] != base64.StdEncoding.EncodeToString([]byte("\xff\x00\x01")) {
			t.Errorf("binary file = %v", b)
		}
	})
}

// TestNewFileRelativePathIsUnderHome proves the CLI applies the server's own path
// rule: a relative REMOTE is under /home/user, and what is sent is the canonical
// path.
func TestNewFileRelativePathIsUnderHome(t *testing.T) {
	local := envCLIWrite(t, "x", "x")
	for remote, want := range map[string]string{
		"notes.txt":          "/home/user/notes.txt",
		"a/./b/../c.txt":     "/home/user/a/c.txt",
		"/home/user/./d.txt": "/home/user/d.txt",
		"/tmp/e.txt":         "/tmp/e.txt",
	} {
		status, body, env, _ := sandboxEnvTestNew(t, "", "--file", remote+"="+local)
		if status != 0 {
			t.Errorf("%s: status = %d, stderr %q", remote, status, env.stderr.String())
			continue
		}
		files, _ := body["files"].([]any)
		if len(files) != 1 || files[0].(map[string]any)["path"] != want {
			t.Errorf("%s: files = %v, want path %s", remote, body["files"], want)
		}
		if got, ok := api.CreateFilePath(remote); !ok || got != want {
			t.Errorf("%s: api.CreateFilePath = %q, %v", remote, got, ok)
		}
	}
	for _, remote := range []string{"/etc/x", "/home/user", "/tmp", "../etc/x", "/home/userx/y", ""} {
		if got, ok := api.CreateFilePath(remote); ok {
			t.Errorf("api.CreateFilePath(%q) = %q, want refused", remote, got)
		}
	}
}

// TestNewEnvironmentFlagRefusals proves every local check exits 2 before a request
// and says nothing about the contents.
func TestNewEnvironmentFlagRefusals(t *testing.T) {
	small := envCLIWrite(t, "small", "x")
	big := envCLIWrite(t, "big", strings.Repeat("x", api.MaxCreateFilesBytes+1))
	script := envCLIWrite(t, "script", strings.Repeat("x", api.MaxSetupScriptBytes+1))
	nul := envCLIWrite(t, "nul", "a\x00b")
	many := make([]string, 0, 2*(api.MaxCreateFiles+1))
	for i := range api.MaxCreateFiles + 1 {
		many = append(many, "--file", "/tmp/f"+string(rune('a'+i%26))+string(rune('a'+i/26))+"="+small)
	}
	cases := []struct {
		name string
		args []string
	}{
		{"no-env with environment", []string{"--no-env", "--environment", "x"}},
		{"bad environment name", []string{"--environment", "a b"}},
		{"empty environment name", []string{"--environment", ""}},
		{"file without equals", []string{"--file", "/tmp/x"}},
		{"file outside the allowed directories", []string{"--file", "/etc/x=" + small}},
		{"file is /home/user itself", []string{"--file", "/home/user=" + small}},
		{"file is /tmp itself", []string{"--file", "/tmp=" + small}},
		{"relative path that escapes /home/user", []string{"--file", "../../etc/x=" + small}},
		{"file in a parent escape", []string{"--file", "/tmp/../etc/x=" + small}},
		{"file listed twice", []string{"--file", "/tmp/x=" + small, "--file", "/tmp/./x=" + small}},
		{"file too big", []string{"--file", "/tmp/x=" + big}},
		{"too many files", many},
		{"file missing", []string{"--file", "/tmp/x=/nonexistent/f"}},
		{"script too big", []string{"--setup-script-file", script}},
		{"script with NUL", []string{"--setup-script-file", nul}},
		{"stdin twice", []string{"--setup-script-file", "-", "--file", "/tmp/x=-"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status, _, env, hits := sandboxEnvTestNew(t, "x", tc.args...)
			if status != 2 {
				t.Fatalf("status = %d, want 2; stderr %q", status, env.stderr.String())
			}
			if hits != 0 {
				t.Errorf("%d requests, want 0", hits)
			}
		})
	}
}

// TestSandboxEnvLimitsAreTheServers compares the limits the CLI applies with the
// constants of the server, so that the two cannot drift apart.
func TestSandboxEnvLimitsAreTheServers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		got, want int
	}{
		{"variable value", maxVariableValueBytes, environments.MaxVariableBytes},
		{"dotenv text", maxEnvFileBytes, environments.MaxEnvContentsBytes},
		{"secret file", maxSecretFileBytes, environments.MaxSecretFilesBytes},
		{"git token", maxGitTokenBytes, environments.MaxGitTokenBytes},
		{"setup script", maxSetupScriptBytes, api.MaxSetupScriptBytes},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: the CLI limit is %d, the server's is %d", tc.name, tc.got, tc.want)
		}
	}
	// The yaml: 64 KiB script, 32 files of 256 KiB, 1000 upgrade ids.
	for _, tc := range []struct {
		name      string
		got, want int
	}{
		{"setup script, yaml", api.MaxSetupScriptBytes, 65536},
		{"files, yaml", api.MaxCreateFiles, 32},
		{"files bytes, yaml", api.MaxCreateFilesBytes, 256 << 10},
		{"upgrade ids, yaml", api.MaxUpgradeAgentIDs, 1000},
	} {
		if tc.got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, tc.got, tc.want)
		}
	}
}

// TestForkEnvironmentFlags proves the flags of fork.
func TestForkEnvironmentFlags(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want map[string]any
	}{
		{"environment", []string{"--environment", "staging"}, map[string]any{"environment": "staging"}},
		{"no-env", []string{"--no-env"}, map[string]any{"noEnv": true}},
		{"monitoring off", []string{"--monitoring=false"}, map[string]any{"monitoring": false}},
		{"monitoring on", []string{"--monitoring"}, map[string]any{"monitoring": true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got map[string]any
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				got = lifecycleTestDecodeBody(t, r)
				cliTestWriteJSON(t, w, http.StatusAccepted, api.NewForkActionResponse(
					cliTestSandboxID2, cliTestSandbox(cliTestSandboxID2, api.StateProvisioning)))
			}, nil)
			if status := envCLIRun(t, env, nil, append([]string{"fork", cliTestSandboxID}, tc.args...)...); status != 0 {
				t.Fatalf("status = %d, stderr %q", status, env.stderr.String())
			}
			if len(got) != len(tc.want) {
				t.Errorf("body = %v, want %v", got, tc.want)
			}
			for k, v := range tc.want {
				if got[k] != v {
					t.Errorf("body = %v, want %v", got, tc.want)
				}
			}
		})
	}
	for _, args := range [][]string{
		{"--no-env", "--environment", "x"}, {"--environment", "a b"}, {"--environment", ""},
	} {
		var hits atomic.Int64
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
		if status := envCLIRun(t, env, nil, append([]string{"fork", cliTestSandboxID}, args...)...); status != 2 || hits.Load() != 0 {
			t.Errorf("%v: status %d, %d requests; want 2 and 0", args, status, hits.Load())
		}
	}
}

// TestResumeEnvironmentFlagConflict proves --no-env with --environment is refused
// before any request.
func TestResumeEnvironmentFlagConflict(t *testing.T) {
	var hits atomic.Int64
	env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
	if status := envCLIRun(t, env, nil, "resume", cliTestSandboxID, "--no-env", "--environment", "base"); status != 2 || hits.Load() != 0 {
		t.Errorf("status %d, %d requests; want 2 and 0", status, hits.Load())
	}
}

// TestRunEnvironmentFlags proves `run` creates its sandbox with the flags it was
// given, and that the old "unsupported" refusal is gone.
func TestRunEnvironmentFlags(t *testing.T) {
	fake := runTestNewAPI(t)
	fake.sandboxType = "small"
	fake.states = []api.SandboxState{api.StateReady}
	fake.deleteOpStatus = api.DeletionCompleted
	fake.commandFunc = func(w http.ResponseWriter, r *http.Request, request api.CommandRequest) bool {
		runTestWriteStream(t, w, runTestFrames("ok\n", "", new(0), false))
		return true
	}
	env := runTestNewEnv(t, fake, nil)
	script := envCLIWrite(t, "s.sh", "echo "+envPlantScript)
	local := envCLIWrite(t, "f", envPlantLocal)
	status := envCLIRun(t, env, nil, "run", "--environment", "staging", "--monitoring=false",
		"--setup-script-file", script, "--file", "/tmp/f="+local, "--", "true")
	if status != 0 {
		t.Fatalf("status = %d, stderr %q", status, env.stderr.String())
	}
	creates := fake.createRequests()
	if len(creates) != 1 {
		t.Fatalf("%d creates, want 1", len(creates))
	}
	c := creates[0]
	if c.Environment == nil || *c.Environment != "staging" || c.Monitoring == nil || *c.Monitoring ||
		c.SetupScript == nil || *c.SetupScript != "echo "+envPlantScript || len(c.Files) != 1 || c.Files[0].Content != envPlantLocal {
		raw, _ := json.Marshal(c)
		t.Errorf("create = %s", raw)
	}
}
