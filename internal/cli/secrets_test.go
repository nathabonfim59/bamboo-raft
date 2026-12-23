package cli

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// secretsBody decodes the body of the last POST /secrets.
func secretsBody(t *testing.T, f *envCLIFake) secretsRequest {
	t.Helper()
	var req secretsRequest
	if err := json.Unmarshal([]byte(f.only(t, "POST", "/secrets").Body), &req); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	return req
}

// TestSecretsShow proves show hides and --reveal shows.
func TestSecretsShow(t *testing.T) {
	e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
	if status := envCLIRun(t, e, nil, "secrets", "show"); status != 0 {
		t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
	}
	if want := "variables (1): API_TOKEN\nsecret file .config/sa.json ("; !strings.HasPrefix(e.stdout.String(), want) {
		t.Errorf("stdout = %q", e.stdout.String())
	}
	e = newEnvCLIEnv(t, newEnvCLIFake(t), false, "", nil)
	if status := envCLIRun(t, e, nil, "secrets", "show"); status != 0 {
		t.Fatal(status)
	}
	if out := envCLIJSON(t, e); out["redacted"] != true || out["type"] != "secrets.info" {
		t.Errorf("json = %v", out)
	}
	for _, tty := range []bool{true, false} {
		e = newEnvCLIEnv(t, newEnvCLIFake(t), tty, "", nil)
		if status := envCLIRun(t, e, envAllPlants, "secrets", "show", "--reveal"); status != 0 {
			t.Fatal(status)
		}
		if !strings.Contains(e.stdout.String(), envPlantVar) || !strings.Contains(e.stdout.String(), envPlantFile) {
			t.Errorf("--reveal (tty %v) lacks the contents", tty)
		}
	}
}

// TestSecretsSet covers the replacement rules: a member not given is read and
// sent back, both given means no read, and the clear flags empty on purpose.
func TestSecretsSet(t *testing.T) {
	t.Run("env file only: the files are read and kept", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{Updated: 2}
		e := newEnvCLIEnv(t, f, true, "", nil)
		path := envCLIWrite(t, ".env", "NEW="+envPlantDotenv+"\n")
		if status := envCLIRun(t, e, nil, "secrets", "set", "--env-file", path); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if len(f.find("GET", "/secrets")) != 1 {
			t.Error("the current secrets were not read")
		}
		req := secretsBody(t, f)
		if req.EnvContents != "NEW="+envPlantDotenv+"\n" || len(req.SecretFiles) != 1 || req.SecretFiles[0].Contents != envPlantFile {
			t.Errorf("body = %+v", req)
		}
		if got := e.stdout.String(); got != "saved; pushed to 2 running sandbox(es)\n" {
			t.Errorf("stdout = %q", got)
		}
	})
	t.Run("secret files only: the variables are read and kept", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{Updated: 1}
		e := newEnvCLIEnv(t, f, false, "", nil)
		local := envCLIWrite(t, "k", envPlantNewFile)
		if status := envCLIRun(t, e, nil, "secrets", "set", "--secret-file", ".config/k="+local); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		req := secretsBody(t, f)
		if req.EnvContents != "API_TOKEN="+envPlantVar+"\n" || len(req.SecretFiles) != 1 || req.SecretFiles[0].Path != ".config/k" || req.SecretFiles[0].Contents != envPlantNewFile {
			t.Errorf("body = %+v", req)
		}
	})
	t.Run("both given: nothing is read", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{}
		e := newEnvCLIEnv(t, f, false, "", nil)
		env := envCLIWrite(t, ".env", "A=1\n")
		if status := envCLIRun(t, e, nil, "secrets", "set", "--env-file", env, "--clear-secret-files"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := f.find("GET", "/secrets"); len(got) != 0 {
			t.Error("a member was read although both were given")
		}
		if req := secretsBody(t, f); req.EnvContents != "A=1\n" || req.SecretFiles == nil || len(req.SecretFiles) != 0 {
			t.Errorf("body = %+v, want the file's text and an empty list", req)
		}
		if !strings.Contains(f.only(t, "POST", "/secrets").Body, `"secretFiles":[]`) {
			t.Error("an empty list must be sent as [], not left out or null")
		}
	})
	t.Run("--clear-env", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{}
		e := newEnvCLIEnv(t, f, false, "", nil)
		local := envCLIWrite(t, "k", "x")
		if status := envCLIRun(t, e, nil, "secrets", "set", "--clear-env", "--secret-file", "a="+local); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if req := secretsBody(t, f); req.EnvContents != "" {
			t.Errorf("body = %+v", req)
		}
	})
	t.Run("stdin for the variables", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{}
		e := newEnvCLIEnv(t, f, false, "A="+envPlantDotenv+"\n", nil)
		if status := envCLIRun(t, e, nil, "secrets", "set", "--env-file", "-"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if req := secretsBody(t, f); !strings.Contains(req.EnvContents, envPlantDotenv) {
			t.Errorf("body = %+v", req)
		}
	})
	t.Run("pushed absent is not 0 and 0", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = nil
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "secrets", "set", "--clear-env", "--clear-secret-files"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if got := e.stdout.String(); got != "saved; the server could not tell how many running sandboxes got it\n" {
			t.Errorf("stdout = %q", got)
		}
		if strings.Contains(e.stdout.String(), "0 running") || strings.Contains(e.stdout.String(), "failed 0") {
			t.Errorf("an unknown push was printed as a count: %q", e.stdout.String())
		}
		if !strings.Contains(e.stderr.String(), "could not tell") {
			t.Errorf("stderr = %q", e.stderr.String())
		}
	})
	t.Run("pushed absent in JSON stays absent, then the error line", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "secrets", "set", "--clear-env", "--clear-secret-files"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, e.stdout)
		if len(lines) != 2 {
			t.Fatalf("lines = %v", lines)
		}
		if _, has := lines[0]["pushed"]; has {
			t.Errorf("pushed is in the result: %v", lines[0])
		}
		if lines[0]["redacted"] != true || lines[1]["code"] != "incomplete" {
			t.Errorf("lines = %v", lines)
		}
	})
	t.Run("failed pushes exit 1 with the counts", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.pushed = &api.SecretsPushed{Updated: 3, Failed: 2}
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "secrets", "set", "--clear-env", "--clear-secret-files"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if got := e.stdout.String(); got != "saved; pushed to 3 running sandbox(es), 2 failed\n" {
			t.Errorf("stdout = %q", got)
		}
	})
	t.Run("usage errors send nothing", func(t *testing.T) {
		local := envCLIWrite(t, "k", "x")
		for _, args := range [][]string{
			{"secrets", "set"},
			{"secrets", "set", "--env-file", local, "--clear-env"},
			{"secrets", "set", "--secret-file", "a=" + local, "--clear-secret-files"},
			{"secrets", "set", "--secret-file", "no-equals"},
			{"secrets", "set", "--secret-file", "a=" + local, "--secret-file", "a=" + local},
			{"secrets", "set", "--env-file", envCLIWrite(t, "bin", "\xff")},
		} {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			if status := envCLIRun(t, e, nil, args...); status != 2 {
				t.Errorf("%v: status = %d, want 2", args, status)
			}
			if n := len(f.requests()); n != 0 {
				t.Errorf("%v: %d requests", args, n)
			}
		}
	})
}
