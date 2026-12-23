package cli

import (
	"encoding/json/v2"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestEnvRepo covers list, add, set and rm of the repositories of an environment.
func TestEnvRepo(t *testing.T) {
	t.Run("list hides scripts, --reveal shows them", func(t *testing.T) {
		e := newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "list", "base"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		for _, want := range []string{"acme/web", "branch main", "setup script " + strconv.Itoa(len(envPlantScript)) + " B, blocking", "acme/api", "branch develop"} {
			if !strings.Contains(e.stdout.String(), want) {
				t.Errorf("stdout lacks %q: %q", want, e.stdout.String())
			}
		}
		e = newEnvCLIEnv(t, newEnvCLIFake(t), true, "", nil)
		if status := envCLIRun(t, e, envAllPlants, "env", "repo", "list", "base", "--reveal"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if !strings.Contains(e.stdout.String(), envPlantScript) || !strings.Contains(e.stdout.String(), envPlantScript2) {
			t.Errorf("--reveal lacks the scripts: %q", e.stdout.String())
		}
	})
	t.Run("add by id sends the branch only when given", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "add", "base", envTestRepo3); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := f.only(t, "POST", "/environments/"+envTestID1+"/repos").Body; got != `{"repositoryId":"`+envTestRepo3+`"}` {
			t.Errorf("body = %s", got)
		}
		f = newEnvCLIFake(t)
		e = newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "add", "base", envTestRepo3, "--branch", "dev"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := f.only(t, "POST", "/environments/"+envTestID1+"/repos").Body; got != `{"repositoryId":"`+envTestRepo3+`","baseBranch":"dev"}` {
			t.Errorf("body = %s", got)
		}
	})
	t.Run("add by owner/name is resolved through the listing", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "add", "base", "other/web"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if q := f.only(t, "GET", "/repos").Query; !strings.Contains(q, "q=other%2Fweb") {
			t.Errorf("query = %q", q)
		}
		if got := f.only(t, "POST", "/environments/"+envTestID1+"/repos").Body; !strings.Contains(got, envTestRepo3) {
			t.Errorf("body = %s", got)
		}
	})
	t.Run("add: no match and several matches", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "add", "base", "nobody/nothing"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		if last := envCLILastJSON(t, e); last["code"] != "not_found" {
			t.Errorf("error = %v", last)
		}
		// "web" is a substring of two names but equals neither full name.
		f = newEnvCLIFake(t)
		f.repos[2].FullName = "acme/web"
		e = newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "add", "base", "acme/web"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		last := envCLILastJSON(t, e)
		if last["code"] != "ambiguous" || !strings.Contains(last["error"].(string), envTestRepo1) || !strings.Contains(last["error"].(string), envTestRepo3) {
			t.Errorf("error = %v, want both ids", last)
		}
		if got := f.find("POST", "/repos"); len(got) != 0 {
			t.Errorf("a repository was added: %v", got)
		}
	})
	t.Run("set rewrites the whole list and keeps the other scripts", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		script := envCLIWrite(t, "setup.sh", "echo "+envPlantNewFile+"\n")
		if status := envCLIRun(t, e, nil, "env", "repo", "set", "base", "acme/api", "--setup-script-file", script, "--branch", "release", "--setup-blocking"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		var body struct {
			Repositories []environmentRepoWrite `json:"repositories"`
		}
		if err := json.Unmarshal([]byte(f.only(t, "PUT", "/environments/"+envTestID1).Body), &body); err != nil {
			t.Fatal(err)
		}
		want := []environmentRepoWrite{
			{RepositoryID: envTestRepo1, BaseBranch: "main", SetupScript: envPlantScript, SetupBlocking: true},
			{RepositoryID: envTestRepo2, BaseBranch: "release", SetupScript: "echo " + envPlantNewFile + "\n", SetupBlocking: true},
		}
		if len(body.Repositories) != 2 || body.Repositories[0] != want[0] || body.Repositories[1] != want[1] {
			t.Errorf("repositories = %+v, want %+v", body.Repositories, want)
		}
		if out := envCLIJSON(t, e); out["redacted"] != true {
			t.Errorf("not redacted: %v", out)
		}
	})
	t.Run("set --no-setup-script clears one script only", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "set", "base", envTestRepo1, "--no-setup-script"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		var body struct {
			Repositories []environmentRepoWrite `json:"repositories"`
		}
		if err := json.Unmarshal([]byte(f.only(t, "PUT", "/environments/"+envTestID1).Body), &body); err != nil {
			t.Fatal(err)
		}
		if body.Repositories[0].SetupScript != "" || body.Repositories[1].SetupScript != envPlantScript2 {
			t.Errorf("repositories = %+v", body.Repositories)
		}
	})
	t.Run("set refusals send nothing", func(t *testing.T) {
		for _, tc := range []struct {
			args   []string
			status int
		}{
			{[]string{"env", "repo", "set", "base", "acme/web"}, 2},
			{[]string{"env", "repo", "set", "base", "acme/web", "--no-setup-script", "--setup-script-file", "-"}, 2},
			{[]string{"env", "repo", "set", "base", "acme/web", "--branch", "-evil"}, 2},
			{[]string{"env", "repo", "set", "base", "acme/web", "--branch", ""}, 2},
			{[]string{"env", "repo", "set", "base", "nobody/nothing", "--branch", "x"}, 1},
		} {
			f := newEnvCLIFake(t)
			e := newEnvCLIEnv(t, f, false, "", nil)
			if status := envCLIRun(t, e, nil, tc.args...); status != tc.status {
				t.Errorf("%v: status = %d, want %d", tc.args, status, tc.status)
			}
			if got := f.find("PUT", ""); len(got) != 0 {
				t.Errorf("%v: a PUT was sent", tc.args)
			}
		}
	})
	t.Run("rm by owner/name uses the id of the selection", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "repo", "rm", "base", "acme/api"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		f.only(t, "DELETE", "/environments/"+envTestID1+"/repos/"+envTestRepo2)
	})
}

// TestEnvUpgrade covers the upgrade request, its repeats and its exit rule.
func TestEnvUpgrade(t *testing.T) {
	t.Run("all: no body", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, true, "", nil)
		if status := envCLIRun(t, e, nil, "env", "upgrade", "base"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := f.only(t, "POST", "/upgrade").Body; got != "" {
			t.Errorf("body = %q, want none", got)
		}
		if !strings.Contains(e.stdout.String(), "upgraded 3 (2 running, 1 stopped), failed 0") {
			t.Errorf("stdout = %q", e.stdout.String())
		}
	})
	t.Run("agents", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "upgrade", "base", "--sandbox", "bx_aaaaaaaa", "--sandbox", "bx_bbbbbbbb"); status != 0 {
			t.Fatalf("status = %d", status)
		}
		if got := f.only(t, "POST", "/upgrade").Body; got != `{"agentIds":["bx_aaaaaaaa","bx_bbbbbbbb"]}` {
			t.Errorf("body = %s", got)
		}
	})
	t.Run("busy answers are repeated", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.busy = 2
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "upgrade", "base"); status != 0 {
			t.Fatalf("status = %d, stderr %q", status, e.stderr.String())
		}
		if got := len(f.find("POST", "/upgrade")); got != 3 {
			t.Errorf("%d requests, want 3", got)
		}
	})
	t.Run("failed sandboxes: result printed, exit 1, code incomplete", func(t *testing.T) {
		f := newEnvCLIFake(t)
		f.upgrade.Failed = 2
		e := newEnvCLIEnv(t, f, false, "", nil)
		if status := envCLIRun(t, e, nil, "env", "upgrade", "base"); status != 1 {
			t.Fatalf("status = %d, want 1", status)
		}
		lines := cliTestJSONLines(t, e.stdout)
		if len(lines) != 2 || lines[0]["failed"] != float64(2) || lines[1]["code"] != "incomplete" {
			t.Errorf("lines = %v, want the result and then the incomplete error", lines)
		}
	})
	t.Run("too many sandboxes", func(t *testing.T) {
		f := newEnvCLIFake(t)
		e := newEnvCLIEnv(t, f, false, "", nil)
		args := []string{"env", "upgrade", "base"}
		for range 1001 {
			args = append(args, "--sandbox", "bx_aaaaaaaa")
		}
		if status := envCLIRun(t, e, nil, args...); status != 2 {
			t.Fatalf("status = %d, want 2", status)
		}
	})
}

// TestEnvUpgradeUsesALongTimeout proves the upgrade and the secrets push are not
// cut at the 60 s of other calls: the per-call timeout replaces the client's.
func TestEnvUpgradeUsesALongTimeout(t *testing.T) {
	f := newEnvCLIFake(t)
	f.delay = 150 * time.Millisecond
	server := newEnvCLIEnv(t, f, false, "", nil)
	client, err := NewClient(server.server.URL, "k", server.server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.jsonTimeout = 20 * time.Millisecond
	if _, err := client.UpgradeEnvironment(t.Context(), envTestID1, nil); err != nil {
		t.Errorf("upgrade with the long timeout: %v", err)
	}
	if _, err := client.SetSecrets(t.Context(), secretsRequest{}); err != nil {
		t.Errorf("secrets push with the long timeout: %v", err)
	}
	if _, err := client.GetSecrets(t.Context()); err == nil {
		t.Error("a read with the default timeout should have been cut")
	}
}
