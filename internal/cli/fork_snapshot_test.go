package cli

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

const (
	forkSnapTestID    = "0190a7c2-52c3-7e0a-9b2f-3d2a5c8e1f40"
	forkSnapTestOther = "0190a7c2-52c3-7e0a-9b2f-3d2a5c8e1f41"
)

// forkSnapServer answers the snapshot listing of cliTestSandboxID with the
// given ids, and a fork from a snapshot with a fork sandbox; every other
// request is a test failure. path records the fork request.
func forkSnapServer(t *testing.T, listed []string, forkBody *map[string]any, forkPath *string, forks *atomic.Int64) func(http.ResponseWriter, *http.Request) {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/sandboxes/"+cliTestSandboxID+"/snapshots":
			snapshots := make([]api.SnapshotSummary, 0, len(listed))
			for _, id := range listed {
				snapshots = append(snapshots, api.SnapshotSummary{ID: id, SandboxID: cliTestSandboxID, Status: api.SnapshotCompleted, Origin: api.SnapshotCaptured})
			}
			cliTestWriteJSON(t, w, http.StatusOK, api.NewSnapshotListResponse(snapshots, api.NewPageInfo(nil, 200)))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/fork"):
			forks.Add(1)
			*forkPath = r.URL.Path
			*forkBody = lifecycleTestDecodeBody(t, r)
			cliTestWriteJSON(t, w, http.StatusAccepted, api.NewForkActionResponse(
				cliTestSandboxID2, cliTestSandbox(cliTestSandboxID2, api.StateProvisioning)))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}
}

// TestForkSnapshotFlag: --snapshot forks through the extension route with the
// same body flags, after proving the snapshot belongs to the sandbox.
func TestForkSnapshotFlag(t *testing.T) {
	var (
		body  map[string]any
		path  string
		forks atomic.Int64
	)
	env := cliTestNew(t, forkSnapServer(t, []string{forkSnapTestOther, forkSnapTestID}, &body, &path, &forks), nil)
	status := env.run(t, "fork", cliTestSandboxID, "--snapshot", forkSnapTestID, "--type", "large", "--no-auto-stop")
	if status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if want := "/api/bbraft/snapshots/" + forkSnapTestID + "/fork"; path != want {
		t.Fatalf("fork path = %q, want %q", path, want)
	}
	if body["type"] != "large" {
		t.Fatalf("body = %v, want the same flags as a v1 fork", body)
	}
	if val, present := body["ttlSeconds"]; !present || val != nil {
		t.Fatalf("ttlSeconds = %v (present=%v), want explicit null", val, present)
	}
	if lines := cliTestJSONLines(t, env.stdout); len(lines) != 1 || lines[0]["id"] != cliTestSandboxID2 {
		t.Fatalf("stdout lines = %v, want the new sandbox id", lines)
	}
}

// TestForkSnapshotOfAnotherSandbox: a snapshot that is not one of the
// sandbox's is named in the error and nothing is forked.
func TestForkSnapshotOfAnotherSandbox(t *testing.T) {
	var (
		body  map[string]any
		path  string
		forks atomic.Int64
	)
	env := cliTestNew(t, forkSnapServer(t, []string{forkSnapTestOther}, &body, &path, &forks), nil)
	if status := env.run(t, "fork", cliTestSandboxID, "--snapshot", forkSnapTestID); status != 1 {
		t.Fatalf("exit status = %d, want 1 (stderr = %s)", status, env.stderr)
	}
	if forks.Load() != 0 {
		t.Fatal("a fork was started from a snapshot of another sandbox")
	}
	lines := cliTestJSONLines(t, env.stdout)
	if len(lines) != 1 || lines[0]["code"] != "snapshot_not_found" {
		t.Fatalf("lines = %v", lines)
	}
	message, _ := lines[0]["error"].(string)
	for _, want := range []string{forkSnapTestID, cliTestSandboxID, "is not a snapshot of sandbox", "bbraft snapshots " + cliTestSandboxID} {
		if !strings.Contains(message, want) {
			t.Errorf("message %q does not contain %q", message, want)
		}
	}
}

// TestForkSnapshotUsage: an empty --snapshot is a usage error that contacts no
// server, and the help text says what the flag is for.
func TestForkSnapshotUsage(t *testing.T) {
	var hits atomic.Int64
	env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
	if status := env.run(t, "fork", cliTestSandboxID, "--snapshot", " "); status != 2 {
		t.Fatalf("exit status = %d, want 2 (stderr = %s)", status, env.stderr)
	}
	if hits.Load() != 0 {
		t.Fatalf("server received %d requests, want 0", hits.Load())
	}

	help := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
	if status := help.run(t, "fork", "--help"); status != 0 {
		t.Fatalf("help exit status = %d, stderr = %s", status, help.stderr)
	}
	out := help.stdout.String() + help.stderr.String()
	for _, want := range []string{"--snapshot", "before a crash or a mistake", "bbraft snapshots ID"} {
		if !strings.Contains(out, want) {
			t.Errorf("help does not mention %q:\n%s", want, out)
		}
	}
}

// TestForkWithoutSnapshotUnchanged: no --snapshot is the v1 fork, with no
// snapshot listing.
func TestForkWithoutSnapshotUnchanged(t *testing.T) {
	var path string
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		cliTestWriteJSON(t, w, http.StatusAccepted, api.NewForkActionResponse(
			cliTestSandboxID2, cliTestSandbox(cliTestSandboxID2, api.StateProvisioning)))
	}, nil)
	if status := env.run(t, "fork", cliTestSandboxID); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	if want := "/api/v1/sandboxes/" + cliTestSandboxID + "/fork"; path != want {
		t.Fatalf("path = %q, want %q", path, want)
	}
}
