package lifecycle_test

// Re-delivery of AI credentials to a running sandbox (environment_credentials.go):
// a change of the profile in force queues a job that applies the current set in
// place, the VM never stopped. PostgreSQL plus nodefakes; the tests skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// credentialsJobs counts the queued credentials jobs of a sandbox.
func (r *startRig) credentialsJobs(t *testing.T, sbx db.Sandbox) int64 {
	t.Helper()
	return r.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2 AND state = 'queued'
		AND (payload->>'Credentials')::boolean IS TRUE`, sbx.ID, db.JobEnvironment)
}

// credentialsDelivered lets the server run the queued job and returns what the VM now has
// under OPENAI_API_KEY.
func (r *startRig) credentialsDelivered(t *testing.T, sbx db.Sandbox) (string, bool) {
	t.Helper()
	if n := r.credentialsJobs(t, sbx); n != 1 {
		t.Fatalf("%d credentials jobs queued, want 1", n)
	}
	r.settle(t)
	if n := r.credentialsJobs(t, sbx); n != 0 {
		t.Fatalf("%d credentials jobs left after the server settled", n)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	env, _ := r.nodes["node-a"].Node.Environment(sbx.ID)
	switch {
	case got.State != db.StateReady:
		t.Fatalf("%s (%q) after the re-delivery", got.State, got.ErrorReason)
	case env.Revision != uint64(got.EnvironmentRevision):
		t.Fatalf("revision %d in force, %d stored", env.Revision, got.EnvironmentRevision)
	case env.Env["FROM"] != "base" || len(env.Files) != 1:
		t.Fatal("the re-delivery lost the environment's own set")
	}
	if !startExists(startHome(r.nodes["node-a"], sbx.ID, startPlanted)) {
		t.Fatal("the re-delivery removed the user's key")
	}
	v, ok := env.Env["OPENAI_API_KEY"]
	return v, ok
}

// TestCredentialsReachARunningSandbox: a key set, an account switch and a key
// deletion each reach the running VM, and no key is in the logs.
func TestCredentialsReachARunningSandbox(t *testing.T) {
	r := newStartRig(t)
	sbx := r.booted(t)
	if env, _ := r.nodes["node-a"].Node.Environment(sbx.ID); env.Env["OPENAI_API_KEY"] != "" {
		t.Fatal("a key before any was set")
	}
	const k1, k2 = "sk-lifecycle-first-0001", "sk-lifecycle-second-0002"
	if _, err := r.store.SetCredentialKey(t.Context(), r.own, "default", "openai-api-key", k1, false); err != nil {
		t.Fatal(err)
	}
	if v, ok := r.credentialsDelivered(t, sbx); !ok || v != k1 {
		t.Fatalf("after the set: present %v, the first key %v", ok, v == k1)
	}

	_, accts, err := r.store.AddCredentialAccount(t.Context(), r.own, "default", "openai-api-key", k2)
	if err != nil {
		t.Fatal(err)
	}
	if n := r.credentialsJobs(t, sbx); n != 0 {
		t.Fatalf("an account that is not active queued %d jobs", n)
	}
	var second uuid.UUID
	for _, a := range accts {
		if !a.Active {
			second = a.ID
		}
	}
	if _, _, err := r.store.SwitchCredentialAccount(t.Context(), r.own, "default", "openai-api-key", second); err != nil {
		t.Fatal(err)
	}
	if v, ok := r.credentialsDelivered(t, sbx); !ok || v != k2 {
		t.Fatalf("after the switch: present %v, the second key %v", ok, v == k2)
	}

	if _, err := r.store.DeleteCredentialKey(t.Context(), r.own, "default", "openai-api-key"); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.credentialsDelivered(t, sbx); ok {
		t.Fatal("the deleted key is still in the VM")
	}
	if r.logs.count(k1) != 0 || r.logs.count(k2) != 0 {
		t.Fatal("a key is in the logs")
	}
}

// TestCredentialsReachAStoppedSandboxAtItsStart: a stopped sandbox gets no job,
// and its next start delivers the current set.
func TestCredentialsReachAStoppedSandboxAtItsStart(t *testing.T) {
	r := newStartRig(t)
	sbx, _ := r.saved(t)
	const k = "sk-lifecycle-stopped-0003"
	if _, err := r.store.SetCredentialKey(t.Context(), r.own, "default", "openai-api-key", k, false); err != nil {
		t.Fatal(err)
	}
	if n := r.credentialsJobs(t, sbx); n != 0 {
		t.Fatalf("a stopped sandbox got %d jobs", n)
	}
	if _, err := r.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
		Owner: r.own, SandboxID: sbx.ID, MaxAttempts: startAttempts,
	}); err != nil {
		t.Fatal(err)
	}
	r.settle(t)
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateReady || got.NodeID == nil {
		t.Fatalf("%s (%q) after the resume", got.State, got.ErrorReason)
	}
	if env, _ := r.nodes[*got.NodeID].Node.Environment(sbx.ID); env.Env["OPENAI_API_KEY"] != k {
		t.Fatal("the start did not deliver the key")
	}
	if r.logs.count(k) != 0 {
		t.Fatal("the key is in the logs")
	}
}
