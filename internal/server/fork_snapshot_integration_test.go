package server

// The fork from a named snapshot through the real api role: the route is
// mounted behind the bearer key, fork limits wrap it, another account cannot
// reach it and the v1 fork route still answers. Like the other server
// integration tests it needs BBRAFT_TEST_DATABASE_URL (newRunEnv skips without
// it).

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

func TestRunForkFromSnapshotRoute(t *testing.T) {
	env := newRunEnv(t)
	v1, ext := runTestValidators(t)

	// A profile with start limits, so the fork's rate limit headers exist.
	profiles := filepath.Join(t.TempDir(), "profiles.json")
	if err := os.WriteFile(profiles, []byte(`{"limited":{"activeSandboxes":20,"startsPerMinute":50}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := quota.Load(profiles, "limited")
	if err != nil {
		t.Fatal(err)
	}
	env.cfg.Quota.Profiles = loaded

	// env.start with an object store, which the fork needs.
	options := env.options()
	options.ObjectStore = memstore.New()
	cfg := *env.cfg
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, options) }()
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run = %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Error("Run did not stop")
			}
		})
	})
	c9StartNode(env)
	env.waitNodeFresh()
	env.waitAPI()

	id := env.createSandbox(`{"type":"small","ttlSeconds":600,"name":"fork-from-snapshot"}`)
	env.waitReady(id)
	var owner uuid.UUID
	if err := env.store.Pool().QueryRow(t.Context(), `SELECT owner_id FROM sandboxes WHERE id = $1`, id).Scan(&owner); err != nil {
		t.Fatal(err)
	}

	// Two completed generations the way a node would report them; the older
	// one is the snapshot to go back to.
	var gens []db.Generation
	for i, age := range []time.Duration{2 * time.Hour, time.Hour} {
		job := db.Job{ID: uuid.NewV7(), LeaseToken: uuid.NewV7()}
		if _, err := env.store.Pool().Exec(t.Context(), `
			INSERT INTO jobs (id, kind, owner_id, sandbox_id, state, attempts, leased_by,
				leased_until, lease_token)
			VALUES ($1, 'sandbox.snapshot', $2, $3, 'running', 1, 'test-worker',
				now() + interval '1 hour', $4)`, job.ID, owner, id, job.LeaseToken); err != nil {
			t.Fatal(err)
		}
		gen, err := env.store.BeginGeneration(t.Context(), db.BeginGenerationParams{
			Owner: owner, SandboxID: id, Timeout: time.Minute, JobID: job.ID, LeaseToken: job.LeaseToken,
		})
		if err != nil {
			t.Fatalf("begin generation %d: %v", i, err)
		}
		gen, err = env.store.CompleteGeneration(t.Context(), gen.ID, db.GenerationResult{
			Image: nodefake.Image, DiskBytes: 1 << 30, Chunks: 1, ChunksUploaded: 1,
			BytesUploaded: 1 << 20, ContentBytes: 1 << 20, Frozen: true, CutAt: time.Now().Add(-age),
		}, time.Now().Add(time.Hour))
		if err != nil {
			t.Fatalf("complete generation %d: %v", i, err)
		}
		gens = append(gens, gen)
	}
	named := gens[0]
	path := "/api/bbraft/snapshots/" + named.ID.String() + "/fork"

	// No token: 401.
	unauthorized := env.do(http.MethodPost, path, "", "", nil)
	if unauthorized.status != http.StatusUnauthorized {
		t.Fatalf("without a token: status = %d, want 401", unauthorized.status)
	}
	runTestCheck(t, ext, "bbraftForkSnapshot", unauthorized)

	// Another account's token: 404, and nothing was forked.
	foreign := env.do(http.MethodPost, path, env.otherKey, "", nil)
	if foreign.status != http.StatusNotFound {
		t.Fatalf("another account: status = %d, want 404", foreign.status)
	}
	runTestCheck(t, ext, "bbraftForkSnapshot", foreign)

	// The owner's token: 202 with the rate limit headers; the job carries the
	// named generation, not the newer one.
	accepted := env.do(http.MethodPost, path, env.key, `{"ttlSeconds":600}`, nil)
	if accepted.status != http.StatusAccepted {
		t.Fatalf("with a token: status = %d, body = %s", accepted.status, accepted.body)
	}
	runTestCheck(t, ext, "bbraftForkSnapshot", accepted)
	if !strings.Contains(accepted.header.Get("RateLimit-Policy"), "starts-minute") ||
		!strings.Contains(accepted.header.Get("RateLimit"), "starts-minute") {
		t.Fatalf("rate limit headers = %q / %q, want the start limits",
			accepted.header.Get("RateLimit-Policy"), accepted.header.Get("RateLimit"))
	}
	var body struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(accepted.body, &body); err != nil || body.ID == "" || body.ID == id {
		t.Fatalf("fork id = %q (%v), want a new sandbox", body.ID, err)
	}
	var pinned uuid.UUID
	if err := env.store.Pool().QueryRow(t.Context(), `
		SELECT source_generation_id FROM jobs WHERE kind = $1 AND sandbox_id = $2`,
		string(db.JobFork), body.ID).Scan(&pinned); err != nil {
		t.Fatalf("fork job: %v", err)
	}
	if pinned != named.ID || pinned == gens[1].ID {
		t.Fatalf("fork job pins %s, want the named %s", pinned, named.ID)
	}
	if n := forkSnapCount(t, env, `SELECT count(*) FROM sandboxes WHERE owner_id <> $1`, owner); n != 0 {
		t.Fatalf("%d sandboxes belong to another account", n)
	}

	// The v1 fork route still answers.
	v1Fork := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/fork", env.key, `{"ttlSeconds":600}`, nil)
	if v1Fork.status != http.StatusAccepted {
		t.Fatalf("v1 fork: status = %d, body = %s", v1Fork.status, v1Fork.body)
	}
	runTestCheck(t, v1, "fork", v1Fork)
	var v1Body struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(v1Fork.body, &v1Body); err != nil || v1Body.ID == "" {
		t.Fatalf("v1 fork id = %q (%v)", v1Body.ID, err)
	}

	// The snapshot route's generation is test data with no manifest, so CreateVM
	// answers NotFound. The v1 fork cuts the ready source afresh.
	if got := c9Settled(env, env.key, body.ID); got != "error" {
		t.Errorf("the fork of a generation with no manifest is %s, want error", got)
	}
	c9Ready(env, env.key, v1Body.ID)
}

// forkSnapCount runs one count query on the inspection store.
func forkSnapCount(t *testing.T, env *runEnv, query string, args ...any) int {
	t.Helper()
	var n int
	if err := env.store.Pool().QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
