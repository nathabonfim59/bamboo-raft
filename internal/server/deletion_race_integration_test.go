package server

// A deletion racing the collector, through real Run instances on nodefake,
// Postgres and an object store, with the production quiet window. Needs
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it); each case waits the
// window (about a minute).

import (
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/collector"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestDeleteRacesCollector: a sandbox is deleted while its output is being
// uploaded, running or right after a stop. The deletion completes only after
// the quiet window, its output step lists nothing, and no object of the
// sandbox appears afterwards either (a late PUT would have).
func TestDeleteRacesCollector(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop bool
	}{
		{"running", false},
		{"after a stop", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newRunEnv(t)
			logsRoleConfig(env)
			// The collector's steps (snapshots, caches) are proved by a round one
			// grace after the request: a short grace and interval, so that the
			// deletion still completes within the test.
			env.cfg.GC = config.GC{GraceSeconds: delraceGCGraceSeconds, IntervalSeconds: delraceGCGraceSeconds}
			objects := memstore.New()
			roles, err := config.ParseRoles(config.RolesAll)
			if err != nil {
				t.Fatal(err)
			}
			delete(roles, config.RoleEdge)
			env.startRoles(roles, objects, func(o *Options) { o.DeletionQuiet = 0 }) // the real bound
			env.startNode(0)
			env.waitNodeFresh()
			env.waitAPI()
			env.waitFor(10*time.Second, "the node's command_output feature", func() bool {
				node, err := env.store.Node(t.Context(), runTestNodeID)
				return err == nil && node.Has(db.FeatureCommandOutput)
			})
			id := env.createSandbox(`{"type":"small","ttlSeconds":600,"name":"delete-race"}`)
			env.waitReady(id)
			account, err := env.store.EnsureAccount(t.Context(), env.owner)
			if err != nil {
				t.Fatal(err)
			}
			prefix := collector.SandboxPrefix(account.ID, id)

			// Incompressible output: a segment of repeated text encodes below
			// the inline bound (16 KiB) and becomes a row, never an object.
			resp := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/commands", env.key,
				`{"command":"head -c 40000000 /dev/urandom | base64 -w 0","detached":true}`, nil)
			if resp.status != http.StatusOK {
				t.Fatalf("command = %d %s", resp.status, resp.body)
			}
			env.waitFor(30*time.Second, "the first uploaded object", func() bool { return delraceKeys(t, objects, prefix) > 0 })
			if tc.stop {
				if stop := env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/stop", env.key, `{}`, nil); stop.status >= 300 {
					t.Fatalf("stop = %d %s", stop.status, stop.body)
				}
			}
			deleted := env.do(http.MethodDelete, "/api/v1/sandboxes/"+id, env.key, "",
				map[string]string{"X-Ascii-Confirm-Delete": id})
			if deleted.status != http.StatusAccepted {
				t.Fatalf("delete = %d %s", deleted.status, deleted.body)
			}
			var accepted struct {
				Operation struct {
					ID string `json:"id"`
				} `json:"operation"`
			}
			if err := json.Unmarshal(deleted.body, &accepted); err != nil || accepted.Operation.ID == "" {
				t.Fatalf("delete body %s", deleted.body)
			}
			acceptedAt := time.Now()

			var steps struct {
				Operation struct {
					Status string `json:"status"`
				} `json:"operation"`
				Steps []struct {
					Step     string         `json:"step"`
					Status   string         `json:"status"`
					Evidence map[string]any `json:"evidence"`
				} `json:"steps"`
			}
			env.waitFor(3*time.Minute, "the deletion to complete", func() bool {
				r := env.do(http.MethodGet, "/api/bbraft/deletion-operations/"+accepted.Operation.ID, env.key, "", nil)
				return r.status == http.StatusOK && json.Unmarshal(r.body, &steps) == nil && steps.Operation.Status == "completed"
			})
			if took := time.Since(acceptedAt); took < db.DeletionQuiet-time.Second {
				t.Fatalf("completed %v after acceptance, inside the quiet window", took)
			}
			for _, st := range steps.Steps {
				if st.Status != "done" {
					t.Fatalf("step %s is %s in a completed deletion", st.Step, st.Status)
				}
				if st.Step == "output" && (st.Evidence["objects"] != float64(0) || st.Evidence["rows"] != float64(0)) {
					t.Fatalf("output evidence %v", st.Evidence)
				}
			}
			if n := delraceKeys(t, objects, prefix); n != 0 {
				t.Fatalf("%d objects after the deletion", n)
			}
			if n := delraceCount(t, env, `SELECT count(*) FROM command_output_segments WHERE sandbox_id = $1`, id); n != 0 {
				t.Fatalf("%d segment rows after the deletion", n)
			}
			// A PUT that could still land would do so within its deadline.
			time.Sleep(25 * time.Second)
			if n := delraceKeys(t, objects, prefix); n != 0 {
				t.Fatalf("%d objects appeared after the deletion", n)
			}
		})
	}
}

// delraceGCGraceSeconds is the collector's grace and interval in
// TestDeleteRacesCollector.
const delraceGCGraceSeconds = 5

func delraceKeys(t *testing.T, store objstore.Store, prefix string) int {
	t.Helper()
	n := 0
	for _, err := range store.List(t.Context(), prefix) {
		if err != nil {
			t.Fatal(err)
		}
		n++
	}
	return n
}

func delraceCount(t *testing.T, env *runEnv, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := env.store.Pool().QueryRow(t.Context(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
