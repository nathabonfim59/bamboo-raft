package server

// The rows an account-level route names (saved snapshots with their share codes,
// deletion operations) and the create from a saved snapshot, for an org key and
// for a limited key, in the real api role. The routes come from the registry;
// every refusal is checked to have changed nothing. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it). Every helper carries the
// accessRun prefix.

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// accessRunRowParts is what a refused request must leave as it was, by name: the
// number of sandboxes and of deleted ones, of share codes and of deletion
// operations, and every column of every saved snapshot row. The rows of jobs and
// the lifecycle's own bookkeeping are not part of it.
//
// The saved snapshot rows change on their own until their save has settled:
// CompleteSnapshotSave, FailSnapshotSave and ReconcileSnapshotSaveFailure
// (internal/db/snapshots.go) write status, size, timestamps and node from the
// lifecycle worker's snapshot.save job and its reconcile pass. Pins and the read
// order change only on a restore from the snapshot, and the purge and retire
// writers only on a delete, which no request here makes. accessRunSettleSave
// waits for the save before the first request.
func (r accessRun) accessRunRowParts() map[string]string {
	r.t.Helper()
	parts := map[string]string{}
	for name, query := range map[string]string{
		"sandboxes":           `SELECT count(*)::text FROM sandboxes`,
		"deleted sandboxes":   `SELECT count(*)::text FROM sandboxes WHERE deleted_at IS NOT NULL`,
		"share codes":         `SELECT count(*)::text FROM snapshot_shares`,
		"deletion operations": `SELECT count(*)::text FROM deletion_operations`,
	} {
		var count string
		if err := r.store.Pool().QueryRow(r.t.Context(), query).Scan(&count); err != nil {
			r.t.Fatalf("read the %s: %v", name, err)
		}
		parts[name] = count
	}
	rows, err := r.store.Pool().Query(r.t.Context(), `SELECT id::text, to_jsonb(t)::text FROM saved_snapshots t`)
	if err != nil {
		r.t.Fatalf("read the saved snapshots: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, raw string
		if err := rows.Scan(&id, &raw); err != nil {
			r.t.Fatalf("read a saved snapshot: %v", err)
		}
		var columns map[string]any
		if err := json.Unmarshal([]byte(raw), &columns); err != nil {
			r.t.Fatalf("a saved snapshot is not JSON: %v", err)
		}
		for column, value := range columns {
			parts["saved_snapshots "+id+" "+column] = fmt.Sprint(value)
		}
	}
	if err := rows.Err(); err != nil {
		r.t.Fatalf("read the saved snapshots: %v", err)
	}
	return parts
}

// accessRunPartsDiff names every part that differs, with both values.
func accessRunPartsDiff(before, after map[string]string) []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(before)) {
		if got, ok := after[name]; !ok {
			out = append(out, name+": "+before[name]+" -> gone")
		} else if got != before[name] {
			out = append(out, name+": "+before[name]+" -> "+got)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(after)) {
		if _, ok := before[name]; !ok {
			out = append(out, name+": none -> "+after[name])
		}
	}
	return out
}

// accessRunUnchanged runs one request and requires that it changed none of the
// parts: the state is read right before it and right after, so a failure names
// its own request.
func (r accessRun) accessRunUnchanged(t *testing.T, request func()) {
	t.Helper()
	before := r.accessRunRowParts()
	request()
	if diff := accessRunPartsDiff(before, r.accessRunRowParts()); len(diff) > 0 {
		t.Fatalf("the refused request changed the rows:\n%s", strings.Join(diff, "\n"))
	}
}

// accessRunSettleSave waits until the save of the sandbox's saved snapshots is
// over: no row is still saving and no snapshot.save job of the sandbox is queued
// or running, so no worker writes the rows during the requests.
func (r accessRun) accessRunSettleSave(sandbox string) {
	r.t.Helper()
	r.waitFor(30*time.Second, "the save of the saved snapshot to settle", func() bool {
		var settled bool
		err := r.store.Pool().QueryRow(r.t.Context(), `SELECT
			NOT EXISTS (SELECT 1 FROM saved_snapshots WHERE sandbox_id = $1 AND status = 'saving') AND
			NOT EXISTS (SELECT 1 FROM jobs WHERE sandbox_id = $1 AND kind = $2 AND state IN ('queued', 'running'))`,
			sandbox, string(db.JobSaveSnapshot)).Scan(&settled)
		if err != nil {
			r.t.Fatalf("read the save: %v", err)
		}
		return settled
	})
}

// accessRunRowRoutes are the account-level routes of the registry that name one
// saved snapshot or one deletion operation. The account.admin routes are the
// account's own settings: a custom API of a credential profile is a {name} too.
func accessRunRowRoutes(t *testing.T) []accessRunRoute {
	t.Helper()
	var out []accessRunRoute
	for pattern, rule := range api.AuthzRoutes() {
		_, path, _ := strings.Cut(pattern, " ")
		names := strings.Contains(path, "{"+api.ParamSnapshotName+"}") || strings.Contains(path, "{"+api.ParamOperationID+"}")
		if rule.Level == authz.Account && rule.Action != authz.AccountAdmin && names {
			out = append(out, accessRunRoute{pattern: pattern, rule: rule})
		}
	}
	if len(out) == 0 {
		t.Fatal("no account-level route of the registry names a saved snapshot or a deletion")
	}
	slices.SortFunc(out, func(a, b accessRunRoute) int { return strings.Compare(a.pattern, b.pattern) })
	return out
}

// TestRunKeyRowsEveryRoute: a PERSONAL saved snapshot and the deletion of a
// personal sandbox are 404 to an org key on every route that names one, and 403
// api_key_sandbox_forbidden to a key limited to another sandbox, with the rows of
// the database as they were. The key without limits finds both, so the rows are
// there. The create from the saved snapshot follows the same two rules and makes
// no sandbox.
func TestRunKeyRowsEveryRoute(t *testing.T) {
	r := accessRunStart(t)
	mine := r.ready(r.key, r.create(r.key, `{"type":"small"}`, nil), r.person.ID)
	doomed := r.create(r.key, `{"type":"small"}`, nil)
	r.procidWaitReady(r.key, doomed)
	operation, _ := r.deleteSandbox(doomed)
	r.waitDeletionComplete(operation)
	if _, err := r.store.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: r.person.ID, CreatedBy: r.person.ID, SandboxID: mine.id, Name: "mine-saved", GenerationBacked: true,
	}); err != nil {
		t.Fatalf("save: %v", err)
	}
	r.accessRunSettleSave(mine.id)
	r.exec(`INSERT INTO prompt_runs (id, owner_id, sandbox_id, conversation_id, status, prompt, provider)
		VALUES ($1, $2, $3, $4, 'finished', 'p', 'claude')`, uuid.NewV7().String(), r.person.ID, mine.id, uuid.NewV7().String())

	limited := r.newKey(r.person.ID, db.NewAPIKey{SandboxIDs: []string{ids.Sandbox()}})
	send := func(a accessRunRoute, key string) runResponse {
		_, path, _ := strings.Cut(a.pattern, " ")
		path = strings.NewReplacer("{"+api.ParamSnapshotName+"}", "mine-saved", "{"+api.ParamOperationID+"}", operation).Replace(path)
		method, _, _ := strings.Cut(a.pattern, " ")
		return r.do(method, samplePathParam.ReplaceAllString(path, "sample"), key, "", nil)
	}
	routes := accessRunRowRoutes(t)

	t.Run("the_rows_are_there", func(t *testing.T) {
		for _, a := range routes {
			if method, _, _ := strings.Cut(a.pattern, " "); method != http.MethodGet {
				continue
			}
			if response := send(a, r.key); response.status != http.StatusOK {
				t.Errorf("%s without limits: status %d, want 200: %s", a.pattern, response.status, response.body)
			}
		}
	})

	t.Run("org_key", func(t *testing.T) {
		for _, a := range routes {
			if !a.rule.OrgKey {
				continue // refused by the route table before any row: TestAuthzRoutesOrgKeyEnforced
			}
			t.Run(a.pattern, func(t *testing.T) {
				r.accessRunUnchanged(t, func() {
					if response := send(a, r.orgKey); response.status != http.StatusNotFound {
						t.Fatalf("status %d, want 404: %s", response.status, response.body)
					}
				})
			})
		}
		t.Run("create_from", func(t *testing.T) {
			r.accessRunUnchanged(t, func() {
				response := r.do(http.MethodPost, api.PathSandboxes, r.orgKey, `{"type":"small","from":"mine-saved"}`, nil)
				if response.status != http.StatusNotFound || accessRunCode(t, response) != apierr.CodeSnapshotNotFound {
					t.Fatalf("status %d code %q, want 404 %s", response.status, accessRunCode(t, response), apierr.CodeSnapshotNotFound)
				}
			})
		})
	})

	t.Run("limited_key", func(t *testing.T) {
		for _, a := range routes {
			t.Run(a.pattern, func(t *testing.T) {
				r.accessRunUnchanged(t, func() {
					accessRunExpect(t, a, send(a, limited), http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
				})
			})
		}
		t.Run("create_from", func(t *testing.T) {
			r.accessRunUnchanged(t, func() {
				response := r.do(http.MethodPost, api.PathSandboxes, limited, `{"type":"small","from":"mine-saved"}`, nil)
				if response.status != http.StatusForbidden || accessRunCode(t, response) != apierr.CodeAPIKeySandboxForbidden {
					t.Fatalf("status %d code %q, want 403 %s: %s", response.status, accessRunCode(t, response), apierr.CodeAPIKeySandboxForbidden, response.body)
				}
			})
		})
	})

	// The lists that name sandboxes, which the first test over the registry's
	// sandbox routes does not reach. The key without limits shows that the
	// sandbox has a row in each.
	t.Run("lists", func(t *testing.T) {
		for _, path := range []string{api.PathSavedSnapshots, api.PathNamedSnapshots} {
			full, hidden := r.do(http.MethodGet, path, r.key, "", nil), r.do(http.MethodGet, path, limited, "", nil)
			if full.status != http.StatusOK || !strings.Contains(string(full.body), "mine-saved") {
				t.Errorf("GET %s without limits: status %d, want mine-saved: %s", path, full.status, full.body)
			}
			if hidden.status != http.StatusOK || strings.Contains(string(hidden.body), "mine-saved") {
				t.Errorf("GET %s of a limited key: status %d, want no mine-saved: %s", path, hidden.status, hidden.body)
			}
		}
		prompts := func(key string) int {
			response := r.do(http.MethodGet, api.PathAgentsActivity, key, "", nil)
			var body struct {
				Harnesses []struct {
					Prompts int `json:"prompts"`
				} `json:"harnesses"`
			}
			if err := json.Unmarshal(response.body, &body); err != nil || response.status != http.StatusOK {
				t.Fatalf("agents activity: status %d, body %s", response.status, response.body)
			}
			total := 0
			for _, h := range body.Harnesses {
				total += h.Prompts
			}
			return total
		}
		if full, hidden := prompts(r.key), prompts(limited); full != 1 || hidden != 0 {
			t.Errorf("agent activity: %d prompts without limits and %d with a limited key, want 1 and 0", full, hidden)
		}
	})
}
