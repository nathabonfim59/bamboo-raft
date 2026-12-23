package api

// DELETE through the HTTP handler while another transaction holds the
// sandbox row: the handler answers 503 sandbox_busy once the store's lock wait
// ends, with nothing changed, and the same request is accepted after the
// release. PostgreSQL only: skips unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"context"
	"net/http"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

func TestCorePostgresDeleteBusyThenAccepted(t *testing.T) {
	store := dbtest.Open(t)
	owner := corePGAccount(t, store)
	nodeID := "busy-node-a"
	corePGNode(t, store, nodeID)
	handlers := corePGHandlers(t, store, corePGAdmission{store: store, nodeID: nodeID})
	created, err := corePGAdmission{store: store, nodeID: nodeID}.Admit(t.Context(), AdmissionRequest{
		SandboxID: ids.Sandbox(), Owner: owner, MachineType: "small", Name: "busy",
		Resources: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	id := created.Sandbox.ID

	// state is everything the delete could change.
	state := func() string {
		var out string
		if err := store.Pool().QueryRow(t.Context(), `
			SELECT concat_ws(E'\n',
				(SELECT to_jsonb(x)::text FROM sandboxes x WHERE x.id = $1),
				(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM jobs x),
				(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM deletion_operations x),
				(SELECT coalesce(jsonb_agg(to_jsonb(x) ORDER BY x.id)::text, '') FROM nodes x))`,
			id).Scan(&out); err != nil {
			t.Fatalf("read state: %v", err)
		}
		return out
	}
	before := state()

	tx, err := store.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			_ = tx.Rollback(context.WithoutCancel(t.Context()))
		}
	}
	defer release()
	var held uuid.UUID
	if err := tx.QueryRow(t.Context(), `SELECT owner_id FROM sandboxes WHERE id = $1 FOR UPDATE`, id).Scan(&held); err != nil {
		t.Fatalf("hold the sandbox row: %v", err)
	}

	deleteRequest := func(ctx context.Context) *http.Request {
		request := coreTestRequest(http.MethodDelete, PathSandbox, nil, uuid.Nil()).WithContext(ctx)
		request.SetPathValue(ParamSandboxID, id)
		request.Header.Set(ConfirmDeleteHeader, id)
		return request
	}
	// The request context is bound: a lock wait that never ends fails here.
	signedIn := auth.WithIdentity(t.Context(), auth.Identity{Owner: owner.String()})
	bounded, cancel := context.WithTimeout(signedIn, 30*time.Second)
	defer cancel()
	begin := time.Now()
	recorder := coreServe(handlers.DeleteSandbox, deleteRequest(bounded))
	coreAssertError(t, recorder, http.StatusServiceUnavailable, apierr.CodeSandboxBusy)
	if got := recorder.Header().Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q, want 2 (after %v)", got, time.Since(begin))
	}
	if after := state(); after != before {
		t.Fatalf("a delete that found the sandbox busy changed the data:\nbefore %s\nafter  %s", before, after)
	}

	release()
	recorder = coreServe(handlers.DeleteSandbox, deleteRequest(bounded))
	if recorder.Code != http.StatusAccepted {
		t.Fatalf("delete after the release: %d %s", recorder.Code, recorder.Body.String())
	}
	var operations int64
	if err := store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM deletion_operations WHERE target_id = $1`, id).Scan(&operations); err != nil {
		t.Fatal(err)
	}
	if operations != 1 {
		t.Fatalf("deletion operations = %d, want exactly 1", operations)
	}
}
