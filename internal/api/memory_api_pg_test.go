package api

// The memory snapshot extension on real PostgreSQL (Phase 5 B7): the suspend
// against a v1 stop of a twin sandbox, the refusals that write nothing, the
// owner scope of the three routes, and the read after each state. Gated by
// BBRAFT_TEST_DATABASE_URL through dbtest.Open. Helpers carry the memAPIPG
// prefix.

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// memAPIPGEnv is a store with a node that keeps memory and two accounts.
type memAPIPGEnv struct {
	store    *db.Store
	h        Handlers
	own, oth uuid.UUID
}

func memAPIPGOpen(t *testing.T, set db.MemorySettings) memAPIPGEnv {
	t.Helper()
	store := dbtest.Open(t)
	if err := store.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 64 << 10}, DiskFreeGiB: 1000, SeenAt: time.Now(),
		Features: []string{db.FeatureMemorySnapshots}, MemoryKeyPublic: make([]byte, 32), MemoryKeyID: "key-1",
	}); err != nil {
		t.Fatal(err)
	}
	h, err := NewLifecycleHandlers(LifecycleOptions{Store: store, Resume: lifecyclePGResume{store: store}, Memory: set})
	if err != nil {
		t.Fatal(err)
	}
	return memAPIPGEnv{store: store, h: h, own: corePGAccount(t, store), oth: corePGAccount(t, store)}
}

// sandbox inserts a ready sandbox on node-a for the account.
func (e memAPIPGEnv) sandbox(t *testing.T, owner uuid.UUID) string {
	t.Helper()
	id := ids.Sandbox()
	lifecyclePGInsert(t, e.store, owner, id, db.StateReady, new("node-a"), db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 4}, new(3600))
	return id
}

func memAPIPGCall(h http.HandlerFunc, method, path, body string, owner uuid.UUID, id string) *httptest.ResponseRecorder {
	request := lifecycleSetPath(coreTestRequest(method, path, strings.NewReader(body), owner), id, "")
	request.Header.Set("Content-Type", "application/json")
	return coreServe(h, request)
}

// memAPIPGState is what a refused suspend must leave alone.
func memAPIPGState(t *testing.T, e memAPIPGEnv, owner uuid.UUID, id string) [4]any {
	t.Helper()
	var stops, jobs, rows int
	if err := e.store.Pool().QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM stop_operations WHERE sandbox_id = $1),
		       (SELECT count(*) FROM jobs WHERE sandbox_id = $1),
		       (SELECT count(*) FROM memory_snapshots WHERE sandbox_id = $1)`, id).Scan(&stops, &jobs, &rows); err != nil {
		t.Fatal(err)
	}
	row, err := e.store.Sandbox(t.Context(), owner, id)
	if err != nil {
		t.Fatal(err)
	}
	return [4]any{stops + jobs*100 + rows*10000, row.State, row.Version, row.StopOperationID == nil}
}

// TestMemAPIPGSuspendLikeStop: the suspend of one sandbox and the v1 stop of
// its twin answer alike member by member (ids and times aside), and the
// suspend leaves a pending row and a stop marked memory.
func TestMemAPIPGSuspendLikeStop(t *testing.T) {
	e := memAPIPGOpen(t, db.MemorySettings{Enabled: true, Expiry: time.Hour})
	a, b := e.sandbox(t, e.own), e.sandbox(t, e.own)
	suspend := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, a)
	stop := memAPIPGCall(e.h.StopSandbox, http.MethodPost, PathSandboxStop, `{}`, e.own, b)
	if suspend.Code != http.StatusAccepted || stop.Code != http.StatusAccepted {
		t.Fatalf("status suspend %d (%s) stop %d", suspend.Code, suspend.Body.String(), stop.Code)
	}
	norm := func(body []byte, id string) map[string]any {
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		memAPIPGScrub(m)
		for _, k := range []string{"id", "statusUrl"} {
			delete(m, k)
		}
		return m
	}
	x, y := norm(suspend.Body.Bytes(), a), norm(stop.Body.Bytes(), b)
	if !memAPIPGEqual(x, y) {
		t.Errorf("suspend and stop differ:\n%v\n%v", x, y)
	}
	if _, ok, err := e.store.MemoryOf(t.Context(), e.own, a); err != nil || !ok {
		t.Errorf("no row after the suspend (%v)", err)
	}
	if _, ok, _ := e.store.MemoryOf(t.Context(), e.own, b); ok {
		t.Error("a plain stop made a row")
	}
	// A repeat is the same stop (the stop's idempotency).
	again := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, a)
	if again.Code != http.StatusAccepted {
		t.Errorf("repeat status %d", again.Code)
	}
	var f, s2 struct {
		Operation struct{ ID string } `json:"operation"`
	}
	if err := errors.Join(json.Unmarshal(suspend.Body.Bytes(), &f), json.Unmarshal(again.Body.Bytes(), &s2)); err != nil || f.Operation.ID != s2.Operation.ID {
		t.Errorf("repeat operation %q vs %q (%v)", s2.Operation.ID, f.Operation.ID, err)
	}
}

// memAPIPGScrub removes ids and times from a decoded body, recursively.
func memAPIPGScrub(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			switch k {
			case "id", "statusUrl", "createdAt", "updatedAt", "requestedAt", "lastAttemptAt", "endedAt", "stoppedAt", "archiveAfter", "subdomain", "name":
				delete(x, k)
			default:
				memAPIPGScrub(val)
			}
		}
	case []any:
		for _, val := range x {
			memAPIPGScrub(val)
		}
	}
}

func memAPIPGEqual(a, b any) bool {
	x, _ := json.Marshal(a, json.Deterministic(true))
	y, _ := json.Marshal(b, json.Deterministic(true))
	return bytes.Equal(x, y)
}

// TestMemAPIPGSuspendRefusals: the setting off, zero data retention and
// snapshots off answer 409 with their code and write nothing.
func TestMemAPIPGSuspendRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  db.MemorySettings
		zdr  bool
		off  bool
		code string
	}{
		{"setting off", db.MemorySettings{Expiry: time.Hour}, false, false, "memory_snapshots_disabled"},
		{"zero data retention", db.MemorySettings{Enabled: true, Expiry: time.Hour}, true, false, "memory_not_allowed"},
		{"snapshots off", db.MemorySettings{Enabled: true, Expiry: time.Hour}, false, true, "memory_not_allowed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := memAPIPGOpen(t, tc.set)
			id := e.sandbox(t, e.own)
			if tc.zdr {
				if _, err := e.store.SetRetention(t.Context(), e.own, db.RetentionZDR, true); err != nil {
					t.Fatal(err)
				}
			}
			if tc.off {
				if _, err := e.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET snapshots_enabled = false WHERE id = $1`, id); err != nil {
					t.Fatal(err)
				}
			}
			before := memAPIPGState(t, e, e.own, id)
			rec := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, id)
			var env struct {
				Code string `json:"code"`
			}
			_ = json.Unmarshal(rec.Body.Bytes(), &env)
			if rec.Code != http.StatusConflict || env.Code != tc.code {
				t.Fatalf("status %d code %q: %s", rec.Code, env.Code, rec.Body.String())
			}
			if after := memAPIPGState(t, e, e.own, id); after != before {
				t.Errorf("a refused suspend wrote: %v → %v", before, after)
			}
		})
	}
}

// TestMemAPIPGOwnerScope: another account's sandbox is 404 on all three routes
// and nothing of it changes.
func TestMemAPIPGOwnerScope(t *testing.T) {
	e := memAPIPGOpen(t, db.MemorySettings{Enabled: true, Expiry: time.Hour})
	id := e.sandbox(t, e.own)
	if rec := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, id); rec.Code != http.StatusAccepted {
		t.Fatal(rec.Body.String())
	}
	before := memAPIPGState(t, e, e.own, id)
	for name, c := range map[string]struct {
		h            http.HandlerFunc
		method, path string
	}{
		"suspend": {e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend},
		"get":     {e.h.GetSandboxMemory, http.MethodGet, PathSandboxMemory},
		"delete":  {e.h.DeleteSandboxMemory, http.MethodDelete, PathSandboxMemory},
	} {
		if rec := memAPIPGCall(c.h, c.method, c.path, ``, e.oth, id); rec.Code != http.StatusNotFound {
			t.Errorf("%s by another owner: %d", name, rec.Code)
		}
	}
	if after := memAPIPGState(t, e, e.own, id); after != before {
		t.Errorf("a foreign call changed the sandbox: %v → %v", before, after)
	}
}

// TestMemAPIPGViewsAndErase: the read with no row, pending, kept (never the
// key in raw, hex or base64), after a refused suspend and after a resume; the
// erase is idempotent, records erased once and queues one drop job, and an
// erase with no row records nothing.
func TestMemAPIPGViewsAndErase(t *testing.T) {
	e := memAPIPGOpen(t, db.MemorySettings{Enabled: true, Expiry: time.Hour})
	get := func(id string) memAPIPGView {
		t.Helper()
		rec := memAPIPGCall(e.h.GetSandboxMemory, http.MethodGet, PathSandboxMemory, ``, e.own, id)
		if rec.Code != http.StatusOK {
			t.Fatalf("get %d: %s", rec.Code, rec.Body.String())
		}
		return memAPIPGView{rec.Body.String(), lifecycleDecode[SandboxMemoryResponse](t, rec.Body.Bytes())}
	}
	id := e.sandbox(t, e.own)
	if v := get(id); v.Memory != nil || v.LastResume != nil || v.Refused != nil || !strings.Contains(v.raw, `"suspendedCommands":[]`) {
		t.Fatalf("no row: %s", v.raw)
	}
	if rec := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, id); rec.Code != http.StatusAccepted {
		t.Fatal(rec.Body.String())
	}
	v := get(id)
	if v.Memory == nil || v.Memory.State != "pending" || v.Memory.SizeBytes != nil || v.Memory.KeptAt != nil {
		t.Fatalf("pending: %s", v.raw)
	}
	if err := e.store.MarkMemoryKept(t.Context(), v.Memory.MemoryID, 8192, time.Now()); err != nil {
		t.Fatal(err)
	}
	v = get(id)
	if v.Memory == nil || v.Memory.State != "kept" || v.Memory.SizeBytes == nil || *v.Memory.SizeBytes != 8192 || v.Memory.KeptAt == nil {
		t.Fatalf("kept: %s", v.raw)
	}
	key, err := e.store.OpenMemoryKey(t.Context(), e.own, id, v.Memory.MemoryID)
	if err != nil || len(key) == 0 {
		t.Fatalf("open key: %v", err)
	}
	for _, form := range []string{string(key), hex.EncodeToString(key), base64.StdEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key), base64.URLEncoding.EncodeToString(key)} {
		if strings.Contains(v.raw, form) {
			t.Errorf("the view holds the key as %q", form)
		}
	}

	del := func() memAPIPGView {
		rec := memAPIPGCall(e.h.DeleteSandboxMemory, http.MethodDelete, PathSandboxMemory, ``, e.own, id)
		if rec.Code != http.StatusOK {
			t.Fatalf("delete %d: %s", rec.Code, rec.Body.String())
		}
		return memAPIPGView{rec.Body.String(), lifecycleDecode[SandboxMemoryResponse](t, rec.Body.Bytes())}
	}
	d := del()
	if d.Memory != nil || d.Refused == nil || d.Refused.Reason != "erased" || d.Refused.During != "erase" {
		t.Fatalf("erase: %s", d.raw)
	}
	del()
	var drops int
	if err := e.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.memory_drop'`, id).Scan(&drops); err != nil || drops != 1 {
		t.Errorf("drop jobs = %d (%v), want 1", drops, err)
	}
	if g := get(id); g.Refused == nil || g.Refused.Reason != "erased" {
		t.Errorf("get after erase: %s", g.raw)
	}

	// No row: 200, nothing recorded, no job.
	none := e.sandbox(t, e.own)
	rec := memAPIPGCall(e.h.DeleteSandboxMemory, http.MethodDelete, PathSandboxMemory, ``, e.own, none)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "erased") {
		t.Errorf("erase with no row: %d %s", rec.Code, rec.Body.String())
	}
	if err := e.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.memory_drop'`, none).Scan(&drops); err != nil || drops != 0 {
		t.Errorf("drop jobs with no row = %d (%v)", drops, err)
	}

	// A refused suspend (a sandbox on no node) and a resume's record.
	off := ids.Sandbox()
	lifecyclePGInsert(t, e.store, e.own, off, db.StateReady, nil, db.Resources{}, new(3600))
	if rec := memAPIPGCall(e.h.SuspendSandbox, http.MethodPost, PathSandboxSuspend, `{}`, e.own, off); rec.Code != http.StatusAccepted {
		t.Fatal(rec.Body.String())
	}
	if g := get(off); g.Memory != nil || g.Refused == nil || g.Refused.Reason != "unsupported" || g.Refused.During != "suspend" {
		t.Errorf("after a refused suspend: %s", g.raw)
	}
	if err := e.store.ConsumeMemory(t.Context(), e.own, off, "", db.MemoryRestoredDisk, db.MemoryRefusedResources); err != nil {
		t.Fatal(err)
	}
	if g := get(off); g.LastResume == nil || g.LastResume.RestoredFrom != "disk" || g.Refused == nil || g.Refused.During != "resume" {
		t.Errorf("after a resume: %s", g.raw)
	}
}

// memAPIPGView is a decoded memory answer with its raw body.
type memAPIPGView struct {
	raw string
	SandboxMemoryResponse
}
