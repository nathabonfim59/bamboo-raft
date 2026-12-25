package api_test

// The memory snapshot extension (Phase 5 B7) over fake stores: the suspend is
// the v1 stop's answer, the refusals, the read and the erase, every answer
// validated against api/bbraft-ext.yaml. The Postgres side is
// memory_api_pg_test.go. Helpers carry the memAPI prefix.

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const memAPISandbox = "bx_23456789"

// memAPICall serves one request on handler and validates it as operation.
func memAPICall(t *testing.T, ext *compat.Validator, handler http.HandlerFunc, operation, method, path, body string, owner string, want int) []byte {
	t.Helper()
	request := lifecycleCompatPath(coreCompatRequest(method, path, body, owner), memAPISandbox, "")
	recorder := coreCompatServe(handler, request)
	if recorder.Code != want {
		t.Fatalf("%s: status %d, want %d: %s", operation, recorder.Code, want, recorder.Body.String())
	}
	if err := ext.Response(operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Errorf("%s %d: %v", operation, want, err)
	}
	return recorder.Body.Bytes()
}

func memAPIExt(t *testing.T) *compat.Validator {
	t.Helper()
	return compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
}

func memAPIHandlers(t *testing.T, store api.LifecycleStore, mem db.MemorySettings) api.Handlers {
	t.Helper()
	h, err := api.NewLifecycleHandlers(api.LifecycleOptions{Store: store, Resume: lifecycleCompatResume{}, Memory: mem})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// TestMemAPISuspendIsTheStop: the same store answers for stop and suspend; the
// two bodies are byte for byte the same, the suspend passes the install's
// memory settings, the person and force through, and a v1 stop never reaches the
// suspend.
func TestMemAPISuspendIsTheStop(t *testing.T) {
	ext, validators := memAPIExt(t), coreCompatValidators(t)
	archived := lifecycleCompatSandbox()
	pending := lifecycleCompatStop()
	pending.Status = db.StopPending
	pending.LastAttemptAt, pending.EndedAt = nil, nil
	archiving := archived
	archiving.State = db.StateArchiving
	set := db.MemorySettings{Enabled: true, Expiry: 72 * time.Hour, Retention: time.Hour}
	// The handler adds who suspends. No access step runs here, so that is the
	// wallet of the request, as on a personal sandbox.
	want := set
	want.Person = uuid.MustParse(coreCompatOwner)

	for _, tc := range []struct {
		name   string
		op     db.StopOperation
		row    db.Sandbox
		status int
		body   string
		force  bool
	}{
		{"new", pending, archiving, http.StatusAccepted, `{}`, false},
		{"forced", pending, archiving, http.StatusAccepted, `{"force":true}`, true},
		{"already archived", lifecycleCompatStop(), archived, http.StatusOK, ``, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stops, suspends int
			var gotForce bool
			var gotSet db.MemorySettings
			store := &lifecycleCompatStore{
				stop: func(_ context.Context, _ uuid.UUID, _ string, force bool) (db.StopOperation, db.Sandbox, db.Job, bool, error) {
					stops++
					return tc.op, tc.row, db.Job{}, true, nil
				},
				suspend: func(_ context.Context, _ uuid.UUID, _ string, force bool, mem db.MemorySettings) (db.StopOperation, db.Sandbox, db.Job, bool, error) {
					suspends++
					gotForce, gotSet = force, mem
					return tc.op, tc.row, db.Job{}, true, nil
				},
			}
			h := memAPIHandlers(t, store, set)
			stopBody := memAPICall(t, ext, h.SuspendSandbox, "bbraftSuspendSandbox", http.MethodPost, api.PathSandboxSuspend, tc.body, coreCompatOwner, tc.status)
			request := lifecycleCompatPath(coreCompatRequest(http.MethodPost, api.PathSandboxStop, tc.body, coreCompatOwner), memAPISandbox, "")
			v1 := coreCompatServe(h.StopSandbox, request)
			coreCompatAssert(t, validators, "stop", tc.status, v1)
			var a, b any
			if err := errors.Join(json.Unmarshal(stopBody, &a), json.Unmarshal(v1.Body.Bytes(), &b)); err != nil {
				t.Fatal(err)
			}
			// Member order is not fixed by the encoder; the values are.
			if !reflect.DeepEqual(a, b) {
				t.Errorf("suspend body differs from the v1 stop's:\n%s\n%s", stopBody, v1.Body.Bytes())
			}
			if stops != 1 || suspends != 1 {
				t.Errorf("store calls: stop %d, suspend %d, want 1 and 1", stops, suspends)
			}
			if gotForce != tc.force || gotSet != want {
				t.Errorf("suspend got force %v settings %+v, want %v %+v", gotForce, gotSet, tc.force, want)
			}
		})
	}
}

// TestMemAPISuspendErrors: the two new 409 codes with a message that says
// what to do, the stop's own 404, 400 and 500, and a busy sandbox.
func TestMemAPISuspendErrors(t *testing.T) {
	ext := memAPIExt(t)
	busy := fmtLockTimeout()
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
		hint   string
	}{
		{"disabled", db.ErrMemoryDisabled, 409, apierr.CodeMemorySnapshotsDisabled, "without --memory"},
		{"not allowed", db.ErrMemoryNotAllowed, 409, apierr.CodeMemoryNotAllowed, "without --memory"},
		{"unknown sandbox", db.ErrNotFound, 404, apierr.CodeNotFound, ""},
		{"state", db.ErrInvalidState, 400, apierr.CodeInvalidJSON, ""},
		{"internal", errors.New("db down"), 500, apierr.CodeInternal, ""},
		{"busy", busy, 503, apierr.CodeSandboxBusy, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &lifecycleCompatStore{suspend: func(context.Context, uuid.UUID, string, bool, db.MemorySettings) (db.StopOperation, db.Sandbox, db.Job, bool, error) {
				return db.StopOperation{}, db.Sandbox{}, db.Job{}, false, tc.err
			}}
			h := memAPIHandlers(t, store, db.MemorySettings{})
			body := memAPICall(t, ext, h.SuspendSandbox, "bbraftSuspendSandbox", http.MethodPost, api.PathSandboxSuspend, `{}`, coreCompatOwner, tc.status)
			var env struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal(body, &env); err != nil {
				t.Fatal(err)
			}
			if env.Code != tc.code || !strings.Contains(env.Message, tc.hint) {
				t.Errorf("code %q message %q, want %q containing %q", env.Code, env.Message, tc.code, tc.hint)
			}
		})
	}
	t.Run("invalid body", func(t *testing.T) {
		h := memAPIHandlers(t, &lifecycleCompatStore{}, db.MemorySettings{})
		memAPICall(t, ext, h.SuspendSandbox, "bbraftSuspendSandbox", http.MethodPost, api.PathSandboxSuspend, `{"memory":true}`, coreCompatOwner, 400)
	})
}

// fmtLockTimeout is the error of an accept whose wait for the sandbox lock ran
// out.
func fmtLockTimeout() error {
	return &pgconn.PgError{Code: "55P03", Message: "lock timeout"}
}

// memAPIKept is a kept snapshot's store view.
func memAPIKept() db.SandboxMemory {
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	return db.SandboxMemory{Snapshot: &db.MemorySnapshot{
		MemoryID: "mem_4k8m2p9q", State: db.MemoryKept, SizeBytes: new(int64(1 << 28)),
		CreatedAt: at, KeptAt: &at, ExpiresAt: at.Add(72 * time.Hour),
		// What a view must never show.
		NodeID: "node-secret-1", NodeKeyID: "key-id-secret",
	}}
}

// TestMemAPIGetViews: every shape of the read, with null members present as
// null and suspendedCommands an empty array, validated against the document;
// no node, no key id in the body.
func TestMemAPIGetViews(t *testing.T) {
	ext := memAPIExt(t)
	at := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	pending := memAPIKept()
	pending.Snapshot.State, pending.Snapshot.SizeBytes, pending.Snapshot.KeptAt = db.MemoryPending, nil, nil
	resuming := memAPIKept()
	resuming.Snapshot.State = db.MemoryResuming
	for _, tc := range []struct {
		name string
		view db.SandboxMemory
		want map[string]string // member → raw JSON prefix
	}{
		{"none", db.SandboxMemory{}, map[string]string{"memory": "null", "lastResume": "null", "refused": "null"}},
		{"pending", pending, map[string]string{"lastResume": "null", "refused": "null"}},
		{"kept", memAPIKept(), map[string]string{"lastResume": "null", "refused": "null"}},
		{"resuming", resuming, map[string]string{"refused": "null"}},
		{"refused suspend", db.SandboxMemory{Refused: "unsupported", RefusedDuring: "suspend", RefusedAt: &at},
			map[string]string{"memory": "null", "lastResume": "null"}},
		{"after a resume", db.SandboxMemory{RestoredFrom: "disk", Refused: "resources", RefusedDuring: "resume", RefusedAt: &at},
			map[string]string{"memory": "null"}},
		{"after a memory resume", db.SandboxMemory{RestoredFrom: "memory"}, map[string]string{"memory": "null", "refused": "null"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &lifecycleCompatStore{memory: func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return tc.view, nil }}
			h := memAPIHandlers(t, store, db.MemorySettings{})
			body := memAPICall(t, ext, h.GetSandboxMemory, "bbraftGetSandboxMemory", http.MethodGet, api.PathSandboxMemory, "", coreCompatOwner, 200)
			var raw map[string]jsontext.Value
			if err := json.Unmarshal(body, &raw); err != nil {
				t.Fatal(err)
			}
			for member, prefix := range tc.want {
				if got := string(raw[member]); got != prefix {
					t.Errorf("%s = %s, want %s", member, got, prefix)
				}
			}
			if got := string(raw["suspendedCommands"]); got != "[]" {
				t.Errorf("suspendedCommands = %s, want []", got)
			}
			for _, secret := range []string{"node-secret-1", "key-id-secret", "nodeId", "keySealed"} {
				if strings.Contains(string(body), secret) {
					t.Errorf("body shows %q: %s", secret, body)
				}
			}
		})
	}
}

// TestMemAPIKeyNeverShown: a store view planted with a known key never has it
// in the body, raw, hex or base64 (the view type carries no key; this proves
// the mapping adds none).
func TestMemAPIKeyNeverShown(t *testing.T) {
	ext := memAPIExt(t)
	key := []byte("0123456789abcdef0123456789abcdef")
	view := memAPIKept()
	view.Snapshot.NodeKeyID = string(key) // the only free-text fields a mapping could leak
	view.Snapshot.NodeID = hex.EncodeToString(key)
	store := &lifecycleCompatStore{memory: func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return view, nil }}
	h := memAPIHandlers(t, store, db.MemorySettings{})
	body := string(memAPICall(t, ext, h.GetSandboxMemory, "bbraftGetSandboxMemory", http.MethodGet, api.PathSandboxMemory, "", coreCompatOwner, 200))
	for _, form := range []string{string(key), hex.EncodeToString(key), base64.StdEncoding.EncodeToString(key), base64.RawURLEncoding.EncodeToString(key)} {
		if strings.Contains(body, form) {
			t.Errorf("body holds the key as %q", form)
		}
	}
}

// TestMemAPIDeleteAndErrors: the erase answers the view after it, an unknown
// sandbox is 404 on both memory routes and the suspend, a failure is a safe
// 500, a busy sandbox 503.
func TestMemAPIDeleteAndErrors(t *testing.T) {
	ext := memAPIExt(t)
	at := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)
	after := db.SandboxMemory{Refused: "erased", RefusedDuring: "erase", RefusedAt: &at}
	store := &lifecycleCompatStore{memErase: func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return after, nil }}
	h := memAPIHandlers(t, store, db.MemorySettings{})
	body := memAPICall(t, ext, h.DeleteSandboxMemory, "bbraftDeleteSandboxMemory", http.MethodDelete, api.PathSandboxMemory, "", coreCompatOwner, 200)
	var got api.SandboxMemoryResponse
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Memory != nil || got.Refused == nil || got.Refused.Reason != "erased" || got.Refused.During != "erase" {
		t.Errorf("erase answered %+v", got)
	}

	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"unknown", db.ErrNotFound, 404}, {"internal", errors.New("db down"), 500}, {"busy", fmtLockTimeout(), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &lifecycleCompatStore{
				memory:   func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return db.SandboxMemory{}, tc.err },
				memErase: func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return db.SandboxMemory{}, tc.err },
			}
			h := memAPIHandlers(t, store, db.MemorySettings{})
			if tc.status != 503 { // the read takes no lock the erase doesn't
				memAPICall(t, ext, h.GetSandboxMemory, "bbraftGetSandboxMemory", http.MethodGet, api.PathSandboxMemory, "", coreCompatOwner, tc.status)
			}
			memAPICall(t, ext, h.DeleteSandboxMemory, "bbraftDeleteSandboxMemory", http.MethodDelete, api.PathSandboxMemory, "", coreCompatOwner, tc.status)
		})
	}
}

// TestMemAPIRoutes: Register serves the three paths with their methods, and
// an unknown extension path is the mux's plain-text 404 with no envelope (what
// the CLI takes for a server without the route).
func TestMemAPIRoutes(t *testing.T) {
	mux := http.NewServeMux()
	api.Register(mux, memAPIHandlers(t, &lifecycleCompatStore{}, db.MemorySettings{}))
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/bbraft/sandboxes/" + memAPISandbox + "/suspend"},
		{http.MethodGet, "/api/bbraft/sandboxes/" + memAPISandbox + "/memory"},
		{http.MethodDelete, "/api/bbraft/sandboxes/" + memAPISandbox + "/memory"},
	} {
		recorder := coreCompatServe(mux.ServeHTTP, coreCompatRequest(tc.method, tc.path, "", coreCompatOwner))
		var env struct {
			Code string `json:"code"`
		}
		if recorder.Code != http.StatusNotFound || json.Unmarshal(recorder.Body.Bytes(), &env) != nil || env.Code != apierr.CodeNotFound {
			t.Errorf("%s %s: %d %q, want the handler's not_found envelope", tc.method, tc.path, recorder.Code, recorder.Body.String())
		}
	}
	plain := coreCompatServe(mux.ServeHTTP, coreCompatRequest(http.MethodPost, "/api/bbraft/sandboxes/"+memAPISandbox+"/nothing", "", coreCompatOwner))
	if plain.Code != http.StatusNotFound || json.Unmarshal(plain.Body.Bytes(), new(any)) == nil {
		t.Errorf("unknown path: %d %q, want a plain-text 404", plain.Code, plain.Body.String())
	}
}
