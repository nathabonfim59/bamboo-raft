package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// guestBusySandboxStore is the guest routes' store: Sandbox answers err when
// set, else a small sandbox.
type guestBusySandboxStore struct{ err error }

func (s guestBusySandboxStore) Sandbox(_ context.Context, owner uuid.UUID, id string) (db.Sandbox, error) {
	if s.err != nil {
		return db.Sandbox{}, s.err
	}
	return db.Sandbox{ID: id, OwnerID: owner, Desired: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}}, nil
}

func (guestBusySandboxStore) WakeAgentCommands(context.Context, uuid.UUID, string) (bool, error) {
	return false, nil
}

// guestBusyAgentsStore is the agents service's store; only the hello is
// reached, and it answers err.
type guestBusyAgentsStore struct {
	agents.Store
	err error
}

func (s guestBusyAgentsStore) ApplyAgentHello(context.Context, uuid.UUID, string, *agentwire.HelloRequest, time.Time) (db.AgentHelloResult, error) {
	return db.AgentHelloResult{}, s.err
}

// TestAgentGuestBusyIs503: a hello whose transaction met the sandbox's row
// held by other work (a lock or statement timeout of the database, in the
// sandbox read or in the hello itself) answers 503 sandbox_busy with
// Retry-After, as the extension document says, never 500. Any other failure
// stays 500.
func TestAgentGuestBusyIs503(t *testing.T) {
	ext := compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
	pg := func(code string) error {
		return fmt.Errorf("db: apply agent hello: %w", &pgconn.PgError{Code: code})
	}
	for _, tt := range []struct {
		name               string
		sandboxErr, setErr error
		want               int
	}{
		{"sandbox read: lock timeout", pg("55P03"), nil, http.StatusServiceUnavailable},
		{"sandbox read: statement timeout", pg("57014"), nil, http.StatusServiceUnavailable},
		{"hello: lock timeout", nil, pg("55P03"), http.StatusServiceUnavailable},
		{"hello: statement timeout", nil, pg("57014"), http.StatusServiceUnavailable},
		{"hello: anything else", nil, errors.New("db: apply agent hello: boom"), http.StatusInternalServerError},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service, err := agents.New(agents.Options{Store: guestBusyAgentsStore{err: tt.setErr}})
			if err != nil {
				t.Fatal(err)
			}
			h, err := NewAgentGuestHandlers(AgentGuestOptions{Service: service, Store: guestBusySandboxStore{err: tt.sandboxErr}})
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			RegisterAgentGuest(mux, h)
			owner := uuid.NewV7()
			sandbox := ids.Sandbox()
			boot := "boot-busy"
			raw, err := json.Marshal(agentwire.HelloRequest{
				BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort,
				Token:     "tok-" + boot + "-0123456789abcdefghijklmnopqrstuvwxyz",
				Harnesses: agentAPILoggedIn(),
			})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, strings.ReplaceAll(PathSandboxAgentHello, "{sandboxId}", sandbox), strings.NewReader(string(raw)))
			req.Header.Set("Content-Type", "application/json")
			req = req.WithContext(auth.WithIdentity(req.Context(), auth.Identity{Owner: owner.String(), KeyID: GuestCallKeyID}))
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tt.want {
				t.Fatalf("status %d, want %d: %s", rec.Code, tt.want, rec.Body.String())
			}
			if err := ext.Response("bbraftAgentHello", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
				t.Errorf("answer %d does not validate: %v", rec.Code, err)
			}
			if tt.want != http.StatusServiceUnavailable {
				return
			}
			if rec.Header().Get("Retry-After") == "" {
				t.Error("503 without Retry-After")
			}
			if !strings.Contains(rec.Body.String(), `"`+string(apierr.CodeSandboxBusy)+`"`) {
				t.Errorf("503 body %s lacks code %s", rec.Body.String(), apierr.CodeSandboxBusy)
			}
		})
	}
}

// agentAPILoggedIn is the harnesses of a fixture hello: every one installed and signed
// in inside the sandbox, the hello of a sandbox ready for every harness.
func agentAPILoggedIn() []agentwire.HarnessState {
	var out []agentwire.HarnessState
	for _, p := range agentwire.Providers() {
		out = append(out, agentwire.HarnessState{Provider: p, Installed: true, LocalLogin: true})
	}
	return out
}
