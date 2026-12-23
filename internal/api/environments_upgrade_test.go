package api_test

// The upgrade route (environments_upgrade.go): its body, its answers and what it
// hands to the runner. No database: a fake runner stands in.

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// envUpgradeFake is a runner that writes down its request and answers as told.
type envUpgradeFake struct {
	calls []db.UpgradeRequest
	res   envupgrade.Result
	err   error
	// canceled is true when the context of the last call was already done.
	canceled bool
	// acceptedThenFail makes the fake accept the work and then fail with err.
	acceptedThenFail bool
}

func (f *envUpgradeFake) Run(ctx context.Context, req db.UpgradeRequest, accepted func(db.UpgradeAccepted)) (envupgrade.Result, error) {
	f.calls = append(f.calls, req)
	if accepted != nil && f.err == nil || f.acceptedThenFail && accepted != nil {
		accepted(db.UpgradeAccepted{Target: f.res.Target})
	}
	f.canceled = ctx.Err() != nil
	return f.res, f.err
}

func envUpgradeAPI(t *testing.T, up api.EnvironmentUpgrader) (envAPI, *envFakeStore) {
	t.Helper()
	store := &envFakeStore{}
	logs := &bytes.Buffer{}
	handlers, err := api.NewEnvironmentHandlers(api.EnvironmentOptions{
		Store: store, Upgrader: up,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterEnvironments(mux, handlers)
	return envAPI{mux: mux, logs: logs}, store
}

// TestUpgradeRouteAnswer: the answer has the counts, their sum and the version,
// and validates against the document.
func TestUpgradeRouteAnswer(t *testing.T) {
	version := uuid.NewV7()
	fake := &envUpgradeFake{res: envupgrade.Result{Target: db.EnvironmentVersion{ID: version, Number: 4}, Live: 2, Stopped: 3, Failed: 1}}
	a, _ := envUpgradeAPI(t, fake)
	env := uuid.NewV7().String()
	rec := a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(env)+"/upgrade", "", http.StatusOK)
	body := rec.Body.String()
	for _, want := range []string{`"type":"environment.upgraded"`, `"success":true`, `"upgraded":5`, `"upgradedLive":2`, `"upgradedStopped":3`, `"failed":1`, `"latestVersionId":"` + version.String() + `"`} {
		if !strings.Contains(body, want) {
			t.Errorf("answer lacks %s: %s", want, body)
		}
	}
	if len(fake.calls) != 1 || fake.calls[0].AgentIDsGiven || fake.calls[0].Owner.String() != envTestOwnerA || fake.calls[0].Environment.String() != env {
		t.Fatalf("the runner got %+v", fake.calls)
	}
}

// TestUpgradeRouteBody: the optional body, case by case. A refusal never reaches
// the runner and never echoes what was sent.
func TestUpgradeRouteBody(t *testing.T) {
	valid := ids.Sandbox()
	many := make([]string, api.MaxUpgradeAgentIDs+1)
	for i := range many {
		many[i] = `"` + ids.Sandbox() + `"`
	}
	atLimit := strings.Join(many[:api.MaxUpgradeAgentIDs], ",")
	for _, c := range []struct {
		name, body string
		status     int
		given      bool
		count      int
	}{
		{"no body", "", http.StatusOK, false, 0},
		{"empty object", `{}`, http.StatusOK, false, 0},
		{"null list", `{"agentIds":null}`, http.StatusOK, false, 0},
		{"empty list selects nothing", `{"agentIds":[]}`, http.StatusOK, true, 0},
		{"one id", `{"agentIds":["` + valid + `"]}`, http.StatusOK, true, 1},
		{"1000 ids", `{"agentIds":[` + atLimit + `]}`, http.StatusOK, true, api.MaxUpgradeAgentIDs},
		{"1001 ids", `{"agentIds":[` + strings.Join(many, ",") + `]}`, http.StatusBadRequest, false, 0},
		{"not a list", `{"agentIds":"` + valid + `"}`, http.StatusBadRequest, false, 0},
		{"not an id", `{"agentIds":["../etc/passwd-planted"]}`, http.StatusBadRequest, false, 0},
		{"a number in the list", `{"agentIds":[1]}`, http.StatusBadRequest, false, 0},
		{"unknown member", `{"agentIds":[],"all":true}`, http.StatusBadRequest, false, 0},
		{"not an object", `[]`, http.StatusBadRequest, false, 0},
		{"not json", `not json`, http.StatusBadRequest, false, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			fake := &envUpgradeFake{}
			a, _ := envUpgradeAPI(t, fake)
			rec := a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", c.body, c.status)
			if c.status != http.StatusOK {
				envWantCode(t, rec, "invalid_json")
				if len(fake.calls) != 0 {
					t.Fatal("a refused request reached the runner")
				}
				if strings.Contains(rec.Body.String(), "passwd-planted") {
					t.Fatal("the refusal repeats the body")
				}
				return
			}
			if len(fake.calls) != 1 {
				t.Fatalf("%d calls", len(fake.calls))
			}
			got := fake.calls[0]
			if got.AgentIDsGiven != c.given || len(got.AgentIDs) != c.count {
				t.Fatalf("given %v with %d ids, want %v with %d", got.AgentIDsGiven, len(got.AgentIDs), c.given, c.count)
			}
		})
	}
}

// TestUpgradeRouteErrors: what the runner's errors become. An unknown, a deleted
// and a foreign sandbox id are the same 404 byte for byte, and so is an unknown
// environment; a lock timeout is the 503 the neighbours answer.
func TestUpgradeRouteErrors(t *testing.T) {
	run := func(err error, status int) *httptest.ResponseRecorder {
		a, _ := envUpgradeAPI(t, &envUpgradeFake{err: err})
		return a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", status)
	}
	unknown := run(db.ErrNotFound, http.StatusNotFound)
	agent := run(fmt.Errorf("accept: %w", db.ErrUnknownAgent), http.StatusNotFound)
	envWantCode(t, unknown, "not_found")
	if unknown.Body.String() == "" {
		t.Fatal("no body")
	}
	// requestId differs per request; the rest must not.
	strip := func(s string) string {
		_, rest, _ := strings.Cut(s, `"requestId"`)
		return strings.Replace(s, rest, "", 1)
	}
	if strip(unknown.Body.String()) != strip(agent.Body.String()) {
		t.Errorf("an unknown sandbox id answers differently from an unknown environment:\n%s\n%s", unknown.Body, agent.Body)
	}
	busy := run(fmt.Errorf("accept: %w", sandboxBusyPgError("55P03")), http.StatusServiceUnavailable)
	envWantCode(t, busy, "sandbox_busy")
	if busy.Header().Get("Retry-After") == "" {
		t.Error("no Retry-After on sandbox_busy")
	}
	other := run(fmt.Errorf("connection reset"), http.StatusInternalServerError)
	if strings.Contains(other.Body.String(), "connection reset") {
		t.Error("the answer repeats the store error")
	}
}

// TestUpgradeRouteNoRunner: without a runner the route does not exist for the
// caller. And the request that went away does not cancel the accepted work.
func TestUpgradeRouteNoRunner(t *testing.T) {
	a, _ := envUpgradeAPI(t, nil)
	a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", http.StatusNotFound)
}

func TestUpgradeRouteSurvivesTheClient(t *testing.T) {
	fake := &envUpgradeFake{}
	a, _ := envUpgradeAPI(t, fake)
	request := coreCompatRequest(http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", envTestOwnerA)
	ctx, cancel := context.WithCancel(request.Context()) // keeps the identity
	request = request.WithContext(ctx)
	cancel()
	snapshotCompatServe(a.mux, request)
	if len(fake.calls) != 1 || fake.canceled {
		t.Fatalf("calls %d, canceled %v: the client's going away must not cancel the accepted work", len(fake.calls), fake.canceled)
	}
}

// TestUpgradeRouteOtherAccount: the owner of the request is the caller's, and an
// unauthenticated request is 401 before anything.
func TestUpgradeRouteOtherAccount(t *testing.T) {
	fake := &envUpgradeFake{}
	a, _ := envUpgradeAPI(t, fake)
	request := coreCompatRequest(http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", "")
	rec := snapshotCompatServe(a.mux, request)
	if rec.Code != http.StatusUnauthorized || len(fake.calls) != 0 {
		t.Fatalf("status %d, %d calls", rec.Code, len(fake.calls))
	}
	a.call(t, envTestOwnerB, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", http.StatusOK)
	if fake.calls[0].Owner.String() != envTestOwnerB {
		t.Fatalf("the runner got owner %s", fake.calls[0].Owner)
	}
}

// TestUpgradeRouteAuditsAcceptedWork: the record of the change is written when the
// work is accepted, so it exists when the wait or the count fails afterwards.
func TestUpgradeRouteAuditsAcceptedWork(t *testing.T) {
	fake := &envUpgradeFake{err: fmt.Errorf("count: connection reset"), acceptedThenFail: true,
		res: envupgrade.Result{Target: db.EnvironmentVersion{ID: uuid.NewV7(), Number: 6}}}
	a, _ := envUpgradeAPI(t, fake)
	a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", http.StatusInternalServerError)
	if !strings.Contains(a.logs.String(), "environment.upgrade") {
		t.Fatalf("no audit record of the accepted work: %s", a.logs)
	}
	// A request that was refused before the accept leaves none.
	a, _ = envUpgradeAPI(t, &envUpgradeFake{err: db.ErrNotFound})
	a.call(t, envTestOwnerA, "upgradeEnvironment", http.MethodPost, envPath(uuid.NewV7().String())+"/upgrade", "", http.StatusNotFound)
	if strings.Contains(a.logs.String(), "environment.upgrade") {
		t.Fatalf("an audit record for work that was not accepted: %s", a.logs)
	}
}
