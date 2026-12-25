package api_test

// The organization routes and GET /limits per wallet, on the in-memory
// orgsFakeStore: shapes, error mapping, org key behavior, and every answer
// validated against api/bbraft-v1.yaml. The role rules and the SQL are
// PostgreSQL's (orgs_pg_test.go). They need no service. Helpers carry the
// orgsRoutes prefix.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// orgsRoutesQuota is a QuotaReader that records the wallets it was asked about.
type orgsRoutesQuota struct {
	mu    sync.Mutex
	asked []uuid.UUID
}

func (q *orgsRoutesQuota) QuotaUsage(_ context.Context, wallet uuid.UUID) (quota.Usage, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.asked = append(q.asked, wallet)
	return quotaCompatUnlimited(), nil
}

// orgsRoutesWorld is a person alice with a few orgs, and a mux of the org
// routes and /limits.
type orgsRoutesWorld struct {
	store *orgsFakeStore
	mux   *http.ServeMux
	quota *orgsRoutesQuota
	alice uuid.UUID
	bob   uuid.UUID
	// zeta is alice's, listed after acme; acme she administers; owned she owns.
	acme, zeta, owned uuid.UUID
	frozen            uuid.UUID
	foreign           uuid.UUID
}

func orgsRoutesNewWorld(t *testing.T) *orgsRoutesWorld {
	t.Helper()
	store := orgsFakeNew()
	w := &orgsRoutesWorld{store: store, mux: http.NewServeMux(), quota: &orgsRoutesQuota{}}
	w.alice, w.bob = store.person("alice"), store.person("bob")
	w.zeta = store.org("zeta", map[uuid.UUID]db.OrgRole{w.alice: db.OrgMember, w.bob: db.OrgOwner})
	w.acme = store.org("Acme", map[uuid.UUID]db.OrgRole{w.alice: db.OrgAdmin, w.bob: db.OrgOwner, store.person("carol"): db.OrgMember})
	w.owned = store.org("Mine", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
	w.frozen = store.org("Frozen", map[uuid.UUID]db.OrgRole{w.alice: db.OrgMember})
	now := time.Now()
	store.orgs[w.frozen].SuspendedAt = &now
	w.foreign = store.org("Foreign", map[uuid.UUID]db.OrgRole{w.bob: db.OrgOwner})

	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	handlers, err := api.NewOrgHandlers(api.OrgOptions{Store: store, Wallets: wallets})
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterOrgs(w.mux, handlers)
	limits, err := api.NewLimits(api.LimitsOptions{Store: w.quota, Wallets: wallets})
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterLimits(w.mux, limits)
	return w
}

// do serves one request of identity.
func (w *orgsRoutesWorld) do(method, target, body string, identity auth.Identity, headers ...string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i+1 < len(headers); i += 2 {
		request.Header.Set(headers[i], headers[i+1])
	}
	if identity.Owner != "" {
		request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	}
	recorder := httptest.NewRecorder()
	w.mux.ServeHTTP(recorder, request)
	return recorder
}

// as is the identity of a person's personal key.
func orgsRoutesAs(person uuid.UUID) auth.Identity { return auth.Identity{Owner: person.String()} }

// orgsRoutesKey is the identity of an org key made by person for org.
func orgsRoutesKey(person, org uuid.UUID) auth.Identity {
	return auth.Identity{Owner: person.String(), OrgID: org.String()}
}

// orgsRoutesError decodes an error answer's code and message.
func orgsRoutesError(t *testing.T, recorder *httptest.ResponseRecorder) (string, string) {
	t.Helper()
	var body struct {
		OK      bool   `json:"ok"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %q: %v", recorder.Body.String(), err)
	}
	if body.OK {
		t.Fatalf("an error answer says ok: %s", recorder.Body.String())
	}
	return body.Code, body.Message
}

// orgsRoutesWant asserts the status and code of an error answer and that the
// answer validates against the v1 API document.
func orgsRoutesWant(t *testing.T, validators []*compat.Validator, operation string, recorder *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	coreCompatAssert(t, validators, operation, status, recorder)
	if got, message := orgsRoutesError(t, recorder); got != code {
		t.Fatalf("code = %q (%s), want %q", got, message, code)
	}
}

func TestOrgList(t *testing.T) {
	validators := coreCompatValidators(t)
	w := orgsRoutesNewWorld(t)

	t.Run("personal first, then the orgs by name", func(t *testing.T) {
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "listOrganizations", http.StatusOK, recorder)
		var got api.OrgListResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Type != api.TypeOrgList || got.ActiveWalletChosen {
			t.Fatalf("response = %+v, want org.list with the wallet not chosen", got)
		}
		want := []api.OrgInfo{
			{ID: w.alice.String(), Name: "alice", Type: "personal", Role: "owner", MemberCount: 1, Active: true},
			{ID: db.OrgWireID(w.acme), Name: "Acme", Type: "org", Role: "admin", MemberCount: 3},
			{ID: db.OrgWireID(w.frozen), Name: "Frozen", Type: "org", Role: "member", MemberCount: 1},
			{ID: db.OrgWireID(w.owned), Name: "Mine", Type: "org", Role: "owner", MemberCount: 1},
			{ID: db.OrgWireID(w.zeta), Name: "zeta", Type: "org", Role: "member", MemberCount: 2},
		}
		if !slices.Equal(got.Orgs, want) {
			t.Fatalf("orgs = %+v\nwant   %+v", got.Orgs, want)
		}
	})

	t.Run("the active org is the active row", func(t *testing.T) {
		if err := w.store.SetActiveWallet(t.Context(), w.alice, &w.acme); err != nil {
			t.Fatal(err)
		}
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "listOrganizations", http.StatusOK, recorder)
		var got api.OrgListResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if !got.ActiveWalletChosen {
			t.Error("activeWalletChosen is false after a choice")
		}
		var active []string
		for _, o := range got.Orgs {
			if o.Active {
				active = append(active, o.Name)
			}
		}
		if !slices.Equal(active, []string{"Acme"}) {
			t.Fatalf("active rows = %v, want only Acme", active)
		}
	})

	t.Run("an org key lists its own org and nothing else", func(t *testing.T) {
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesKey(w.alice, w.zeta))
		coreCompatAssert(t, validators, "listOrganizations", http.StatusOK, recorder)
		var got api.OrgListResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		want := []api.OrgInfo{{ID: db.OrgWireID(w.zeta), Name: "zeta", Type: "org", Role: "member", MemberCount: 2, Active: true}}
		if !slices.Equal(got.Orgs, want) || !got.ActiveWalletChosen {
			t.Fatalf("response = %+v, want only zeta, active, chosen", got)
		}
		if strings.Contains(recorder.Body.String(), "alice") || strings.Contains(recorder.Body.String(), w.alice.String()) {
			t.Error("an org key learned of the person's personal account")
		}
	})

	t.Run("an org key whose org its person left", func(t *testing.T) {
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesKey(w.alice, w.foreign))
		orgsRoutesWant(t, validators, "listOrganizations", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
	})

	t.Run("an org key with a malformed org", func(t *testing.T) {
		recorder := w.do(http.MethodGet, api.PathOrgs, "", auth.Identity{Owner: w.alice.String(), OrgID: "nope"})
		orgsRoutesWant(t, validators, "listOrganizations", recorder, http.StatusInternalServerError, apierr.CodeInternal)
	})

	t.Run("a person without orgs lists only themselves", func(t *testing.T) {
		loner := w.store.person("dave")
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesAs(loner))
		coreCompatAssert(t, validators, "listOrganizations", http.StatusOK, recorder)
		var got api.OrgListResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil || len(got.Orgs) != 1 || got.Orgs[0].Type != "personal" {
			t.Fatalf("response = %+v (%v)", got, err)
		}
	})

	t.Run("storage down", func(t *testing.T) {
		w.store.err = errors.New("dsn host=203.0.113.9 password=hunter2")
		defer func() { w.store.err = nil }()
		recorder := w.do(http.MethodGet, api.PathOrgs, "", orgsRoutesAs(w.alice))
		orgsRoutesWant(t, validators, "listOrganizations", recorder, http.StatusInternalServerError, apierr.CodeInternal)
		if strings.Contains(recorder.Body.String(), "hunter2") || strings.Contains(recorder.Body.String(), "203.0.113.9") {
			t.Error("the answer leaks the store error")
		}
	})

	t.Run("no identity", func(t *testing.T) {
		recorder := w.do(http.MethodGet, api.PathOrgs, "", auth.Identity{})
		if got, _ := orgsRoutesError(t, recorder); recorder.Code != http.StatusUnauthorized || got != apierr.CodeUnauthorized {
			t.Fatalf("status %d code %q, want 401 unauthorized", recorder.Code, got)
		}
	})
}

func TestOrgUpdate(t *testing.T) {
	validators := coreCompatValidators(t)
	w := orgsRoutesNewWorld(t)
	acme := db.OrgWireID(w.acme)

	t.Run("a rename and a default in one request", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/"+acme, `{"name":"Acme Robotics","newSandboxesPrivate":true}`, orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "updateOrganization", http.StatusOK, recorder)
		var got api.OrgUpdatedResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.Type != api.TypeOrgUpdated || !got.Success || got.Name == nil || *got.Name != "Acme Robotics" ||
			got.NewSandboxesPrivate == nil || !*got.NewSandboxesPrivate {
			t.Fatalf("response = %s", recorder.Body.String())
		}
		if org := w.store.orgs[w.acme]; org.Name != "Acme Robotics" || !org.NewSandboxesPrivate {
			t.Fatalf("stored org = %+v, want the change", org)
		}
	})

	t.Run("only the changed field is in the answer", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/Mine", `{"newSandboxesPrivate":false}`, orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "updateOrganization", http.StatusOK, recorder)
		var raw map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &raw); err != nil {
			t.Fatal(err)
		}
		if _, ok := raw["name"]; ok {
			t.Errorf("the answer names the org though the request did not change it: %s", recorder.Body.String())
		}
		if v, ok := raw["newSandboxesPrivate"]; !ok || v != false {
			t.Errorf("newSandboxesPrivate = %v, want false", v)
		}
	})

	t.Run("by name, in any case", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/MINE", `{"name":"Mine Two"}`, orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "updateOrganization", http.StatusOK, recorder)
		if w.store.orgs[w.owned].Name != "Mine Two" {
			t.Fatalf("name = %q, want it changed", w.store.orgs[w.owned].Name)
		}
		// The old name stops resolving.
		recorder = w.do(http.MethodPatch, "/api/v1/orgs/Mine", `{"name":"Again"}`, orgsRoutesAs(w.alice))
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
	})

	bad := []struct {
		name        string
		target      string
		body        string
		contentType string
		status      int
		code        string
	}{
		{"no body", acme, "", "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"null body", acme, `null`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"empty object", acme, `{}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"null name", acme, `{"name":null}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"null default", acme, `{"newSandboxesPrivate":null}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"name of the wrong type", acme, `{"name":5}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"default of the wrong type", acme, `{"newSandboxesPrivate":"yes"}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"unknown member", acme, `{"name":"x","plan":"pro"}`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"not json", acme, `{"name":`, "", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"the wrong media type", acme, `{"name":"x"}`, "text/plain", http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"the personal account is no org", "personal", `{"name":"x"}`, "", http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an unknown org", "nowhere", `{"name":"x"}`, "", http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an org of another person", db.OrgWireID(w.foreign), `{"name":"x"}`, "", http.StatusForbidden, apierr.CodeNotOrgMember},
		{"a suspended org", "Frozen", `{"newSandboxesPrivate":true}`, "", http.StatusForbidden, apierr.CodeOrgSuspended},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPatch, "/api/v1/orgs/"+tc.target, strings.NewReader(tc.body))
			if tc.contentType != "" {
				request.Header.Set("Content-Type", tc.contentType)
			} else if tc.body != "" {
				request.Header.Set("Content-Type", "application/json")
			}
			request = request.WithContext(auth.WithIdentity(request.Context(), orgsRoutesAs(w.alice)))
			recorder := httptest.NewRecorder()
			w.mux.ServeHTTP(recorder, request)
			orgsRoutesWant(t, validators, "updateOrganization", recorder, tc.status, tc.code)
		})
	}

	t.Run("a name two orgs share", func(t *testing.T) {
		w.store.org("Twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		w.store.org("twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/TWIN", `{"name":"x"}`, orgsRoutesAs(w.alice))
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusConflict, apierr.CodeAmbiguousOrg)
	})

	storeErrors := []struct {
		name   string
		body   string
		err    error
		status int
		code   string
		hint   string
	}{
		{"an invalid name", `{"name":"personal"}`, db.ErrInvalidOrgName, http.StatusBadRequest, apierr.CodeInvalidName, ""},
		{"a member renaming", `{"name":"x"}`, db.ErrOrgRole, http.StatusForbidden, apierr.CodeForbidden, "owner of the organization"},
		{"a member setting the default", `{"newSandboxesPrivate":true}`, db.ErrOrgRole, http.StatusForbidden, apierr.CodeForbidden, "owner or an admin"},
		{"a person who left meanwhile", `{"name":"x"}`, db.ErrNotFound, http.StatusForbidden, apierr.CodeNotOrgMember, ""},
		{"an org suspended meanwhile", `{"name":"x"}`, db.ErrOrgSuspended, http.StatusForbidden, apierr.CodeOrgSuspended, ""},
		{"a storage failure", `{"name":"x"}`, errors.New("dsn host=203.0.113.9 password=hunter2"), http.StatusInternalServerError, apierr.CodeInternal, ""},
	}
	for _, tc := range storeErrors {
		t.Run(tc.name, func(t *testing.T) {
			w.store.updateErr = tc.err
			defer func() { w.store.updateErr = nil }()
			recorder := w.do(http.MethodPatch, "/api/v1/orgs/"+acme, tc.body, orgsRoutesAs(w.alice))
			orgsRoutesWant(t, validators, "updateOrganization", recorder, tc.status, tc.code)
			if _, message := orgsRoutesError(t, recorder); !strings.Contains(message, tc.hint) || strings.Contains(message, "hunter2") {
				t.Fatalf("message = %q, want it to hold %q and no store text", message, tc.hint)
			}
		})
	}

	t.Run("an org key is refused", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/"+acme, `{"name":"x"}`, orgsRoutesKey(w.alice, w.acme))
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden)
	})
	t.Run("no identity", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, "/api/v1/orgs/"+acme, `{"name":"x"}`, auth.Identity{})
		if got, _ := orgsRoutesError(t, recorder); recorder.Code != http.StatusUnauthorized || got != apierr.CodeUnauthorized {
			t.Fatalf("status %d code %q, want 401 unauthorized", recorder.Code, got)
		}
	})
}

func TestOrgSetActive(t *testing.T) {
	validators := coreCompatValidators(t)
	w := orgsRoutesNewWorld(t)

	good := []struct {
		name   string
		body   string
		wantID string
		want   string
		typ    string
		active *uuid.UUID
	}{
		{"an id", `{"org":"` + db.OrgWireID(w.acme) + `"}`, db.OrgWireID(w.acme), "Acme", "org", &w.acme},
		{"a name in another case", `{"org":"ZETA"}`, db.OrgWireID(w.zeta), "zeta", "org", &w.zeta},
		{"personal", `{"org":"personal"}`, w.alice.String(), "alice", "personal", nil},
		{"personal in capitals", `{"org":"PERSONAL"}`, w.alice.String(), "alice", "personal", nil},
		{"the person's own id", `{"org":"` + w.alice.String() + `"}`, w.alice.String(), "alice", "personal", nil},
		{"null", `{"org":null}`, w.alice.String(), "alice", "personal", nil},
	}
	for _, tc := range good {
		t.Run(tc.name, func(t *testing.T) {
			// Start from another org, so the call is seen to change it.
			if err := w.store.SetActiveWallet(t.Context(), w.alice, &w.owned); err != nil {
				t.Fatal(err)
			}
			recorder := w.do(http.MethodPatch, api.PathOrgsActive, tc.body, orgsRoutesAs(w.alice))
			coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
			var got api.OrgActiveResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.Type != api.TypeOrgActiveUpdated || got.Active != (api.ActiveOrg{ID: tc.wantID, Name: tc.want, Type: tc.typ}) {
				t.Fatalf("response = %s", recorder.Body.String())
			}
			person := w.store.people[w.alice]
			if !person.ActiveWalletChosen || (tc.active == nil) != (person.ActiveOrgID == nil) || (tc.active != nil && *person.ActiveOrgID != *tc.active) {
				t.Fatalf("stored active org = %v (chosen %v), want %v", person.ActiveOrgID, person.ActiveWalletChosen, tc.active)
			}
		})
	}

	bad := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"no body", ``, http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"no member", `{}`, http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"an empty string", `{"org":""}`, http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"a number", `{"org":5}`, http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"an unknown member", `{"org":"Acme","extra":true}`, http.StatusBadRequest, apierr.CodeInvalidJSON},
		{"an unknown org", `{"org":"nowhere"}`, http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an org of another person", `{"org":"` + db.OrgWireID(w.foreign) + `"}`, http.StatusForbidden, apierr.CodeNotOrgMember},
		{"a suspended org", `{"org":"Frozen"}`, http.StatusForbidden, apierr.CodeOrgSuspended},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			before := *w.store.people[w.alice]
			recorder := w.do(http.MethodPatch, api.PathOrgsActive, tc.body, orgsRoutesAs(w.alice))
			orgsRoutesWant(t, validators, "setActiveOrganization", recorder, tc.status, tc.code)
			if after := *w.store.people[w.alice]; after.ActiveOrgID != before.ActiveOrgID || after.ActiveWalletChosen != before.ActiveWalletChosen {
				t.Fatalf("a refused request changed the active wallet: %+v -> %+v", before, after)
			}
		})
	}

	t.Run("a name two orgs share", func(t *testing.T) {
		w.store.org("Twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		w.store.org("twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		recorder := w.do(http.MethodPatch, api.PathOrgsActive, `{"org":"twin"}`, orgsRoutesAs(w.alice))
		orgsRoutesWant(t, validators, "setActiveOrganization", recorder, http.StatusConflict, apierr.CodeAmbiguousOrg)
	})
	t.Run("the literal path wins over an org named active", func(t *testing.T) {
		w.store.org("active", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		recorder := w.do(http.MethodPatch, api.PathOrgsActive, `{"org":"personal"}`, orgsRoutesAs(w.alice))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
	})
	t.Run("the store refuses", func(t *testing.T) {
		for name, tc := range map[string]struct {
			err    error
			status int
			code   string
		}{
			"left meanwhile":      {db.ErrNotFound, http.StatusForbidden, apierr.CodeNotOrgMember},
			"suspended meanwhile": {db.ErrOrgSuspended, http.StatusForbidden, apierr.CodeOrgSuspended},
			"storage":             {errors.New("dsn host=203.0.113.9"), http.StatusInternalServerError, apierr.CodeInternal},
		} {
			w.store.updateErr = tc.err
			recorder := w.do(http.MethodPatch, api.PathOrgsActive, `{"org":"Acme"}`, orgsRoutesAs(w.alice))
			orgsRoutesWant(t, validators, "setActiveOrganization", recorder, tc.status, tc.code)
			if strings.Contains(recorder.Body.String(), "203.0.113.9") {
				t.Errorf("%s: the answer leaks the store error", name)
			}
		}
		w.store.updateErr = nil
	})
	t.Run("an org key is refused", func(t *testing.T) {
		recorder := w.do(http.MethodPatch, api.PathOrgsActive, `{"org":"personal"}`, orgsRoutesKey(w.alice, w.acme))
		orgsRoutesWant(t, validators, "setActiveOrganization", recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden)
	})
}

// TestLimitsWallet proves GET /limits reports the wallet the request names or
// the person has active, and that teamId and teamRole appear only for an org.
func TestLimitsWallet(t *testing.T) {
	validators := coreCompatValidators(t)
	w := orgsRoutesNewWorld(t)
	acme := db.OrgWireID(w.acme)

	// get serves GET /limits and returns the wallet the usage was read for.
	get := func(t *testing.T, identity auth.Identity, target string, headers ...string) (*httptest.ResponseRecorder, map[string]any, uuid.UUID) {
		t.Helper()
		w.quota.asked = nil
		recorder := w.do(http.MethodGet, target, "", identity, headers...)
		var raw map[string]any
		_ = json.Unmarshal(recorder.Body.Bytes(), &raw) // an error answer decodes too
		var asked uuid.UUID
		if len(w.quota.asked) == 1 {
			asked = w.quota.asked[0]
		}
		return recorder, raw, asked
	}

	t.Run("personal: no team members", func(t *testing.T) {
		recorder, raw, asked := get(t, orgsRoutesAs(w.alice), api.PathLimits)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		if asked != w.alice {
			t.Fatalf("usage read for %v, want alice's own account %v", asked, w.alice)
		}
		for _, member := range []string{"teamId", "teamRole"} {
			if _, ok := raw[member]; ok {
				t.Errorf("a personal answer carries %s: %s", member, recorder.Body.String())
			}
		}
	})

	t.Run("naming an org", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			target  string
			headers []string
			org     uuid.UUID
			role    string
		}{
			{"org by id", api.PathLimits + "?org=" + acme, nil, w.acme, "admin"},
			{"org by name", api.PathLimits + "?org=acme", nil, w.acme, "admin"},
			{"teamId by id", api.PathLimits + "?teamId=" + acme, nil, w.acme, "admin"},
			{"teamId wins over org", api.PathLimits + "?org=zeta&teamId=" + acme, nil, w.acme, "admin"},
			{"teamId wins over org in the other order", api.PathLimits + "?teamId=" + acme + "&org=zeta", nil, w.acme, "admin"},
			{"the header", api.PathLimits, []string{api.OrgHeader, "zeta"}, w.zeta, "member"},
			{"the query beats the header", api.PathLimits + "?org=Mine", []string{api.OrgHeader, "zeta"}, w.owned, "owner"},
			{"a blank query is no name", api.PathLimits + "?org=%20&teamId=", []string{api.OrgHeader, "zeta"}, w.zeta, "member"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				recorder, raw, asked := get(t, orgsRoutesAs(w.alice), tc.target, tc.headers...)
				coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
				if asked != tc.org || raw["teamId"] != db.OrgWireID(tc.org) || raw["teamRole"] != tc.role {
					t.Fatalf("usage read for %v, teamId %v, teamRole %v; want %v, %s, %s", asked, raw["teamId"], raw["teamRole"], tc.org, db.OrgWireID(tc.org), tc.role)
				}
			})
		}
	})

	t.Run("the active wallet, and personal over it", func(t *testing.T) {
		if err := w.store.SetActiveWallet(t.Context(), w.alice, &w.owned); err != nil {
			t.Fatal(err)
		}
		recorder, raw, asked := get(t, orgsRoutesAs(w.alice), api.PathLimits)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		if asked != w.owned || raw["teamId"] != db.OrgWireID(w.owned) || raw["teamRole"] != "owner" {
			t.Fatalf("active org: usage for %v, %v/%v", asked, raw["teamId"], raw["teamRole"])
		}
		recorder, raw, asked = get(t, orgsRoutesAs(w.alice), api.PathLimits+"?org=personal")
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		if asked != w.alice || raw["teamId"] != nil || raw["teamRole"] != nil {
			t.Fatalf("personal over the active org: usage for %v, %v/%v", asked, raw["teamId"], raw["teamRole"])
		}
	})

	errorsTable := []struct {
		name   string
		target string
		status int
		code   string
	}{
		{"an unknown org", api.PathLimits + "?org=nowhere", http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an org of another person", api.PathLimits + "?teamId=" + db.OrgWireID(w.foreign), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"a suspended org", api.PathLimits + "?org=Frozen", http.StatusForbidden, apierr.CodeOrgSuspended},
		{"a malformed query", api.PathLimits + "?org=%zz", http.StatusBadRequest, apierr.CodeInvalidQuery},
	}
	for _, tc := range errorsTable {
		t.Run(tc.name, func(t *testing.T) {
			recorder, _, asked := get(t, orgsRoutesAs(w.alice), tc.target)
			orgsRoutesWant(t, validators, "limits", recorder, tc.status, tc.code)
			if asked != uuid.Nil() {
				t.Fatalf("usage was read for %v after a refusal", asked)
			}
		})
	}
	t.Run("a name two orgs share", func(t *testing.T) {
		w.store.org("Twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		w.store.org("twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
		recorder, _, _ := get(t, orgsRoutesAs(w.alice), api.PathLimits+"?org=twin")
		orgsRoutesWant(t, validators, "limits", recorder, http.StatusConflict, apierr.CodeAmbiguousOrg)
	})

	t.Run("an org key", func(t *testing.T) {
		key := orgsRoutesKey(w.alice, w.zeta)
		recorder, raw, asked := get(t, key, api.PathLimits)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		if asked != w.zeta || raw["teamId"] != db.OrgWireID(w.zeta) || raw["teamRole"] != "member" {
			t.Fatalf("key's org: usage for %v, %v/%v", asked, raw["teamId"], raw["teamRole"])
		}
		for _, target := range []string{api.PathLimits + "?org=Acme", api.PathLimits + "?org=personal", api.PathLimits + "?teamId=" + w.alice.String()} {
			recorder, _, asked := get(t, key, target)
			orgsRoutesWant(t, validators, "limits", recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgMismatch)
			if asked != uuid.Nil() {
				t.Errorf("%s: usage was read for %v after a mismatch", target, asked)
			}
		}
	})
}
