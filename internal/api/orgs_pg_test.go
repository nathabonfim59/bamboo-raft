package api_test

// The organization routes and GET /limits per wallet against PostgreSQL,
// through the real mux and the real store: the role rules, names across
// tenants, the active wallet and its reset, suspension, org keys. Every answer
// is validated against api/bbraft-v1.yaml. They skip without
// BBRAFT_TEST_DATABASE_URL. Helpers carry the orgsPG prefix.

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// orgsPG is a store with the org routes and /limits mounted.
type orgsPG struct {
	t     *testing.T
	store *db.Store
	mux   *http.ServeMux
}

func orgsPGNew(t *testing.T) *orgsPG {
	t.Helper()
	store := dbtest.Open(t)
	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	orgs, err := api.NewOrgHandlers(api.OrgOptions{Store: store, Wallets: wallets})
	if err != nil {
		t.Fatal(err)
	}
	limits, err := api.NewLimits(api.LimitsOptions{Store: store, Wallets: wallets})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterOrgs(mux, orgs)
	api.RegisterLimits(mux, limits)
	return &orgsPG{t: t, store: store, mux: mux}
}

// person makes a personal account named name.
func (h *orgsPG) person(name string) uuid.UUID {
	h.t.Helper()
	account, err := h.store.EnsureAccount(h.t.Context(), name)
	if err != nil {
		h.t.Fatalf("ensure %s: %v", name, err)
	}
	return account.ID
}

// org makes an org named name owned by creator, with the given other members.
func (h *orgsPG) org(name string, creator uuid.UUID, others map[uuid.UUID]db.OrgRole) uuid.UUID {
	h.t.Helper()
	org, err := h.store.CreateOrg(h.t.Context(), creator, name)
	if err != nil {
		h.t.Fatalf("create org %s: %v", name, err)
	}
	for person, role := range others {
		if err := h.store.AddMember(h.t.Context(), org.ID, person, role); err != nil {
			h.t.Fatalf("add member: %v", err)
		}
	}
	return org.ID
}

func (h *orgsPG) do(method, target, body string, identity auth.Identity) *httptest.ResponseRecorder {
	h.t.Helper()
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, request)
	return recorder
}

// list is the GET /orgs answer for identity.
func (h *orgsPG) list(identity auth.Identity) api.OrgListResponse {
	h.t.Helper()
	recorder := h.do(http.MethodGet, api.PathOrgs, "", identity)
	coreCompatAssert(h.t, coreCompatValidators(h.t), "listOrganizations", http.StatusOK, recorder)
	var got api.OrgListResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		h.t.Fatal(err)
	}
	return got
}

func TestOrgRoutesPostgres(t *testing.T) {
	validators := coreCompatValidators(t)
	h := orgsPGNew(t)
	alice, bob, carol := h.person("alice"), h.person("bob"), h.person("carol")
	acme := h.org("Acme", alice, map[uuid.UUID]db.OrgRole{bob: db.OrgAdmin, carol: db.OrgMember})
	acmeID := db.OrgWireID(acme)
	as := func(person uuid.UUID) auth.Identity { return auth.Identity{Owner: person.String()} }

	t.Run("the role matrix", func(t *testing.T) {
		tests := []struct {
			name   string
			person uuid.UUID
			body   string
			status int
			code   string
		}{
			{"the owner renames", alice, `{"name":"Acme Corp"}`, http.StatusOK, ""},
			{"an admin renames", bob, `{"name":"Hijacked"}`, http.StatusForbidden, apierr.CodeForbidden},
			{"a member renames", carol, `{"name":"Hijacked"}`, http.StatusForbidden, apierr.CodeForbidden},
			{"the owner sets the default", alice, `{"newSandboxesPrivate":true}`, http.StatusOK, ""},
			{"an admin sets the default", bob, `{"newSandboxesPrivate":false}`, http.StatusOK, ""},
			{"a member sets the default", carol, `{"newSandboxesPrivate":true}`, http.StatusForbidden, apierr.CodeForbidden},
			{"an admin does both", bob, `{"name":"Hijacked","newSandboxesPrivate":true}`, http.StatusForbidden, apierr.CodeForbidden},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				recorder := h.do(http.MethodPatch, "/api/v1/orgs/"+acmeID, tc.body, as(tc.person))
				if tc.code != "" {
					orgsRoutesWant(t, validators, "updateOrganization", recorder, tc.status, tc.code)
					return
				}
				coreCompatAssert(t, validators, "updateOrganization", tc.status, recorder)
			})
		}
		// A refused request left nothing behind: not the name, not the half
		// of the patch the role could have made.
		m, err := h.store.PersonOrg(t.Context(), alice, acme)
		if err != nil {
			t.Fatal(err)
		}
		if m.Name != "Acme Corp" || m.NewSandboxesPrivate {
			t.Fatalf("org = %+v, want Acme Corp with the default off (the admin's last change)", m.Org)
		}
	})

	t.Run("names", func(t *testing.T) {
		for _, tc := range []struct {
			name, value string
			status      int
			code        string
		}{
			{"padded is trimmed", "  Padded  ", http.StatusOK, ""},
			{"80 characters", strings.Repeat("é", 80), http.StatusOK, ""},
			{"81 characters", strings.Repeat("é", 81), http.StatusBadRequest, apierr.CodeInvalidName},
			{"blank", "   ", http.StatusBadRequest, apierr.CodeInvalidName},
			{"personal", "Personal", http.StatusBadRequest, apierr.CodeInvalidName},
			{"an org id", db.OrgWireID(uuid.NewV7()), http.StatusBadRequest, apierr.CodeInvalidName},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body, err := json.Marshal(map[string]string{"name": tc.value})
				if err != nil {
					t.Fatal(err)
				}
				recorder := h.do(http.MethodPatch, "/api/v1/orgs/"+acmeID, string(body), as(alice))
				if tc.code != "" {
					orgsRoutesWant(t, validators, "updateOrganization", recorder, tc.status, tc.code)
					return
				}
				coreCompatAssert(t, validators, "updateOrganization", tc.status, recorder)
				var got api.OrgUpdatedResponse
				if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil || got.Name == nil || *got.Name != strings.TrimSpace(tc.value) {
					t.Fatalf("response = %s (%v), want the trimmed name", recorder.Body.String(), err)
				}
			})
		}
	})

	t.Run("the old name stops resolving", func(t *testing.T) {
		recorder := h.do(http.MethodPatch, "/api/v1/orgs/"+acmeID, `{"name":"Renamed"}`, as(alice))
		coreCompatAssert(t, validators, "updateOrganization", http.StatusOK, recorder)
		recorder = h.do(http.MethodPatch, "/api/v1/orgs/Padded", `{"name":"Again"}`, as(alice))
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
		recorder = h.do(http.MethodPatch, "/api/v1/orgs/RENAMED", `{"newSandboxesPrivate":true}`, as(alice))
		coreCompatAssert(t, validators, "updateOrganization", http.StatusOK, recorder)
	})

	t.Run("a person cannot touch an org they are not in", func(t *testing.T) {
		stranger := h.person("stranger")
		for _, target := range []string{acmeID, "Renamed"} {
			recorder := h.do(http.MethodPatch, "/api/v1/orgs/"+target, `{"name":"Mine now"}`, as(stranger))
			orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
		}
		recorder := h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"`+acmeID+`"}`, as(stranger))
		orgsRoutesWant(t, validators, "setActiveOrganization", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
		recorder = h.do(http.MethodGet, api.PathLimits+"?org="+acmeID, "", as(stranger))
		orgsRoutesWant(t, validators, "limits", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
	})

	t.Run("one name across tenants and within one", func(t *testing.T) {
		dave := h.person("dave")
		// Another tenant's org of that name, then alice's, alone so far.
		h.org("Shared", dave, nil)
		first := h.org("Shared", alice, nil)
		recorder := h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"shared"}`, as(alice))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
		var got api.OrgActiveResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil || got.Active.ID != db.OrgWireID(first) {
			t.Fatalf("response = %s (%v), want alice's org of that name and not dave's", recorder.Body.String(), err)
		}
		second := h.org("SHARED", alice, nil)
		recorder = h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"shared"}`, as(alice))
		orgsRoutesWant(t, validators, "setActiveOrganization", recorder, http.StatusConflict, apierr.CodeAmbiguousOrg)
		recorder = h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"`+db.OrgWireID(second)+`"}`, as(alice))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
	})

	t.Run("the active wallet and leaving the org", func(t *testing.T) {
		erin := h.person("erin")
		club := h.org("Club", alice, map[uuid.UUID]db.OrgRole{erin: db.OrgMember})
		before := h.list(as(erin))
		if before.ActiveWalletChosen || !before.Orgs[0].Active || before.Orgs[0].Type != "personal" || before.Orgs[0].Name != "erin" {
			t.Fatalf("a new person's list = %+v, want personal active and no choice yet", before)
		}
		recorder := h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"club"}`, as(erin))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
		after := h.list(as(erin))
		var active []string
		for _, o := range after.Orgs {
			if o.Active {
				active = append(active, o.Name)
			}
		}
		if !after.ActiveWalletChosen || !slices.Equal(active, []string{"Club"}) {
			t.Fatalf("after choosing: %+v (active %v)", after, active)
		}
		// A request that names nothing is now the org's.
		recorder = h.do(http.MethodGet, api.PathLimits, "", as(erin))
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		var raw map[string]any
		if err := json.Unmarshal(recorder.Body.Bytes(), &raw); err != nil || raw["teamId"] != db.OrgWireID(club) || raw["teamRole"] != "member" {
			t.Fatalf("limits = %s (%v), want the org's with teamId and teamRole", recorder.Body.String(), err)
		}
		// Leaving puts the person back on their own account, never on an org
		// they can no longer see.
		if _, err := h.store.Pool().Exec(t.Context(), `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, club, erin); err != nil {
			t.Fatal(err)
		}
		left := h.list(as(erin))
		if !left.Orgs[0].Active || len(left.Orgs) != 1 {
			t.Fatalf("after leaving: %+v, want only the personal row, active", left)
		}
		recorder = h.do(http.MethodGet, api.PathLimits, "", as(erin))
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		raw = nil
		if err := json.Unmarshal(recorder.Body.Bytes(), &raw); err != nil || raw["teamId"] != nil {
			t.Fatalf("limits after leaving = %s (%v), want personal", recorder.Body.String(), err)
		}
	})

	t.Run("a suspended org", func(t *testing.T) {
		frank := h.person("frank")
		frozen := h.org("Frozen", frank, nil)
		recorder := h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"Frozen"}`, as(frank))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
		if _, err := h.store.Pool().Exec(t.Context(), `UPDATE accounts SET suspended_at = now() WHERE id = $1`, frozen); err != nil {
			t.Fatal(err)
		}
		for _, target := range []string{api.PathLimits, api.PathLimits + "?org=Frozen"} {
			recorder = h.do(http.MethodGet, target, "", as(frank))
			orgsRoutesWant(t, validators, "limits", recorder, http.StatusForbidden, apierr.CodeOrgSuspended)
		}
		recorder = h.do(http.MethodPatch, "/api/v1/orgs/Frozen", `{"newSandboxesPrivate":true}`, as(frank))
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeOrgSuspended)
		// The way out is the personal wallet, and it is still listed.
		recorder = h.do(http.MethodPatch, api.PathOrgsActive, `{"org":"personal"}`, as(frank))
		coreCompatAssert(t, validators, "setActiveOrganization", http.StatusOK, recorder)
		if listed := h.list(as(frank)); len(listed.Orgs) != 2 || listed.Orgs[1].Name != "Frozen" {
			t.Fatalf("list = %+v, want the suspended org still listed", listed)
		}
	})

	t.Run("an org key", func(t *testing.T) {
		key := auth.Identity{Owner: alice.String(), OrgID: acme.String()}
		listed := h.list(key)
		if len(listed.Orgs) != 1 || listed.Orgs[0].ID != acmeID || !listed.Orgs[0].Active || listed.Orgs[0].Role != "owner" {
			t.Fatalf("an org key's list = %+v, want only Acme", listed)
		}
		recorder := h.do(http.MethodGet, api.PathLimits, "", key)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		recorder = h.do(http.MethodGet, api.PathLimits+"?org=personal", "", key)
		orgsRoutesWant(t, validators, "limits", recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgMismatch)
		recorder = h.do(http.MethodPatch, "/api/v1/orgs/"+acmeID, `{"name":"Taken"}`, key)
		orgsRoutesWant(t, validators, "updateOrganization", recorder, http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden)
		// Its person left the org: the key's list is a refusal.
		if _, err := h.store.Pool().Exec(t.Context(), `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, acme, carol); err != nil {
			t.Fatal(err)
		}
		recorder = h.do(http.MethodGet, api.PathOrgs, "", auth.Identity{Owner: carol.String(), OrgID: acme.String()})
		orgsRoutesWant(t, validators, "listOrganizations", recorder, http.StatusForbidden, apierr.CodeNotOrgMember)
	})
}

// TestOrgListPostgres proves the list's order, member counts and the
// personal row against the real store: by name in any case, then by id.
func TestOrgListPostgres(t *testing.T) {
	h := orgsPGNew(t)
	alice, bob := h.person("alice"), h.person("bob")
	zed := h.org("zed", alice, map[uuid.UUID]db.OrgRole{bob: db.OrgMember})
	b := h.org("beta", alice, nil)
	a := h.org("Alpha", bob, map[uuid.UUID]db.OrgRole{alice: db.OrgAdmin})

	got := h.list(auth.Identity{Owner: alice.String()})
	want := []api.OrgInfo{
		{ID: alice.String(), Name: "alice", Type: "personal", Role: "owner", MemberCount: 1, Active: true},
		{ID: db.OrgWireID(a), Name: "Alpha", Type: "org", Role: "admin", MemberCount: 2},
		{ID: db.OrgWireID(b), Name: "beta", Type: "org", Role: "owner", MemberCount: 1},
		{ID: db.OrgWireID(zed), Name: "zed", Type: "org", Role: "owner", MemberCount: 2},
	}
	if !slices.Equal(got.Orgs, want) {
		t.Fatalf("orgs = %+v\nwant   %+v", got.Orgs, want)
	}
	// Bob's list holds his orgs and never alice's own.
	for _, o := range h.list(auth.Identity{Owner: bob.String()}).Orgs {
		if o.ID == db.OrgWireID(b) {
			t.Fatalf("bob sees %+v, an org he is not in", o)
		}
	}
}
