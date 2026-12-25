package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// fieldsTestStore adds what the access and include= members read to a store.
type fieldsTestStore struct {
	*coreFakeStore
	accounts  map[uuid.UUID]db.AccountLabel
	envs      map[uuid.UUID]db.EnvironmentLabel
	keys      map[uuid.UUID]db.APIKeyLabel
	variables map[string][]string
	fail      error
	reads     int      // of names, keys and variables
	asked     []string // sandbox ids whose variable names were read
}

func (s *fieldsTestStore) AccountLabels(context.Context, []uuid.UUID) (map[uuid.UUID]db.AccountLabel, error) {
	s.reads++
	return s.accounts, s.fail
}

func (s *fieldsTestStore) EnvironmentLabels(context.Context, uuid.UUID, []uuid.UUID) (map[uuid.UUID]db.EnvironmentLabel, error) {
	return s.envs, nil
}

func (s *fieldsTestStore) APIKeyLabels(context.Context, []uuid.UUID) (map[uuid.UUID]db.APIKeyLabel, error) {
	s.reads++
	return s.keys, nil
}

// SandboxVariableNames answers like the store: the names of the sandboxes asked
// for, and no entry for another; asked records every id it was asked for.
func (s *fieldsTestStore) SandboxVariableNames(_ context.Context, _ uuid.UUID, ids []string) (map[string][]string, error) {
	s.reads++
	s.asked = append(s.asked, ids...)
	out := map[string][]string{}
	for _, id := range ids {
		if names, ok := s.variables[id]; ok {
			out[id] = names
		}
	}
	return out, nil
}

// fieldsTestRow is a sandbox of creator in wallet.
func fieldsTestRow(id string, wallet, creator uuid.UUID, visibility db.SandboxVisibility) db.Sandbox {
	row := forkReadySource(wallet)
	row.ID, row.CreatedBy, row.Visibility = id, creator, visibility
	return row
}

// fieldsTestServe serves the list, or one sandbox with id, to person in wallet.
func fieldsTestServe(t *testing.T, store *fieldsTestStore, wallet, person uuid.UUID, id, query string) *httptest.ResponseRecorder {
	t.Helper()
	handlers := coreTestHandlers(t, store, &coreFakeAdmission{})
	target, handler := PathSandboxes, handlers.ListSandboxes
	if id != "" {
		target, handler = PathSandbox, handlers.GetSandbox
	}
	request := withEffectiveOwner(coreTestRequest(http.MethodGet, target+query, nil, person), person, wallet, nil)
	request.SetPathValue(ParamSandboxID, id)
	return coreServe(handler, request)
}

// fieldsTestStoreOf answers rows to the list and to a get.
func fieldsTestStoreOf(rows ...db.Sandbox) *fieldsTestStore {
	return &fieldsTestStore{coreFakeStore: &coreFakeStore{
		list: func(context.Context, db.SandboxListQuery) ([]db.Sandbox, *db.PageCursor, error) {
			return rows, nil, nil
		},
		sandbox: func(_ context.Context, _ uuid.UUID, id string) (db.Sandbox, error) {
			return rows[slices.IndexFunc(rows, func(r db.Sandbox) bool { return r.ID == id })], nil
		},
	}}
}

// TestSandboxAccessFields: whose a sandbox is and what the caller may do with
// it, on the list and the get, with one read of names for a whole list.
func TestSandboxAccessFields(t *testing.T) {
	person, mate, org := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	holding := fieldsTestRow("bx_23456785", org, mate, db.VisibilityShared)
	holding.HoldsCreatorLogins, holding.WipePending = true, true
	rows := []db.Sandbox{
		fieldsTestRow("bx_23456782", org, person, db.VisibilityPrivate),
		fieldsTestRow("bx_23456783", org, mate, db.VisibilityShared),
		fieldsTestRow("bx_23456784", org, mate, db.VisibilityPrivate),
		holding,
		// A row of the org without a visibility: private, like the access step.
		fieldsTestRow("bx_23456786", org, mate, ""),
	}
	accounts := map[uuid.UUID]db.AccountLabel{person: {Name: "ana"}, mate: {Name: "bo"}, org: {Name: "Acme", Org: true}}
	team := map[string]any{"id": db.OrgWireID(org), "name": "Acme"}
	want := map[string]map[string]any{
		"bx_23456782": {"access": "owner", "visibility": "private", "createdBy": "ana", "createdById": person.String()},
		"bx_23456783": {"access": "use", "visibility": "shared", "createdBy": "bo", "createdById": mate.String()},
		"bx_23456784": {"access": "view", "visibility": "private", "createdBy": "bo", "createdById": mate.String()},
		"bx_23456785": {"access": "view", "visibility": "private", "createdBy": "bo", "createdById": mate.String(), "holdsCreatorLogins": true, "wipePendingUntilRestart": true},
		"bx_23456786": {"access": "view", "visibility": "private", "createdBy": "bo", "createdById": mate.String()},
	}
	check := func(t *testing.T, got map[string]any) {
		t.Helper()
		expected := map[string]any{"team": team, "holdsCreatorLogins": false, "wipePendingUntilRestart": false}
		for member, value := range want[got["id"].(string)] {
			expected[member] = value
		}
		for member, value := range expected {
			if !reflect.DeepEqual(got[member], value) {
				t.Errorf("%s: %s = %v, want %v", got["id"], member, got[member], value)
			}
		}
		for _, member := range []string{"createdByApiKey", "environmentId", "madePrivate", "variables"} {
			if value, ok := got[member]; ok {
				t.Errorf("%s: %s = %v without include=", got["id"], member, value)
			}
		}
	}

	store := fieldsTestStoreOf(rows...)
	store.accounts = accounts
	validator := compat.Load(t)
	recorder := fieldsTestServe(t, store, org, person, "", "")
	if err := validator.Response("sandboxes", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Fatal(err)
	}
	var list struct {
		Sandboxes []map[string]any `json:"sandboxes"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil || len(list.Sandboxes) != len(rows) {
		t.Fatalf("list = %d %v: %s", recorder.Code, err, recorder.Body)
	}
	for _, got := range list.Sandboxes {
		check(t, got)
	}
	if store.reads != 1 {
		t.Errorf("a list made %d reads of names, want 1", store.reads)
	}
	for _, row := range rows {
		recorder := fieldsTestServe(t, store, org, person, row.ID, "")
		var one struct {
			Sandbox map[string]any `json:"sandbox"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &one); err != nil || recorder.Code != http.StatusOK {
			t.Fatalf("get %s = %d %v", row.ID, recorder.Code, err)
		}
		check(t, one.Sandbox)
	}
}

// TestSandboxAccessFieldsPersonal: a personal sandbox has no team and no
// visibility, and its owner is its creator.
func TestSandboxAccessFieldsPersonal(t *testing.T) {
	store := fieldsTestStoreOf(fieldsTestRow("bx_23456782", coreTestOwner, coreTestOwner, ""))
	store.accounts = map[uuid.UUID]db.AccountLabel{coreTestOwner: {Name: "ana"}}
	recorder := fieldsTestServe(t, store, coreTestOwner, coreTestOwner, "bx_23456782", "?include=madePrivate")
	var body struct {
		Sandbox map[string]any `json:"sandbox"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for member, want := range map[string]any{"team": nil, "visibility": nil, "access": "owner", "createdBy": "ana", "madePrivate": false} {
		if got, ok := body.Sandbox[member]; !ok || got != want {
			t.Errorf("%s = %v (present %v), want %v", member, got, ok, want)
		}
	}
}

// TestSandboxAccessFieldsReadFailure: a request that changed nothing answers
// 500 when the names cannot be read; one whose effect is committed still says
// what the caller may do.
func TestSandboxAccessFieldsReadFailure(t *testing.T) {
	store := fieldsTestStoreOf(fieldsTestRow("bx_23456782", coreTestOwner, coreTestOwner, ""))
	store.fail = errors.New("storage fault")
	recorder := fieldsTestServe(t, store, coreTestOwner, coreTestOwner, "bx_23456782", "")
	coreAssertError(t, recorder, http.StatusInternalServerError, "http_500")

	view := labeledSandbox(t.Context(), store, slog.New(slog.DiscardHandler), coreTestOwner, fieldsTestRow("bx_23456782", coreTestOwner, coreTestOwner, ""))
	if view.Access != "owner" || view.CreatedBy != nil {
		t.Errorf("access %q, createdBy %v; want owner without a name", view.Access, view.CreatedBy)
	}
}

// TestCreateVisibility: the visibility a create gets in each wallet, and the
// documented refusal of shared in a personal one.
func TestCreateVisibility(t *testing.T) {
	org := uuid.NewV7()
	personal := Wallet{Owner: coreTestOwner, ID: coreTestOwner}
	open := Wallet{Owner: coreTestOwner, ID: org, Org: &db.OrgMembership{Org: db.Org{ID: org}}}
	closed := Wallet{Owner: coreTestOwner, ID: org, Org: &db.OrgMembership{Org: db.Org{ID: org, NewSandboxesPrivate: true}}}
	validator := compat.Load(t)
	for _, tc := range []struct {
		name   string
		wallet Wallet
		body   string
		want   db.SandboxVisibility
		code   string
	}{
		{name: "personal", wallet: personal, body: `{}`},
		{name: "personal private", wallet: personal, body: `{"visibility":"private"}`},
		{name: "personal shared", wallet: personal, body: `{"visibility":"shared"}`, code: apierr.CodeNotOrgSandbox},
		{name: "org default", wallet: open, body: `{}`, want: db.VisibilityShared},
		{name: "org private", wallet: open, body: `{"visibility":"private"}`, want: db.VisibilityPrivate},
		{name: "org with private default", wallet: closed, body: `{}`, want: db.VisibilityPrivate},
		{name: "org with private default shared", wallet: closed, body: `{"visibility":"shared"}`, want: db.VisibilityShared},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admission := &coreFakeAdmission{}
			admission.onAdmit = func(request AdmissionRequest) {
				admission.result = AdmissionResult{Sandbox: coreSandboxFromRequest(request, db.StateReady)}
			}
			handlers := coreTestHandlers(t, &coreFakeStore{}, admission)
			request := coreTestRequest(http.MethodPost, PathSandboxes, strings.NewReader(tc.body), coreTestOwner)
			request.Header.Set("Content-Type", "application/json")
			recorder := coreServe(handlers.CreateSandbox, withEffectiveOwner(request, coreTestOwner, tc.wallet.ID, &tc.wallet))
			if err := validator.Response("create", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatal(err)
			}
			if tc.code != "" {
				coreAssertError(t, recorder, http.StatusBadRequest, tc.code)
				if len(admission.calls) != 0 {
					t.Error("a refused create was admitted")
				}
				return
			}
			if len(admission.calls) != 1 {
				t.Fatalf("%d admissions, status %d: %s", len(admission.calls), recorder.Code, recorder.Body)
			}
			got := admission.calls[0]
			if got.Visibility != tc.want || got.Owner != tc.wallet.ID || got.CreatedBy != coreTestOwner {
				t.Errorf("visibility %q, owner %v, creator %v; want %q, %v, %v",
					got.Visibility, got.Owner, got.CreatedBy, tc.want, tc.wallet.ID, coreTestOwner)
			}
		})
	}
}

// TestSandboxIncludes: include= adds exactly the members it names, null and
// empty ones too.
func TestSandboxIncludes(t *testing.T) {
	version, environment, live, revoked := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	full := fieldsTestRow("bx_23456782", coreTestOwner, coreTestOwner, "")
	full.EnvironmentVersionID, full.CreatedByKeyID = &version, &live
	bare := fieldsTestRow("bx_23456783", coreTestOwner, coreTestOwner, "")
	bare.CreatedByKeyID = &revoked
	store := fieldsTestStoreOf(full, bare)
	store.envs = map[uuid.UUID]db.EnvironmentLabel{version: {EnvironmentID: environment, Name: "base", Number: 1}}
	store.keys = map[uuid.UUID]db.APIKeyLabel{live: {PublicID: "sak_test", Name: "ci"}}
	store.variables = map[string][]string{full.ID: {"A", "B"}}

	members := []string{"createdByApiKey", "environmentId", "madePrivate", "variables"}
	want := map[string]map[string]any{
		full.ID: {
			"createdByApiKey": map[string]any{"id": "sak_test", "name": "ci"}, "environmentId": environment.String(),
			"madePrivate": false, "variables": []any{"A", "B"},
		},
		bare.ID: {"createdByApiKey": nil, "environmentId": nil, "madePrivate": false, "variables": []any{}},
	}
	validator := compat.Load(t)
	queries := map[string][]string{"createdByApiKey,environmentId,madePrivate,variables": members}
	for _, member := range members {
		queries[member] = []string{member}
	}
	for query, asked := range queries {
		t.Run(query, func(t *testing.T) {
			recorder := fieldsTestServe(t, store, coreTestOwner, coreTestOwner, "", "?include="+query)
			if err := validator.Response("sandboxes", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatal(err)
			}
			var list struct {
				Sandboxes []map[string]any `json:"sandboxes"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil || len(list.Sandboxes) != 2 {
				t.Fatalf("list = %d %v", recorder.Code, err)
			}
			for _, sandbox := range list.Sandboxes {
				for _, member := range members {
					got, present := sandbox[member]
					if present != slices.Contains(asked, member) {
						t.Errorf("%s: %s present = %v", sandbox["id"], member, present)
					} else if present && !reflect.DeepEqual(got, want[sandbox["id"].(string)][member]) {
						t.Errorf("%s: %s = %v, want %v", sandbox["id"], member, got, want[sandbox["id"].(string)][member])
					}
				}
			}
		})
	}
}

// fieldsTestVariables serves the list or one sandbox with include=variables to
// person in wallet, as an org key of that person when orgKey is set, and returns
// the names of each sandbox of the answer.
func fieldsTestVariables(t *testing.T, store *fieldsTestStore, wallet, person uuid.UUID, id string, orgKey bool) map[string][]string {
	t.Helper()
	handlers := coreTestHandlers(t, store, &coreFakeAdmission{})
	target, handler := PathSandboxes, handlers.ListSandboxes
	if id != "" {
		target, handler = PathSandbox, handlers.GetSandbox
	}
	request := coreTestRequest(http.MethodGet, target+"?include=variables", nil, person)
	if orgKey {
		identity, _ := auth.IdentityFrom(request.Context())
		identity.OrgID = wallet.String()
		request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	}
	request = withEffectiveOwner(request, person, wallet, nil)
	request.SetPathValue(ParamSandboxID, id)
	recorder := coreServe(handler, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("status %d: %s", recorder.Code, recorder.Body)
	}
	var body struct {
		Sandboxes []struct {
			ID        string    `json:"id"`
			Variables *[]string `json:"variables"`
		} `json:"sandboxes"`
		Sandbox *struct {
			ID        string    `json:"id"`
			Variables *[]string `json:"variables"`
		} `json:"sandbox"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatalf("body: %v: %s", err, recorder.Body)
	}
	out := map[string][]string{}
	add := func(id string, variables *[]string) {
		if variables == nil {
			t.Fatalf("%s: no variables member with include=variables, even an empty list is expected: %s", id, recorder.Body)
		}
		out[id] = *variables
	}
	for _, s := range body.Sandboxes {
		add(s.ID, s.Variables)
	}
	if body.Sandbox != nil {
		add(body.Sandbox.ID, body.Sandbox.Variables)
	}
	return out
}

// TestSandboxIncludeVariablesByLevel: include=variables gives the names of the
// sandbox's own variables to a caller at use level or above on that sandbox, and
// an empty list at view level, on the get and on the list. A name can itself be
// a secret; who may use the sandbox runs commands with the variables anyway. The
// level is the one of the access step, per sandbox: neither the role in the org
// nor an org key changes it.
func TestSandboxIncludeVariablesByLevel(t *testing.T) {
	creator, mate, org := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	names := []string{"OPENAI_KEY_FOR_ACME_PROD", "REGION"}
	holding := fieldsTestRow("bx_23456785", org, creator, db.VisibilityShared)
	holding.HoldsCreatorLogins = true
	rows := map[string]db.Sandbox{
		"shared":  fieldsTestRow("bx_23456782", org, creator, db.VisibilityShared),
		"private": fieldsTestRow("bx_23456783", org, creator, db.VisibilityPrivate),
		// A shared sandbox that still holds the creator's logins reads private.
		"holding": holding,
	}
	tests := []struct {
		name    string
		person  uuid.UUID
		orgKey  bool
		sandbox string
		want    bool // the names are given
	}{
		{name: "creator_shared", person: creator, sandbox: "shared", want: true},
		{name: "creator_private", person: creator, sandbox: "private", want: true},
		{name: "creator_holding", person: creator, sandbox: "holding", want: true},
		{name: "use_teammate", person: mate, sandbox: "shared", want: true},
		{name: "view_teammate_private", person: mate, sandbox: "private"},
		{name: "view_teammate_holding_logins", person: mate, sandbox: "holding"},
		// The role in the org is no input of the level: an org owner or admin who
		// is not the creator of a private sandbox is at view level like a member.
		{name: "org_admin_or_owner_at_view", person: mate, sandbox: "private"},
		{name: "org_key_of_creator", person: creator, orgKey: true, sandbox: "private", want: true},
		{name: "org_key_of_teammate_at_view", person: mate, orgKey: true, sandbox: "private"},
		{name: "org_key_of_teammate_at_use", person: mate, orgKey: true, sandbox: "shared", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			row := rows[tt.sandbox]
			store := fieldsTestStoreOf(row)
			store.variables = map[string][]string{row.ID: names}
			want := []string{}
			if tt.want {
				want = names
			}
			got := fieldsTestVariables(t, store, org, tt.person, row.ID, tt.orgKey)
			if !reflect.DeepEqual(got[row.ID], want) {
				t.Errorf("get %s: variables = %v, want %v", row.ID, got[row.ID], want)
			}
			if read := slices.Contains(store.asked, row.ID); read != tt.want {
				t.Errorf("get %s: names read from the store = %v, want %v", row.ID, read, tt.want)
			}
			got = fieldsTestVariables(t, store, org, tt.person, "", tt.orgKey)
			if !reflect.DeepEqual(got[row.ID], want) {
				t.Errorf("list %s: variables = %v, want %v", row.ID, got[row.ID], want)
			}
		})
	}

	t.Run("list_mixes_levels", func(t *testing.T) {
		use, view := rows["shared"], rows["private"]
		store := fieldsTestStoreOf(use, view)
		store.variables = map[string][]string{use.ID: names, view.ID: {"ONLY_FOR_THE_CREATOR"}}
		got := fieldsTestVariables(t, store, org, mate, "", false)
		if !reflect.DeepEqual(got[use.ID], names) || !reflect.DeepEqual(got[view.ID], []string{}) {
			t.Errorf("list: variables = %v, want the use row's names and an empty list for the view row", got)
		}
		if slices.Contains(store.asked, view.ID) {
			t.Errorf("the names of the view row %s were read from the store", view.ID)
		}
	})

	t.Run("follows_the_current_level_after_an_unshare", func(t *testing.T) {
		row := rows["shared"]
		sandboxes := []db.Sandbox{row}
		store := fieldsTestStoreOf(sandboxes...)
		store.variables = map[string][]string{row.ID: names}
		if got := fieldsTestVariables(t, store, org, mate, row.ID, false); !reflect.DeepEqual(got[row.ID], names) {
			t.Fatalf("before the unshare: variables = %v, want %v", got[row.ID], names)
		}
		// The creator unshares: the sandbox is private to the same teammate.
		sandboxes[0].Visibility = db.VisibilityPrivate
		for _, id := range []string{row.ID, ""} {
			if got := fieldsTestVariables(t, store, org, mate, id, false); !reflect.DeepEqual(got[row.ID], []string{}) {
				t.Errorf("after the unshare (get %q): variables = %v, want an empty list", id, got[row.ID])
			}
		}
	})
}

// TestSandboxIncludeNames: each route takes every name the v1 API defines for
// it, leaves out the members this server has no data for (and cost, over a store
// without usage periods), and refuses any other name.
func TestSandboxIncludeNames(t *testing.T) {
	const listOnly, noData = "cost,deletedCost,counts", "awakeSince,dataExpiresAt,ipv6,keyLocked"
	store := fieldsTestStoreOf(fieldsTestRow("bx_23456782", coreTestOwner, coreTestOwner, ""))
	validator := compat.Load(t)
	for _, tc := range []struct {
		include   string
		list, get int
	}{
		{"cost", http.StatusOK, http.StatusBadRequest},
		{"deletedCost", http.StatusOK, http.StatusBadRequest},
		{"counts", http.StatusOK, http.StatusBadRequest},
		{"awakeSince", http.StatusOK, http.StatusOK},
		{"dataExpiresAt", http.StatusOK, http.StatusOK},
		{"ipv6", http.StatusOK, http.StatusOK},
		{"keyLocked", http.StatusOK, http.StatusOK},
		{noData + ",variables", http.StatusOK, http.StatusOK},
		{listOnly + "," + noData + ",createdByApiKey,environmentId,madePrivate,variables", http.StatusOK, http.StatusBadRequest},
		{"network", http.StatusBadRequest, http.StatusBadRequest},
		{"variables,network", http.StatusBadRequest, http.StatusBadRequest},
		{"Cost", http.StatusBadRequest, http.StatusBadRequest},
		{"", http.StatusBadRequest, http.StatusBadRequest},
		{"variables&include=madePrivate", http.StatusBadRequest, http.StatusBadRequest},
	} {
		for _, route := range []struct {
			id, operation string
			status        int
		}{{"", "sandboxes", tc.list}, {"bx_23456782", "get", tc.get}} {
			t.Run(route.operation+"/"+tc.include, func(t *testing.T) {
				recorder := fieldsTestServe(t, store, coreTestOwner, coreTestOwner, route.id, "?include="+tc.include)
				if err := validator.Response(route.operation, recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
					t.Error(err)
				}
				if route.status != http.StatusOK {
					coreAssertError(t, recorder, route.status, apierr.CodeInvalidQuery)
					return
				}
				if recorder.Code != http.StatusOK {
					t.Fatalf("status %d, want 200: %s", recorder.Code, recorder.Body)
				}
				for name := range strings.SplitSeq(listOnly+","+noData, ",") {
					if strings.Contains(recorder.Body.String(), `"`+name+`"`) {
						t.Errorf("the answer has %s, which this server has no data for", name)
					}
				}
			})
		}
	}
}
