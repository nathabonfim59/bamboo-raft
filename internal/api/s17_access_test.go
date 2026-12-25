package api

// Tickets name their person (item 17 of M2): the edge admits a view ticket only
// while the person it was issued to may still use the sandbox.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestS17TicketRecordsPerson: a teammate's desktop call issues the ticket to
// the teammate, not to the sandbox's wallet; a call without the access step's
// person (a personal sandbox) issues it to the wallet's own account.
func TestS17TicketRecordsPerson(t *testing.T) {
	h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
	mate := uuid.NewV7()
	target := "/api/v1/sandboxes/" + desktopTestSandbox + "/desktop"
	r := withEffectiveOwner(coreTestRequest(http.MethodPost, target, nil, coreTestOwner), mate, coreTestOwner, nil)
	recorder := httptest.NewRecorder()
	h.mux.ServeHTTP(recorder, r)
	if recorder.Code != http.StatusOK {
		t.Fatalf("teammate's desktop call = %d: %s", recorder.Code, recorder.Body)
	}
	h.post(t, "", "")
	if len(h.store.tickets) != 2 {
		t.Fatalf("stored tickets = %d, want 2", len(h.store.tickets))
	}
	if got := h.store.tickets[0].person; got != mate {
		t.Errorf("ticket person = %v, want %v (the teammate)", got, mate)
	}
	if got := h.store.tickets[1].person; got != coreTestOwner {
		t.Errorf("ticket person = %v, want %v (the wallet's own account)", got, coreTestOwner)
	}
}

// TestS17OrgKeyTicketIsItsPerson: through the real access step, an org key's
// desktop call issues the ticket to the key's person, never to the org: on a
// sandbox of the org shared with its members and on the person's own private
// one, which the edge then admits while that person may use them. Another
// member's private sandbox (403 sandbox_private), and a sandbox outside the
// key's limits (403 api_key_sandbox_forbidden), are refused before any ticket,
// as on 1ece2da.
func TestS17OrgKeyTicketIsItsPerson(t *testing.T) {
	person, mate, org := accessTestUUID(accessTestPersonA), accessTestUUID(accessTestPersonB), accessTestUUID(accessTestOrgA)
	cases := []struct {
		name       string
		createdBy  string
		visibility string
		sandboxIDs []string
		status     int
	}{
		{"shared sandbox of a teammate", accessTestPersonB, string(db.VisibilityShared), nil, http.StatusOK},
		{"own private sandbox", accessTestPersonA, string(db.VisibilityPrivate), nil, http.StatusOK},
		{"own sandbox in the key's limit", accessTestPersonA, string(db.VisibilityPrivate), []string{desktopTestSandbox}, http.StatusOK},
		{"private sandbox of a teammate", accessTestPersonB, string(db.VisibilityPrivate), nil, http.StatusForbidden},
		{"shared sandbox outside the key's limit", accessTestPersonB, string(db.VisibilityShared), []string{accessTestSandboxB}, http.StatusForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newDesktopHarness(t, DesktopOptions{Domain: desktopTestDomain})
			row := h.store.sandboxes[desktopTestSandbox]
			row.OwnerID = org
			h.store.sandboxes[desktopTestSandbox] = row
			access, err := NewSandboxAccess(SandboxAccessOptions{Store: &accessTestStore{fixture: accessTestFixture{
				owner: accessTestOrgA, createdBy: c.createdBy, person: accessTestPersonA, org: accessTestOrgA,
				role: string(db.OrgMember), visibility: c.visibility,
			}}})
			if err != nil {
				t.Fatal(err)
			}
			pattern := "POST " + PathSandboxDesktop
			handler := http.NewServeMux()
			handler.Handle(pattern, access.Wrap(pattern, AuthzRoutes()[pattern], h.mux))
			request := httptest.NewRequest(http.MethodPost, "/api/v1/sandboxes/"+desktopTestSandbox+"/desktop", nil)
			request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{
				Owner: person.String(), OrgID: org.String(), KeyID: "s17-org-key", SandboxIDs: c.sandboxIDs,
			}))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			if recorder.Code != c.status {
				t.Fatalf("org key's desktop call = %d, want %d: %s", recorder.Code, c.status, recorder.Body)
			}
			if c.status != http.StatusOK {
				if len(h.store.tickets) != 0 {
					t.Errorf("a refused org key left %d tickets", len(h.store.tickets))
				}
				return
			}
			if len(h.store.tickets) != 1 {
				t.Fatalf("stored tickets = %d, want 1", len(h.store.tickets))
			}
			switch got := h.store.tickets[0].person; got {
			case person:
			case org:
				t.Errorf("an org key's ticket is issued to the org %v, want its person %v", got, person)
			default:
				t.Errorf("an org key's ticket is issued to %v, want its person %v (not %v)", got, person, mate)
			}
		})
	}
}

// s17FieldsStore answers the org role of each person; a person without one is
// not a member.
type s17FieldsStore struct {
	*fieldsTestStore
	roles map[uuid.UUID]db.OrgRole
	err   error
}

func (s *s17FieldsStore) PersonOrg(_ context.Context, person, _ uuid.UUID) (db.OrgMembership, error) {
	if s.err != nil {
		return db.OrgMembership{}, s.err
	}
	role, ok := s.roles[person]
	if !ok {
		return db.OrgMembership{}, db.ErrNotFound
	}
	return db.OrgMembership{Role: role}, nil
}

// TestS17CreatedByKeyHiddenFromTeammate: include=createdByApiKey names the key
// that made a sandbox to its creator and to the org's owner and admins only;
// a teammate at view or at use level reads null, as for a sandbox made without
// a key. A failed read of the role answers 500, never the key.
func TestS17CreatedByKeyHiddenFromTeammate(t *testing.T) {
	org, creator, viewer, user, admin, boss := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	key := uuid.NewV7()
	shared := fieldsTestRow("bx_23456782", org, creator, db.VisibilityShared)
	private := fieldsTestRow("bx_23456783", org, creator, db.VisibilityPrivate)
	shared.CreatedByKeyID, private.CreatedByKeyID = &key, &key
	label := map[string]any{"id": "sak_creator", "name": "laptop"}
	for _, tt := range []struct {
		name   string
		person uuid.UUID
		row    db.Sandbox
		want   any
	}{
		{"creator", creator, private, label},
		{"owner", boss, private, label},
		{"admin", admin, private, label},
		{"teammate at view", viewer, private, nil},
		{"teammate at use", user, shared, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := &s17FieldsStore{fieldsTestStore: fieldsTestStoreOf(tt.row), roles: map[uuid.UUID]db.OrgRole{
				creator: db.OrgMember, viewer: db.OrgMember, user: db.OrgMember, admin: db.OrgAdmin, boss: db.OrgOwner,
			}}
			store.keys = map[uuid.UUID]db.APIKeyLabel{key: {PublicID: "sak_creator", Name: "laptop"}}
			for _, id := range []string{tt.row.ID, ""} {
				got := s17CreatedByKey(t, store, org, tt.person, id)
				if !reflect.DeepEqual(got, tt.want) {
					t.Errorf("get %q: teammate reads createdByApiKey %v, want %v", id, got, tt.want)
				}
			}
		})
	}
	t.Run("role read fails", func(t *testing.T) {
		store := &s17FieldsStore{fieldsTestStore: fieldsTestStoreOf(private), err: errors.New("store down")}
		store.keys = map[uuid.UUID]db.APIKeyLabel{key: {PublicID: "sak_creator", Name: "laptop"}}
		recorder := s17Serve(t, store, org, viewer, "")
		if recorder.Code != http.StatusInternalServerError || strings.Contains(recorder.Body.String(), "sak_creator") {
			t.Errorf("failed role read = %d %s, want 500 without the key", recorder.Code, recorder.Body)
		}
	})
}

// s17Serve is fieldsTestServe for a store that also reads roles.
func s17Serve(t *testing.T, store *s17FieldsStore, wallet, person uuid.UUID, id string) *httptest.ResponseRecorder {
	t.Helper()
	handlers := coreTestHandlers(t, store, &coreFakeAdmission{})
	target, handler := PathSandboxes, handlers.ListSandboxes
	if id != "" {
		target, handler = PathSandbox, handlers.GetSandbox
	}
	request := withEffectiveOwner(coreTestRequest(http.MethodGet, target+"?include=createdByApiKey", nil, person), person, wallet, nil)
	request.SetPathValue(ParamSandboxID, id)
	return coreServe(handler, request)
}

// s17CreatedByKey is the createdByApiKey member of the one sandbox person reads.
func s17CreatedByKey(t *testing.T, store *s17FieldsStore, wallet, person uuid.UUID, id string) any {
	t.Helper()
	recorder := s17Serve(t, store, wallet, person, id)
	if recorder.Code != http.StatusOK {
		t.Fatalf("read %q = %d %s", id, recorder.Code, recorder.Body)
	}
	var one map[string]any
	if id == "" {
		var list struct {
			Sandboxes []map[string]any `json:"sandboxes"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil || len(list.Sandboxes) != 1 {
			t.Fatalf("list = %s %v", recorder.Body, err)
		}
		one = list.Sandboxes[0]
	} else {
		var get struct {
			Sandbox map[string]any `json:"sandbox"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &get); err != nil || get.Sandbox == nil {
			t.Fatalf("get = %s %v", recorder.Body, err)
		}
		one = get.Sandbox
	}
	got, present := one["createdByApiKey"]
	if !present {
		t.Fatalf("read %q: createdByApiKey missing", id)
	}
	return got
}
