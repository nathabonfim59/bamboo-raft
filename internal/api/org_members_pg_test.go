package api_test

// The members extension over HTTP, on a real store: the owner table, the
// invite answers, the org routes and the refusals. They need
// BBRAFT_TEST_DATABASE_URL and skip without it. Every helper carries the
// membersAPI prefix.

import (
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// membersAPI is the member routes over a store of its own.
type membersAPI struct {
	*orgsPG
	spec []*compat.Validator
}

func membersAPINew(t *testing.T) membersAPI {
	t.Helper()
	store := dbtest.Open(t)
	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	members, err := api.NewMemberHandlers(api.MemberOptions{Store: store, Wallets: wallets, KeyPrefix: "bmb_"})
	if err != nil {
		t.Fatal(err)
	}
	policies, err := api.NewPolicyHandlers(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterMembers(mux, members)
	api.RegisterPolicies(mux, policies)
	return membersAPI{
		orgsPG: &orgsPG{t: t, store: store, mux: mux},
		spec:   []*compat.Validator{compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))},
	}
}

// call sends one request as person and checks the status and the shape of the
// answer against the extension document.
func (h membersAPI) call(person uuid.UUID, operation, method, target, body string, status int) *httptest.ResponseRecorder {
	h.t.Helper()
	recorder := h.do(method, target, body, auth.Identity{Owner: person.String()})
	if recorder.Code != status {
		h.t.Fatalf("%s %s: status %d, want %d (%s)", method, target, recorder.Code, status, recorder.Body)
	}
	coreCompatAssert(h.t, h.spec, operation, status, recorder)
	return recorder
}

// refused is call for an error answer with the given code.
func (h membersAPI) refused(person uuid.UUID, operation, method, target, body string, status int, code string) string {
	h.t.Helper()
	recorder := h.call(person, operation, method, target, body, status)
	got, message := orgsRoutesError(h.t, recorder)
	if got != code {
		h.t.Fatalf("%s %s: code %q (%s), want %q", method, target, got, message, code)
	}
	return message
}

func membersAPIOrgPath(org uuid.UUID, rest string) string {
	return "/api/bbraft/orgs/" + db.OrgWireID(org) + rest
}

// role is person's role in org, "" when not a member.
func (h membersAPI) role(org, person uuid.UUID) db.OrgRole {
	h.t.Helper()
	m, err := h.store.PersonOrg(h.t.Context(), person, org)
	if err != nil {
		return ""
	}
	return m.Role
}

// membersAPIWant is the owner rule: what caller gets when it changes target.
// Only the owner touches the owner, the owner neither leaves nor changes their
// own role, anyone may leave, and a member changes nothing else.
func membersAPIWant(caller, target db.OrgRole, self bool, op string) (int, string) {
	switch {
	case caller == db.OrgOwner && target == db.OrgOwner:
		if op == "cap" {
			return http.StatusOK, ""
		}
		return http.StatusConflict, apierr.CodeOwnerCannotLeave
	case self && op == "delete":
		return http.StatusOK, ""
	case caller == db.OrgMember, target == db.OrgOwner:
		return http.StatusForbidden, apierr.CodeForbidden
	}
	return http.StatusOK, ""
}

// TestOrgMemberRoleTable asserts every cell of caller role × target role ×
// (role change, cap change, removal), and what the store holds afterwards.
func TestOrgMemberRoleTable(t *testing.T) {
	h := membersAPINew(t)
	owner := h.person("owner")
	admin, otherAdmin := h.person("admin"), h.person("other-admin")
	member, otherMember := h.person("member"), h.person("other-member")
	roles := []db.OrgRole{db.OrgOwner, db.OrgAdmin, db.OrgMember}
	self := map[db.OrgRole]uuid.UUID{db.OrgOwner: owner, db.OrgAdmin: admin, db.OrgMember: member}
	other := map[db.OrgRole]uuid.UUID{db.OrgOwner: owner, db.OrgAdmin: otherAdmin, db.OrgMember: otherMember}

	cells := 0
	for _, caller := range roles {
		for _, target := range roles {
			// There is one owner, so the owner's owner target is the owner.
			selves := []bool{false}
			if caller == target {
				selves = []bool{false, true}
				if caller == db.OrgOwner {
					selves = []bool{true}
				}
			}
			for _, isSelf := range selves {
				for _, op := range []string{"role", "cap", "delete"} {
					cells++
					name := fmt.Sprintf("%s on %s self=%v %s", caller, target, isSelf, op)
					t.Run(name, func(t *testing.T) {
						h := membersAPI{orgsPG: &orgsPG{t: t, store: h.store, mux: h.mux}, spec: h.spec}
						org := h.org(fmt.Sprintf("table-%d", cells), owner, map[uuid.UUID]db.OrgRole{
							admin: db.OrgAdmin, otherAdmin: db.OrgAdmin, member: db.OrgMember, otherMember: db.OrgMember,
						})
						who := other[target]
						if isSelf {
							who = self[target]
						}
						path := membersAPIOrgPath(org, "/members/"+who.String())
						status, code := membersAPIWant(caller, target, isSelf, op)
						method, operation, body := http.MethodPatch, "bbraftUpdateOrgMember", `{"maxActiveSandboxes":3}`
						newRole := db.OrgMember
						if target == db.OrgMember {
							newRole = db.OrgAdmin
						}
						switch op {
						case "role":
							body = `{"role":"` + string(newRole) + `"}`
						case "delete":
							method, operation, body = http.MethodDelete, "bbraftRemoveOrgMember", ""
						}
						if code == "" {
							h.call(self[caller], operation, method, path, body, status)
						} else {
							h.refused(self[caller], operation, method, path, body, status, code)
						}

						wantRole := target
						if code == "" && op == "role" {
							wantRole = newRole
						}
						if code == "" && op == "delete" {
							wantRole = ""
						}
						if got := h.role(org, who); got != wantRole {
							t.Errorf("role afterwards = %q, want %q", got, wantRole)
						}
						if wantRole != "" {
							m, err := h.store.PersonOrg(t.Context(), who, org)
							if err != nil {
								t.Fatal(err)
							}
							capped := m.MaxActiveSandboxes != nil && *m.MaxActiveSandboxes == 3
							if want := code == "" && op == "cap"; capped != want {
								t.Errorf("cap set = %v, want %v", capped, want)
							}
						}
						if got := h.role(org, owner); got != db.OrgOwner {
							t.Errorf("the owner's role = %q", got)
						}
					})
				}
			}
		}
	}
	// 9 role pairs, with admin and member also targeting themselves.
	if cells != 11*3 {
		t.Errorf("cells = %d, want 33", cells)
	}
}

// TestOrgMemberRoutes walks the org's life: create, invite, accept, list,
// transfer, reassign, delete.
func TestOrgMemberRoutes(t *testing.T) {
	h := membersAPINew(t)
	alice, bob, carol := h.person("alice"), h.person("bob"), h.person("carol")

	h.refused(alice, "bbraftCreateOrg", http.MethodPost, "/api/bbraft/orgs", `{"name":"  "}`,
		http.StatusBadRequest, apierr.CodeInvalidName)
	var created struct {
		Type string `json:"type"`
		Org  struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Role string `json:"role"`
		} `json:"org"`
	}
	recorder := h.call(alice, "bbraftCreateOrg", http.MethodPost, "/api/bbraft/orgs", `{"name":" Acme "}`, http.StatusCreated)
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Type != "org.created" || created.Org.Name != "Acme" || created.Org.Role != "owner" {
		t.Fatalf("created = %+v", created)
	}
	org, ok := db.ParseOrgWireID(created.Org.ID)
	if !ok {
		t.Fatalf("org id %q", created.Org.ID)
	}

	// Invites.
	var invite struct {
		Code   string `json:"code"`
		Invite struct {
			ID string `json:"id"`
		} `json:"invite"`
	}
	newInvite := func(by uuid.UUID, role string) {
		t.Helper()
		r := h.call(by, "bbraftCreateOrgInvite", http.MethodPost, membersAPIOrgPath(org, "/invites"),
			`{"role":"`+role+`"}`, http.StatusCreated)
		if got := r.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("an invite answer has Cache-Control %q", got)
		}
		if err := json.Unmarshal(r.Body.Bytes(), &invite); err != nil {
			t.Fatal(err)
		}
	}
	accept := func(person uuid.UUID, code string, status int, want string) string {
		t.Helper()
		body := `{"code":"` + code + `"}`
		if want == "" {
			h.call(person, "bbraftAcceptOrgInvite", http.MethodPost, "/api/bbraft/invites/accept", body, status)
			return ""
		}
		return h.refused(person, "bbraftAcceptOrgInvite", http.MethodPost, "/api/bbraft/invites/accept", body, status, want)
	}
	for _, role := range []string{"owner", "boss", ""} {
		h.refused(alice, "bbraftCreateOrgInvite", http.MethodPost, membersAPIOrgPath(org, "/invites"),
			`{"role":"`+role+`"}`, http.StatusBadRequest, apierr.CodeInvalidRole)
	}
	newInvite(alice, "member")
	used := invite.Code
	listed := h.call(alice, "bbraftListOrgInvites", http.MethodGet, membersAPIOrgPath(org, "/invites"), "", http.StatusOK)
	if strings.Contains(listed.Body.String(), used) || !strings.Contains(listed.Body.String(), invite.Invite.ID) {
		t.Errorf("invite list = %s, want the id and never the code", listed.Body)
	}
	accept(bob, used, http.StatusOK, "")
	if got := h.role(org, bob); got != db.OrgMember {
		t.Fatalf("bob's role = %q", got)
	}
	h.refused(bob, "bbraftCreateOrgInvite", http.MethodPost, membersAPIOrgPath(org, "/invites"), `{"role":"member"}`,
		http.StatusForbidden, apierr.CodeForbidden)
	newInvite(alice, "member")
	accept(bob, invite.Code, http.StatusConflict, apierr.CodeAlreadyMember)
	revoked := invite.Code
	h.call(alice, "bbraftRevokeOrgInvite", http.MethodDelete, membersAPIOrgPath(org, "/invites/"+invite.Invite.ID), "", http.StatusOK)
	h.refused(alice, "bbraftRevokeOrgInvite", http.MethodDelete, membersAPIOrgPath(org, "/invites/"+invite.Invite.ID), "",
		http.StatusNotFound, apierr.CodeNotFound)
	newInvite(alice, "admin")
	expired := invite.Code
	if _, err := h.store.Pool().Exec(t.Context(), `UPDATE org_invites SET expires_at = now() WHERE id = $1`, invite.Invite.ID); err != nil {
		t.Fatal(err)
	}
	// Unknown, used, revoked and expired are one answer.
	unknown := accept(carol, "bbi_nothing", http.StatusNotFound, apierr.CodeInviteInvalid)
	for _, code := range []string{used, revoked, expired} {
		if got := accept(carol, code, http.StatusNotFound, apierr.CodeInviteInvalid); got != unknown {
			t.Errorf("message = %q, want %q for every bad code", got, unknown)
		}
	}
	// An org key accepts nothing and invites nobody.
	for _, req := range [][2]string{
		{"/api/bbraft/invites/accept", `{"code":"` + used + `"}`},
		{membersAPIOrgPath(org, "/invites"), `{"role":"member"}`},
		{"/api/bbraft/orgs", `{"name":"by-a-key"}`},
	} {
		recorder := h.do(http.MethodPost, req[0], req[1], orgsRoutesKey(alice, org))
		if got, _ := orgsRoutesError(t, recorder); recorder.Code != http.StatusForbidden || got != apierr.CodeAPIKeyOrgForbidden {
			t.Errorf("org key POST %s = %d %q", req[0], recorder.Code, got)
		}
	}

	// Members.
	members := h.call(bob, "bbraftListOrgMembers", http.MethodGet, membersAPIOrgPath(org, "/members"), "", http.StatusOK)
	if !strings.Contains(members.Body.String(), alice.String()) || !strings.Contains(members.Body.String(), bob.String()) {
		t.Errorf("members = %s", members.Body)
	}
	h.refused(carol, "bbraftListOrgMembers", http.MethodGet, membersAPIOrgPath(org, "/members"), "",
		http.StatusForbidden, apierr.CodeNotOrgMember)
	h.refused(carol, "bbraftListOrgMembers", http.MethodGet, "/api/bbraft/orgs/"+carol.String()+"/members", "",
		http.StatusForbidden, apierr.CodeNotOrgMember)
	h.call(bob, "bbraftListOrgMembers", http.MethodGet, "/api/bbraft/orgs/Acme/members", "", http.StatusOK)
	bobPath := membersAPIOrgPath(org, "/members/bob")
	for _, body := range []string{`{"role":"owner"}`, `{"role":"boss"}`} {
		h.refused(alice, "bbraftUpdateOrgMember", http.MethodPatch, bobPath, body, http.StatusBadRequest, apierr.CodeInvalidRole)
	}
	for _, body := range []string{`{}`, `{"maxActiveSandboxes":-1}`, `{"owner":true}`, `[`} {
		recorder := h.do(http.MethodPatch, bobPath, body, orgsRoutesAs(alice))
		if recorder.Code != http.StatusBadRequest {
			t.Errorf("PATCH %s = %d, want 400", body, recorder.Code)
		}
	}
	h.refused(alice, "bbraftRemoveOrgMember", http.MethodDelete, membersAPIOrgPath(org, "/members/"+carol.String()), "",
		http.StatusNotFound, apierr.CodeNotFound)

	// Reassign.
	sandbox := "bx_" + strings.Repeat("a", 20)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := h.store.Pool().Exec(t.Context(), query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO sandboxes (id, owner_id, created_by, state, machine_type, name)
		VALUES ($1, $2, $3, 'init', 'default', $1)`, sandbox, org, bob)
	reassign := membersAPIOrgPath(org, "/sandboxes/"+sandbox+"/reassign")
	to := `{"member":"` + alice.String() + `"}`
	h.refused(bob, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusForbidden, apierr.CodeForbidden)
	h.refused(alice, "bbraftReassignSandbox", http.MethodPost, reassign, `{"member":"carol"}`, http.StatusNotFound, apierr.CodeNotFound)
	h.refused(alice, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusConflict, apierr.CodeCreatorIsMember)
	// Carol is no member: the sandbox of someone who left.
	exec(`UPDATE sandboxes SET created_by = $2 WHERE id = $1`, sandbox, carol)
	exec(`UPDATE sandboxes SET holds_creator_logins = true WHERE id = $1`, sandbox)
	h.refused(alice, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusConflict, apierr.CodeSandboxHoldsLogins)
	exec(`UPDATE sandboxes SET holds_creator_logins = false WHERE id = $1`, sandbox)
	exec(`UPDATE org_members SET max_active_sandboxes = 0 WHERE org_id = $1 AND account_id = $2`, org, alice)
	h.refused(alice, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusTooManyRequests, apierr.CodeMemberLimitReached)
	exec(`UPDATE org_members SET max_active_sandboxes = NULL WHERE org_id = $1`, org)
	h.call(alice, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusOK)
	var creator uuid.UUID
	if err := h.store.Pool().QueryRow(t.Context(), `SELECT created_by FROM sandboxes WHERE id = $1`, sandbox).Scan(&creator); err != nil || creator != alice {
		t.Errorf("created_by = %s (%v), want alice", creator, err)
	}

	// Former members' saved snapshots.
	snapshots := membersAPIOrgPath(org, "/saved-snapshots")
	h.refused(bob, "bbraftListFormerMemberSnapshots", http.MethodGet, snapshots, "", http.StatusForbidden, apierr.CodeForbidden)
	h.call(alice, "bbraftListFormerMemberSnapshots", http.MethodGet, snapshots, "", http.StatusOK)
	h.refused(alice, "bbraftDeleteFormerMemberSnapshot", http.MethodDelete, snapshots+"/nothing", "",
		http.StatusNotFound, apierr.CodeNotFound)

	// Transfer.
	transfer := membersAPIOrgPath(org, "/transfer")
	h.refused(bob, "bbraftTransferOrg", http.MethodPost, transfer, to, http.StatusForbidden, apierr.CodeForbidden)
	h.refused(alice, "bbraftTransferOrg", http.MethodPost, transfer, to, http.StatusBadRequest, apierr.CodeInvalidRequest)
	h.refused(alice, "bbraftTransferOrg", http.MethodPost, transfer, `{"member":"carol"}`, http.StatusNotFound, apierr.CodeNotFound)
	h.call(alice, "bbraftTransferOrg", http.MethodPost, transfer, `{"member":"bob"}`, http.StatusOK)
	if h.role(org, bob) != db.OrgOwner || h.role(org, alice) != db.OrgAdmin {
		t.Fatalf("after transfer bob=%q alice=%q", h.role(org, bob), h.role(org, alice))
	}

	// Delete.
	h.refused(alice, "bbraftDeleteOrg", http.MethodDelete, membersAPIOrgPath(org, ""), "", http.StatusForbidden, apierr.CodeForbidden)
	h.refused(bob, "bbraftDeleteOrg", http.MethodDelete, membersAPIOrgPath(org, ""), "", http.StatusConflict, apierr.CodeOrgNotEmpty)
	exec(`UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sandbox)
	h.call(bob, "bbraftDeleteOrg", http.MethodDelete, membersAPIOrgPath(org, ""), "", http.StatusOK)
	h.refused(bob, "bbraftListOrgMembers", http.MethodGet, membersAPIOrgPath(org, "/members"), "",
		http.StatusForbidden, apierr.CodeNotOrgMember)

	// A suspended org answers org_suspended.
	second := h.org("Second", alice, map[uuid.UUID]db.OrgRole{bob: db.OrgMember, carol: db.OrgMember})
	if _, err := h.store.SetSuspended(t.Context(), second, true); err != nil {
		t.Fatal(err)
	}
	h.refused(alice, "bbraftListOrgMembers", http.MethodGet, membersAPIOrgPath(second, "/members"), "",
		http.StatusForbidden, apierr.CodeOrgSuspended)
	// Leaving it is the one change allowed.
	h.refused(alice, "bbraftRemoveOrgMember", http.MethodDelete, membersAPIOrgPath(second, "/members/carol"), "",
		http.StatusForbidden, apierr.CodeOrgSuspended)
	h.call(bob, "bbraftRemoveOrgMember", http.MethodDelete, membersAPIOrgPath(second, "/members/bob"), "", http.StatusOK)
	if h.role(second, bob) != "" || h.role(second, carol) != db.OrgMember {
		t.Errorf("after leaving a suspended org bob=%q carol=%q", h.role(second, bob), h.role(second, carol))
	}
}

// TestOrgMemberReassignRefusesKeys: reassign is an org admin route at the account
// level that names a sandbox, and the access step does not judge it; its handler
// does, before the store reads the org or the sandbox. An org key and a key
// limited to sandboxes or environments (an empty list too) are 403, and the
// sandbox's creator is the one it was. An admin's key without limits hands the
// sandbox over, so the refusals are the keys' and not the request's.
func TestOrgMemberReassignRefusesKeys(t *testing.T) {
	h := membersAPINew(t)
	alice, carol := h.person("alice"), h.person("carol")
	org := h.org("Acme", alice, nil)
	sandbox := "bx_" + strings.Repeat("b", 20)
	// Carol is no member of the org: the sandbox of someone who left.
	if _, err := h.store.Pool().Exec(t.Context(), `INSERT INTO sandboxes (id, owner_id, created_by, state, machine_type, name)
		VALUES ($1, $2, $3, 'init', 'default', $1)`, sandbox, org, carol); err != nil {
		t.Fatal(err)
	}
	creator := func() uuid.UUID {
		t.Helper()
		var id uuid.UUID
		if err := h.store.Pool().QueryRow(t.Context(), `SELECT created_by FROM sandboxes WHERE id = $1`, sandbox).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	reassign := membersAPIOrgPath(org, "/sandboxes/"+sandbox+"/reassign")
	to := `{"member":"` + alice.String() + `"}`
	person := alice.String()
	tests := []struct {
		name     string
		identity auth.Identity
		code     string
	}{
		{"org_key", auth.Identity{Owner: person, OrgID: org.String()}, apierr.CodeAPIKeyOrgForbidden},
		{"limited_to_the_sandbox", auth.Identity{Owner: person, SandboxIDs: []string{sandbox}}, apierr.CodeAPIKeySandboxForbidden},
		{"limited_to_another_sandbox", auth.Identity{Owner: person, SandboxIDs: []string{"bx_" + strings.Repeat("c", 20)}}, apierr.CodeAPIKeySandboxForbidden},
		{"limited_to_no_sandbox", auth.Identity{Owner: person, SandboxIDs: []string{}}, apierr.CodeAPIKeySandboxForbidden},
		{"limited_to_an_environment", auth.Identity{Owner: person, EnvironmentIDs: []string{uuid.NewV7().String()}}, apierr.CodeAPIKeySandboxForbidden},
		{"limited_to_no_environment", auth.Identity{Owner: person, EnvironmentIDs: []string{}}, apierr.CodeAPIKeySandboxForbidden},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := h.do(http.MethodPost, reassign, to, tt.identity)
			if recorder.Code != http.StatusForbidden {
				t.Fatalf("status %d, want 403 (%s)", recorder.Code, recorder.Body)
			}
			if got, message := orgsRoutesError(t, recorder); got != tt.code {
				t.Fatalf("code %q (%s), want %q", got, message, tt.code)
			}
			if got := creator(); got != carol {
				t.Fatalf("a refused reassign left the creator %s, want carol %s", got, carol)
			}
		})
	}
	h.call(alice, "bbraftReassignSandbox", http.MethodPost, reassign, to, http.StatusOK)
	if got := creator(); got != alice {
		t.Errorf("created_by = %s after the admin's own reassign, want alice %s", got, alice)
	}
}

// TestAdminAccountRoutes covers the handlers of the admin routes; who may
// reach them is the access step's (see the server test).
func TestAdminAccountRoutes(t *testing.T) {
	h := membersAPINew(t)
	admin := h.person("root")
	var created struct {
		Key     string `json:"key"`
		Account struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			Suspended bool   `json:"suspended"`
		} `json:"account"`
	}
	recorder := h.call(admin, "bbraftCreateAccount", http.MethodPost, "/api/bbraft/admin/accounts",
		`{"name":"dana"}`, http.StatusCreated)
	if err := json.Unmarshal(recorder.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(created.Key, "bmb_") || created.Account.Name != "dana" ||
		recorder.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("created account = %+v, Cache-Control %q", created.Account, recorder.Header().Get("Cache-Control"))
	}
	h.refused(admin, "bbraftCreateAccount", http.MethodPost, "/api/bbraft/admin/accounts", `{"name":"dana"}`,
		http.StatusConflict, apierr.CodeNameTaken)
	h.refused(admin, "bbraftCreateAccount", http.MethodPost, "/api/bbraft/admin/accounts", `{"name":""}`,
		http.StatusBadRequest, apierr.CodeInvalidName)
	list := h.call(admin, "bbraftListAccounts", http.MethodGet, "/api/bbraft/admin/accounts", "", http.StatusOK)
	if !strings.Contains(list.Body.String(), created.Account.ID) || strings.Contains(list.Body.String(), created.Key) {
		t.Errorf("accounts = %s, want the id and never the key", list.Body)
	}
	id := uuid.MustParse(created.Account.ID)
	suspended := func() bool {
		t.Helper()
		got, err := h.store.AccountSuspended(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	h.call(admin, "bbraftSuspendAccount", http.MethodPost, "/api/bbraft/admin/accounts/dana/suspend", "", http.StatusOK)
	if !suspended() {
		t.Error("not suspended")
	}
	h.call(admin, "bbraftUnsuspendAccount", http.MethodPost, "/api/bbraft/admin/accounts/"+created.Account.ID+"/unsuspend", "", http.StatusOK)
	if suspended() {
		t.Error("still suspended")
	}
	h.refused(admin, "bbraftSuspendAccount", http.MethodPost, "/api/bbraft/admin/accounts/nobody/suspend", "",
		http.StatusNotFound, apierr.CodeNotFound)
	if _, err := h.store.SyncInstallAdmins(t.Context(), []string{"root"}); err != nil {
		t.Fatal(err)
	}
	h.refused(admin, "bbraftSuspendAccount", http.MethodPost, "/api/bbraft/admin/accounts/root/suspend", "",
		http.StatusConflict, apierr.CodeConflict)
}

// TestAdminPolicyRoutes covers the answers of the policy routes against the
// extension document.
func TestAdminPolicyRoutes(t *testing.T) {
	h := membersAPINew(t)
	admin := h.person("root")
	org := h.org("acme", admin, nil)
	const path = "/api/bbraft/admin/policies"
	h.call(admin, "bbraftSetPolicy", http.MethodPut, path+"/ssh_forwarding", `{"policy":"deny"}`, http.StatusOK)
	h.call(admin, "bbraftSetAccountPolicy", http.MethodPut, path+"/ssh_forwarding/accounts/"+db.OrgWireID(org), `{"policy":"allow"}`, http.StatusOK)
	list := h.call(admin, "bbraftListPolicies", http.MethodGet, path, "", http.StatusOK).Body.String()
	for _, want := range []string{`"install":"deny"`, `"id":"` + db.OrgWireID(org) + `"`, `"policy":"allow"`} {
		if !strings.Contains(list, want) {
			t.Errorf("policies = %s, want %s in it", list, want)
		}
	}
	updated := h.call(admin, "bbraftSetPolicy", http.MethodPut, path+"/ssh_forwarding", `{"policy":"inherit"}`, http.StatusOK)
	if !strings.Contains(updated.Body.String(), `"install":"inherit"`) {
		t.Errorf("after inherit: %s", updated.Body)
	}
	h.refused(admin, "bbraftSetPolicy", http.MethodPut, path+"/nothing", `{"policy":"deny"}`, http.StatusNotFound, apierr.CodeNotFound)
	h.refused(admin, "bbraftSetPolicy", http.MethodPut, path+"/ssh_forwarding", `{"policy":""}`, http.StatusBadRequest, apierr.CodeInvalidRequest)
	h.refused(admin, "bbraftSetPolicy", http.MethodPut, path+"/ssh_forwarding", `{}x`, http.StatusBadRequest, apierr.CodeInvalidJSON)
	h.refused(admin, "bbraftSetAccountPolicy", http.MethodPut, path+"/ssh_forwarding/accounts/nobody", `{"policy":"deny"}`,
		http.StatusNotFound, apierr.CodeNotFound)
}
