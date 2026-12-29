package server

// The members extension on a running server: what a removal or a suspension
// ends, what an org owner may do with a sandbox its creator left behind, and
// who reaches the admin routes. They need BBRAFT_TEST_DATABASE_URL and skip
// without it. Every helper carries the membersRun prefix.

import (
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// membersRunStart is accessRunStart with the org's owner as install admin and a
// short key re-check.
func membersRunStart(t *testing.T) accessRun {
	t.Helper()
	env := newRunEnv(t)
	env.cfg.Server.IPRateLimit, env.cfg.Server.IPRateLimitTracked = 1_000_000, 1000
	env.cfg.Auth.AdminAccounts = []string{env.owner}
	env.startRoles(config.Roles{config.RoleAPI: true, config.RoleLifecycle: true, config.RoleNodeHub: true}, memstore.New(),
		func(o *Options) { o.APIKeys.RecheckEvery = 50 * time.Millisecond })
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()
	r := accessRun{runEnv: env}
	var err error
	if r.person, err = env.store.EnsureAccount(t.Context(), env.owner); err != nil {
		t.Fatal(err)
	}
	if r.mate, err = env.store.EnsureAccount(t.Context(), "members-run-mate"); err != nil {
		t.Fatal(err)
	}
	if r.org, err = env.store.CreateOrg(t.Context(), r.person.ID, "members-run-org"); err != nil {
		t.Fatal(err)
	}
	if err := env.store.AddMember(t.Context(), r.org.ID, r.mate.ID, db.OrgMember); err != nil {
		t.Fatal(err)
	}
	r.mateKey = r.newKey(r.mate.ID, db.NewAPIKey{})
	r.orgKey = r.newKey(r.mate.ID, db.NewAPIKey{OrgID: &r.org.ID})
	return r
}

// membersRunWant asserts the status and error code of a response.
func membersRunWant(t *testing.T, what string, response runResponse, status int, code string) {
	t.Helper()
	if got := accessRunCode(t, response); response.status != status || got != code {
		t.Errorf("%s: status %d code %q, want %d %q (body %s)", what, response.status, got, status, code, response.body)
	}
}

// membersRunStream opens the event stream of a sandbox with key and returns a
// channel that receives its whole body once the server ends it.
func membersRunStream(r accessRun, key, sandbox string) <-chan string {
	r.t.Helper()
	return membersRunOpen(r, http.MethodGet, strings.Replace(api.PathSandboxEventsStream, "{"+api.ParamSandboxID+"}", sandbox, 1), key, "")
}

// membersRunOpen is membersRunStream for any request that a stream answers.
func membersRunOpen(r accessRun, method, path, key, body string) <-chan string {
	r.t.Helper()
	ctx, cancel := context.WithTimeout(r.t.Context(), 30*time.Second)
	r.t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, method, r.apiBase+path, strings.NewReader(body))
	if err != nil {
		r.t.Fatal(err)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Authorization", "Bearer "+key)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		r.t.Fatalf("open the stream: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		r.t.Fatalf("open the stream: status %d, body %s", response.StatusCode, body)
	}
	ended := make(chan string, 1)
	go func() {
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			body = append(body, "read: "+err.Error()...)
		}
		ended <- string(body)
	}()
	return ended
}

// membersRunEnds waits for a stream to end with the error code.
func membersRunEnds(t *testing.T, what string, ended <-chan string, code string) {
	t.Helper()
	select {
	case body := <-ended:
		if !strings.Contains(body, `"`+code+`"`) {
			t.Errorf("%s: the stream ended without %s: %s", what, code, body)
		}
	case <-time.After(10 * time.Second):
		t.Errorf("%s: the stream is still open", what)
	}
}

// membersRunStillOpen fails when the stream ended.
func membersRunStillOpen(t *testing.T, what string, ended <-chan string) {
	t.Helper()
	select {
	case body := <-ended:
		t.Errorf("%s: the stream ended: %s", what, body)
	case <-time.After(300 * time.Millisecond):
	}
}

// membersRunPath is a member route of the run's org.
func membersRunPath(r accessRun, rest string) string {
	return "/api/bbraft/orgs/" + db.OrgWireID(r.org.ID) + rest
}

// membersRunOrgSandbox makes a ready sandbox in the org with key.
func membersRunOrgSandbox(r accessRun, key string) accessRunSandbox {
	r.t.Helper()
	body := r.orgBody()
	id := r.create(key, body, nil)
	return r.ready(key, id, r.org.ID)
}

// TestMemberRemovalEndsAccess: removing a member ends their open stream on an
// org sandbox and their next request, with a personal key and with an org key.
func TestMemberRemovalEndsAccess(t *testing.T) {
	r := membersRunStart(t)
	sandbox := membersRunOrgSandbox(r, r.mateKey)
	path := "/api/v1/sandboxes/" + sandbox.id
	personal := membersRunStream(r, r.mateKey, sandbox.id)
	orgStream := membersRunStream(r, r.orgKey, sandbox.id)
	membersRunStillOpen(t, "personal key before the removal", personal)

	membersRunWant(t, "remove", r.do(http.MethodDelete, membersRunPath(r, "/members/"+r.mate.ID.String()), r.key, "", nil),
		http.StatusOK, "")

	membersRunEnds(t, "personal key", personal, apierr.CodeNotOrgMember)
	membersRunEnds(t, "org key", orgStream, apierr.CodeAPIKeyRevoked)
	membersRunWant(t, "personal key get", r.do(http.MethodGet, path, r.mateKey, "", nil),
		http.StatusNotFound, apierr.CodeNotFound)
	membersRunWant(t, "org key get", r.do(http.MethodGet, path, r.orgKey, "", nil),
		http.StatusUnauthorized, apierr.CodeUnauthorized)
	membersRunWant(t, "create in the org", r.do(http.MethodPost, api.PathSandboxes, r.mateKey, r.orgBody(), nil),
		http.StatusForbidden, apierr.CodeNotOrgMember)
	membersRunWant(t, "the owner keeps the sandbox", r.do(http.MethodGet, path, r.key, "", nil), http.StatusOK, "")
}

// TestFormerMemberSandboxDelete: once its creator left, an org sandbox may be
// deleted, and nothing else, by the org's owner.
func TestFormerMemberSandboxDelete(t *testing.T) {
	r := membersRunStart(t)
	third, err := r.store.EnsureAccount(t.Context(), "members-run-third")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.store.AddMember(t.Context(), r.org.ID, third.ID, db.OrgMember); err != nil {
		t.Fatal(err)
	}
	thirdKey := r.newKey(third.ID, db.NewAPIKey{})
	// An org sandbox is shared unless the create says otherwise.
	body := `{"type":"small","visibility":"private","org":"` + db.OrgWireID(r.org.ID) + `"}`
	sandbox := r.ready(r.mateKey, r.create(r.mateKey, body, nil), r.org.ID)
	path := "/api/v1/sandboxes/" + sandbox.id
	// Every delete confirms, so a refusal is the access step's.
	confirm := map[string]string{api.ConfirmDeleteHeader: sandbox.id}
	deleteRoute := "DELETE " + api.PathSandbox
	// The routes above view level are the creator's while it is private, so the
	// owner is refused on every one and sending them changes nothing.
	routes := slices.DeleteFunc(accessRunRoutes(t), func(a accessRunRoute) bool {
		return a.rule.Level == authz.SandboxView || a.pattern == deleteRoute
	})
	answers := func() []string {
		t.Helper()
		out := make([]string, len(routes))
		for i, route := range routes {
			response := route.send(r, r.key, sandbox)
			if response.status < http.StatusBadRequest {
				t.Fatalf("%s by the org owner = %d, want a refusal", route.pattern, response.status)
			}
			out[i] = accessRunCode(t, response)
		}
		return out
	}
	before := answers()
	membersRunWant(t, "delete while the creator is a member", r.do(http.MethodDelete, path, r.key, "", confirm),
		http.StatusForbidden, apierr.CodeOwnerOnly)

	membersRunWant(t, "remove", r.do(http.MethodDelete, membersRunPath(r, "/members/"+r.mate.ID.String()), r.key, "", nil),
		http.StatusOK, "")

	for i, got := range answers() {
		if got != before[i] {
			t.Errorf("%s: %q after the creator left, %q before", routes[i].pattern, got, before[i])
		}
	}
	membersRunWant(t, "delete by another member", r.do(http.MethodDelete, path, thirdKey, "", confirm),
		http.StatusForbidden, apierr.CodeOwnerOnly)
	deleted := r.do(http.MethodDelete, path, r.key, "", confirm)
	var accepted struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	if deleted.status >= http.StatusBadRequest || json.Unmarshal(deleted.body, &accepted) != nil || accepted.Operation.ID == "" {
		t.Fatalf("delete by the owner: status %d, body %s", deleted.status, deleted.body)
	}
	operation := strings.Replace(api.PathDeletionOperation, "{"+api.ParamOperationID+"}", accepted.Operation.ID, 1) +
		"?org=" + db.OrgWireID(r.org.ID)
	membersRunWant(t, "the owner follows the deletion", r.do(http.MethodGet, operation, r.key, "", nil), http.StatusOK, "")
	membersRunWant(t, "another member does not", r.do(http.MethodGet, operation, thirdKey, "", nil),
		http.StatusNotFound, apierr.CodeNotFound)
}

// TestSuspendedAccountAndOrg: a suspension refuses the next request of every
// key and ends open streams.
func TestSuspendedAccountAndOrg(t *testing.T) {
	r := membersRunStart(t)
	second := r.newKey(r.mate.ID, db.NewAPIKey{})
	sandbox := membersRunOrgSandbox(r, r.mateKey)
	path := "/api/v1/sandboxes/" + sandbox.id
	requests := []struct{ method, path, body string }{
		{http.MethodGet, api.PathOrgs, ""},
		{http.MethodGet, api.PathSandboxes, ""},
		{http.MethodPost, api.PathSandboxes, `{"type":"small"}`},
		{http.MethodGet, api.PathAPIKeys, ""},
		{http.MethodGet, path, ""},
		{http.MethodGet, api.PathInfo, ""},
		{http.MethodPost, api.PathExtInviteAccept, `{"code":"bbi_none"}`},
	}
	refused := func(what string, keys ...string) {
		t.Helper()
		for _, key := range keys {
			for _, req := range requests {
				membersRunWant(t, what+": "+req.method+" "+req.path, r.do(req.method, req.path, key, req.body, nil),
					http.StatusForbidden, apierr.CodeOrgSuspended)
			}
		}
	}
	admin := func(account, verb string) {
		t.Helper()
		membersRunWant(t, verb+" "+account, r.do(http.MethodPost, "/api/bbraft/admin/accounts/"+account+"/"+verb, r.key, "", nil),
			http.StatusOK, "")
	}

	stream := membersRunStream(r, r.mateKey, sandbox.id)
	membersRunStillOpen(t, "before the suspension", stream)
	admin("members-run-mate", "suspend")
	membersRunEnds(t, "suspended account", stream, apierr.CodeOrgSuspended)
	refused("suspended account", r.mateKey, second, r.orgKey)
	membersRunWant(t, "the owner is not suspended", r.do(http.MethodGet, path, r.key, "", nil), http.StatusOK, "")
	admin("members-run-mate", "unsuspend")
	membersRunWant(t, "after unsuspend", r.do(http.MethodGet, path, r.mateKey, "", nil), http.StatusOK, "")

	// The org: its keys everywhere, and every member on what is in it.
	stream = membersRunStream(r, r.mateKey, sandbox.id)
	if _, err := r.store.SetSuspended(t.Context(), r.org.ID, true); err != nil {
		t.Fatal(err)
	}
	membersRunEnds(t, "suspended org", stream, apierr.CodeOrgSuspended)
	membersRunWant(t, "org key", r.do(http.MethodGet, api.PathOrgs, r.orgKey, "", nil),
		http.StatusForbidden, apierr.CodeOrgSuspended)
	membersRunWant(t, "member on the org sandbox", r.do(http.MethodGet, path, r.mateKey, "", nil),
		http.StatusForbidden, apierr.CodeOrgSuspended)
	membersRunWant(t, "member's own wallet", r.do(http.MethodGet, api.PathSandboxes, r.mateKey, "", nil), http.StatusOK, "")
	membersRunWant(t, "member leaves the suspended org",
		r.do(http.MethodDelete, membersRunPath(r, "/members/members-run-mate"), r.mateKey, "", nil), http.StatusOK, "")
}

// TestAdminRoutesNeedInstallAdmin: every admin route of the registry refuses
// anyone but an install admin's unlimited personal key.
func TestAdminRoutesNeedInstallAdmin(t *testing.T) {
	r := membersRunStart(t)
	var admin []string
	for pattern, rule := range api.AuthzRoutes() {
		isAdminPath := strings.Contains(pattern, " /api/bbraft/admin/")
		if isAdminPath != (rule.Level == authz.InstallAdmin) {
			t.Errorf("%s has level %s", pattern, rule.Level)
		}
		if isAdminPath {
			admin = append(admin, pattern)
		}
	}
	if len(admin) != 7 {
		t.Fatalf("admin routes = %v, want seven", admin)
	}
	personOrgKey := r.newKey(r.person.ID, db.NewAPIKey{OrgID: &r.org.ID})
	limited := r.newKey(r.person.ID, db.NewAPIKey{SandboxIDs: []string{"bx_" + strings.Repeat("b", 20)}})
	environmentLimited := r.newKey(r.person.ID, db.NewAPIKey{EnvironmentIDs: []uuid.UUID{uuid.NewV7()}})
	callers := []struct {
		name, key, code string
	}{
		{"a person who is no admin", r.mateKey, apierr.CodeForbidden},
		{"an admin's org key", personOrgKey, apierr.CodeAPIKeyOrgForbidden},
		{"an admin's sandbox-limited key", limited, apierr.CodeForbidden},
		{"an admin's environment-limited key", environmentLimited, apierr.CodeForbidden},
	}
	slices.Sort(admin)
	for _, pattern := range admin {
		method, path, _ := strings.Cut(pattern, " ")
		path = samplePathParam.ReplaceAllString(path, "members-run-mate")
		body := ""
		if method == http.MethodPost {
			body = `{"name":"made-by-a-stranger"}`
		}
		for _, caller := range callers {
			membersRunWant(t, caller.name+": "+pattern, r.do(method, path, caller.key, body, nil),
				http.StatusForbidden, caller.code)
		}
	}
	if got := membersRunCount(t, r.runEnv, `SELECT count(*) FROM accounts WHERE name = 'made-by-a-stranger' OR suspended_at IS NOT NULL`); got != 0 {
		t.Errorf("a refused admin request changed %d accounts", got)
	}

	created := r.do(http.MethodPost, "/api/bbraft/admin/accounts", r.key, `{"name":"members-run-new"}`, nil)
	var account struct {
		Key string `json:"key"`
	}
	if created.status != http.StatusCreated || json.Unmarshal(created.body, &account) != nil || account.Key == "" {
		t.Fatalf("create account: status %d", created.status)
	}
	membersRunWant(t, "the new account's key", r.do(http.MethodGet, api.PathOrgs, account.Key, "", nil), http.StatusOK, "")
	if strings.Contains(r.logs.String(), account.Key) {
		t.Error("the new account's key is in the log")
	}
}

// TestInviteCodeStaysOutOfLogs: neither making an invite nor accepting it, with
// the code still good or already used, writes the code to the server's log.
func TestInviteCodeStaysOutOfLogs(t *testing.T) {
	r := membersRunStart(t)
	third, err := r.store.EnsureAccount(t.Context(), "members-run-third")
	if err != nil {
		t.Fatal(err)
	}
	thirdKey := r.newKey(third.ID, db.NewAPIKey{})
	made := r.do(http.MethodPost, membersRunPath(r, "/invites"), r.key, `{"role":"member"}`, nil)
	var invite struct {
		Code string `json:"code"`
	}
	if made.status != http.StatusCreated || json.Unmarshal(made.body, &invite) != nil || invite.Code == "" {
		t.Fatalf("create invite: status %d", made.status)
	}
	body := `{"code":"` + invite.Code + `"}`
	membersRunWant(t, "accept", r.do(http.MethodPost, api.PathExtInviteAccept, thirdKey, body, nil), http.StatusOK, "")
	membersRunWant(t, "accept again", r.do(http.MethodPost, api.PathExtInviteAccept, thirdKey, body, nil),
		http.StatusNotFound, apierr.CodeInviteInvalid)
	if strings.Contains(r.logs.String(), strings.TrimPrefix(invite.Code, db.InviteCodePrefix)) {
		t.Error("the invite code is in the log")
	}
}

// membersRunCount reads one number from the run's database.
func membersRunCount(t *testing.T, e *runEnv, query string) int64 {
	t.Helper()
	var n int64
	if err := e.store.Pool().QueryRow(t.Context(), query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
