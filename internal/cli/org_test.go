package cli

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

const orgCLITestCode = "bbi_orgclitestvalue0123456789"

// orgCLITest is one command run against a server that answers every request
// with answer and keeps the request.
type orgCLITest struct {
	method, path, body string
}

func orgCLITestRun(t *testing.T, stdin string, answer map[string]any, args ...string) (orgCLITest, string) {
	t.Helper()
	var got orgCLITest
	env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		got = orgCLITest{r.Method, r.URL.EscapedPath(), string(body)}
		cliTestWriteJSON(t, w, http.StatusOK, answer)
	}, func(o *Options) { o.Stdin = strings.NewReader(stdin) })
	if code := env.run(t, args...); code != 0 {
		t.Fatalf("%q: exit %d, stderr %s", args, code, env.stderr)
	}
	return got, env.stdout.String()
}

// TestOrgCommandsRequests: each command makes its one request, with path parts
// escaped and members it was not given left out of the body.
func TestOrgCommandsRequests(t *testing.T) {
	for _, tc := range []struct {
		args               []string
		typ                string
		method, path, body string
	}{
		{[]string{"org", "create", "acme"}, "org.created", "POST", "/api/bbraft/orgs", `{"name":"acme"}`},
		{[]string{"org", "delete", "a/b"}, "org.deleted", "DELETE", "/api/bbraft/orgs/a%2Fb", ""},
		{[]string{"org", "transfer", "acme", "bo"}, "org.transferred", "POST", "/api/bbraft/orgs/acme/transfer", `{"member":"bo"}`},
		{[]string{"org", "members", "acme"}, "org_members.list", "GET", "/api/bbraft/orgs/acme/members", ""},
		{[]string{"org", "set-member", "acme", "bo", "--role", "admin"}, "org_member.updated", "PATCH", "/api/bbraft/orgs/acme/members/bo", `{"role":"admin"}`},
		{[]string{"org", "set-member", "acme", "bo", "--max-active", "0"}, "org_member.updated", "PATCH", "/api/bbraft/orgs/acme/members/bo", `{"maxActiveSandboxes":0}`},
		{[]string{"org", "set-member", "acme", "bo", "--no-max-active"}, "org_member.updated", "PATCH", "/api/bbraft/orgs/acme/members/bo", `{"maxActiveSandboxes":null}`},
		{[]string{"org", "remove", "acme", "bo"}, "org_member.removed", "DELETE", "/api/bbraft/orgs/acme/members/bo", ""},
		{[]string{"org", "invite", "acme"}, "org_invite.created", "POST", "/api/bbraft/orgs/acme/invites", `{"role":"member"}`},
		{[]string{"org", "invites", "acme"}, "org_invites.list", "GET", "/api/bbraft/orgs/acme/invites", ""},
		{[]string{"org", "revoke-invite", "acme", "i1"}, "org_invite.revoked", "DELETE", "/api/bbraft/orgs/acme/invites/i1", ""},
		{[]string{"org", "reassign", "acme", "bx_abcd2345", "bo"}, "sandbox.reassigned", "POST", "/api/bbraft/orgs/acme/sandboxes/bx_abcd2345/reassign", `{"member":"bo"}`},
		{[]string{"org", "snapshots", "acme"}, "org_snapshots.list", "GET", "/api/bbraft/orgs/acme/saved-snapshots", ""},
		{[]string{"org", "delete-snapshot", "acme", "web"}, "org_snapshot.deleted", "DELETE", "/api/bbraft/orgs/acme/saved-snapshots/web", ""},
	} {
		t.Run(strings.Join(tc.args[1:], " "), func(t *testing.T) {
			got, _ := orgCLITestRun(t, "", map[string]any{"ok": true, "type": tc.typ}, tc.args...)
			if want := (orgCLITest{tc.method, tc.path, tc.body}); got != want {
				t.Fatalf("request = %+v, want %+v", got, want)
			}
		})
	}
}

// TestOrgInviteCodeHandling: accept reads the code from stdin with "-", and no
// answer of accept echoes it.
func TestOrgInviteCodeHandling(t *testing.T) {
	answer := map[string]any{"ok": true, "type": "org_invite.accepted", "org": map[string]any{"id": "team_1", "name": "acme", "role": "member"}}
	got, out := orgCLITestRun(t, orgCLITestCode+"\n", answer, "org", "accept", "-")
	if got.body != `{"code":"`+orgCLITestCode+`"}` {
		t.Fatal("the request does not carry the code from stdin, trimmed")
	}
	if strings.Contains(out, orgCLITestCode) {
		t.Fatal("accept printed the code")
	}
}
