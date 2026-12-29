package server

// The SSH forwarding policy through the real roles: the admin routes, the keys on
// the fake node's disk and what a sandbox's users read. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it).

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestRunSSHForwardingPolicy: only an install admin sets the policy; denying an
// organization takes its members' keys off the running sandbox, the same key comes
// back with a line that refuses forwarding, and allowing it again lifts that.
func TestRunSSHForwardingPolicy(t *testing.T) {
	r := membersRunStart(t)
	id := shareRunSandbox(r, "shared")
	shareRunAdd(r, r.key, id, shareRunPersonKey)
	shareRunAdd(r, r.mateKey, id, shareRunMateKey)
	path := api.PathAdminPolicies + "/" + api.FeatureSSHForwarding
	org := path + "/accounts/" + db.OrgWireID(r.org.ID)
	set := func(path, policy string) {
		t.Helper()
		if got := r.do(http.MethodPut, path, r.key, `{"policy":"`+policy+`"}`, nil); got.status != http.StatusOK {
			t.Fatalf("set %s to %s = %d %s", path, policy, got.status, got.body)
		}
	}
	reads := func(want string) {
		t.Helper()
		got := r.do(http.MethodGet, "/api/bbraft/sandboxes/"+id+"/policies", r.mateKey, "", nil)
		if got.status != http.StatusOK || !strings.Contains(string(got.body), want) {
			t.Errorf("the mate reads %d %s, want %s", got.status, got.body, want)
		}
	}
	for what, key := range map[string]string{"a member": r.mateKey, "an organization key": r.orgKey} {
		if got := r.do(http.MethodPut, path, key, `{"policy":"deny"}`, nil); got.status != http.StatusForbidden {
			t.Errorf("%s sets the policy: %d %s, want 403", what, got.status, got.body)
		}
	}
	membersRunWant(t, "an unknown feature", r.do(http.MethodPut, api.PathAdminPolicies+"/nothing", r.key, `{"policy":"deny"}`, nil),
		http.StatusNotFound, apierr.CodeNotFound)
	membersRunWant(t, "an unknown policy", r.do(http.MethodPut, path, r.key, `{"policy":"maybe"}`, nil),
		http.StatusBadRequest, apierr.CodeInvalidRequest)
	reads(`"allowed":true,"source":"default"`)

	set(org, "deny")
	r.waitFor(10*time.Second, "both keys to leave the running VM", func() bool {
		keys := shareRunAuthorized(r, id)
		return !strings.Contains(keys, shareRunPersonKey) && !strings.Contains(keys, shareRunMateKey)
	})
	reads(`"allowed":false,"source":"organization"`)
	shareRunAdd(r, r.mateKey, id, shareRunMateKey)
	if keys := shareRunAuthorized(r, id); !strings.Contains(keys, "no-port-forwarding "+shareRunMateKey) {
		t.Errorf("the key came back without the refusal:\n%s", keys)
	}

	set(path+"/accounts/"+r.mate.Name, "allow")
	reads(`"allowed":true,"source":"account"`)
	shareRunAdd(r, r.mateKey, id, shareRunMateKey)
	if keys := shareRunAuthorized(r, id); strings.Contains(keys, "no-port-forwarding") {
		t.Errorf("the refusal stayed after the person was allowed:\n%s", keys)
	}
}
