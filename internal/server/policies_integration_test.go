package server

// The policies through the real roles: the admin routes, the keys and tunnels in the
// fake node's sandbox and what a sandbox's users read. They need
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it).

import (
	"net/http"
	"os"
	"path/filepath"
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

// TestRunQuickTunnelsPolicy: denying an organization ends the tunnel that runs in its
// sandbox, takes it off the list and refuses another. The tunnel is a stand-in that
// is found as cloudflared is, by its command line; nothing is downloaded.
func TestRunQuickTunnelsPolicy(t *testing.T) {
	r := membersRunStart(t)
	id := shareRunSandbox(r, "shared")
	path := "/api/bbraft/sandboxes/" + id + "/tunnels"
	dir := filepath.Join(shareRunHome(r.nodeRoot, id), ".cache/bbraft/tunnels")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cloudflared-test"), []byte("#!/bin/bash\nwhile :; do sleep 0.2; done\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := r.store.OpenTunnel(t.Context(), r.org.ID, id, r.mate.ID, 3000); err != nil {
		t.Fatal(err)
	}
	if err := r.store.SetTunnelURL(t.Context(), r.org.ID, id, 3000, "https://test.trycloudflare.com"); err != nil {
		t.Fatal(err)
	}
	command := `{"command":"setsid ~/.cache/bbraft/tunnels/cloudflared-test tunnel --url http://localhost:3000 </dev/null >/dev/null 2>&1 & sleep 0.5"}`
	if got := r.do(http.MethodPost, api.PathSandboxes+"/"+id+"/commands", r.mateKey, command, nil); got.status != http.StatusOK {
		t.Fatalf("start the stand-in = %d %s", got.status, got.body)
	}
	list := func() string { return string(r.do(http.MethodGet, path, r.mateKey, "", nil).body) }
	if got := list(); !strings.Contains(got, `"running":true`) {
		t.Fatalf("control: the tunnel does not run: %s", got)
	}
	deny := api.PathAdminPolicies + "/" + api.FeatureQuickTunnels + "/accounts/" + db.OrgWireID(r.org.ID)
	if got := r.do(http.MethodPut, deny, r.key, `{"policy":"deny"}`, nil); got.status != http.StatusOK {
		t.Fatalf("deny = %d %s", got.status, got.body)
	}
	r.waitFor(20*time.Second, "the tunnel to end", func() bool { return strings.Contains(list(), `"tunnels":[]`) })
	probe := r.do(http.MethodPost, api.PathSandboxes+"/"+id+"/commands", r.mateKey,
		`{"command":"pgrep -f \"$HOME/.cache/bbraft/tunnels/cloudflared-[t]est\" || echo none"}`, nil)
	if !strings.Contains(string(probe.body), "none") {
		t.Errorf("the process of the tunnel is still there: %s", probe.body)
	}
	membersRunWant(t, "another tunnel", r.do(http.MethodPost, path, r.mateKey, `{"port":3000}`, nil),
		http.StatusForbidden, apierr.CodeForbidden)
}
