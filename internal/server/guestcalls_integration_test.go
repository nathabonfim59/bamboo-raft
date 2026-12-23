package server

import (
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/guestcalls"
)

// gcIntegCall makes one guest call from sandbox through nodefake, as the
// in-VM tool would, and returns the result as a runResponse. It waits out
// the pump's first stream and the fake's per-VM rate limit.
func gcIntegCall(env *runEnv, sandbox, method, path, body string) runResponse {
	env.t.Helper()
	var raw []byte
	if body != "" {
		raw = []byte(body)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		res, err := env.node.GuestCall(env.t.Context(), sandbox, method, path, raw)
		if err == nil {
			header := http.Header{}
			if ct := res.GetContentType(); ct != "" {
				header.Set("Content-Type", ct)
			}
			return runResponse{status: int(res.GetStatus()), header: header, body: res.GetBody()}
		}
		c := status.Code(err)
		retry := c == codes.ResourceExhausted || (c == codes.Unavailable && strings.Contains(err.Error(), "no server stream"))
		if !retry || time.Now().After(deadline) {
			env.t.Fatalf("guest call %s %s: %v", method, path, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// gcIntegHostedPorts decodes a hosts listing into its sandbox id and ports.
func gcIntegHostedPorts(t *testing.T, response runResponse) (string, []int) {
	t.Helper()
	var listed struct {
		SandboxID string `json:"sandboxId"`
		Hosts     []struct {
			Port int `json:"port"`
		} `json:"hosts"`
	}
	if err := json.Unmarshal(response.body, &listed); err != nil {
		t.Fatalf("hosts listing does not decode: %v", err)
	}
	ports := make([]int, 0, len(listed.Hosts))
	for _, h := range listed.Hosts {
		ports = append(ports, h.Port)
	}
	return listed.SandboxID, ports
}

// TestRunGuestCallsLateNode: a node that connects after the pump has looked
// for nodes can relay calls at once, not only after the pump's next look 10 s
// later. The pump is in the api role, so the news has to come from the nodehub
// role through the database. It needs BBRAFT_TEST_DATABASE_URL.
func TestRunGuestCallsLateNode(t *testing.T) {
	env := newRunEnv(t)
	env.start(config.Roles{config.RoleNodeHub: true, config.RoleLifecycle: true})
	env.start(config.Roles{config.RoleAPI: true})
	started := time.Now()
	env.waitAPI()
	time.Sleep(2 * guestcalls.DefaultMinRefreshGap) // the looks of the start are over
	env.startNode(0)
	env.waitNodeFresh()
	id := env.createSandbox(`{}`)
	env.waitReady(id)

	connected := time.Now()
	if got := gcIntegCall(env, id, http.MethodGet, "/api/v1/sandboxes/self", ""); got.status != http.StatusOK {
		t.Fatalf("get self: status = %d, want 200", got.status)
	}
	if waited := time.Since(connected); waited > 3*time.Second {
		t.Errorf("the first guest call worked after %v", waited)
	}
	if since := time.Since(started); since > guestcalls.DefaultRefreshInterval {
		t.Logf("the test took %v: the pump's regular look may have helped", since)
	}
}

// TestRunGuestCallsRealRoutes drives the real api role through the
// guest-call pump: nodefake plays the in-VM tool, the call crosses
// nodelink, the hub, the gateway and the pump, and runs on the protected
// routes as the sandbox's owner. A sandbox hosts its port, lists it and
// hides it with "self"; naming another sandbox of the same owner on the
// same node is 404 on every route and changes nothing. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunGuestCallsRealRoutes(t *testing.T) {
	env := newRunEnv(t)
	env.cfg.Edge.Domain = "on.example.test"
	env.cfg.Edge.URLPort = 443
	env.start(env.cfg.Roles)
	env.startNode(0)
	env.waitAPI()
	env.waitNodeFresh()
	v1, ext := runTestValidators(t)

	id := env.createSandbox(`{}`)
	other := env.createSandbox(`{}`) // same owner, same (only) node
	env.waitReady(id)
	env.waitReady(other)
	subdomain := "gcalls-" + strings.TrimPrefix(id, "bx_") + "-x"
	if patched := env.do(http.MethodPatch, "/api/v1/sandboxes/"+id, env.key, `{"subdomain":"`+subdomain+`"}`, nil); patched.status != http.StatusOK {
		t.Fatalf("set subdomain: status = %d, want 200", patched.status)
	}

	check := func(validator *compat.Validator, operation string, response runResponse, want int) {
		t.Helper()
		if response.status != want {
			t.Fatalf("%s: status = %d, want %d: %s", operation, response.status, want, response.body)
		}
		if ct := response.header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("%s: content type %q", operation, ct)
		}
		if err := validator.Response(operation, response.status, response.header, response.body); err != nil {
			t.Errorf("%s %d failed spec validation", operation, response.status)
		}
	}

	// Host with "self": the route sees the stamped id and the owner.
	hosted := gcIntegCall(env, id, http.MethodPost, "/api/v1/sandboxes/self/host", `{"port":3000}`)
	check(v1, "hostPort", hosted, http.StatusOK)
	var hostBody struct {
		Port int    `json:"port"`
		URL  string `json:"url"`
	}
	if err := json.Unmarshal(hosted.body, &hostBody); err != nil {
		t.Fatalf("host response does not decode: %v", err)
	}
	prefix := "https://" + subdomain + "-3000.on.example.test/?_token="
	token, ok := strings.CutPrefix(hostBody.URL, prefix)
	if hostBody.Port != 3000 || !ok || token == "" {
		t.Fatal("hosted URL or port has the wrong shape")
	}

	got := gcIntegCall(env, id, http.MethodGet, "/api/v1/sandboxes/self", "")
	check(v1, "get", got, http.StatusOK)
	if !strings.Contains(string(got.body), `"`+id+`"`) {
		t.Fatal("get self does not return the caller's sandbox")
	}

	listed := gcIntegCall(env, id, http.MethodGet, "/api/bbraft/sandboxes/self/hosts", "")
	check(ext, "bbraftListHostedPorts", listed, http.StatusOK)
	if sandbox, ports := gcIntegHostedPorts(t, listed); sandbox != id || len(ports) != 1 || ports[0] != 3000 {
		t.Fatalf("listing: sandbox %s ports %v, want %s [3000]", sandbox, ports, id)
	}

	// Another sandbox of the same owner on the same node: only the id
	// check stands between the guest and it.
	for _, request := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/v1/sandboxes/" + other + "/host", `{"port":4000}`},
		{http.MethodGet, "/api/v1/sandboxes/" + other, ""},
		{http.MethodGet, "/api/bbraft/sandboxes/" + other + "/hosts", ""},
		{http.MethodDelete, "/api/bbraft/sandboxes/" + other + "/hosts/3000", ""},
	} {
		response := gcIntegCall(env, id, request.method, request.path, request.body)
		if response.status != http.StatusNotFound {
			t.Fatalf("%s %s from %s: status = %d, want 404", request.method, request.path, id, response.status)
		}
		if strings.Contains(string(response.body), other) {
			t.Fatalf("%s %s: the 404 names the other sandbox", request.method, request.path)
		}
	}
	otherHosts := env.do(http.MethodGet, "/api/bbraft/sandboxes/"+other+"/hosts", env.key, "", nil)
	if otherHosts.status != http.StatusOK {
		t.Fatalf("list other with the key: status = %d", otherHosts.status)
	}
	if _, ports := gcIntegHostedPorts(t, otherHosts); len(ports) != 0 {
		t.Fatalf("the other sandbox gained hosted ports %v", ports)
	}

	hidden := gcIntegCall(env, id, http.MethodDelete, "/api/bbraft/sandboxes/self/hosts/3000", "")
	check(ext, "bbraftHideHostedPort", hidden, http.StatusOK)
	relisted := gcIntegCall(env, id, http.MethodGet, "/api/bbraft/sandboxes/"+id+"/hosts", "")
	check(ext, "bbraftListHostedPorts", relisted, http.StatusOK)
	if _, ports := gcIntegHostedPorts(t, relisted); len(ports) != 0 {
		t.Fatalf("hidden port still listed: %v", ports)
	}

	logs := env.logs.String()
	if strings.Contains(logs, token) {
		t.Error("the server log carries the port token")
	}
	if !strings.Contains(logs, "guest call") || !strings.Contains(logs, "POST /api/v1/sandboxes/{S}/host") {
		t.Error("no guest-call audit line for the host call")
	}
}
