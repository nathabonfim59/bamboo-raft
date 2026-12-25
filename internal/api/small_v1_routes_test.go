package api_test

// The routes of the named snapshots, the caller address and the v1 hosted-port
// list and removal each have a rule in the route table (the server refuses to
// start without one) with the action and level of the route they alias, and
// each is a documented operation of the v1 API document.

import (
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestSmallV1RoutesHaveRules(t *testing.T) {
	want := map[string]authz.Rule{
		"GET " + api.PathNamedSnapshots:       {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"POST " + api.PathNamedSnapshots:      {Action: authz.SnapshotWrite, Level: authz.SandboxOwner, SandboxID: authz.SandboxIDBody},
		"GET " + api.PathNamedSnapshot:        {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"DELETE " + api.PathNamedSnapshot:     {Action: authz.SnapshotWrite, Level: authz.Account, OrgKey: true},
		"GET " + api.PathCallerAddress:        {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"GET " + api.PathSandboxHostedPorts:   {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + api.PathSandboxHostedPort: {Action: authz.Host, Level: authz.SandboxUse},
	}
	mux := http.NewServeMux()
	recorder := authz.NewRecorder(mux)
	named, err := api.NewNamedSnapshotHandlers(api.SavedSnapshotOptions{Store: &snapshotCompatStore{}})
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterNamedSnapshots(recorder, named)
	api.RegisterCallerAddress(recorder, api.NewCallerAddressHandler(api.CallerAddressOptions{}))
	// The routes are registered, never called: a typed nil store is enough.
	hosting, err := api.NewHosting(api.HostingOptions{Store: (*db.Store)(nil)})
	if err != nil {
		t.Fatal(err)
	}
	api.RegisterHostedPorts(recorder, hosting)

	registered := map[string]bool{}
	for _, pattern := range recorder.Patterns() {
		registered[pattern] = true
	}
	table := api.AuthzRoutes()
	for pattern, rule := range want {
		if !registered[pattern] {
			t.Errorf("%s is not registered", pattern)
		}
		if got, ok := table[pattern]; !ok || got != rule {
			t.Errorf("%s: rule = %+v (present %v), want %+v", pattern, got, ok, rule)
		}
	}
	for pattern := range registered {
		if _, ok := want[pattern]; !ok {
			t.Errorf("%s is registered but not in this test's list of the new routes", pattern)
		}
	}
	// Every pattern has a rule and the whole group passes the server's check.
	subset := authz.Table{}
	for pattern := range registered {
		subset[pattern] = table[pattern]
	}
	if err := authz.Check(subset, recorder.Patterns()); err != nil {
		t.Errorf("authz.Check: %v", err)
	}
}

func TestSmallV1RoutesAreInTheDocument(t *testing.T) {
	spec := compat.Load(t)
	routes := []struct {
		method string
		path   string
	}{
		{http.MethodGet, api.PathNamedSnapshots},
		{http.MethodPost, api.PathNamedSnapshots},
		{http.MethodGet, api.PathNamedSnapshot},
		{http.MethodDelete, api.PathNamedSnapshot},
		{http.MethodGet, api.PathCallerAddress},
		{http.MethodGet, api.PathSandboxHostedPorts},
		{http.MethodDelete, api.PathSandboxHostedPort},
	}
	for _, route := range routes {
		if !spec.HasOperation(route.method, route.path) {
			t.Errorf("%s %s is registered but absent from api/bbraft-v1.yaml", route.method, route.path)
		}
	}
}
