package api_test

// A key limited to some sandboxes or environments changes no organization
// (item 18 of M2): PATCH /orgs/{org} and PATCH /orgs/active refuse it, as the
// member routes do.

import (
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestS17LimitedKeyCannotPatchOrg(t *testing.T) {
	validators := coreCompatValidators(t)
	for _, operation := range []string{"updateOrganization", "setActiveOrganization"} {
		for name, limit := range map[string]func(*auth.Identity){
			"sandboxes":    func(i *auth.Identity) { i.SandboxIDs = []string{"bx_23456782"} },
			"environments": func(i *auth.Identity) { i.EnvironmentIDs = []string{} },
		} {
			t.Run(operation+" "+name, func(t *testing.T) {
				w := orgsRoutesNewWorld(t)
				acme := db.OrgWireID(w.acme)
				target, body := "/api/v1/orgs/"+acme, `{"newSandboxesPrivate":true}`
				if operation == "setActiveOrganization" {
					target, body = "/api/v1/orgs/active", `{"org":"`+acme+`"}`
				}
				identity := orgsRoutesAs(w.alice)
				limit(&identity)
				recorder := w.do(http.MethodPatch, target, body, identity)
				if recorder.Code != http.StatusForbidden {
					t.Fatalf("limited key PATCH %s = %d, want 403 api_key_sandbox_forbidden: %s", target, recorder.Code, recorder.Body)
				}
				orgsRoutesWant(t, validators, operation, recorder, http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden)
				if org := w.store.orgs[w.acme]; org.NewSandboxesPrivate {
					t.Error("a limited key changed the org's default")
				}
				// The same person's full key still may.
				recorder = w.do(http.MethodPatch, target, body, orgsRoutesAs(w.alice))
				if recorder.Code != http.StatusOK {
					t.Errorf("full key PATCH %s = %d: %s", target, recorder.Code, recorder.Body)
				}
			})
		}
	}
}
