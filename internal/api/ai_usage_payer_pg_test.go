package api_test

// What GET /sandboxes/{id}/ai-usage says about whose key paid, in an
// organization: the payer and the organization's owner and admins read the key
// and the profile, no other member does. The route runs behind the access step
// of the api role. They skip without BBRAFT_TEST_DATABASE_URL. Helpers carry the
// aiUseAPI prefix.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// aiUseAPIOrg is a private sandbox of an organization. Its creator, a member,
// made it under their own environment, which names their credential profile,
// and it was used with their keys and with a key of an earlier member.
type aiUseAPIOrg struct {
	h       *credAPIHarness
	sandbox string
	profile string
	// The people of the organization: only owner and admin manage it.
	owner, admin, creator, earlier, viewer string
}

func aiUseAPIOrgNew(t *testing.T) aiUseAPIOrg {
	t.Helper()
	h := aiUseAPINew(t, false)
	f := aiUseAPIOrg{
		h: h, owner: h.owner("payer-owner"), admin: h.owner("payer-admin"), creator: h.owner("payer-creator"),
		earlier: h.owner("payer-earlier"), viewer: h.owner("payer-viewer"),
	}
	org, err := h.store.CreateOrg(t.Context(), uuid.MustParse(f.owner), "payer-org")
	if err != nil {
		t.Fatal(err)
	}
	for person, role := range map[string]db.OrgRole{f.admin: db.OrgAdmin, f.creator: db.OrgMember, f.earlier: db.OrgMember, f.viewer: db.OrgMember} {
		if err := h.store.AddMember(t.Context(), org.ID, uuid.MustParse(person), role); err != nil {
			t.Fatal(err)
		}
	}
	named, err := h.store.CreateCredentialProfile(t.Context(), uuid.MustParse(f.creator), "named", "")
	if err != nil {
		t.Fatal(err)
	}
	f.profile = named.ID.String()
	environment := envDecodeList(t, h.do(f.creator, "environments", http.MethodGet, api.PathEnvironments, "", http.StatusOK))[0].ID
	h.do(f.creator, "updateEnvironment", http.MethodPut, api.PathEnvironments+"/"+environment, `{"credentialProfileId":"named"}`, http.StatusOK)
	f.sandbox = aiUseAPISandbox(t, h, org.ID.String(), "team")
	if _, err := h.store.Pool().Exec(t.Context(), `
		UPDATE sandboxes SET created_by = $2, visibility = 'private',
			environment_version_id = (SELECT id FROM environment_versions WHERE environment_id = $3::uuid ORDER BY number DESC LIMIT 1)
		WHERE id = $1`, f.sandbox, f.creator, environment); err != nil {
		t.Fatal(err)
	}
	earlierProfile := uuid.NewV7()
	for _, u := range []struct {
		payer             string
		profile           uuid.UUID
		credential, model string
		requests          int64
	}{
		{f.creator, named.ID, "custom:CREATOR_ONE", "", 2},
		{f.creator, named.ID, "custom:CREATOR_TWO", "", 3},
		{f.creator, named.ID, "openai-api-key", "gpt-x", 5},
		{f.earlier, earlierProfile, "custom:EARLIER_KEY", "", 7},
	} {
		if err := h.store.AddAIUsage(t.Context(), []db.AIUsageAdd{{
			AIUsageKey: db.AIUsageKey{
				Day: aiUseAPINow, SandboxID: f.sandbox, Owner: org.ID, WalletOwner: uuid.MustParse(u.payer),
				Profile: u.profile, Credential: u.credential, Model: u.model,
			},
			AIUsageCounters: db.AIUsageCounters{Requests: u.requests},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	f.serve(t, h.store)
	return f
}

// serve replaces the harness's routes with the usage routes over store, behind
// the access step.
func (f aiUseAPIOrg) serve(t *testing.T, store api.AIUsageStore) {
	t.Helper()
	access, err := api.NewSandboxAccess(api.SandboxAccessOptions{Store: f.h.store})
	if err != nil {
		t.Fatal(err)
	}
	usage, err := api.NewAIUsageHandlers(api.AIUsageOptions{Store: store, Now: func() time.Time { return aiUseAPINow }})
	if err != nil {
		t.Fatal(err)
	}
	f.h.mux = http.NewServeMux()
	routes := authz.NewRecorder(f.h.mux)
	routes.Wrap(api.AuthzRoutes(), access.Wrap)
	api.RegisterAIUsage(routes, usage)
}

type aiUseAPIPayerAnswer struct {
	CredentialProfileID *string              `json:"credentialProfileId"`
	Usage               []api.AIUsageRowWire `json:"usage"`
	Totals              api.AIUsageTotals    `json:"totals"`
}

// read returns the raw body person gets for the sandbox's usage, and what it
// says.
func (f aiUseAPIOrg) read(t *testing.T, person string) (string, aiUseAPIPayerAnswer) {
	t.Helper()
	body := f.h.do(person, "getSandboxAiUsage", http.MethodGet, "/api/v1/sandboxes/"+f.sandbox+"/ai-usage", "", http.StatusOK).Body.Bytes()
	return string(body), aiUseAPIDecode[aiUseAPIPayerAnswer](t, body)
}

// aiUseAPILines writes each line as credential|model|requests.
func aiUseAPILines(rows []api.AIUsageRowWire) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = fmt.Sprintf("%s|%s|%d", r.Credential, r.Model, r.Requests)
	}
	return out
}

// TestSandboxAIUsageHidesPayerKey: a line names its key to the payer and to the
// organization's owner and admins. Anyone else reads "creator", with those
// lines summed by day and model.
func TestSandboxAIUsageHidesPayerKey(t *testing.T) {
	f := aiUseAPIOrgNew(t)
	all := []string{"custom:CREATOR_ONE||2", "custom:CREATOR_TWO||3", "custom:EARLIER_KEY||7", "openai-api-key|gpt-x|5"}
	for _, c := range []struct {
		who, person   string
		lines, hidden []string
	}{
		{
			"a member who sees the sandbox", f.viewer,
			[]string{"creator||12", "creator|gpt-x|5"},
			[]string{"CREATOR_ONE", "CREATOR_TWO", "EARLIER_KEY", "openai-api-key"},
		},
		{
			"the member who made it", f.creator,
			[]string{"creator||7", "custom:CREATOR_ONE||2", "custom:CREATOR_TWO||3", "openai-api-key|gpt-x|5"},
			[]string{"EARLIER_KEY"},
		},
		{
			"a member who paid before", f.earlier,
			[]string{"creator||5", "creator|gpt-x|5", "custom:EARLIER_KEY||7"},
			[]string{"CREATOR_ONE", "CREATOR_TWO", "openai-api-key"},
		},
		{"an admin", f.admin, all, nil},
		{"the organization's owner", f.owner, all, nil},
	} {
		body, got := f.read(t, c.person)
		if slices.ContainsFunc(c.hidden, func(key string) bool { return strings.Contains(body, key) }) {
			t.Errorf("%s reads another payer's key: %s", c.who, body)
		}
		if lines := aiUseAPILines(got.Usage); !slices.Equal(lines, c.lines) {
			t.Errorf("%s reads the lines %q, want %q", c.who, lines, c.lines)
		}
		if got.Totals.Requests != 17 {
			t.Errorf("%s reads %d requests in total, want 17", c.who, got.Totals.Requests)
		}
	}
}

// TestSandboxAIUsageHidesPayerProfile: the profile is named to its owner and to
// the organization's owner and admins.
func TestSandboxAIUsageHidesPayerProfile(t *testing.T) {
	f := aiUseAPIOrgNew(t)
	for _, c := range []struct {
		who, person string
		sees        bool
	}{
		{"a member who sees the sandbox", f.viewer, false},
		{"a member who paid before", f.earlier, false},
		{"the member who made it", f.creator, true},
		{"an admin", f.admin, true},
		{"the organization's owner", f.owner, true},
	} {
		body, got := f.read(t, c.person)
		switch {
		case !c.sees && (got.CredentialProfileID != nil || strings.Contains(body, f.profile)):
			t.Errorf("%s reads the payer's credential profile: %s", c.who, body)
		case c.sees && (got.CredentialProfileID == nil || *got.CredentialProfileID != f.profile):
			t.Errorf("%s does not read the credential profile %s: %s", c.who, f.profile, body)
		}
	}
}

// aiUseAPIMembership is a store whose membership read answers err.
type aiUseAPIMembership struct {
	api.AIUsageStore
	err error
}

func (s aiUseAPIMembership) PersonOrg(context.Context, uuid.UUID, uuid.UUID) (db.OrgMembership, error) {
	return db.OrgMembership{}, s.err
}

// TestSandboxAIUsageMembershipUnread: without a membership to go by nothing of
// another payer is shown: not to a caller who is no longer a member when the
// handler looks, and not when the read fails.
func TestSandboxAIUsageMembershipUnread(t *testing.T) {
	f := aiUseAPIOrgNew(t)

	f.serve(t, aiUseAPIMembership{AIUsageStore: f.h.store, err: db.ErrNotFound})
	body, got := f.read(t, f.owner)
	if strings.Contains(body, "CREATOR_ONE") || got.CredentialProfileID != nil {
		t.Errorf("a caller without a membership reads another payer's key or profile: %s", body)
	}

	f.serve(t, aiUseAPIMembership{AIUsageStore: f.h.store, err: errors.New("membership unreadable")})
	failed := f.h.do(f.owner, "", http.MethodGet, "/api/v1/sandboxes/"+f.sandbox+"/ai-usage", "", http.StatusInternalServerError)
	if strings.Contains(failed.Body.String(), "CREATOR_ONE") {
		t.Errorf("a failed membership read answers the usage: %s", failed.Body)
	}
}
