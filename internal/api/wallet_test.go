package api_test

// Wallet resolution (design 3.3): the order of the sources, each error code,
// the org key rules. They run on the in-memory orgsFakeStore, so they need no
// service. The made-up alias header X-Example-Org stands for an operator's
// -api.org-header-aliases. Helpers carry the walletT prefix.

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const walletTAlias = "X-Example-Org"

// walletTWorld is a person with orgs of every kind.
type walletTWorld struct {
	store *orgsFakeStore
	alice uuid.UUID
	// ranked are eight orgs alice belongs to, one per source of the order.
	ranked [8]uuid.UUID
	// twinA and twinB share a name in two cases.
	twinA, twinB uuid.UUID
	// foreign is an org alice is not a member of.
	foreign uuid.UUID
	// frozen is a suspended org alice belongs to.
	frozen uuid.UUID
	bob    uuid.UUID
}

func walletTNewWorld() *walletTWorld {
	store := orgsFakeNew()
	w := &walletTWorld{store: store, alice: store.person("alice"), bob: store.person("bob")}
	for i := range w.ranked {
		w.ranked[i] = store.org("Ranked"+string(rune('A'+i)), map[uuid.UUID]db.OrgRole{w.alice: db.OrgMember, w.bob: db.OrgOwner})
	}
	w.twinA = store.org("Twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgOwner})
	w.twinB = store.org("twin", map[uuid.UUID]db.OrgRole{w.alice: db.OrgAdmin})
	w.foreign = store.org("Foreign", map[uuid.UUID]db.OrgRole{w.bob: db.OrgOwner})
	w.frozen = store.org("Frozen", map[uuid.UUID]db.OrgRole{w.alice: db.OrgMember})
	now := time.Now()
	store.orgs[w.frozen].SuspendedAt = &now
	return w
}

func (w *walletTWorld) resolver(t *testing.T, aliases ...string) *api.WalletResolver {
	t.Helper()
	resolver, err := api.NewWalletResolver(api.WalletOptions{Store: w.store, HeaderAliases: aliases})
	if err != nil {
		t.Fatalf("NewWalletResolver: %v", err)
	}
	return resolver
}

// walletTRequest is a request of owner, optionally through an org key.
func walletTRequest(owner uuid.UUID, orgKey uuid.UUID, headers map[string]string) *http.Request {
	request := httptest.NewRequest(http.MethodGet, "/api/v1/limits", nil)
	identity := auth.Identity{Owner: owner.String()}
	if orgKey != uuid.Nil() {
		identity.OrgID = orgKey.String()
	}
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	return request.WithContext(auth.WithIdentity(request.Context(), identity))
}

func walletTStr(s string) *string { return &s }

// walletTWire is the wire id of org id.
func walletTWire(id uuid.UUID) string { return db.OrgWireID(id) }

// walletTCheckError fails unless got is the want status and code.
func walletTCheckError(t *testing.T, got *apierr.Error, status int, code string) {
	t.Helper()
	if got == nil {
		t.Fatalf("resolved, want %d %s", status, code)
	}
	if got.Status != status || got.Code != code {
		t.Fatalf("error = %d %s (%s), want %d %s", got.Status, got.Code, got.Message, status, code)
	}
}

// TestWalletSourceOrder walks the order of the sources: starting at each one,
// that source and every lower one name a different org, and the highest wins.
// The last two rungs are the person's active wallet and their own account.
func TestWalletSourceOrder(t *testing.T) {
	w := walletTNewWorld()
	resolver := w.resolver(t, walletTAlias)
	if err := w.store.SetActiveWallet(t.Context(), w.alice, &w.ranked[6]); err != nil {
		t.Fatal(err)
	}
	w.store.calls = 0

	layers := []struct {
		name   string
		source api.WalletSource
		apply  func(names *api.WalletNames, headers map[string]string, org string)
	}{
		{"body org", api.WalletFromBody, func(n *api.WalletNames, _ map[string]string, org string) { n.BodyOrg = &org }},
		{"body teamId", api.WalletFromBody, func(n *api.WalletNames, _ map[string]string, org string) { n.BodyTeamID = &org }},
		{"query teamId", api.WalletFromQuery, func(n *api.WalletNames, _ map[string]string, org string) { n.QueryTeamID = &org }},
		{"query org", api.WalletFromQuery, func(n *api.WalletNames, _ map[string]string, org string) { n.QueryOrg = &org }},
		{"header", api.WalletFromHeader, func(_ *api.WalletNames, h map[string]string, org string) { h[api.OrgHeader] = org }},
		{"alias header", api.WalletFromHeader, func(_ *api.WalletNames, h map[string]string, org string) { h[walletTAlias] = org }},
	}
	for start := range layers {
		t.Run("from "+layers[start].name, func(t *testing.T) {
			var names api.WalletNames
			headers := map[string]string{}
			for i := start; i < len(layers); i++ {
				layers[i].apply(&names, headers, walletTWire(w.ranked[i]))
			}
			got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), headers), names)
			if apiErr != nil {
				t.Fatalf("Resolve: %v", apiErr)
			}
			if got.ID != w.ranked[start] || got.Owner != w.alice || got.Source != layers[start].source {
				t.Fatalf("wallet = %v from %s, want %v from %s", got.ID, got.Source, w.ranked[start], layers[start].source)
			}
			if got.Org == nil || got.Org.ID != w.ranked[start] || got.TeamID() != walletTWire(w.ranked[start]) {
				t.Fatalf("membership = %+v, team id %q", got.Org, got.TeamID())
			}
		})
	}

	t.Run("nothing named: the active wallet", func(t *testing.T) {
		got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), nil), api.WalletNames{})
		if apiErr != nil || got.ID != w.ranked[6] || got.Source != api.WalletFromActive {
			t.Fatalf("wallet = %+v, %v; want the active org", got, apiErr)
		}
	})
	t.Run("blank names are not names", func(t *testing.T) {
		blank := walletTStr("  \t")
		got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), map[string]string{api.OrgHeader: " "}),
			api.WalletNames{BodyOrg: blank, BodyTeamID: blank, QueryOrg: blank, QueryTeamID: blank})
		if apiErr != nil || got.Source != api.WalletFromActive {
			t.Fatalf("wallet = %+v, %v; want the active wallet", got, apiErr)
		}
	})
	t.Run("personal in a source beats the active org", func(t *testing.T) {
		for _, personal := range []string{"personal", "PERSONAL", " Personal ", w.alice.String()} {
			got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), map[string]string{api.OrgHeader: personal}), api.WalletNames{})
			if apiErr != nil || got.ID != w.alice || got.Org != nil || got.TeamID() != "" || got.Source != api.WalletFromHeader {
				t.Fatalf("header %q: wallet = %+v, %v; want the personal wallet", personal, got, apiErr)
			}
		}
	})
	t.Run("no active wallet: personal", func(t *testing.T) {
		got, apiErr := resolver.Resolve(walletTRequest(w.bob, uuid.Nil(), nil), api.WalletNames{})
		if apiErr != nil || got.ID != w.bob || got.Source != api.WalletPersonal {
			t.Fatalf("wallet = %+v, %v; want personal", got, apiErr)
		}
	})
	t.Run("the first source that names something is the only one read", func(t *testing.T) {
		w.store.calls = 0
		got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), nil), api.WalletNames{BodyOrg: walletTStr(walletTWire(w.ranked[0]))})
		if apiErr != nil || got.ID != w.ranked[0] {
			t.Fatalf("wallet = %+v, %v", got, apiErr)
		}
		if w.store.calls != 1 {
			t.Fatalf("store reads = %d, want 1 (the org by id; no person, no lower source)", w.store.calls)
		}
		// A name that fails does not fall through to a lower source.
		_, apiErr = resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), map[string]string{api.OrgHeader: walletTWire(w.ranked[1])}),
			api.WalletNames{BodyOrg: walletTStr("nowhere")})
		walletTCheckError(t, apiErr, http.StatusForbidden, apierr.CodeNotOrgMember)
	})
	t.Run("an alias nobody configured is ignored", func(t *testing.T) {
		plain := w.resolver(t)
		got, apiErr := plain.Resolve(walletTRequest(w.bob, uuid.Nil(), map[string]string{walletTAlias: walletTWire(w.ranked[0])}), api.WalletNames{})
		if apiErr != nil || got.Source != api.WalletPersonal {
			t.Fatalf("wallet = %+v, %v; want personal: the alias header is not configured", got, apiErr)
		}
		got, apiErr = plain.Resolve(walletTRequest(w.bob, uuid.Nil(), map[string]string{api.OrgHeader: walletTWire(w.ranked[0])}), api.WalletNames{})
		if apiErr != nil || got.ID != w.ranked[0] {
			t.Fatalf("the built-in header: wallet = %+v, %v", got, apiErr)
		}
	})
}

// TestWalletNames proves the three forms of a name and the errors of each.
func TestWalletNames(t *testing.T) {
	w := walletTNewWorld()
	resolver := w.resolver(t)
	tests := []struct {
		name   string
		person uuid.UUID
		value  string
		want   uuid.UUID
		status int
		code   string
	}{
		{"an id", w.alice, walletTWire(w.ranked[0]), w.ranked[0], 0, ""},
		{"a name", w.alice, "RankedC", w.ranked[2], 0, ""},
		{"a name in another case", w.alice, "rankedc", w.ranked[2], 0, ""},
		{"a name with spaces", w.alice, "  RankedC ", w.ranked[2], 0, ""},
		{"a twin by id", w.alice, walletTWire(w.twinB), w.twinB, 0, ""},
		{"a name two orgs share", w.alice, "TWIN", uuid.Nil(), http.StatusConflict, apierr.CodeAmbiguousOrg},
		{"one of the twin's cases", w.alice, "Twin", uuid.Nil(), http.StatusConflict, apierr.CodeAmbiguousOrg},
		{"the same name for someone who belongs to none of them", w.bob, "twin", uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an unknown name", w.alice, "nowhere", uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an unknown id", w.alice, walletTWire(uuid.NewV7()), uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an org of another person by id", w.alice, walletTWire(w.foreign), uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"an org of another person by name", w.alice, "foreign", uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"a bare uuid is a name, not an id", w.alice, w.ranked[0].String(), uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"another person's id", w.alice, w.bob.String(), uuid.Nil(), http.StatusForbidden, apierr.CodeNotOrgMember},
		{"a suspended org by id", w.alice, walletTWire(w.frozen), uuid.Nil(), http.StatusForbidden, apierr.CodeOrgSuspended},
		{"a suspended org by name", w.alice, "FROZEN", uuid.Nil(), http.StatusForbidden, apierr.CodeOrgSuspended},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// The same answer from a body, a query and the path-style call.
			request := walletTRequest(tc.person, uuid.Nil(), nil)
			for how, names := range map[string]api.WalletNames{
				"body":  {BodyOrg: &tc.value},
				"query": {QueryOrg: &tc.value},
			} {
				got, apiErr := resolver.Resolve(request, names)
				if tc.code != "" {
					walletTCheckError(t, apiErr, tc.status, tc.code)
					continue
				}
				if apiErr != nil || got.ID != tc.want {
					t.Fatalf("%s: wallet = %+v, %v; want %v", how, got, apiErr, tc.want)
				}
			}
			got, apiErr := resolver.ResolveName(t.Context(), tc.person, tc.value)
			if tc.code != "" {
				walletTCheckError(t, apiErr, tc.status, tc.code)
				return
			}
			if apiErr != nil || got.ID != tc.want {
				t.Fatalf("ResolveName: wallet = %+v, %v; want %v", got, apiErr, tc.want)
			}
		})
	}

	t.Run("an org nobody belongs to and an org that does not exist answer alike", func(t *testing.T) {
		_, unknown := resolver.ResolveName(t.Context(), w.alice, walletTWire(uuid.NewV7()))
		_, foreign := resolver.ResolveName(t.Context(), w.alice, walletTWire(w.foreign))
		if unknown == nil || foreign == nil || unknown.Status != foreign.Status || unknown.Code != foreign.Code || unknown.Message != foreign.Message {
			t.Fatalf("answers differ: %v / %v", unknown, foreign)
		}
	})
}

// TestWalletActiveOrgGone proves an active wallet the person no longer
// belongs to, or that was suspended, is an error and not a silent fallback to
// the personal wallet.
func TestWalletActiveOrgGone(t *testing.T) {
	w := walletTNewWorld()
	resolver := w.resolver(t)
	request := func() *http.Request { return walletTRequest(w.alice, uuid.Nil(), nil) }

	w.store.people[w.alice].ActiveOrgID = &w.foreign
	_, apiErr := resolver.Resolve(request(), api.WalletNames{})
	walletTCheckError(t, apiErr, http.StatusForbidden, apierr.CodeNotOrgMember)

	w.store.people[w.alice].ActiveOrgID = &w.frozen
	_, apiErr = resolver.Resolve(request(), api.WalletNames{})
	walletTCheckError(t, apiErr, http.StatusForbidden, apierr.CodeOrgSuspended)

	// Naming the personal wallet is the way out of a suspended active org.
	got, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), map[string]string{api.OrgHeader: "personal"}), api.WalletNames{})
	if apiErr != nil || got.ID != w.alice {
		t.Fatalf("personal while the active org is suspended: %+v, %v", got, apiErr)
	}
}

// TestWalletOrgKey proves an org key acts for its own org and nothing else.
func TestWalletOrgKey(t *testing.T) {
	w := walletTNewWorld()
	resolver := w.resolver(t, walletTAlias)
	// The key's person has another active wallet, which a key never reads.
	if err := w.store.SetActiveWallet(t.Context(), w.alice, &w.ranked[1]); err != nil {
		t.Fatal(err)
	}
	keyOrg := w.ranked[0]

	tests := []struct {
		name    string
		key     uuid.UUID
		headers map[string]string
		names   api.WalletNames
		want    uuid.UUID
		source  api.WalletSource
		status  int
		code    string
	}{
		{name: "no name: the key's org", key: keyOrg, want: keyOrg, source: api.WalletFromKey},
		{name: "its own id in the body", key: keyOrg, names: api.WalletNames{BodyOrg: walletTStr(walletTWire(keyOrg))}, want: keyOrg, source: api.WalletFromBody},
		{name: "its own name in the query", key: keyOrg, names: api.WalletNames{QueryTeamID: walletTStr("rankeda")}, want: keyOrg, source: api.WalletFromQuery},
		{name: "its own id in the header", key: keyOrg, headers: map[string]string{api.OrgHeader: walletTWire(keyOrg)}, want: keyOrg, source: api.WalletFromHeader},
		{name: "another org of the person", key: keyOrg, names: api.WalletNames{BodyOrg: walletTStr(walletTWire(w.ranked[1]))},
			status: http.StatusForbidden, code: apierr.CodeAPIKeyOrgMismatch},
		{name: "another org by name", key: keyOrg, names: api.WalletNames{QueryOrg: walletTStr("RankedB")},
			status: http.StatusForbidden, code: apierr.CodeAPIKeyOrgMismatch},
		{name: "another org by an alias header", key: keyOrg, headers: map[string]string{walletTAlias: walletTWire(w.ranked[1])},
			status: http.StatusForbidden, code: apierr.CodeAPIKeyOrgMismatch},
		{name: "the personal wallet", key: keyOrg, names: api.WalletNames{BodyOrg: walletTStr("personal")},
			status: http.StatusForbidden, code: apierr.CodeAPIKeyOrgMismatch},
		{name: "the person's own id", key: keyOrg, headers: map[string]string{api.OrgHeader: w.alice.String()},
			status: http.StatusForbidden, code: apierr.CodeAPIKeyOrgMismatch},
		{name: "an org the person is not in", key: keyOrg, names: api.WalletNames{BodyOrg: walletTStr(walletTWire(w.foreign))},
			status: http.StatusForbidden, code: apierr.CodeNotOrgMember},
		{name: "a key whose org the person left", key: w.foreign, status: http.StatusForbidden, code: apierr.CodeNotOrgMember},
		{name: "a key whose org is suspended", key: w.frozen, status: http.StatusForbidden, code: apierr.CodeOrgSuspended},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, apiErr := resolver.Resolve(walletTRequest(w.alice, tc.key, tc.headers), tc.names)
			if tc.code != "" {
				walletTCheckError(t, apiErr, tc.status, tc.code)
				return
			}
			if apiErr != nil || got.ID != tc.want || got.Source != tc.source {
				t.Fatalf("wallet = %+v, %v; want %v from %s", got, apiErr, tc.want, tc.source)
			}
		})
	}

	t.Run("a malformed org id on the key", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/api/v1/limits", nil)
		request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: w.alice.String(), OrgID: "not-a-uuid"}))
		_, apiErr := resolver.Resolve(request, api.WalletNames{})
		walletTCheckError(t, apiErr, http.StatusInternalServerError, apierr.CodeInternal)
	})
}

// TestWalletFailures proves a request without an identity is a 401 and a
// store failure a 500 that says nothing of the store.
func TestWalletFailures(t *testing.T) {
	w := walletTNewWorld()
	resolver := w.resolver(t)

	_, apiErr := resolver.Resolve(httptest.NewRequest(http.MethodGet, "/api/v1/limits", nil), api.WalletNames{})
	walletTCheckError(t, apiErr, http.StatusUnauthorized, apierr.CodeUnauthorized)

	secret := "dsn host=203.0.113.9 password=hunter2"
	w.store.err = errors.New(secret)
	for name, names := range map[string]api.WalletNames{
		"the person":   {},
		"an org id":    {BodyOrg: walletTStr(walletTWire(w.ranked[0]))},
		"an org name":  {BodyOrg: walletTStr("RankedA")},
		"an org query": {QueryOrg: walletTStr("RankedA")},
	} {
		_, apiErr := resolver.Resolve(walletTRequest(w.alice, uuid.Nil(), nil), names)
		walletTCheckError(t, apiErr, http.StatusInternalServerError, apierr.CodeInternal)
		if strings.Contains(apiErr.Message, "hunter2") || strings.Contains(apiErr.Message, "203.0.113.9") {
			t.Errorf("%s: the answer leaks the store error: %q", name, apiErr.Message)
		}
	}
	w.store.err = nil

	// An unknown person (a deleted account with a live key) is not silently personal.
	_, apiErr = resolver.Resolve(walletTRequest(uuid.NewV7(), uuid.Nil(), nil), api.WalletNames{})
	walletTCheckError(t, apiErr, http.StatusInternalServerError, apierr.CodeInternal)
}

// TestNewWalletResolver proves the constructor's refusals.
func TestNewWalletResolver(t *testing.T) {
	if _, err := api.NewWalletResolver(api.WalletOptions{}); err == nil {
		t.Error("a resolver without a store was accepted")
	}
	store := orgsFakeNew()
	if _, err := api.NewWalletResolver(api.WalletOptions{Store: store, HeaderAliases: []string{" "}}); err == nil {
		t.Error("an empty alias was accepted")
	}
	// An alias in another case, or the built-in one again, is the same header.
	resolver, err := api.NewWalletResolver(api.WalletOptions{Store: store, HeaderAliases: []string{"x-bbraft-org", walletTAlias, "x-example-org"}})
	if err != nil {
		t.Fatalf("NewWalletResolver: %v", err)
	}
	person := store.person("carol")
	org := store.org("Lower", map[uuid.UUID]db.OrgRole{person: db.OrgOwner})
	request := walletTRequest(person, uuid.Nil(), nil)
	request.Header["X-Example-Org"] = []string{walletTWire(org)}
	got, apiErr := resolver.Resolve(request, api.WalletNames{})
	if apiErr != nil || got.ID != org {
		t.Fatalf("alias in another case: %+v, %v", got, apiErr)
	}
}
