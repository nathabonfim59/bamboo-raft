package api_test

// Machine time on the v1 routes: cost and deletedCost on the sandbox list, the
// usage of one sandbox, and running and cost of API keys. The periods are
// written with fixed times, so every figure is exact. The routes run behind the
// access step. They skip without BBRAFT_TEST_DATABASE_URL. Helpers carry the
// m3API prefix.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// m3APINow is the handlers' clock, and m3APIMonth the start of its month.
var (
	m3APINow   = time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	m3APIMonth = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
)

// m3APINew serves the sandbox routes and the API key routes over a database,
// with price seconds a dollar.
func m3APINew(t *testing.T, price int64) *credAPIHarness {
	t.Helper()
	store := dbtest.Open(t)
	logs := &bytes.Buffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	now := func() time.Time { return m3APINow }
	core, err := api.NewCoreHandlers(api.CoreOptions{
		Store: store, Logger: logger, Now: now, SecondsPerDollar: price,
		Admission: api.AdmissionFunc(func(context.Context, api.AdmissionRequest) (api.AdmissionResult, error) {
			return api.AdmissionResult{}, errors.New("this test creates nothing")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := api.NewAPIKeyHandlers(api.APIKeyOptions{
		Store: store, Prefix: "bmb_", Logger: logger, Now: now, SecondsPerDollar: price,
	})
	if err != nil {
		t.Fatal(err)
	}
	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: store, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	access, err := api.NewSandboxAccess(api.SandboxAccessOptions{Store: store, Wallets: wallets, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	inner := http.NewServeMux()
	routes := authz.NewRecorder(inner)
	routes.Wrap(api.AuthzRoutes(), access.Wrap)
	api.Register(routes, core)
	api.RegisterAPIKeys(routes, keys)
	// The server marks every answer no-store, outside the routes.
	mux := http.NewServeMux()
	mux.Handle("/", api.NoStore(inner))
	return &credAPIHarness{t: t, mux: mux, logs: logs, store: store}
}

// m3APIExec runs a fixture statement.
func m3APIExec(t *testing.T, h *credAPIHarness, sql string, args ...any) {
	t.Helper()
	if _, err := h.store.Pool().Exec(t.Context(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// m3APISandbox is a stopped sandbox of wallet, made on the first of November.
func m3APISandbox(t *testing.T, h *credAPIHarness, wallet, name, machineType string) string {
	t.Helper()
	id := aiUseAPISandbox(t, h, wallet, name)
	m3APIExec(t, h, `UPDATE sandboxes SET machine_type = $2, created_at = $3 WHERE id = $1`,
		id, machineType, time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))
	return id
}

// m3APIPeriod stores a period of the sandbox, with what its row says of it; a
// zero length is a period still running.
func m3APIPeriod(t *testing.T, h *credAPIHarness, sandboxID string, from time.Time, length time.Duration) {
	t.Helper()
	var ended *time.Time
	if length != 0 {
		ended = new(from.Add(length))
	}
	m3APIExec(t, h, `
		INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, api_key_id, machine_type, started_at, ended_at)
		SELECT id, owner_id, created_by, created_by_key_id, machine_type, $2, $3 FROM sandboxes WHERE id = $1`,
		sandboxID, from, ended)
}

// m3APIDeleted is a deleted sandbox of wallet that was up for length.
func m3APIDeleted(t *testing.T, h *credAPIHarness, wallet, name, machineType string, length time.Duration) string {
	t.Helper()
	id := m3APISandbox(t, h, wallet, name, machineType)
	m3APIPeriod(t, h, id, m3APIMonth.Add(72*time.Hour), length)
	if _, _, err := h.store.AcceptSandboxDeletion(t.Context(), uuid.MustParse(wallet), id, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	return id
}

// m3APIGet serves a GET as identity, in org's wallet when org is set, and checks
// the status and the answer against the document's operation.
func m3APIGet(t *testing.T, h *credAPIHarness, identity auth.Identity, org, operation, target string, status int) []byte {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, target, nil)
	request = request.WithContext(auth.WithIdentity(request.Context(), identity))
	if org != "" {
		request.Header.Set("X-Bbraft-Org", org)
	}
	recorder := snapshotCompatServe(h.mux, request)
	if recorder.Code != status {
		t.Fatalf("GET %s: status = %d, want %d: %s", target, recorder.Code, status, recorder.Body)
	}
	coreCompatAssert(t, coreCompatValidators(t), operation, status, recorder)
	return recorder.Body.Bytes()
}

// m3APICost writes a cost as "seconds dollars since".
func m3APICost(c *api.Cost) string {
	if c == nil {
		return "none"
	}
	return fmt.Sprintf("%ds $%v %s", c.Seconds, c.Dollars, c.Since.Format(time.RFC3339))
}

// m3APIList is what a list answers about cost: each sandbox's by id, and that of
// the deleted ones.
type m3APIList struct {
	Sandboxes   []api.Sandbox `json:"sandboxes"`
	DeletedCost *api.Cost     `json:"deletedCost"`
}

func (l m3APIList) costs() map[string]string {
	out := map[string]string{}
	for _, s := range l.Sandboxes {
		out[s.ID] = m3APICost(s.Cost)
	}
	return out
}

// m3APIWallet is an account with three sandboxes and a deleted one, and another
// account with one.
type m3APIWallet struct {
	h            *credAPIHarness
	owner, other string
	one, small   string
	unused, gone string
	foreign      string
}

func m3APIWalletNew(t *testing.T, price int64) m3APIWallet {
	t.Helper()
	h := m3APINew(t, price)
	f := m3APIWallet{h: h, owner: h.owner("m3-owner"), other: h.owner("m3-other")}
	f.one = m3APISandbox(t, h, f.owner, "one", "default")
	// Sixty seconds before the month and twenty inside it, a hundred on the
	// second, and fifty so far of one that still runs.
	m3APIPeriod(t, h, f.one, m3APIMonth.Add(-time.Minute), 80*time.Second)
	m3APIPeriod(t, h, f.one, m3APIMonth.Add(24*time.Hour), 100*time.Second)
	m3APIPeriod(t, h, f.one, m3APINow.Add(-50*time.Second), 0)
	f.small = m3APISandbox(t, h, f.owner, "small", "small")
	m3APIPeriod(t, h, f.small, m3APIMonth.Add(48*time.Hour), 1000*time.Second)
	f.unused = m3APISandbox(t, h, f.owner, "unused", "default")
	f.gone = m3APIDeleted(t, h, f.owner, "gone", "large", 300*time.Second)
	f.foreign = m3APISandbox(t, h, f.other, "foreign", "default")
	m3APIPeriod(t, h, f.foreign, m3APIMonth.Add(72*time.Hour), 5000*time.Second)
	return f
}

// TestSandboxListCost: include=cost adds this month's machine time to each
// sandbox of the wallet, include=deletedCost that of its deleted ones, on an
// empty page too, and without include neither is there.
func TestSandboxListCost(t *testing.T) {
	f := m3APIWalletNew(t, 100)
	person := auth.Identity{Owner: f.owner}
	read := func(query string) m3APIList {
		t.Helper()
		return aiUseAPIDecode[m3APIList](t, m3APIGet(t, f.h, person, "", "sandboxes", api.PathSandboxes+query, http.StatusOK))
	}

	plain := string(m3APIGet(t, f.h, person, "", "sandboxes", api.PathSandboxes, http.StatusOK))
	if strings.Contains(plain, `"cost"`) || strings.Contains(plain, `"deletedCost"`) {
		t.Errorf("a list without include carries a cost: %s", plain)
	}
	const since = " 2026-12-01T00:00:00Z"
	want := map[string]string{f.one: "170s $1.7" + since, f.small: "500s $5" + since, f.unused: "0s $0" + since}
	got := read("?include=cost")
	if fmt.Sprint(got.costs()) != fmt.Sprint(want) {
		t.Errorf("include=cost = %v, want %v", got.costs(), want)
	}
	if got.DeletedCost != nil {
		t.Errorf("include=cost carries deletedCost %s", m3APICost(got.DeletedCost))
	}
	for name, query := range map[string]string{
		"a full page":            "?include=deletedCost",
		"an empty page":          "?include=deletedCost&state=ready",
		"an impossible selector": "?include=deletedCost&label=a%3D1&label=a%3D2",
	} {
		if got, want := m3APICost(read(query).DeletedCost), "600s $6"+since; got != want {
			t.Errorf("deletedCost on %s = %s, want %s", name, got, want)
		}
	}
}

// TestSandboxUsageRoute: the machine time of one sandbox inside a window, from
// its creation to now unless the query says otherwise.
func TestSandboxUsageRoute(t *testing.T) {
	f := m3APIWalletNew(t, 100)
	path := func(id string) string { return "/api/v1/sandboxes/" + id + "/usage" }
	read := func(target string) string {
		t.Helper()
		r := aiUseAPIDecode[api.SandboxUsageResponse](t,
			f.h.do(f.owner, "usage", http.MethodGet, target, "", http.StatusOK).Body.Bytes())
		return fmt.Sprintf("%s x%.4f %s..%s %ds $%v /%d running=%t", r.SandboxType, r.BillingMultiplier,
			r.Since.Format(time.RFC3339), r.Until.Format(time.RFC3339), r.Seconds, r.Dollars, r.SecondsPerDollar, r.Running)
	}
	ninth := m3APISandbox(t, f.h, f.owner, "ninth", "xlarge")
	m3APIPeriod(t, f.h, ninth, m3APIMonth, 9*time.Second)
	monthEpoch := strconv.FormatInt(m3APIMonth.Unix(), 10)
	const created, now = "2026-11-01T00:00:00Z", "2026-12-23T12:00:00Z"
	for _, tc := range []struct{ name, target, want string }{
		{"the whole life", path(f.one),
			"default x1.0000 " + created + ".." + now + " 230s $2.3 /100 running=true"},
		{"epoch and ISO 8601", path(f.one) + "?since=" + monthEpoch + "&until=2026-12-02T00:00:40Z",
			"default x1.0000 2026-12-01T00:00:00Z..2026-12-02T00:00:40Z 60s $0.6 /100 running=true"},
		{"a date", path(f.one) + "?since=2026-12-02",
			"default x1.0000 2026-12-02T00:00:00Z.." + now + " 150s $1.5 /100 running=true"},
		{"an offset", path(f.one) + "?since=2026-12-02T01%3A00%3A00%2B01%3A00",
			"default x1.0000 2026-12-02T00:00:00Z.." + now + " 150s $1.5 /100 running=true"},
		{"until after now", path(f.one) + "?until=2027-01-01",
			"default x1.0000 " + created + ".." + now + " 230s $2.3 /100 running=true"},
		{"a small one", path(f.small),
			"small x0.5000 " + created + ".." + now + " 500s $5 /100 running=false"},
		{"nine seconds at 50/9", path(ninth),
			"xlarge x5.5556 " + created + ".." + now + " 50s $0.5 /100 running=false"},
	} {
		if got := read(tc.target); got != tc.want {
			t.Errorf("%s: usage = %s, want %s", tc.name, got, tc.want)
		}
	}
	for _, query := range []string{
		"since=yesterday", "until=-1", "since=1&since=2", "days=1", "include=cost",
		"since=2026-12-03&until=2026-12-02",
	} {
		f.h.refuse(f.owner, "usage", http.MethodGet, path(f.one)+"?"+query, "", http.StatusBadRequest, "invalid_query")
	}
	for _, id := range []string{f.foreign, f.gone, "bx_nonexist0"} {
		f.h.refuse(f.owner, "usage", http.MethodGet, path(id), "", http.StatusNotFound, "not_found")
	}
}

// TestSandboxUsageWithoutPrice: a server without a price answers the seconds and
// no dollars.
func TestSandboxUsageWithoutPrice(t *testing.T) {
	f := m3APIWalletNew(t, 0)
	r := aiUseAPIDecode[api.SandboxUsageResponse](t,
		f.h.do(f.owner, "usage", http.MethodGet, "/api/v1/sandboxes/"+f.one+"/usage", "", http.StatusOK).Body.Bytes())
	if r.Seconds != 230 || r.Dollars != 0 || r.SecondsPerDollar != 0 {
		t.Errorf("usage = %ds $%v /%d, want 230s $0 /0", r.Seconds, r.Dollars, r.SecondsPerDollar)
	}
	list := aiUseAPIDecode[m3APIList](t,
		f.h.do(f.owner, "sandboxes", http.MethodGet, api.PathSandboxes+"?include=cost,deletedCost", "", http.StatusOK).Body.Bytes())
	if got, want := list.costs()[f.one], "170s $0 2026-12-01T00:00:00Z"; got != want {
		t.Errorf("cost = %s, want %s", got, want)
	}
	if got, want := m3APICost(list.DeletedCost), "600s $0 2026-12-01T00:00:00Z"; got != want {
		t.Errorf("deletedCost = %s, want %s", got, want)
	}
}

// TestSandboxCostOfALimitedKey: a key limited to a sandbox reads that one's cost
// and usage, and no figure of the deleted ones.
func TestSandboxCostOfALimitedKey(t *testing.T) {
	f := m3APIWalletNew(t, 100)
	limited := auth.Identity{Owner: f.owner, Actions: []string{"*"}, SandboxIDs: []string{f.one}}
	list := aiUseAPIDecode[m3APIList](t,
		m3APIGet(t, f.h, limited, "", "sandboxes", api.PathSandboxes+"?include=cost,deletedCost", http.StatusOK))
	if got, want := fmt.Sprint(list.costs()), fmt.Sprint(map[string]string{f.one: "170s $1.7 2026-12-01T00:00:00Z"}); got != want {
		t.Errorf("costs = %s, want %s", got, want)
	}
	if list.DeletedCost != nil {
		t.Errorf("a limited key reads deletedCost %s", m3APICost(list.DeletedCost))
	}
	m3APIGet(t, f.h, limited, "", "usage", "/api/v1/sandboxes/"+f.one+"/usage", http.StatusOK)
	body := m3APIGet(t, f.h, limited, "", "usage", "/api/v1/sandboxes/"+f.small+"/usage", http.StatusForbidden)
	if !strings.Contains(string(body), "api_key_sandbox_forbidden") {
		t.Errorf("usage of a sandbox out of reach = %s", body)
	}
}

// TestSandboxCostOfAnOrg: a member reads the usage of a teammate's sandbox, and
// in the organization's wallet the list's cost is the organization's alone.
func TestSandboxCostOfAnOrg(t *testing.T) {
	f := m3APIWalletNew(t, 100)
	h := f.h
	member, stranger := h.owner("m3-member"), h.owner("m3-stranger")
	org, err := h.store.CreateOrg(t.Context(), uuid.MustParse(f.owner), "m3-org")
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.AddMember(t.Context(), org.ID, uuid.MustParse(member), db.OrgMember); err != nil {
		t.Fatal(err)
	}
	team := m3APISandbox(t, h, org.ID.String(), "team", "default")
	m3APIExec(t, h, `UPDATE sandboxes SET created_by = $2, visibility = 'private' WHERE id = $1`, team, f.owner)
	m3APIPeriod(t, h, team, m3APIMonth.Add(time.Hour), 40*time.Second)
	m3APIDeleted(t, h, org.ID.String(), "team-gone", "large", 30*time.Second)

	path := "/api/v1/sandboxes/" + team + "/usage"
	r := aiUseAPIDecode[api.SandboxUsageResponse](t, h.do(member, "usage", http.MethodGet, path, "", http.StatusOK).Body.Bytes())
	if r.Seconds != 40 {
		t.Errorf("a member reads %ds of a teammate's sandbox, want 40s", r.Seconds)
	}
	h.refuse(stranger, "usage", http.MethodGet, path, "", http.StatusNotFound, "not_found")

	list := aiUseAPIDecode[m3APIList](t, m3APIGet(t, h, auth.Identity{Owner: member}, db.OrgWireID(org.ID), "sandboxes",
		api.PathSandboxes+"?include=cost,deletedCost", http.StatusOK))
	if got, want := fmt.Sprint(list.costs()), fmt.Sprint(map[string]string{team: "40s $0.4 2026-12-01T00:00:00Z"}); got != want {
		t.Errorf("costs in the org's wallet = %s, want %s", got, want)
	}
	if got, want := m3APICost(list.DeletedCost), "60s $0.6 2026-12-01T00:00:00Z"; got != want {
		t.Errorf("deletedCost in the org's wallet = %s, want %s", got, want)
	}
}

// TestAPIKeyRunningAndCost: a key's running and cost are those of the sandboxes
// it created, in every wallet of its person; a key that created none reads zero.
func TestAPIKeyRunningAndCost(t *testing.T) {
	h := m3APINew(t, 100)
	person := h.owner("m3-keys")
	org, err := h.store.CreateOrg(t.Context(), uuid.MustParse(person), "m3-keys-org")
	if err != nil {
		t.Fatal(err)
	}
	newKey := func(name string) db.APIKey {
		t.Helper()
		key, _, err := h.store.CreateAPIKey(t.Context(), uuid.MustParse(person),
			db.NewAPIKey{Name: name, Prefix: "bmb_", Actions: []string{"*"}})
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	used, idle := newKey("used"), newKey("idle")
	own := m3APISandbox(t, h, person, "own", "default")
	team := m3APISandbox(t, h, org.ID.String(), "team", "default")
	m3APIExec(t, h, `UPDATE sandboxes SET created_by = $2 WHERE id = $1`, team, person)
	m3APIExec(t, h, `UPDATE sandboxes SET created_by_key_id = $1 WHERE id = ANY ($2)`, used.ID, []string{own, team})
	m3APIPeriod(t, h, own, m3APIMonth.Add(24*time.Hour), 100*time.Second)
	m3APIPeriod(t, h, own, m3APINow.Add(-50*time.Second), 0)
	m3APIPeriod(t, h, team, m3APIMonth.Add(48*time.Hour), 40*time.Second)

	figures := func(k api.APIKey) string {
		if k.Running == nil || k.Cost == nil {
			return "none"
		}
		return fmt.Sprintf("running=%d %s", *k.Running, m3APICost(new(api.Cost(*k.Cost))))
	}
	want := map[string]string{
		used.PublicID: "running=1 190s $1.9 2026-12-01T00:00:00Z",
		idle.PublicID: "running=0 0s $0 2026-12-01T00:00:00Z",
	}
	list := aiUseAPIDecode[struct {
		APIKeys []api.APIKey `json:"apiKeys"`
	}](t, h.do(person, "apiKeys", http.MethodGet, api.PathAPIKeys+"?include=running,cost", "", http.StatusOK).Body.Bytes())
	got := map[string]string{}
	for _, k := range list.APIKeys {
		got[k.ID] = figures(k)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("the list = %v, want %v", got, want)
	}
	for id, want := range want {
		one := aiUseAPIDecode[api.APIKeyUsageResponse](t, h.do(person, "apiKeyUsage", http.MethodGet,
			strings.Replace(api.PathAPIKeyUsage, "{apiKeyId}", id, 1)+"?include=running,cost", "", http.StatusOK).Body.Bytes())
		if got := figures(one.APIKey); got != want {
			t.Errorf("the key's usage = %s, want %s", got, want)
		}
	}
}
