package api_test

// Machine time by member: what an owner, an admin, a plain member and everyone
// else read, and the rows of people who left. The periods are written with fixed
// times, so every figure is exact. They skip without
// BBRAFT_TEST_DATABASE_URL. Helpers carry the m3Org prefix.

import (
	"encoding/json/v2"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const m3OrgOperation = "bbraftGetOrgUsage"

// m3Org is an org at 100 seconds a dollar. Frank and Gina left it; Noah never
// started anything; Oscar was never in it.
type m3Org struct {
	membersAPI
	org, olivia, adam, mia, noah, frank, gina, oscar uuid.UUID
}

func m3OrgNew(t *testing.T) m3Org {
	t.Helper()
	store := dbtest.Open(t)
	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	members, err := api.NewMemberHandlers(api.MemberOptions{
		Store: store, Wallets: wallets, KeyPrefix: "bmb_",
		SecondsPerDollar: 100, Now: func() time.Time { return m3APINow },
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	api.RegisterMembers(mux, members)
	f := m3Org{membersAPI: membersAPI{
		orgsPG: &orgsPG{t: t, store: store, mux: mux},
		spec:   []*compat.Validator{compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))},
	}}
	f.olivia, f.adam, f.mia = f.person("m3org-olivia"), f.person("m3org-adam"), f.person("m3org-mia")
	f.noah, f.frank, f.gina = f.person("m3org-noah"), f.person("m3org-frank"), f.person("m3org-gina")
	f.oscar = f.person("m3org-oscar")
	f.org = f.membersAPI.org("m3org", f.olivia, nil)
	// One at a time: the answer lists members in the order they joined.
	f.join(f.adam, db.OrgAdmin)
	for _, person := range []uuid.UUID{f.mia, f.noah, f.frank, f.gina} {
		f.join(person, db.OrgMember)
	}
	other := f.membersAPI.org("m3org-other", f.mia, nil)

	day := func(n int) time.Time { return m3APIMonth.AddDate(0, 0, n-1) }
	november := m3APIMonth.AddDate(0, 0, -10)
	// Mia: 100 s of a sandbox that still exists, 200 s of a large one that was
	// deleted, and 70 s last month. What she ran elsewhere is not this org's.
	f.period(f.org, f.mia, "default", day(2), 100*time.Second, false)
	f.period(f.org, f.mia, "large", day(3), 200*time.Second, true)
	f.period(f.org, f.mia, "default", november, 70*time.Second, false)
	f.period(other, f.mia, "default", day(2), 4000*time.Second, false)
	f.period(f.mia, f.mia, "default", day(2), 8000*time.Second, false)
	f.period(f.org, f.adam, "small", day(4), 40*time.Second, false)
	f.period(f.org, f.olivia, "default", m3APINow.Add(-30*time.Second), 0, false)
	f.period(f.org, f.frank, "default", day(5), 90*time.Second, true)
	f.period(f.org, f.gina, "default", november, 60*time.Second, false)
	for _, person := range []uuid.UUID{f.frank, f.gina} {
		if err := store.RemoveMember(t.Context(), f.olivia, f.org, person); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f m3Org) join(person uuid.UUID, role db.OrgRole) {
	f.t.Helper()
	if err := f.store.AddMember(f.t.Context(), f.org, person, role); err != nil {
		f.t.Fatal(err)
	}
}

// period is a sandbox of wallet, made by person, that was up for length from
// from; a zero length is one that still runs.
func (f m3Org) period(wallet, person uuid.UUID, machineType string, from time.Time, length time.Duration, deleted bool) {
	f.t.Helper()
	id := ids.Sandbox()
	var ended *time.Time
	if length != 0 {
		ended = new(from.Add(length))
	}
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO sandboxes (id, owner_id, state, machine_type, name, labels, node_id,
				reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
				desired_vcpus, desired_memory_mib, desired_disk_gib, created_at, updated_at)
			VALUES ($1, $2, 'archived', $3, $1, '{}'::jsonb, NULL, 0, 0, 10, 1, 1024, 10, now(), now())`,
			[]any{id, wallet, machineType}},
		{`INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, machine_type, started_at, ended_at)
			VALUES ($1, $2, $3, $4, $5, $6)`,
			[]any{id, wallet, person, machineType, from, ended}},
	} {
		if _, err := f.store.Pool().Exec(f.t.Context(), statement.sql, statement.args...); err != nil {
			f.t.Fatalf("exec %q: %v", statement.sql, err)
		}
	}
	if deleted {
		if _, _, err := f.store.AcceptSandboxDeletion(f.t.Context(), wallet, id, db.DeletionExplicit); err != nil {
			f.t.Fatal(err)
		}
	}
}

// read is the usage person gets, its entries written as "name seconds dollars",
// with "former <id>" for the name of someone who left, and the raw body.
func (f m3Org) read(person uuid.UUID, query string) (api.OrgUsageResponse, []string, string) {
	f.t.Helper()
	recorder := f.call(person, m3OrgOperation, http.MethodGet, membersAPIOrgPath(f.org, "/usage"+query), "", http.StatusOK)
	var out api.OrgUsageResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &out); err != nil {
		f.t.Fatal(err)
	}
	var entries []string
	for _, m := range out.Members {
		name := "former " + m.ID
		if !m.Former && m.Name != nil {
			name = strings.TrimPrefix(*m.Name, "m3org-")
		}
		entries = append(entries, fmt.Sprintf("%s %d %v", name, m.Seconds, m.Dollars))
	}
	return out, entries, recorder.Body.String()
}

// TestOrgUsageForManagers: the owner and an admin read every member, those
// without time too, then who left, with deleted sandboxes counted.
func TestOrgUsageForManagers(t *testing.T) {
	f := m3OrgNew(t)
	want := []string{"olivia 30 0.3", "adam 20 0.2", "mia 500 5", "noah 0 0", "former " + f.frank.String() + " 90 0.9"}
	for name, person := range map[string]uuid.UUID{"owner": f.olivia, "admin": f.adam} {
		got, entries, _ := f.read(person, "")
		if !slices.Equal(entries, want) {
			t.Errorf("the %s reads %v, want %v", name, entries, want)
		}
		if got.Type != "org.usage" || got.OrgID != db.OrgWireID(f.org) || got.SecondsPerDollar != 100 ||
			!got.Since.Equal(m3APIMonth) || !got.Until.Equal(m3APINow) {
			t.Errorf("the %s reads org %s, %d s a dollar, from %s to %s", name, got.OrgID, got.SecondsPerDollar, got.Since, got.Until)
		}
	}
}

// TestOrgUsageForAMember: a plain member reads their own entry and nothing of
// anyone else, with time or without.
func TestOrgUsageForAMember(t *testing.T) {
	f := m3OrgNew(t)
	everyone := []uuid.UUID{f.olivia, f.adam, f.mia, f.noah, f.frank, f.gina}
	for name, tc := range map[string]struct {
		person uuid.UUID
		want   string
	}{
		"mia":  {f.mia, "mia 570 5.7"},
		"noah": {f.noah, "noah 0 0"},
	} {
		_, entries, body := f.read(tc.person, "?since=2026-11-01")
		if !slices.Equal(entries, []string{tc.want}) {
			t.Errorf("%s reads %v, want only %q", name, entries, tc.want)
		}
		for _, other := range everyone {
			if other != tc.person && strings.Contains(body, other.String()) {
				t.Errorf("%s reads the account %s: %s", name, other, body)
			}
		}
	}
}

// TestOrgUsageFormerMember: of someone who left, a manager reads the account id
// and the figures and no name; back again, they are a member like any other.
func TestOrgUsageFormerMember(t *testing.T) {
	f := m3OrgNew(t)
	_, _, body := f.read(f.olivia, "?since=2026-11-01")
	var raw struct {
		Members []map[string]any `json:"members"`
	}
	if err := json.Unmarshal([]byte(body), &raw); err != nil {
		t.Fatal(err)
	}
	former := map[string]string{}
	for _, m := range raw.Members {
		if m["former"] != true {
			continue
		}
		if name, present := m["name"]; len(m) != 5 || !present || name != nil {
			t.Errorf("a former member's entry = %v, want id, a null name, former, seconds and dollars", m)
		}
		former[fmt.Sprint(m["id"])] = fmt.Sprint(m["seconds"])
	}
	if want := map[string]string{f.frank.String(): "90", f.gina.String(): "60"}; fmt.Sprint(former) != fmt.Sprint(want) {
		t.Errorf("former members = %v, want %v", former, want)
	}
	if strings.Contains(body, "m3org-frank") || strings.Contains(body, "m3org-gina") {
		t.Errorf("the answer names a former member: %s", body)
	}
	f.refused(f.frank, m3OrgOperation, http.MethodGet, membersAPIOrgPath(f.org, "/usage"), "",
		http.StatusForbidden, apierr.CodeNotOrgMember)

	f.join(f.frank, db.OrgMember)
	_, entries, _ := f.read(f.olivia, "")
	if !slices.Contains(entries, "frank 90 0.9") {
		t.Errorf("after rejoining the owner reads %v, want frank by name", entries)
	}
	_, entries, _ = f.read(f.frank, "")
	if !slices.Equal(entries, []string{"frank 90 0.9"}) {
		t.Errorf("frank, back, reads %v", entries)
	}
}

// TestOrgUsageWindow: since and until pick the window, and someone who left is
// listed only with time in it.
func TestOrgUsageWindow(t *testing.T) {
	f := m3OrgNew(t)
	got, entries, _ := f.read(f.olivia, "?since=2026-11-01&until=2026-11-30")
	want := []string{"olivia 0 0", "adam 0 0", "mia 70 0.7", "noah 0 0", "former " + f.gina.String() + " 60 0.6"}
	if !slices.Equal(entries, want) {
		t.Errorf("November = %v, want %v", entries, want)
	}
	if got.Since.Format(time.DateOnly) != "2026-11-01" || got.Until.Format(time.DateOnly) != "2026-11-30" {
		t.Errorf("window = %s to %s", got.Since, got.Until)
	}
	// A later until is now.
	if got, _, _ := f.read(f.olivia, "?until=2027-01-01"); !got.Until.Equal(m3APINow) {
		t.Errorf("until = %s, want now", got.Until)
	}
}

// TestOrgUsageRefusals: who is not a member, a key that may not ask, and a
// query that makes no sense.
func TestOrgUsageRefusals(t *testing.T) {
	f := m3OrgNew(t)
	path := membersAPIOrgPath(f.org, "/usage")
	for name, tc := range map[string]struct {
		identity auth.Identity
		target   string
		status   int
		code     string
	}{
		"an outsider": {auth.Identity{Owner: f.oscar.String()}, path, http.StatusForbidden, apierr.CodeNotOrgMember},
		"no such org": {auth.Identity{Owner: f.olivia.String()}, "/api/bbraft/orgs/nobody/usage",
			http.StatusForbidden, apierr.CodeNotOrgMember},
		"the personal account": {auth.Identity{Owner: f.olivia.String()}, "/api/bbraft/orgs/personal/usage",
			http.StatusForbidden, apierr.CodeNotOrgMember},
		"an org key": {auth.Identity{Owner: f.olivia.String(), OrgID: f.org.String()}, path,
			http.StatusForbidden, apierr.CodeAPIKeyOrgForbidden},
		"a limited key": {auth.Identity{Owner: f.olivia.String(), SandboxIDs: []string{"bx_23456789"}}, path,
			http.StatusForbidden, apierr.CodeAPIKeySandboxForbidden},
		"since after until": {auth.Identity{Owner: f.olivia.String()}, path + "?since=2026-12-02&until=2026-12-01",
			http.StatusBadRequest, apierr.CodeInvalidQuery},
		"an unknown parameter": {auth.Identity{Owner: f.olivia.String()}, path + "?member=mia",
			http.StatusBadRequest, apierr.CodeInvalidQuery},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := f.do(http.MethodGet, tc.target, "", tc.identity)
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d: %s", recorder.Code, tc.status, recorder.Body)
			}
			coreCompatAssert(t, f.spec, m3OrgOperation, tc.status, recorder)
			if code, _ := orgsRoutesError(t, recorder); code != tc.code {
				t.Errorf("code = %q, want %q", code, tc.code)
			}
		})
	}
}
