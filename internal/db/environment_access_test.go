package db_test

// The environments of an organization: their access lists, what a removal and a
// deletion of the organization take with them, and which sandboxes an upgrade
// may still reach (resource_access.go, migration 00073). They need
// BBRAFT_TEST_DATABASE_URL (dbtest.Open).

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	envAccessDBMigration = 73
	envAccessDBBefore    = 72
)

// envAccessDBRestrict restricts the organization's environment to members.
func envAccessDBRestrict(t *testing.T, f accessDBOrg, env uuid.UUID, members ...uuid.UUID) db.Environment {
	t.Helper()
	res, err := f.s.EditEnvironmentAs(t.Context(), f.creator, f.org, env, db.EnvironmentEdit{
		Access: &db.ResourceAccessUpdate{Restricted: true, Members: &members},
	})
	if err != nil {
		t.Fatalf("restrict: %v", err)
	}
	return res.Environment
}

// TestEnvironmentAccessLists: what a list takes, what it refuses, and that a
// refused change leaves the list as it was.
func TestEnvironmentAccessLists(t *testing.T) {
	f := accessDBSetup(t)
	base := envsBase(t, f.s, f.org)
	if base.Access.Restricted || len(base.Access.Members) != 0 {
		t.Fatalf("a new environment has access %+v", base.Access)
	}
	env := envAccessDBRestrict(t, f, base.ID, f.mate)
	if !env.Access.Restricted || !slices.Equal(env.Access.Members, []uuid.UUID{f.mate}) {
		t.Fatalf("access = %+v, want restricted to the teammate", env.Access)
	}
	if env.LatestVersionNumber != base.LatestVersionNumber {
		t.Errorf("a list change wrote version %d", env.LatestVersionNumber)
	}
	res, err := f.s.EditEnvironmentAs(t.Context(), f.creator, f.org, base.ID, db.EnvironmentEdit{Access: &db.ResourceAccessUpdate{Restricted: true}})
	if err != nil || !slices.Equal(res.Environment.Access.Members, []uuid.UUID{f.mate}) {
		t.Fatalf("without members the list stays: %+v, %v", res.Environment.Access, err)
	}

	stranger := owner(t, f.s)
	personal := envsBase(t, f.s, stranger)
	refused := []struct {
		name   string
		actor  uuid.UUID
		owner  uuid.UUID
		env    uuid.UUID
		update db.ResourceAccessUpdate
	}{
		{"a personal environment", stranger, stranger, personal.ID, db.ResourceAccessUpdate{Restricted: true}},
		{"an id that is no member", f.creator, f.org, base.ID, db.ResourceAccessUpdate{Restricted: true, Members: &[]uuid.UUID{f.mate, stranger}}},
		{"an id twice", f.creator, f.org, base.ID, db.ResourceAccessUpdate{Restricted: true, Members: &[]uuid.UUID{f.mate, f.mate}}},
		{"members of an open environment", f.creator, f.org, base.ID, db.ResourceAccessUpdate{Members: &[]uuid.UUID{f.mate}}},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			_, err := f.s.EditEnvironmentAs(t.Context(), tt.actor, tt.owner, tt.env, db.EnvironmentEdit{Access: &tt.update})
			if !errors.Is(err, db.ErrInvalidAccess) {
				t.Fatalf("err = %v, want ErrInvalidAccess", err)
			}
			got, err := f.s.Environment(t.Context(), f.org, base.ID)
			if err != nil || !got.Access.Restricted || !slices.Equal(got.Access.Members, []uuid.UUID{f.mate}) {
				t.Fatalf("the list changed: %+v, %v", got.Access, err)
			}
		})
	}

	// A create with a refused list creates nothing.
	_, err = f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "secret", &db.ResourceAccessUpdate{Restricted: true, Members: &[]uuid.UUID{stranger}})
	if !errors.Is(err, db.ErrInvalidAccess) {
		t.Fatalf("create with a stranger: %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM environments WHERE owner_id = $1 AND name = 'secret'`, f.org); n != 0 {
		t.Fatalf("%d environments were created by a refused create", n)
	}
	created, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "secret", &db.ResourceAccessUpdate{Restricted: true})
	if err != nil || !created.Access.Restricted || len(created.Access.Members) != 0 {
		t.Fatalf("create restricted: %+v, %v", created.Access, err)
	}

	// A removal takes the member off the list, which stays restricted.
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatalf("remove: %v", err)
	}
	got, err := f.s.Environment(t.Context(), f.org, base.ID)
	if err != nil || !got.Access.Restricted || len(got.Access.Members) != 0 {
		t.Fatalf("after the removal: %+v, %v", got.Access, err)
	}
	// Opening it drops the list.
	res, err = f.s.EditEnvironmentAs(t.Context(), f.creator, f.org, base.ID, db.EnvironmentEdit{Access: &db.ResourceAccessUpdate{}})
	if err != nil || res.Environment.Access.Restricted {
		t.Fatalf("open: %+v, %v", res.Environment.Access, err)
	}
}

// TestEnvironmentAccessUpgradeSkips: an upgrade and a push reach only the
// sandboxes whose creator may still use the organization's environment.
func TestEnvironmentAccessUpgradeSkips(t *testing.T) {
	f := accessDBSetup(t)
	delisted, departed := owner(t, f.s), owner(t, f.s)
	org := db.Org{ID: f.org}
	orgsDBMember(t, f.s, org, delisted, db.OrgMember)
	orgsDBMember(t, f.s, org, departed, db.OrgMember)
	base := envsBase(t, f.s, f.org)
	f.setVar(t, base.ID, "A", "1")

	running := map[string]string{}
	stopped := map[string]string{}
	for name, person := range map[string]uuid.UUID{"owner": f.creator, "listed": f.mate, "delisted": delisted, "departed": departed} {
		running[name] = f.ready(t, person, db.EnvironmentChoice{}).ID
		stopped[name] = f.ready(t, person, db.EnvironmentChoice{}).ID
		genExec(t, f.s, `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, stopped[name])
	}
	envAccessDBRestrict(t, f, base.ID, f.mate, departed)
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, departed); err != nil {
		t.Fatalf("remove: %v", err)
	}
	v2 := f.setVar(t, base.ID, "A", "2")

	acc, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.org, Environment: base.ID, Version: v2.ID, LiveOnly: true, StartWithin: time.Minute,
	})
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	want := []string{running["owner"], running["listed"]}
	slices.Sort(want)
	got := slices.Clone(acc.Selected)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("pushed to %v, want only the owner's and the listed member's %v", got, want)
	}
	for _, name := range []string{"delisted", "departed"} {
		if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2`, running[name], db.JobEnvironment); n != 0 {
			t.Errorf("%s: %d environment jobs for a creator who may not use it", name, n)
		}
	}
	counts, err := f.s.PushOutcome(t.Context(), f.org, base.ID, v2)
	if err != nil || counts != (db.PushCounts{Failed: 2}) {
		t.Fatalf("push counts %+v, %v; want the two that may still use it", counts, err)
	}

	// The upgrade route moves stopped sandboxes by the same rule.
	before := func(id string) int64 {
		return count(t, f.s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND environment_version_id = $2`, id, v2.ID)
	}
	if _, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.org, Environment: base.ID, CreatedBy: delisted, StartWithin: time.Minute,
	}); err != nil {
		t.Fatalf("upgrade as the delisted member: %v", err)
	}
	if before(stopped["delisted"]) != 0 {
		t.Error("a delisted creator's stopped sandbox moved")
	}
	// A named sandbox of such a creator is skipped, not refused.
	named, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.org, Environment: base.ID, AgentIDs: []string{stopped["departed"]}, AgentIDsGiven: true, StartWithin: time.Minute,
	})
	if err != nil || len(named.Selected) != 0 || before(stopped["departed"]) != 0 {
		t.Fatalf("a named sandbox of a departed creator: %+v, %v", named, err)
	}

	// One caller's upgrade moves their own sandboxes only.
	if _, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.org, Environment: base.ID, CreatedBy: f.mate, StartWithin: time.Minute,
	}); err != nil {
		t.Fatalf("upgrade as the listed member: %v", err)
	}
	if before(stopped["listed"]) != 1 {
		t.Error("the caller's stopped sandbox did not move")
	}
	if before(stopped["owner"]) != 0 {
		t.Error("an upgrade moved another member's sandbox")
	}
	// Naming another member's sandbox is as unknown as an id that never was.
	_, err = f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: f.org, Environment: base.ID, CreatedBy: f.mate, AgentIDs: []string{stopped["owner"]}, AgentIDsGiven: true, StartWithin: time.Minute,
	})
	if !errors.Is(err, db.ErrUnknownAgent) {
		t.Fatalf("another member's sandbox: %v, want ErrUnknownAgent", err)
	}
}

// TestEnvironmentAccessDeleteOrg: deleting an organization takes its
// environments and their versions, and nothing is written for it afterwards.
func TestEnvironmentAccessDeleteOrg(t *testing.T) {
	f := accessDBSetup(t)
	base := envsBase(t, f.s, f.org)
	f.setVar(t, base.ID, "A", "1")
	envAccessDBRestrict(t, f, base.ID, f.mate)
	sandbox := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now(), state = 'archived' WHERE id = $1`, sandbox)

	if err := f.s.DeleteOrg(t.Context(), f.creator, f.org); err != nil {
		t.Fatalf("delete org: %v", err)
	}
	for what, query := range map[string]string{
		"versions":            `SELECT count(*) FROM environment_versions WHERE owner_id = $1`,
		"live environments":   `SELECT count(*) FROM environments WHERE owner_id = $1 AND (deleted_at IS NULL OR is_default OR access_restricted)`,
		"list entries":        `SELECT count(*) FROM environment_access_members WHERE org_id = $1`,
		"pinned sandbox rows": `SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND environment_version_id IS NOT NULL`,
	} {
		if n := count(t, f.s, query, f.org); n != 0 {
			t.Errorf("%d %s are left", n, what)
		}
	}
	if _, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "late", nil); !errors.Is(err, db.ErrNotOrgMember) {
		t.Errorf("create for a deleted organization: %v, want ErrNotOrgMember", err)
	}
	if _, err := f.s.ListEnvironments(t.Context(), f.org); !errors.Is(err, db.ErrNotOrgMember) {
		t.Errorf("list of a deleted organization: %v, want ErrNotOrgMember", err)
	}
}

// TestEnvironmentAccessMigrationDown: the rollback of 00073 refuses while an
// environment is restricted, because an older server would open it to everyone.
func TestEnvironmentAccessMigrationDown(t *testing.T) {
	f := accessDBSetup(t)
	base := envsBase(t, f.s, f.org)
	envAccessDBRestrict(t, f, base.ID, f.mate)
	_, err := phase1Provider(t, f.s).DownTo(t.Context(), envAccessDBBefore)
	if err == nil || !strings.Contains(err.Error(), "an environment is restricted") {
		t.Fatalf("down = %v, want a refusal naming the restricted environment", err)
	}
	if version := phase1SchemaVersion(t, f.s); version != envAccessDBMigration {
		t.Fatalf("schema version after the refusal: %d, want %d", version, envAccessDBMigration)
	}
	if _, err := f.s.EditEnvironmentAs(t.Context(), f.creator, f.org, base.ID, db.EnvironmentEdit{Access: &db.ResourceAccessUpdate{}}); err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := phase1Provider(t, f.s).DownTo(t.Context(), envAccessDBBefore); err != nil {
		t.Fatalf("down: %v", err)
	}
	if err := f.s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if got, err := f.s.Environment(t.Context(), f.org, base.ID); err != nil || got.Access.Restricted {
		t.Fatalf("after up again: %+v, %v", got.Access, err)
	}
}
