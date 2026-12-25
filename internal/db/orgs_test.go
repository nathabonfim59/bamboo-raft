package db_test

// Organizations: migrations 00071 and 00072 and the org methods of the Store.
// The Postgres tests need BBRAFT_TEST_DATABASE_URL; without it dbtest skips
// them (and fails them under BBRAFT_TEST_REQUIRE_ALL=1). TestNormalizeOrgName
// and TestOrgWireID need nothing. Helpers carry the orgsDB prefix. No test
// assumes migration numbers are contiguous: they roll back to the version
// before the one under test.

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const (
	// orgsDBOrgsMigration and orgsDBAccessMigration are the versions of 00071
	// and 00072; the schema before them is orgsDBBefore.
	orgsDBOrgsMigration   = 71
	orgsDBAccessMigration = 72
	orgsDBBefore          = 70
)

// orgsDBCode is the SQLSTATE of err, or "".
func orgsDBCode(err error) string {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		return pgErr.Code
	}
	return ""
}

// orgsDBSandbox inserts a bare sandbox of owner that names no creator, as the
// code that makes personal sandboxes does.
func orgsDBSandbox(t *testing.T, s *db.Store, owner uuid.UUID) string {
	t.Helper()
	id := ids.Sandbox()
	genExec(t, s, `
		INSERT INTO sandboxes (id, owner_id, state, machine_type, name)
		VALUES ($1, $2, 'init', 'default', $1)`, id, owner)
	return id
}

// orgsDBArtifact is a fresh artifact id of the form the schema accepts:
// "snap-" and 32 lowercase hex digits.
func orgsDBArtifact() string {
	return "snap-" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
}

// orgsDBSandboxBy inserts a bare sandbox of owner that creator made.
func orgsDBSandboxBy(t *testing.T, s *db.Store, owner, creator uuid.UUID) string {
	t.Helper()
	id := ids.Sandbox()
	genExec(t, s, `
		INSERT INTO sandboxes (id, owner_id, created_by, state, machine_type, name)
		VALUES ($1, $2, $3, 'init', 'default', $1)`, id, owner, creator)
	return id
}

// orgsDBOrg makes an org owned by creator and fails the test on an error.
func orgsDBOrg(t *testing.T, s *db.Store, creator uuid.UUID, name string) db.Org {
	t.Helper()
	org, err := s.CreateOrg(t.Context(), creator, name)
	if err != nil {
		t.Fatalf("create org %q: %v", name, err)
	}
	return org
}

// orgsDBMember adds person to org with role.
func orgsDBMember(t *testing.T, s *db.Store, org db.Org, person uuid.UUID, role db.OrgRole) {
	t.Helper()
	if err := s.AddMember(t.Context(), org.ID, person, role); err != nil {
		t.Fatalf("add member: %v", err)
	}
}

// orgsDBColumnNullable reports whether table.column accepts NULL.
func orgsDBColumnNullable(t *testing.T, s *db.Store, table, column string) bool {
	t.Helper()
	var nullable string
	err := s.Pool().QueryRow(t.Context(), `SELECT is_nullable FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`, table, column).Scan(&nullable)
	if err != nil {
		t.Fatalf("column %s.%s: %v", table, column, err)
	}
	return nullable == "YES"
}

// TestOrgsMigrationBackfill rolls 00071 and 00072 back, writes accounts,
// sandboxes, saved snapshots, events and a command record as they were before,
// and migrates again: every account is personal, every sandbox and saved
// snapshot was created by its owner, and created_by cannot be NULL any more.
func TestOrgsMigrationBackfill(t *testing.T) {
	s := dbtestOpen(t)
	// The accounts come first: the store's own SQL knows the new columns, so it
	// cannot make them once the schema is rolled back.
	first, second := owner(t, s), owner(t, s)
	if _, err := phase1Provider(t, s).DownTo(t.Context(), orgsDBBefore); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != orgsDBBefore {
		t.Fatalf("schema version after down: %d, want %d", version, orgsDBBefore)
	}
	sandboxes := map[string]uuid.UUID{orgsDBSandbox(t, s, first): first, orgsDBSandbox(t, s, second): second}
	snapshots := map[uuid.UUID]uuid.UUID{}
	for sandbox, own := range sandboxes {
		snapshots[insertSnapshot(t, s, own, sandbox, "snap-"+sandbox, orgsDBArtifact(), 1)] = own
		genExec(t, s, `INSERT INTO sandbox_events (sandbox_id, owner_id, type, data) VALUES ($1, $2, 'x.sent', '{}')`, sandbox, own)
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM accounts WHERE kind <> 'personal' OR suspended_at IS NOT NULL
		OR new_sandboxes_private OR active_org_id IS NOT NULL OR active_wallet_chosen OR install_admin`); n != 0 {
		t.Errorf("%d accounts are not plain personal accounts after the migration", n)
	}
	if n := count(t, s, `SELECT count(*) FROM accounts WHERE kind = 'personal'`); n < 2 {
		t.Errorf("personal accounts = %d, want the two made before", n)
	}
	for sandbox, own := range sandboxes {
		if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND created_by = $2 AND owner_id = $2
			AND visibility IS NULL AND NOT made_private AND NOT holds_creator_logins AND NOT wipe_pending`, sandbox, own); n != 1 {
			t.Errorf("sandbox %s: created_by is not its owner or a new column is not at its default", sandbox)
		}
	}
	for snapshot, own := range snapshots {
		if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE id = $1 AND created_by = $2`, snapshot, own); n != 1 {
			t.Errorf("saved snapshot %s: created_by is not its owner", snapshot)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_events WHERE private`); n != 0 {
		t.Errorf("%d old events are private", n)
	}
	for _, column := range [][2]string{{"sandboxes", "created_by"}, {"saved_snapshots", "created_by"}} {
		if orgsDBColumnNullable(t, s, column[0], column[1]) {
			t.Errorf("%s.%s accepts NULL after the backfill", column[0], column[1])
		}
	}
	// The columns that 00070 added are not added twice.
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'sandboxes' AND column_name = 'created_by_key_id'`); n != 1 {
		t.Fatalf("sandboxes.created_by_key_id appears %d times, want once", n)
	}
}

// TestOrgsCreatedByDefault proves an insert that names no creator gets its
// owner (so the code that makes personal sandboxes and snapshots needs no
// change), and one that names a creator keeps it.
func TestOrgsCreatedByDefault(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	plain := orgsDBSandbox(t, s, own)
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND created_by = owner_id`, plain); n != 1 {
		t.Fatal("a sandbox inserted without created_by did not get its owner")
	}
	snapshot := insertSnapshot(t, s, own, plain, "plain", orgsDBArtifact(), 1)
	if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE id = $1 AND created_by = owner_id`, snapshot); n != 1 {
		t.Fatal("a saved snapshot inserted without created_by did not get its owner")
	}
	org := orgsDBOrg(t, s, own, "acme")
	orgsDBMember(t, s, org, other, db.OrgMember)
	id := orgsDBSandboxBy(t, s, org.ID, other)
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND owner_id = $2 AND created_by = $3`, id, org.ID, other); n != 1 {
		t.Fatal("an explicit created_by was overwritten")
	}
}

// TestOrgsMigrationDownUp rolls both migrations back and up again, empty and
// with data; a rollback that would lose organizations is refused, and the
// refusal leaves the schema where it was.
func TestOrgsMigrationDownUp(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		sandbox := orgsDBSandbox(t, s, own)
		if _, err := phase1Provider(t, s).DownTo(t.Context(), orgsDBBefore); err != nil {
			t.Fatalf("down: %v", err)
		}
		// 00001's unique name is back, and the sandbox survived.
		if n := count(t, s, `SELECT count(*) FROM pg_constraint WHERE conname = 'accounts_name_key' AND conrelid = 'accounts'::regclass`); n != 1 {
			t.Errorf("accounts_name_key after down: %d, want 1", n)
		}
		if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1`, sandbox); n != 1 {
			t.Fatal("the sandbox was lost by the down migration")
		}
		if err := s.Migrate(t.Context()); err != nil {
			t.Fatalf("up again: %v", err)
		}
		if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND created_by = $2`, sandbox, own); n != 1 {
			t.Fatal("the sandbox has no creator after up again")
		}
		if n := count(t, s, `SELECT count(*) FROM pg_constraint WHERE conname = 'accounts_name_key' AND conrelid = 'accounts'::regclass`); n != 0 {
			t.Errorf("accounts_name_key after up again: %d, want 0", n)
		}
		// The schema works again: an org and a membership.
		orgsDBOrg(t, s, own, "again")
	})

	t.Run("an organization blocks the rollback of 00071", func(t *testing.T) {
		s := dbtestOpen(t)
		own := owner(t, s)
		orgsDBOrg(t, s, own, "acme")
		// 00072 rolls back (nothing in it was organization-made); 00071 refuses.
		_, err := phase1Provider(t, s).DownTo(t.Context(), orgsDBBefore)
		if err == nil || !strings.Contains(err.Error(), "an organization exists") {
			t.Fatalf("down = %v, want a refusal naming the organization", err)
		}
		if version := phase1SchemaVersion(t, s); version != orgsDBOrgsMigration {
			t.Fatalf("schema version after the refusal: %d, want %d", version, orgsDBOrgsMigration)
		}
		if n := count(t, s, `SELECT count(*) FROM accounts WHERE kind = 'org'`); n != 1 {
			t.Fatal("the organization was lost")
		}
	})

	t.Run("an organization sandbox blocks the rollback of 00072", func(t *testing.T) {
		s := dbtestOpen(t)
		own, other := owner(t, s), owner(t, s)
		org := orgsDBOrg(t, s, own, "acme")
		orgsDBMember(t, s, org, other, db.OrgMember)
		orgsDBSandboxBy(t, s, org.ID, other)
		_, err := phase1Provider(t, s).DownTo(t.Context(), orgsDBBefore)
		if err == nil || !strings.Contains(err.Error(), "sandbox access") {
			t.Fatalf("down = %v, want a refusal naming the sandbox access", err)
		}
		if version := phase1SchemaVersion(t, s); version != orgsDBAccessMigration {
			t.Fatalf("schema version after the refusal: %d, want %d", version, orgsDBAccessMigration)
		}
	})
}

// TestOrgsSchemaConstraints proves the checks of 00071 and 00072, each on its
// own assertion: the SQLSTATE the statement must fail with.
func TestOrgsSchemaConstraints(t *testing.T) {
	s := dbtestOpen(t)
	person, other := owner(t, s), owner(t, s)
	org := orgsDBOrg(t, s, person, "acme")
	second := orgsDBOrg(t, s, person, "second")
	sandbox := orgsDBSandbox(t, s, person)
	snapshot := insertSnapshot(t, s, person, sandbox, "named", orgsDBArtifact(), 1)
	invite := uuid.NewV7()
	digest := make([]byte, 32)
	genExec(t, s, `INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
		VALUES ($1, $2, $3, 'member', $4, now() + interval '7 days')`, invite, org.ID, digest, person)

	tests := []struct {
		name string
		sql  string
		args []any
		code string
	}{
		{"unknown account kind", `UPDATE accounts SET kind = 'team' WHERE id = $1`, []any{second.ID}, "23514"},
		{"a person with the default of an org", `UPDATE accounts SET new_sandboxes_private = true WHERE id = $1`, []any{other}, "23514"},
		{"an org with an active wallet", `UPDATE accounts SET active_org_id = $2 WHERE id = $1`, []any{second.ID, org.ID}, "23514"},
		{"an org that is an install admin", `UPDATE accounts SET install_admin = true WHERE id = $1`, []any{second.ID}, "23514"},
		{"an active wallet that is oneself", `UPDATE accounts SET active_org_id = id WHERE id = $1`, []any{other}, "23514"},
		{"an active wallet that is no account", `UPDATE accounts SET active_org_id = $2 WHERE id = $1`, []any{other, uuid.NewV7()}, "23503"},
		{"org named personal", `UPDATE accounts SET name = 'Personal' WHERE id = $1`, []any{second.ID}, "23514"},
		{"org name with a trailing space", `UPDATE accounts SET name = 'acme ' WHERE id = $1`, []any{second.ID}, "23514"},
		{"empty org name", `UPDATE accounts SET name = '' WHERE id = $1`, []any{second.ID}, "23514"},
		{"org name of 81 characters", `UPDATE accounts SET name = $2 WHERE id = $1`, []any{second.ID, strings.Repeat("é", 81)}, "23514"},
		{"org named as an org id", `UPDATE accounts SET name = 'TEAM_' || $2::text WHERE id = $1`, []any{second.ID, uuid.NewV7().String()}, "23514"},
		{"two people with one name", `INSERT INTO accounts (id, name) SELECT $1::uuid, name FROM accounts WHERE id = $2`, []any{uuid.NewV7(), other}, "23505"},
		{"role outside the enum", `INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, 'boss')`, []any{org.ID, other}, "23514"},
		{"one membership per org and person", `INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, 'member')`, []any{org.ID, person}, "23505"},
		{"an org as the member of an org", `INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, 'member')`, []any{org.ID, second.ID}, "23503"},
		{"a person as the org of a membership", `INSERT INTO org_members (org_id, account_id, role) VALUES ($1, $2, 'member')`, []any{other, person}, "23503"},
		{"a negative cap", `INSERT INTO org_members (org_id, account_id, role, max_active_sandboxes) VALUES ($1, $2, 'member', -1)`, []any{org.ID, other}, "23514"},
		{"an invite for the owner role", `INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
			VALUES ($1, $2, $3, 'owner', $4, now())`, []any{uuid.NewV7(), org.ID, append(make([]byte, 31), 1), person}, "23514"},
		{"an invite with a short digest", `INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
			VALUES ($1, $2, $3, 'member', $4, now())`, []any{uuid.NewV7(), org.ID, []byte{1, 2, 3}, person}, "23514"},
		{"an invite code used twice", `INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
			VALUES ($1, $2, $3, 'member', $4, now())`, []any{uuid.NewV7(), org.ID, digest, person}, "23505"},
		{"an invite used by no one", `UPDATE org_invites SET used_at = now() WHERE id = $1`, []any{invite}, "23514"},
		{"an invite of no org", `INSERT INTO org_invites (id, org_id, code_sha256, role, created_by, expires_at)
			VALUES ($1, $2, $3, 'member', $4, now())`, []any{uuid.NewV7(), uuid.NewV7(), append(make([]byte, 31), 2), person}, "23503"},
		{"a sandbox visibility outside the enum", `UPDATE sandboxes SET visibility = 'public' WHERE id = $1`, []any{sandbox}, "23514"},
		{"a sandbox without a creator", `UPDATE sandboxes SET created_by = NULL WHERE id = $1`, []any{sandbox}, "23502"},
		{"a sandbox of no creator", `UPDATE sandboxes SET created_by = $2 WHERE id = $1`, []any{sandbox, uuid.NewV7()}, "23503"},
		{"a saved snapshot without a creator", `UPDATE saved_snapshots SET created_by = NULL WHERE id = $1`, []any{snapshot}, "23502"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := s.Pool().Exec(t.Context(), tc.sql, tc.args...)
			if got := orgsDBCode(err); got != tc.code {
				t.Fatalf("SQLSTATE = %q (%v), want %s", got, err, tc.code)
			}
		})
	}

	// What must stay allowed: two orgs of one name, and the same name for an
	// org and a person.
	t.Run("two orgs with one name", func(t *testing.T) {
		if _, err := s.CreateOrg(t.Context(), other, "acme"); err != nil {
			t.Fatalf("a second org named acme: %v", err)
		}
	})
	t.Run("an org named like a person", func(t *testing.T) {
		var name string
		if err := s.Pool().QueryRow(t.Context(), `SELECT name FROM accounts WHERE id = $1`, other).Scan(&name); err != nil {
			t.Fatal(err)
		}
		if _, err := s.CreateOrg(t.Context(), person, name); err != nil {
			t.Fatalf("an org named like a person: %v", err)
		}
	})
}

// TestOrgsLeavingResetsActiveWallet proves a membership deleted from anywhere
// takes the org out of the person's active wallet, and leaves the others.
func TestOrgsLeavingResetsActiveWallet(t *testing.T) {
	s := dbtestOpen(t)
	person, boss := owner(t, s), owner(t, s)
	org := orgsDBOrg(t, s, boss, "acme")
	kept := orgsDBOrg(t, s, boss, "kept")
	orgsDBMember(t, s, org, person, db.OrgMember)
	orgsDBMember(t, s, kept, person, db.OrgMember)

	if err := s.SetActiveWallet(t.Context(), person, &org.ID); err != nil {
		t.Fatal(err)
	}
	// Leaving another org changes nothing.
	genExec(t, s, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, kept.ID, person)
	if p, err := s.Person(t.Context(), person); err != nil || p.ActiveOrgID == nil || *p.ActiveOrgID != org.ID {
		t.Fatalf("active wallet after leaving another org: %+v %v", p, err)
	}
	genExec(t, s, `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, org.ID, person)
	p, err := s.Person(t.Context(), person)
	if err != nil {
		t.Fatal(err)
	}
	if p.ActiveOrgID != nil || !p.ActiveWalletChosen {
		t.Fatalf("after leaving: active %v, chosen %v; want personal, still chosen", p.ActiveOrgID, p.ActiveWalletChosen)
	}
}

// TestEnsureAccountPersonalNames proves EnsureAccount is idempotent, finds the
// person and not an org of the same name, and never turns an org into a login.
func TestEnsureAccountPersonalNames(t *testing.T) {
	s := dbtestOpen(t)
	first, err := s.EnsureAccount(t.Context(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.EnsureAccount(t.Context(), "alice")
	if err != nil || again.ID != first.ID {
		t.Fatalf("second ensure: %v (id %v, want %v)", err, again.ID, first.ID)
	}
	org := orgsDBOrg(t, s, first.ID, "bob")
	bob, err := s.EnsureAccount(t.Context(), "bob")
	if err != nil {
		t.Fatalf("ensure a person named like an org: %v", err)
	}
	if bob.ID == org.ID {
		t.Fatal("EnsureAccount returned the org of that name")
	}
	if _, err := s.Person(t.Context(), org.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("Person of an org id = %v, want ErrNotFound", err)
	}
	if again, err := s.EnsureAccount(t.Context(), "bob"); err != nil || again.ID != bob.ID {
		t.Fatalf("ensure bob again: %v (id %v, want %v)", err, again.ID, bob.ID)
	}
}

// TestCreateOrg proves a new org has its creator as owner and one member, a
// trimmed name, and refuses the names an org may not have.
func TestCreateOrg(t *testing.T) {
	s := dbtestOpen(t)
	person := owner(t, s)

	org := orgsDBOrg(t, s, person, "  Acme Robotics \n")
	if org.Name != "Acme Robotics" {
		t.Errorf("name = %q, want it trimmed", org.Name)
	}
	m, err := s.PersonOrg(t.Context(), person, org.ID)
	if err != nil || m.Role != db.OrgOwner || m.MemberCount != 1 || m.NewSandboxesPrivate || m.SuspendedAt != nil {
		t.Fatalf("membership of the creator: %+v %v", m, err)
	}

	for _, name := range []string{"", "  ", "Personal", "PERSONAL", db.OrgWireID(uuid.NewV7()), strings.Repeat("x", 81)} {
		if _, err := s.CreateOrg(t.Context(), person, name); !errors.Is(err, db.ErrInvalidOrgName) {
			t.Errorf("CreateOrg(%q) = %v, want ErrInvalidOrgName", name, err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM accounts WHERE kind = 'org'`); n != 1 {
		t.Errorf("%d orgs after the refused names, want 1", n)
	}
	// An org as the creator, and a creator that is no account, make no org.
	for name, creator := range map[string]uuid.UUID{"an org": org.ID, "nobody": uuid.NewV7()} {
		if _, err := s.CreateOrg(t.Context(), creator, "other"); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("CreateOrg by %s = %v, want ErrNotFound", name, err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM accounts WHERE kind = 'org'`); n != 1 {
		t.Errorf("%d orgs after the refused creators, want 1 (the transaction rolls back)", n)
	}
}

// TestAddMember proves a person joins once, with a valid role, an org that is
// one.
func TestAddMember(t *testing.T) {
	s := dbtestOpen(t)
	boss, joiner := owner(t, s), owner(t, s)
	org := orgsDBOrg(t, s, boss, "acme")

	orgsDBMember(t, s, org, joiner, db.OrgAdmin)
	if err := s.AddMember(t.Context(), org.ID, joiner, db.OrgMember); !errors.Is(err, db.ErrConflict) {
		t.Errorf("second add = %v, want ErrConflict", err)
	}
	if err := s.AddMember(t.Context(), org.ID, uuid.NewV7(), db.OrgMember); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("add of no account = %v, want ErrNotFound", err)
	}
	if err := s.AddMember(t.Context(), boss, joiner, db.OrgMember); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("add to a person = %v, want ErrNotFound", err)
	}
	if err := s.AddMember(t.Context(), org.ID, owner(t, s), "boss"); err == nil {
		t.Error("an unknown role was accepted")
	}
	m, err := s.PersonOrg(t.Context(), joiner, org.ID)
	if err != nil || m.Role != db.OrgAdmin || m.MemberCount != 2 {
		t.Fatalf("membership of the joiner: %+v %v", m, err)
	}
}

// TestPersonOrgsScoped proves every lookup sees only the person's own orgs: a
// foreign org is not found by id and not by name, and the list holds only the
// person's, by name and id.
func TestPersonOrgsScoped(t *testing.T) {
	s := dbtestOpen(t)
	alice, bob := owner(t, s), owner(t, s)
	zed := orgsDBOrg(t, s, alice, "zed")
	acme := orgsDBOrg(t, s, alice, "Acme")
	acmeLower := orgsDBOrg(t, s, alice, "acme")
	theirs := orgsDBOrg(t, s, bob, "acme")
	orgsDBMember(t, s, zed, bob, db.OrgMember)

	list, err := s.PersonOrgs(t.Context(), alice)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range list {
		got = append(got, m.Name)
	}
	if want := []string{"Acme", "acme", "zed"}; !slices.Equal(got, want) {
		t.Fatalf("alice's orgs = %q, want %q (by name in any case)", got, want)
	}
	if list[2].MemberCount != 2 || list[2].Role != db.OrgOwner {
		t.Errorf("zed as alice sees it: %+v", list[2])
	}
	bobs, err := s.PersonOrgs(t.Context(), bob)
	if err != nil || len(bobs) != 2 {
		t.Fatalf("bob's orgs = %d (%v), want 2", len(bobs), err)
	}

	if _, err := s.PersonOrg(t.Context(), alice, theirs.ID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a foreign org by id = %v, want ErrNotFound", err)
	}
	if _, err := s.PersonOrg(t.Context(), alice, uuid.NewV7()); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("no org by id = %v, want ErrNotFound", err)
	}
	if _, err := s.PersonOrg(t.Context(), alice, bob); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a person's id as an org = %v, want ErrNotFound", err)
	}
	for _, name := range []string{"ACME", "Acme", "acme"} {
		got, err := s.PersonOrgsByName(t.Context(), alice, name)
		if err != nil || len(got) != 2 {
			t.Fatalf("by name %q = %d orgs (%v), want 2: Acme and acme", name, len(got), err)
		}
		if got[0].ID == theirs.ID || got[1].ID == theirs.ID {
			t.Errorf("by name %q returned an org alice is not in", name)
		}
		if both := []uuid.UUID{got[0].ID, got[1].ID}; !slices.Contains(both, acme.ID) || !slices.Contains(both, acmeLower.ID) {
			t.Errorf("by name %q = %v, want both of alice's", name, both)
		}
	}
	if got, err := s.PersonOrgsByName(t.Context(), alice, "none"); err != nil || len(got) != 0 {
		t.Errorf("by an unknown name = %v %v, want none", got, err)
	}
}

// TestUpdateOrg proves who may change what, decided under the org's lock: the
// owner renames, an owner or an admin sets the default visibility, a member
// does neither, a stranger is not found, a suspended org refuses all, and the
// old name stops resolving.
func TestUpdateOrg(t *testing.T) {
	s := dbtestOpen(t)
	owner1, admin, member, stranger := owner(t, s), owner(t, s), owner(t, s), owner(t, s)
	org := orgsDBOrg(t, s, owner1, "acme")
	orgsDBMember(t, s, org, admin, db.OrgAdmin)
	orgsDBMember(t, s, org, member, db.OrgMember)

	rename, private := "Acme Robotics", true
	tests := []struct {
		name   string
		person uuid.UUID
		patch  db.OrgPatch
		want   error
	}{
		{"owner renames", owner1, db.OrgPatch{Name: &rename}, nil},
		{"admin renames", admin, db.OrgPatch{Name: &rename}, db.ErrOrgRole},
		{"member renames", member, db.OrgPatch{Name: &rename}, db.ErrOrgRole},
		{"owner sets the default", owner1, db.OrgPatch{NewSandboxesPrivate: &private}, nil},
		{"admin sets the default", admin, db.OrgPatch{NewSandboxesPrivate: &private}, nil},
		{"member sets the default", member, db.OrgPatch{NewSandboxesPrivate: &private}, db.ErrOrgRole},
		{"admin renames and sets the default", admin, db.OrgPatch{Name: &rename, NewSandboxesPrivate: &private}, db.ErrOrgRole},
		{"stranger renames", stranger, db.OrgPatch{Name: &rename}, db.ErrNotFound},
		{"an empty patch by a member", member, db.OrgPatch{}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			before, err := s.PersonOrg(t.Context(), owner1, org.ID)
			if err != nil {
				t.Fatal(err)
			}
			got, err := s.UpdateOrg(t.Context(), tc.person, org.ID, tc.patch)
			if !errors.Is(err, tc.want) || (tc.want == nil) != (err == nil) {
				t.Fatalf("UpdateOrg = %v, want %v", err, tc.want)
			}
			after, perr := s.PersonOrg(t.Context(), owner1, org.ID)
			if perr != nil {
				t.Fatal(perr)
			}
			if tc.want != nil {
				// A refusal changes nothing, not even the half of a patch that was allowed.
				if after.Name != before.Name || after.NewSandboxesPrivate != before.NewSandboxesPrivate {
					t.Fatalf("a refused update changed the org: %+v -> %+v", before.Org, after.Org)
				}
				return
			}
			if tc.patch.Name != nil && (got.Name != *tc.patch.Name || after.Name != *tc.patch.Name) {
				t.Errorf("name = %q / %q, want %q", got.Name, after.Name, *tc.patch.Name)
			}
			if tc.patch.NewSandboxesPrivate != nil && !after.NewSandboxesPrivate {
				t.Error("the default visibility did not change")
			}
		})
	}

	t.Run("the old name stops resolving", func(t *testing.T) {
		if got, err := s.PersonOrgsByName(t.Context(), owner1, "acme"); err != nil || len(got) != 0 {
			t.Fatalf("old name resolves to %d orgs (%v)", len(got), err)
		}
		if got, err := s.PersonOrgsByName(t.Context(), owner1, "ACME ROBOTICS"); err != nil || len(got) != 1 || got[0].ID != org.ID {
			t.Fatalf("new name resolves to %v (%v), want the org", got, err)
		}
	})
	t.Run("invalid names", func(t *testing.T) {
		for _, name := range []string{"", "  ", "personal", strings.Repeat("y", 81)} {
			if _, err := s.UpdateOrg(t.Context(), owner1, org.ID, db.OrgPatch{Name: &name}); !errors.Is(err, db.ErrInvalidOrgName) {
				t.Errorf("UpdateOrg(name %q) = %v, want ErrInvalidOrgName", name, err)
			}
		}
	})
	t.Run("a name is trimmed", func(t *testing.T) {
		padded := "  Padded  "
		got, err := s.UpdateOrg(t.Context(), owner1, org.ID, db.OrgPatch{Name: &padded})
		if err != nil || got.Name != "Padded" {
			t.Fatalf("UpdateOrg = %q (%v), want Padded", got.Name, err)
		}
	})
	t.Run("a suspended org refuses", func(t *testing.T) {
		genExec(t, s, `UPDATE accounts SET suspended_at = now() WHERE id = $1`, org.ID)
		for who, person := range map[string]uuid.UUID{"owner": owner1, "member": member} {
			if _, err := s.UpdateOrg(t.Context(), person, org.ID, db.OrgPatch{NewSandboxesPrivate: &private}); !errors.Is(err, db.ErrOrgSuspended) {
				t.Errorf("%s: UpdateOrg = %v, want ErrOrgSuspended", who, err)
			}
		}
	})
}

// TestSetActiveWallet proves a member makes an org active, anyone makes
// personal active, a stranger and a suspended org are refused, and every
// success records that the person chose.
func TestSetActiveWallet(t *testing.T) {
	s := dbtestOpen(t)
	person, stranger := owner(t, s), owner(t, s)
	org := orgsDBOrg(t, s, person, "acme")
	gone := orgsDBOrg(t, s, stranger, "theirs")

	if p, err := s.Person(t.Context(), person); err != nil || p.ActiveOrgID != nil || p.ActiveWalletChosen {
		t.Fatalf("a new person: %+v %v", p, err)
	}
	if err := s.SetActiveWallet(t.Context(), person, &gone.ID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("active = a foreign org: %v, want ErrNotFound", err)
	}
	if p, _ := s.Person(t.Context(), person); p.ActiveWalletChosen {
		t.Error("a refused change recorded a choice")
	}
	if err := s.SetActiveWallet(t.Context(), person, &org.ID); err != nil {
		t.Fatal(err)
	}
	if p, err := s.Person(t.Context(), person); err != nil || p.ActiveOrgID == nil || *p.ActiveOrgID != org.ID || !p.ActiveWalletChosen {
		t.Fatalf("after setting the org: %+v %v", p, err)
	}
	if err := s.SetActiveWallet(t.Context(), person, nil); err != nil {
		t.Fatal(err)
	}
	if p, err := s.Person(t.Context(), person); err != nil || p.ActiveOrgID != nil || !p.ActiveWalletChosen {
		t.Fatalf("after setting personal: %+v %v (personal on purpose is a choice)", p, err)
	}
	genExec(t, s, `UPDATE accounts SET suspended_at = now() WHERE id = $1`, org.ID)
	if err := s.SetActiveWallet(t.Context(), person, &org.ID); !errors.Is(err, db.ErrOrgSuspended) {
		t.Errorf("active = a suspended org: %v, want ErrOrgSuspended", err)
	}
	if err := s.SetActiveWallet(t.Context(), org.ID, nil); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("an org choosing a wallet: %v, want ErrNotFound", err)
	}
}

func TestNormalizeOrgName(t *testing.T) {
	id := uuid.NewV7().String()
	tests := []struct {
		in   string
		want string
		err  error
	}{
		{"acme", "acme", nil},
		{"  Acme Robotics  ", "Acme Robotics", nil},
		{"\tacme\n", "acme", nil},
		{strings.Repeat("é", 80), strings.Repeat("é", 80), nil},
		{"team_notauuid", "team_notauuid", nil},
		{"", "", db.ErrInvalidOrgName},
		{" \t ", "", db.ErrInvalidOrgName},
		{"personal", "", db.ErrInvalidOrgName},
		{" Personal ", "", db.ErrInvalidOrgName},
		{"PERSONAL", "", db.ErrInvalidOrgName},
		{strings.Repeat("é", 81), "", db.ErrInvalidOrgName},
		{"team_" + id, "", db.ErrInvalidOrgName},
		{"TEAM_" + strings.ToUpper(id), "", db.ErrInvalidOrgName},
		{"team_" + uuid.Nil().String(), "", db.ErrInvalidOrgName},
		{"a\x00b", "", db.ErrInvalidOrgName},
		{"a\xffb", "", db.ErrInvalidOrgName},
	}
	for _, tt := range tests {
		got, err := db.NormalizeOrgName(tt.in)
		if !errors.Is(err, tt.err) || got != tt.want {
			t.Errorf("NormalizeOrgName(%q) = %q, %v; want %q, %v", tt.in, got, err, tt.want, tt.err)
		}
	}
}

func TestOrgWireID(t *testing.T) {
	id := uuid.NewV7()
	wire := db.OrgWireID(id)
	if !strings.HasPrefix(wire, "team_") || wire != "team_"+id.String() {
		t.Fatalf("OrgWireID = %q", wire)
	}
	if got, ok := db.ParseOrgWireID(wire); !ok || got != id {
		t.Errorf("ParseOrgWireID(%q) = %v, %v", wire, got, ok)
	}
	for _, bad := range []string{id.String(), "", "team_", "team_x", "Team_" + id.String(), "team_" + uuid.Nil().String()} {
		if _, ok := db.ParseOrgWireID(bad); ok {
			t.Errorf("ParseOrgWireID(%q) accepted", bad)
		}
	}
}
