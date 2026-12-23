package db_test

// Migration 00025 (Phase 4 environments): up/down/up, the refusals of its Down,
// the checks of the schema, and the upgrade of a populated database (the shared
// populate00023 fixture). They need BBRAFT_TEST_DATABASE_URL.

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// environmentsMigration is the version this migration has.
const environmentsMigration = 25

// environmentsDown rolls back migration 00025 only.
func environmentsDown(t *testing.T, s *db.Store) error {
	t.Helper()
	_, err := phase1Provider(t, s).DownTo(t.Context(), environmentsMigration-1)
	return err
}

// environmentsTable reports whether a table exists in the test's schema.
func environmentsTable(t *testing.T, s *db.Store, table string) bool {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name = $1`, table) == 1
}

var environmentsTables = []string{"environments", "environment_versions", "repositories", "git_credentials"}

// TestEnvironmentsMigrationUpDownUp rolls 00025 back over a database that holds
// an untouched base and forward again: the structures go and come, the
// trigger and its function with them.
func TestEnvironmentsMigrationUpDownUp(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	envsBase(t, s, own) // an untouched base does not hold the Down back

	if err := environmentsDown(t, s); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != environmentsMigration-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	for _, table := range environmentsTables {
		if environmentsTable(t, s, table) {
			t.Fatalf("table %s survived the down migration", table)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM pg_proc WHERE proname = 'environment_versions_immutable'
		AND pronamespace = current_schema()::regnamespace`); n != 0 {
		t.Fatal("the trigger function survived the down migration")
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	for _, table := range environmentsTables {
		if !environmentsTable(t, s, table) {
			t.Fatalf("table %s is missing after up", table)
		}
		if n := count(t, s, "SELECT count(*) FROM "+table); n != 0 {
			t.Fatalf("table %s holds %d rows after up", table, n)
		}
	}
	// The account has its base again on first use, and the schema works.
	base := envsBase(t, s, own)
	envsSetVar(t, s, own, base.ID, "A", "1")
	if _, err := s.Pool().Exec(t.Context(), `UPDATE environment_versions SET env_bytes = 1`); err == nil {
		t.Fatal("the immutability trigger is gone after up")
	}
}

// TestEnvironmentsMigrationDownRefusals: the Down refuses, with its reason, while
// something exists that cannot be rebuilt, and leaves everything as it was.
func TestEnvironmentsMigrationDownRefusals(t *testing.T) {
	const other = "an environment other than an untouched base exists"
	cases := []struct {
		name    string
		message string
		apply   func(t *testing.T, s *db.Store, own uuid.UUID)
	}{
		{"git credential", "git credentials exist", func(t *testing.T, s *db.Store, own uuid.UUID) {
			if _, err := s.PutGitCredential(t.Context(), own, "git.example.test", "u", "token"); err != nil {
				t.Fatal(err)
			}
		}},
		{"repository", "repositories exist", func(t *testing.T, s *db.Store, own uuid.UUID) { envsRepo(t, s, own, "acme/web") }},
		{"second environment", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			if _, err := s.CreateEnvironment(t.Context(), own, "dev"); err != nil {
				t.Fatal(err)
			}
		}},
		{"a deleted environment", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			dev, err := s.CreateEnvironment(t.Context(), own, "dev")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.DeleteEnvironment(t.Context(), own, dev.ID); err != nil {
				t.Fatal(err)
			}
		}},
		{"base with a variable", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			envsSetVar(t, s, own, envsBase(t, s, own).ID, "A", "1")
		}},
		{"base with changed flags", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			// A version 2 with the same contents and other flags.
			if _, err := s.ChangeEnvironment(t.Context(), own, envsBase(t, s, own).ID, func(c *environments.Config) error {
				c.SafeForThirdParties = true
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{"base with a safety answer", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			if _, err := s.EditEnvironment(t.Context(), own, envsBase(t, s, own).ID, db.EnvironmentEdit{AnswerSafety: true}); err != nil {
				t.Fatal(err)
			}
		}},
		{"renamed base", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			name := "renamed"
			if _, err := s.EditEnvironment(t.Context(), own, envsBase(t, s, own).ID, db.EnvironmentEdit{Name: &name}); err != nil {
				t.Fatal(err)
			}
		}},
		{"one account untouched, another not", other, func(t *testing.T, s *db.Store, own uuid.UUID) {
			envsBase(t, s, owner(t, s))
			envsSetVar(t, s, own, envsBase(t, s, own).ID, "A", "1")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			own := owner(t, s)
			tc.apply(t, s, own)
			rows := map[string]int64{}
			for _, table := range environmentsTables {
				rows[table] = count(t, s, "SELECT count(*) FROM "+table)
			}
			err := environmentsDown(t, s)
			if err == nil {
				t.Fatalf("rollback with %s was allowed", tc.name)
			}
			if !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("rollback error %q does not contain %q", err, tc.message)
			}
			if version := phase1SchemaVersion(t, s); version < environmentsMigration {
				t.Fatalf("schema version after a refused rollback: %d", version)
			}
			for _, table := range environmentsTables {
				if !environmentsTable(t, s, table) || count(t, s, "SELECT count(*) FROM "+table) != rows[table] {
					t.Fatalf("the refused rollback changed table %s", table)
				}
			}
		})
	}
}

// TestEnvironmentsMigrationUpgradePopulated upgrades a database that holds what a
// server at version 23 holds: every row is still there and reads through the
// Store, the new tables are empty, an upgraded account gets its base on first
// use, and the Down works until something real is stored.
func TestEnvironmentsMigrationUpgradePopulated(t *testing.T) {
	// Not outputOpen: the fixture registers node-a itself.
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	for _, table := range environmentsTables {
		if n := count(t, s, "SELECT count(*) FROM "+table); n != 0 {
			t.Fatalf("table %s holds %d rows right after the upgrade", table, n)
		}
	}
	fx.verifyThroughStore(t, s) // also lists the environments of both accounts

	for _, own := range []uuid.UUID{fx.ownerA, fx.ownerB} {
		base := envsBase(t, s, own)
		if base.Name != "base" || !base.IsDefault || base.LatestVersionNumber != 1 {
			t.Fatalf("the base of an upgraded account: %+v", base)
		}
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	// Two untouched bases do not hold the Down back; the rows of the other
	// migrations are not touched by it.
	if err := environmentsDown(t, s); err != nil {
		t.Fatalf("down of untouched bases: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the down migration:\nbefore %v\nafter  %v", before, after)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	// Real data holds it back.
	envsSetVar(t, s, fx.ownerA, envsBase(t, s, fx.ownerA).ID, "A", "1")
	if err := environmentsDown(t, s); err == nil || !strings.Contains(err.Error(), "an environment other than an untouched base exists") {
		t.Fatalf("down with data: %v", err)
	}
}

// TestEnvironmentsSchemaChecks: the constraints the code relies on refuse what
// the store would never write.
func TestEnvironmentsSchemaChecks(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)
	sealed := `decode(repeat('ab', 30), 'hex')`
	env := func() uuid.UUID { return uuid.NewV7() }
	// A good environment and version to build the cases on.
	good := env()
	if _, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name, is_default) VALUES ($1, $2, 'good', true)`, good, own); err != nil {
		t.Fatal(err)
	}
	insertVersion := func(id, environment, owner uuid.UUID, number int, sealedExpr string, extra string) error {
		_, err := s.Pool().Exec(ctx, `
			INSERT INTO environment_versions (id, environment_id, owner_id, number, safe_for_third_parties, pass_github,
				pass_secrets, pass_sandbox_credentials, pass_agents_credentials, env_contents_sealed, secret_files_sealed,
				repositories_sealed, env_bytes, file_count, repo_count)
			VALUES ($1, $2, $3, $4, false, true, true, true, true, `+sealedExpr+`, `+sealed+`, `+sealed+`, 0, 0, `+"0"+`)`+extra,
			id, environment, owner, number)
		return err
	}
	if err := insertVersion(uuid.NewV7(), good, own, 1, sealed, ""); err != nil {
		t.Fatalf("a good version: %v", err)
	}

	cases := []struct {
		name string
		code string // SQLSTATE
		run  func() error
	}{
		{"name with a blank", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, 'a b')`, env(), own)
			return err
		}},
		{"empty name", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, '')`, env(), own)
			return err
		}},
		{"name of 65 characters", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, repeat('a', 65))`, env(), own)
			return err
		}},
		{"name with a trailing newline", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, E'a\n')`, env(), own)
			return err
		}},
		{"default and deleted", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name, is_default, deleted_at) VALUES ($1, $2, 'x', true, now())`, env(), own)
			return err
		}},
		{"a second default", "23505", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name, is_default) VALUES ($1, $2, 'second', true)`, env(), own)
			return err
		}},
		{"a name twice", "23505", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, 'good')`, env(), own)
			return err
		}},
		{"an environment of an unknown account", "23503", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name) VALUES ($1, $2, 'ghost')`, env(), uuid.NewV7())
			return err
		}},
		{"version number 0", "23514", func() error { return insertVersion(uuid.NewV7(), good, own, 0, sealed, "") }},
		{"version number twice", "23505", func() error { return insertVersion(uuid.NewV7(), good, own, 1, sealed, "") }},
		{"sealed contents that are too short", "23514", func() error {
			return insertVersion(uuid.NewV7(), good, own, 2, `decode('abcd', 'hex')`, "")
		}},
		{"sealed contents that are NULL", "23502", func() error { return insertVersion(uuid.NewV7(), good, own, 2, `NULL::bytea`, "") }},
		{"a version of another owner's environment", "23503", func() error { return insertVersion(uuid.NewV7(), good, other, 2, sealed, "") }},
		{"a version of an unknown environment", "23503", func() error { return insertVersion(uuid.NewV7(), uuid.NewV7(), own, 1, sealed, "") }},
		{"a negative size", "23514", func() error { return insertVersionSized(t, s, good, own, -1) }},

		{"repository over http", "23514", func() error {
			return insertRepository(t, s, own, "http://git.example.test/a/b", "https://git.example.test/a/b", "git.example.test")
		}},
		{"repository url with user info", "23514", func() error {
			return insertRepository(t, s, own, "https://user:pw@git.example.test/a/b", "https://git.example.test/a/b", "git.example.test")
		}},
		{"repository url with a query", "23514", func() error {
			return insertRepository(t, s, own, "https://git.example.test/a/b?x=1", "https://git.example.test/a/b", "git.example.test")
		}},
		{"key with a trailing slash", "23514", func() error {
			return insertRepository(t, s, own, "https://git.example.test/a/b/", "https://git.example.test/a/b/", "git.example.test")
		}},
		{"key with .git", "23514", func() error {
			return insertRepository(t, s, own, "https://git.example.test/a/b.git", "https://git.example.test/a/b.git", "git.example.test")
		}},
		{"key without a path", "23514", func() error {
			return insertRepository(t, s, own, "https://git.example.test/", "https://git.example.test/", "git.example.test")
		}},
		{"upper case host", "23514", func() error {
			return insertRepository(t, s, own, "https://Git.example.test/a/b", "https://git.example.test/a/b", "Git.example.test")
		}},
		{"a repository twice", "23505", func() error {
			if err := insertRepository(t, s, own, "https://git.example.test/a/dup", "https://git.example.test/a/dup", "git.example.test"); err != nil {
				return err
			}
			return insertRepository(t, s, own, "https://git.example.test/a/dup.git", "https://git.example.test/a/dup", "git.example.test")
		}},

		{"credential with an upper case host", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO git_credentials (id, owner_id, host, username, token_sealed) VALUES ($1, $2, 'Git.example.test', 'u', `+sealed+`)`, env(), own)
			return err
		}},
		{"credential without a user name", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO git_credentials (id, owner_id, host, username, token_sealed) VALUES ($1, $2, 'git.example.test', '', `+sealed+`)`, env(), own)
			return err
		}},
		{"credential with a short token", "23514", func() error {
			_, err := s.Pool().Exec(ctx, `INSERT INTO git_credentials (id, owner_id, host, username, token_sealed) VALUES ($1, $2, 'git.example.test', 'u', decode('ab', 'hex'))`, env(), own)
			return err
		}},
		{"a credential twice", "23505", func() error {
			for range 2 {
				if _, err := s.Pool().Exec(ctx, `INSERT INTO git_credentials (id, owner_id, host, username, token_sealed) VALUES ($1, $2, 'dup.example.test', 'u', `+sealed+`)`, env(), own); err != nil {
					return err
				}
			}
			return nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run()
			pg, ok := errors.AsType[*pgconn.PgError](err)
			if !ok || pg.Code != tc.code {
				t.Fatalf("got %v, want SQLSTATE %s", err, tc.code)
			}
		})
	}
	// What is allowed: a name used again after its environment is deleted, and
	// the same name in another account.
	if _, err := s.Pool().Exec(ctx, `UPDATE environments SET deleted_at = now(), is_default = false WHERE id = $1`, good); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name, is_default) VALUES ($1, $2, 'good', true)`, env(), own); err != nil {
		t.Fatalf("a name after a delete: %v", err)
	}
	if _, err := s.Pool().Exec(ctx, `INSERT INTO environments (id, owner_id, name, is_default) VALUES ($1, $2, 'good', true)`, env(), other); err != nil {
		t.Fatalf("the same name in another account: %v", err)
	}
	// The database column the sealed value lives in is bytea and non-NULL.
	if n := count(t, s, `SELECT count(*) FROM information_schema.columns WHERE table_schema = current_schema()
		AND table_name = 'environment_versions' AND column_name LIKE '%_sealed' AND is_nullable = 'NO' AND data_type = 'bytea'`); n != 3 {
		t.Fatalf("%d sealed columns are bytea NOT NULL, want 3", n)
	}
}

func insertVersionSized(t *testing.T, s *db.Store, environment, own uuid.UUID, size int) error {
	t.Helper()
	_, err := s.Pool().Exec(t.Context(), `
		INSERT INTO environment_versions (id, environment_id, owner_id, number, safe_for_third_parties, pass_github,
			pass_secrets, pass_sandbox_credentials, pass_agents_credentials, env_contents_sealed, secret_files_sealed,
			repositories_sealed, env_bytes, file_count, repo_count)
		VALUES ($1, $2, $3, 9, false, true, true, true, true, decode(repeat('ab', 30), 'hex'), decode(repeat('ab', 30), 'hex'),
			decode(repeat('ab', 30), 'hex'), $4, 0, 0)`, uuid.NewV7(), environment, own, size)
	return err
}

func insertRepository(t *testing.T, s *db.Store, own uuid.UUID, url, key, host string) error {
	t.Helper()
	_, err := s.Pool().Exec(t.Context(), `
		INSERT INTO repositories (id, owner_id, url, url_key, host, full_name, name) VALUES ($1, $2, $3, $4, $5, 'a/b', 'b')`,
		uuid.NewV7(), own, url, key, host)
	return err
}
