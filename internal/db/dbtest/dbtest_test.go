package dbtest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// recorder stands in for a test and records what the package does to it.
// Everything else reaches the real test.
type recorder struct {
	testing.TB
	name     string
	parallel int
	fatal    string
}

// recorded is what recorder panics with in place of ending the test.
type recorded struct{}

func (r *recorder) Name() string { return r.name }
func (r *recorder) Parallel()    { r.parallel++ }
func (r *recorder) Fatal(args ...any) {
	r.fatal = fmt.Sprint(args...)
	panic(recorded{})
}

// fatalOf runs f and returns the message it ended the test with, or "".
func (r *recorder) fatalOf(f func()) (message string) {
	defer func() {
		if p := recover(); p != nil && p != any(recorded{}) {
			panic(p)
		}
		message = r.fatal
	}()
	r.fatal = ""
	f()
	return ""
}

func scan[T any](t *testing.T, s *db.Store, query string, args ...any) T {
	t.Helper()
	var value T
	if err := s.Pool().QueryRow(t.Context(), query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

func database(t *testing.T, s *db.Store) string {
	t.Helper()
	return scan[string](t, s, "SELECT current_database()")
}

// catalog describes everything the migrations make in schema, with the name of
// the schema taken out.
func catalog(t *testing.T, s *db.Store, schema string) map[string]string {
	t.Helper()
	objects := map[string]string{}
	for kind, query := range map[string]string{
		"column": `SELECT table_name || '.' || column_name,
				concat_ws(' ', ordinal_position, udt_name, is_nullable, column_default, is_identity, generation_expression)
			FROM information_schema.columns WHERE table_schema = $1`,
		"index": `SELECT indexname, indexdef FROM pg_indexes WHERE schemaname = $1`,
		"constraint": `SELECT conrelid::regclass::text || '.' || conname, pg_get_constraintdef(oid)
			FROM pg_constraint WHERE connamespace = to_regnamespace($1)`,
		"function": `SELECT proname || '(' || pg_get_function_identity_arguments(oid) || ')', pg_get_functiondef(oid)
			FROM pg_proc WHERE pronamespace = to_regnamespace($1)`,
		"trigger": `SELECT c.relname || '.' || g.tgname, pg_get_triggerdef(g.oid)
			FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid
			WHERE c.relnamespace = to_regnamespace($1) AND NOT g.tgisinternal`,
		"relation": `SELECT relname, relkind::text FROM pg_class WHERE relnamespace = to_regnamespace($1)`,
		"migration": `SELECT 'applied ' || $1, string_agg(version_id::text, ' ' ORDER BY id) FROM ` +
			quote(schema) + `.goose_db_version WHERE is_applied`,
	} {
		rows, err := s.Pool().Query(t.Context(), query, schema)
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		n := 0
		var name, definition string
		if _, err := pgx.ForEachRow(rows, []any{&name, &definition}, func() error {
			n++
			plain := strings.NewReplacer(schema+".", "", "applied "+schema, "applied")
			objects[kind+" "+plain.Replace(name)] = plain.Replace(definition)
			return nil
		}); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		if n == 0 {
			t.Fatalf("no %s in schema %s: the comparison would prove nothing", kind, schema)
		}
	}
	return objects
}

// TestOpenEqualsMigrating compares a copy of the template with a schema that
// the migrations make from nothing, so a stale or damaged template cannot go
// unnoticed. It needs BBRAFT_TEST_DATABASE_URL.
func TestOpenEqualsMigrating(t *testing.T) {
	s := Open(t)
	if _, err := s.Pool().Exec(t.Context(), "CREATE SCHEMA fresh"); err != nil {
		t.Fatal(err)
	}
	cfg := s.Pool().Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = "fresh"
	secrets, err := db.NewSecrets(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := db.OpenPool(t.Context(), cfg, secrets)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fresh.Close)
	if err := fresh.Migrate(t.Context()); err != nil {
		t.Fatal(describe(err))
	}

	copied, migrated := catalog(t, s, "public"), catalog(t, fresh, "fresh")
	for _, name := range slices.Sorted(maps.Keys(migrated)) {
		if got, ok := copied[name]; !ok {
			t.Errorf("the copy has no %s", name)
		} else if got != migrated[name] {
			t.Errorf("%s:\n copy:     %s\n migrated: %s", name, got, migrated[name])
		}
	}
	for _, name := range slices.Sorted(maps.Keys(copied)) {
		if _, ok := migrated[name]; !ok {
			t.Errorf("only the copy has %s", name)
		}
	}
}

// TestOpenInstallKeys checks that stores do not share an install key: each has
// exactly one, made by itself. It needs BBRAFT_TEST_DATABASE_URL.
func TestOpenInstallKeys(t *testing.T) {
	a, b := Open(t), Open(t)
	const key = `SELECT string_agg(k::text, ' ') FROM install_keys k`
	for _, s := range []*db.Store{a, b} {
		if n := scan[int](t, s, `SELECT count(*) FROM install_keys`); n != 1 {
			t.Fatalf("%d install keys, want 1", n)
		}
	}
	if scan[string](t, a, key) == scan[string](t, b, key) {
		t.Error("two stores have the same install key")
	}
}

// TestOpenParallel checks whom Open makes parallel. A parallel subtest would
// run after its parent's checks. It needs BBRAFT_TEST_DATABASE_URL.
func TestOpenParallel(t *testing.T) {
	for _, tc := range []struct {
		name, test string
		open       func(testing.TB)
		want       int
	}{
		{"top-level test", "TestRecorded", func(tb testing.TB) { Open(tb) }, 1},
		{"twice in one test", "TestRecorded", func(tb testing.TB) { Open(tb); Open(tb) }, 1},
		{"subtest", "TestRecorded/case", func(tb testing.TB) { Open(tb) }, 0},
		{"alone", "TestRecorded", func(tb testing.TB) { OpenAlone(tb, "a test of OpenAlone") }, 0},
		{"new database", "TestRecorded", func(tb testing.TB) { NewDatabase(tb) }, 0},
		{"Open after OpenAlone", "TestRecorded", func(tb testing.TB) { OpenAlone(tb, "a test of OpenAlone"); Open(tb) }, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &recorder{TB: t, name: tc.test}
			tc.open(r)
			if r.parallel != tc.want {
				t.Errorf("t.Parallel was called %d times, want %d", r.parallel, tc.want)
			}
		})
	}
}

// TestOpenAloneNeedsReason: without the reason a reader could not tell why a
// test is slow on purpose.
func TestOpenAloneNeedsReason(t *testing.T) {
	r := &recorder{TB: t, name: "TestRecorded"}
	if got := r.fatalOf(func() { OpenAlone(r, " ") }); !strings.Contains(got, "reason") {
		t.Errorf("OpenAlone without a reason ended with %q", got)
	}
}

// TestPoolConfigDatabase checks that a helper's second connection reaches the
// store of the test that calls it. It needs BBRAFT_TEST_DATABASE_URL.
func TestPoolConfigDatabase(t *testing.T) {
	server := serverConfig(t).ConnConfig.Database
	if got := PoolConfig(t).ConnConfig.Database; got != server {
		t.Errorf("before Open: database %s, want the server's %s", got, server)
	}
	mine := database(t, Open(t))
	if got := PoolConfig(t).ConnConfig.Database; got != mine {
		t.Errorf("after Open: database %s, want %s", got, mine)
	}
	t.Run("subtest", func(t *testing.T) {
		t.Run("of a subtest", func(t *testing.T) {
			if got := PoolConfig(t).ConnConfig.Database; got != mine {
				t.Errorf("database %s, want the parent's %s", got, mine)
			}
		})
		own := database(t, Open(t))
		if got := PoolConfig(t).ConnConfig.Database; got != own || own == mine {
			t.Errorf("database %s, want the subtest's own %s, not the parent's %s", got, own, mine)
		}
	})
	if got := PoolConfig(t).ConnConfig.Database; got != mine {
		t.Errorf("after the subtest: database %s, want %s", got, mine)
	}

	Open(t)
	r := &recorder{TB: t, name: t.Name()}
	if got := r.fatalOf(func() { PoolConfig(r) }); !strings.Contains(got, "ambiguous") {
		t.Errorf("PoolConfig with two stores ended with %q, want it to refuse", got)
	}
}

// TestOpenDropsDatabase checks that nothing is left, not even when the test
// forgot a connection. It needs BBRAFT_TEST_DATABASE_URL.
func TestOpenDropsDatabase(t *testing.T) {
	s := Open(t)
	var name string
	t.Run("test", func(t *testing.T) {
		store := Open(t)
		name = database(t, store)
		forgotten, err := pgx.ConnectConfig(t.Context(), store.Pool().Config().ConnConfig)
		if err != nil {
			t.Fatal(errConnect)
		}
		_ = forgotten // never closed
	})
	if name == "" {
		t.Fatal("the subtest did not run")
	}
	if scan[bool](t, s, `SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)`, name) {
		t.Errorf("database %s is still there after its test", name)
	}
}

// TestNewDatabase checks that the connection string leads to a migrated
// database of the test's own that is gone afterwards. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestNewDatabase(t *testing.T) {
	s := Open(t)
	var name string
	t.Run("test", func(t *testing.T) {
		cfg, err := parseConfig(NewDatabase(t))
		if err != nil {
			t.Fatal(err)
		}
		conn, err := pgx.ConnectConfig(t.Context(), cfg.ConnConfig)
		if err != nil {
			t.Fatal(errConnect)
		}
		defer conn.Close(context.WithoutCancel(t.Context()))
		var keys int
		if err := conn.QueryRow(t.Context(), `SELECT current_database(), (SELECT count(*) FROM install_keys)`).Scan(&name, &keys); err != nil {
			t.Fatalf("the database is not migrated: %v", err)
		}
		if keys != 0 {
			t.Errorf("%d install keys, want none before the first store", keys)
		}
		if got := PoolConfig(t).ConnConfig.Database; got != name {
			t.Errorf("PoolConfig gives database %s, want %s", got, name)
		}
	})
	if name == "" || name == database(t, s) || name == serverConfig(t).ConnConfig.Database {
		t.Fatalf("database %q is not the test's own", name)
	}
	if scan[bool](t, s, `SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)`, name) {
		t.Errorf("database %s is still there after its test", name)
	}
}

func TestWithDatabase(t *testing.T) {
	for _, dsn := range []string{
		"postgres://u:p%40ss@db.example.com:5433/app?sslmode=disable",
		"postgresql://u@db.example.com:5433?sslmode=disable",
		"postgres://u@db.example.com:5433/app?dbname=other&sslmode=disable",
		"postgres://u@db.example.com:5433/app?database=other&sslmode=disable",
		"host=db.example.com port=5433 user=u dbname=app sslmode=disable",
		"host=db.example.com port=5433 user=u sslmode=disable",
	} {
		before, err := parseConfig(dsn)
		if err != nil {
			t.Fatal(err)
		}
		changed, err := withDatabase(dsn, "copy")
		if err != nil {
			t.Errorf("%s: %v", dsn, err)
			continue
		}
		after, err := parseConfig(changed)
		if err != nil {
			t.Fatal(err)
		}
		got, want := after.ConnConfig, before.ConnConfig
		if got.Database != "copy" || got.Host != want.Host || got.Port != want.Port || got.User != want.User || got.Password != want.Password {
			t.Errorf("%s became %s", dsn, changed)
		}
	}
	// The open quote swallows the new name.
	if _, err := withDatabase("host=db.example.com dbname='app", "copy"); !errors.Is(err, errBadDSN) {
		t.Errorf("a connection string that keeps its database gives %v, want %v", err, errBadDSN)
	}
}

// TestEnsureTemplate makes a template where a killed run left half of one,
// from several processes' point of view at once. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestEnsureTemplate(t *testing.T) {
	s := Open(t)
	cfg := serverConfig(t)
	name := templatePrefix + "test_" + randomHex(t, 6)
	if err := execute(t.Context(), cfg.ConnConfig, "CREATE DATABASE "+quote(name+"_new")); err != nil {
		t.Fatal(describe(err))
	}
	defer func() {
		for _, database := range []string{name, name + "_new"} {
			if err := execute(t.Context(), cfg.ConnConfig, "DROP DATABASE IF EXISTS "+quote(database)+" WITH (FORCE)"); err != nil {
				t.Error(describe(err))
			}
		}
	}()

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			if err := ensureTemplate(t.Context(), cfg.Copy(), name); err != nil {
				t.Error(describe(err))
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	const oid = `SELECT oid::int8 FROM pg_database WHERE datname = $1 AND NOT datallowconn`
	before := scan[int64](t, s, oid, name)
	if err := ensureTemplate(t.Context(), cfg.Copy(), name); err != nil {
		t.Fatal(describe(err))
	}
	if after := scan[int64](t, s, oid, name); after != before {
		t.Error("a complete template was made again")
	}
	if scan[bool](t, s, `SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)`, name+"_new") {
		t.Error("the unfinished database is still there")
	}

	// The half-made one was empty. This one must not be.
	duplicate := name + "_new"
	if err := execute(t.Context(), cfg.ConnConfig, "CREATE DATABASE "+quote(duplicate)+" TEMPLATE "+quote(name)); err != nil {
		t.Fatal(describe(err))
	}
	inside := cfg.ConnConfig.Copy()
	inside.Database = duplicate
	conn, err := pgx.ConnectConfig(t.Context(), inside)
	if err != nil {
		t.Fatal(errConnect)
	}
	defer conn.Close(t.Context())
	var sandboxes, keys int
	if err := conn.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM sandboxes), (SELECT count(*) FROM install_keys)`).Scan(&sandboxes, &keys); err != nil {
		t.Fatalf("the template is not migrated: %v", err)
	}
	if keys != 0 {
		t.Errorf("the template has %d install keys, want none", keys)
	}
}

// TestErrorsKeepTheDSN checks that no part of the connection string is shown.
func TestErrorsKeepTheDSN(t *testing.T) {
	const password, host = "planted-password", "planted-host.example.com"
	if _, err := parseConfig("postgres://u:" + password + "@" + host + ":notaport/d"); err == nil {
		t.Error("a malformed connection string was accepted")
	} else if text := fmt.Sprintf("%v %+v", err, err); strings.Contains(text, "planted") {
		t.Errorf("parse error shows the connection string: %s", text)
	}
	// Port 1 of the loopback address: refused at once, no name to look up.
	cfg, err := parseConfig("postgres://planted-user:" + password + "@127.0.0.1:1/planted-database?connect_timeout=5")
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureTemplate(t.Context(), cfg, "unused"); !errors.Is(err, errConnect) {
		t.Error("an unreachable server did not give the fixed error")
	} else if strings.Contains(describe(err).Error(), "planted") {
		t.Error("the connection error shows the connection string")
	}
}

func TestDescribe(t *testing.T) {
	plain := errors.New("plain")
	if got := describe(plain); got != plain {
		t.Errorf("describe changed an error without a server's answer: %v", got)
	}
	denied := fmt.Errorf("create: %w", &pgconn.PgError{Code: insufficientPrivilege, Message: "permission denied to create database"})
	if got := describe(denied).Error(); !strings.Contains(got, "CREATEDB") {
		t.Errorf("a role that may not create databases gives %q, want what to do", got)
	}
	// The store's own error hides the server's text.
	hidden := hiddenError{&pgconn.PgError{Code: "42601", Message: "syntax error at or near"}}
	if got := describe(hidden).Error(); !strings.Contains(got, "syntax error at or near") {
		t.Errorf("a broken migration gives %q, want the server's text", got)
	}
}

type hiddenError struct{ cause error }

func (hiddenError) Error() string   { return "hidden" }
func (e hiddenError) Unwrap() error { return e.cause }
