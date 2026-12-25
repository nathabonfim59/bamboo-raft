// Package dbtest opens test stores, and Open MAKES A TOP-LEVEL TEST
// PARALLEL: it calls t.Parallel, so the test runs at the same time as the
// others of its package that use Open. A test that measures time, memory or
// the state of the whole process uses [OpenAlone] instead.
//
// Every store has a PostgreSQL database of its own, for the integration suites
// of internal/db and of the packages built on it. Migrating takes much longer
// than most tests, so the migrations run once, into a template database, and
// each test gets a copy of it. The template's name carries
// [db.MigrationsFingerprint], so changed migrations make a new template. It
// stays on the server for the next run; docs/server.md says how to remove it.
//
// A test store is created only when BBRAFT_TEST_DATABASE_URL is set; without
// it tests skip, unless BBRAFT_TEST_REQUIRE_ALL=1, in which case the missing
// variable is a failure (the test VM base sets it). The role of the URL must be
// allowed to create databases. Connection-string errors are never echoed: pgx
// embeds the DSN in parse errors and it may carry a password.
//
// With BBRAFT_TEST_REQUIRE_ALL=1 a server whose max_connections is too low for
// the suite is a failure too, at the first test that asks for a database.
//
// It is imported only by tests.
package dbtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	databasePrefix = "bbraft_dbtest_"
	templatePrefix = "bbraft_dbtest_template_"

	// templateTimeout bounds making the template, including the wait for
	// another process that is making it.
	templateTimeout = 2 * time.Minute

	insufficientPrivilege = "42501" // SQLSTATE
)

// errBadDSN hides the cause of connection-string parse failures.
var errBadDSN = errors.New("dbtest: BBRAFT_TEST_DATABASE_URL is not a valid connection string")

// errConnect replaces pgx's connection errors, which may echo connection
// parameters.
var errConnect = errors.New("connection failed")

// opened holds the databases of the running tests, by test name, in the order
// the test opened them. PoolConfig finds the test's database in it.
var opened = struct {
	sync.Mutex
	databases map[string][]string
}{databases: map[string][]string{}}

// templateOnce makes or finds the template once per test process.
var templateOnce = sync.OnceValues(func() (string, error) {
	cfg, err := parseConfig(os.Getenv("BBRAFT_TEST_DATABASE_URL"))
	if err != nil {
		return "", err
	}
	fingerprint, err := db.MigrationsFingerprint()
	if err != nil {
		return "", err
	}
	// Not the context of the test that happens to come first: the others
	// need the template too.
	ctx, cancel := context.WithTimeout(context.Background(), templateTimeout)
	defer cancel()
	name := templatePrefix + fingerprint
	return name, ensureTemplate(ctx, cfg, name)
})

// parseConfig is pgxpool.ParseConfig without echoing the DSN.
func parseConfig(dsn string) (cfg *pgxpool.Config, err error) {
	defer func() {
		if err != nil {
			err = errBadDSN
		}
	}()
	return pgxpool.ParseConfig(dsn)
}

// PoolConfig returns a fresh pool configuration for the test database: the one
// that t, or the test t is a subtest of, got from [Open] or [NewDatabase], else
// the one of BBRAFT_TEST_DATABASE_URL. It is the one gate every helper that connects by
// itself uses: an unset URL skips, unless BBRAFT_TEST_REQUIRE_ALL=1, where it
// fails. It never falls back to pgx's default socket, and a malformed URL is
// reported without echoing it.
func PoolConfig(t testing.TB) *pgxpool.Config {
	t.Helper()
	cfg := serverConfig(t)
	opened.Lock()
	defer opened.Unlock()
	for name, inside := t.Name(), true; inside; name, _, inside = strings.CutLast(name, "/") {
		switch databases := opened.databases[name]; len(databases) {
		case 0:
		case 1:
			cfg.ConnConfig.Database = databases[0]
			return cfg
		default:
			t.Fatal("dbtest: PoolConfig is ambiguous: the test has several databases; copy Pool().Config() of the one you mean")
		}
	}
	return cfg
}

// serverConfig is the configuration of BBRAFT_TEST_DATABASE_URL itself.
func serverConfig(t testing.TB) *pgxpool.Config {
	t.Helper()
	dsn := os.Getenv("BBRAFT_TEST_DATABASE_URL")
	if dsn == "" {
		if os.Getenv("BBRAFT_TEST_REQUIRE_ALL") == "1" {
			t.Fatal("BBRAFT_TEST_REQUIRE_ALL=1 but BBRAFT_TEST_DATABASE_URL is not set")
		}
		t.Skip("set BBRAFT_TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	cfg, err := parseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("BBRAFT_TEST_REQUIRE_ALL") == "1" {
		requireConnections(t, cfg.ConnConfig)
	}
	return cfg
}

// requiredConnections is the least max_connections that
// BBRAFT_TEST_REQUIRE_ALL=1 accepts. The tests that run whole server roles take
// far more than PostgreSQL's 100 between them, and short of connections they
// fail at random. Only this package's own test changes it.
var requiredConnections = 300

// serverLimit is max_connections of the server, once it has been read.
var serverLimit struct {
	sync.Mutex
	value int
}

// requireConnections ends t when the server allows fewer connections than the
// suite needs. The failure holds the two numbers and nothing of the URL.
func requireConnections(t testing.TB, server *pgx.ConnConfig) {
	t.Helper()
	serverLimit.Lock()
	defer serverLimit.Unlock()
	if serverLimit.value == 0 {
		limit, err := maxConnections(server)
		if err != nil {
			t.Fatal("dbtest: read max_connections: ", describe(err))
		}
		serverLimit.value = limit
	}
	if serverLimit.value < requiredConnections {
		t.Fatal(fmt.Errorf("dbtest: PostgreSQL's max_connections is %d, the tests need at least %d "+
			"(BBRAFT_TEST_REQUIRE_ALL=1; on a throwaway test machine run "+
			"sh scripts/test-db-connections.sh --test-machine; see docs/server.md, Testing)",
			serverLimit.value, requiredConnections))
	}
}

// maxConnections reads max_connections on a connection of its own.
func maxConnections(server *pgx.ConnConfig) (int, error) {
	// Not a test's context: the answer is for every test of the process.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.ConnectConfig(ctx, server.Copy())
	if err != nil {
		return 0, errConnect
	}
	defer conn.Close(context.WithoutCancel(ctx))
	var limit int
	err = conn.QueryRow(ctx, "SELECT current_setting('max_connections')::int").Scan(&limit)
	return limit, err
}

// Open returns a migrated Store in a database of its own, which is dropped at
// the end of the test. The master key is random per store and the install key
// bootstrap runs under it.
//
// The first Open of a top-level test calls t.Parallel, so the test must not
// call it too, and must not use t.Setenv or t.Chdir before. In a subtest Open
// leaves the order alone: a parallel subtest runs only after its parent's
// function has returned, so what the parent checks after t.Run would look at
// nothing. A test that must not share the process uses [OpenAlone].
func Open(t testing.TB) *db.Store {
	t.Helper()
	cfg := serverConfig(t)
	if p, ok := t.(interface{ Parallel() }); ok && !strings.Contains(t.Name(), "/") && !hasOpened(t) {
		p.Parallel()
	}
	return open(t, cfg)
}

// OpenAlone is [Open] for a test that must not run next to others of its
// package, because it measures time or memory, or because it looks at or
// changes something of the whole process. why says which, for the reader and
// in the test's log. Go runs such tests one after another, before the parallel
// ones go on; other packages still run at the same time.
func OpenAlone(t testing.TB, why string) *db.Store {
	t.Helper()
	if strings.TrimSpace(why) == "" {
		t.Fatal("dbtest: OpenAlone needs the reason why the test cannot run next to others")
	}
	cfg := serverConfig(t)
	t.Logf("dbtest: not parallel: %s", why)
	return open(t, cfg)
}

func hasOpened(t testing.TB) bool {
	opened.Lock()
	defer opened.Unlock()
	return len(opened.databases[t.Name()]) > 0
}

// NewDatabase is for a test that runs programs or server roles with their own
// stores: it returns a connection string for a migrated database of its own,
// which is dropped at the end of the test. The string is BBRAFT_TEST_DATABASE_URL
// with another database name, so it may carry a password.
//
// There is no install key in it; the first store that calls Migrate makes one.
// NewDatabase does not call t.Parallel.
func NewDatabase(t testing.TB) string {
	t.Helper()
	cfg := serverConfig(t)
	dsn, err := withDatabase(os.Getenv("BBRAFT_TEST_DATABASE_URL"), copyTemplate(t, cfg.ConnConfig))
	if err != nil {
		t.Fatal(err)
	}
	return dsn
}

// withDatabase returns dsn, a URL or a list of settings, for another database.
func withDatabase(dsn, name string) (string, error) {
	if strings.Contains(dsn, "://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return "", errBadDSN
		}
		u.Path, u.RawPath = "/"+name, ""
		// These would win over the path.
		query := u.Query()
		query.Del("dbname")
		query.Del("database")
		u.RawQuery = query.Encode()
		dsn = u.String()
	} else {
		dsn += " dbname=" + name // the last one counts
	}
	// A test must never reach the database that the variable names.
	if cfg, err := parseConfig(dsn); err != nil || cfg.ConnConfig.Database != name {
		return "", errBadDSN
	}
	return dsn, nil
}

// copyTemplate makes a copy of the template on server and returns its name.
// Cleanup is registered the moment the database exists, so a failure after
// that still drops it.
func copyTemplate(t testing.TB, server *pgx.ConnConfig) string {
	t.Helper()
	server = server.Copy()
	template, err := templateOnce()
	if err != nil {
		t.Fatalf("dbtest: template database: %v", describe(err))
	}
	name := databasePrefix + randomHex(t, 6)
	if err := execute(t.Context(), server, "CREATE DATABASE "+quote(name)+" TEMPLATE "+quote(template)); err != nil {
		t.Fatalf("dbtest: create database: %v", describe(err))
	}
	test := t.Name()
	opened.Lock()
	opened.databases[test] = append(opened.databases[test], name)
	opened.Unlock()
	t.Cleanup(func() {
		opened.Lock()
		delete(opened.databases, test)
		opened.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// FORCE: a connection the test forgot must not keep the database.
		if err := execute(ctx, server, "DROP DATABASE "+quote(name)+" WITH (FORCE)"); err != nil {
			t.Errorf("dbtest: drop database: %v", describe(err))
		}
	})
	return name
}

// open connects a store to a copy of the template.
func open(t testing.TB, cfg *pgxpool.Config) *db.Store {
	t.Helper()
	name := copyTemplate(t, cfg.ConnConfig)
	cfg.ConnConfig.Database = name
	// A unique application_name per store lets listener tests identify
	// exactly their own backend instead of matching every LISTEN session
	// in the cluster.
	cfg.ConnConfig.RuntimeParams["application_name"] = name
	ctx := t.Context()
	master := make([]byte, 32)
	if _, err := rand.Read(master); err != nil {
		t.Fatalf("dbtest: master key randomness: %v", err)
	}
	secrets, err := db.NewSecrets(master)
	if err != nil {
		t.Fatalf("dbtest: secrets: %v", err)
	}
	store, err := db.OpenPool(ctx, cfg, secrets)
	if err != nil {
		// Keep connection details out of test output.
		t.Fatal("dbtest: open pool: connection failed")
	}
	t.Cleanup(store.Close)
	// Nothing is left to migrate. This makes the install key.
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("dbtest: migrate: %v", describe(err))
	}
	return store
}

// ensureTemplate makes the template database name unless the server has it.
// Test processes that start at the same time wait for the first one. The
// template gets its name only when it is complete, so a run that is killed in
// between leaves nothing that could be taken for it.
func ensureTemplate(ctx context.Context, cfg *pgxpool.Config, name string) error {
	conn, err := pgx.ConnectConfig(ctx, cfg.ConnConfig)
	if err != nil {
		return errConnect
	}
	defer conn.Close(context.WithoutCancel(ctx)) // releases the lock too
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended('bbraft-dbtest-template', 0))"); err != nil {
		return fmt.Errorf("lock: %w", err)
	}
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_database WHERE datname = $1)", name).Scan(&exists); err != nil {
		return fmt.Errorf("look for it: %w", err)
	}
	if exists {
		return nil
	}
	unfinished := name + "_new"
	// template0 accepts no connections, so nobody can be in the way.
	for _, statement := range []string{
		"DROP DATABASE IF EXISTS " + quote(unfinished) + " WITH (FORCE)",
		"CREATE DATABASE " + quote(unfinished) + " TEMPLATE template0",
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("create: %w", err)
		}
	}
	if err := migrateTemplate(ctx, cfg, unfinished); err != nil {
		return err
	}
	// Copying needs a source that nobody is connected to.
	for _, statement := range []string{
		"ALTER DATABASE " + quote(unfinished) + " WITH ALLOW_CONNECTIONS false",
		"ALTER DATABASE " + quote(unfinished) + " RENAME TO " + quote(name),
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			return fmt.Errorf("finish: %w", err)
		}
	}
	return nil
}

// migrateTemplate runs the real migrations in database. The install key that
// comes with them is deleted: it is sealed with a key nobody keeps, and every
// store must make its own.
func migrateTemplate(ctx context.Context, cfg *pgxpool.Config, database string) error {
	cfg = cfg.Copy()
	cfg.ConnConfig.Database = database
	master := make([]byte, 32)
	if _, err := rand.Read(master); err != nil {
		return fmt.Errorf("master key randomness: %w", err)
	}
	secrets, err := db.NewSecrets(master)
	if err != nil {
		return fmt.Errorf("secrets: %w", err)
	}
	store, err := db.OpenPool(ctx, cfg, secrets)
	if err != nil {
		return errConnect
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if _, err := store.Pool().Exec(ctx, "DELETE FROM install_keys"); err != nil {
		return fmt.Errorf("clear the install key: %w", err)
	}
	return nil
}

// execute runs one statement on a connection of its own.
func execute(ctx context.Context, cfg *pgx.ConnConfig, statement string) error {
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return errConnect
	}
	defer conn.Close(context.WithoutCancel(ctx))
	_, err = conn.Exec(ctx, statement)
	return err
}

// describe adds what the author of a test needs to an error. The store hides
// the server's text from operators, but a migration under test has nothing to
// hide; and a role without the right to create databases is a matter of setup.
func describe(err error) error {
	server, ok := errors.AsType[*pgconn.PgError](err)
	switch {
	case !ok:
		return err
	case server.Code == insufficientPrivilege:
		return fmt.Errorf("%w (the role of BBRAFT_TEST_DATABASE_URL must be allowed to create databases: ALTER ROLE ... CREATEDB)", err)
	case strings.Contains(err.Error(), server.Message):
		return err
	default:
		return fmt.Errorf("%w: %s", err, server.Message)
	}
}

func quote(name string) string { return pgx.Identifier{name}.Sanitize() }

func randomHex(t testing.TB, n int) string {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("dbtest: database name randomness: %v", err)
	}
	return hex.EncodeToString(b)
}
