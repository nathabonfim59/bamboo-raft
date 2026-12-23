package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// startPlanted marks every piece of text that must not reach the operator.
const startPlanted = "planted"

// startRefusal is a server error with planted text in every field.
func startRefusal(code string) *pgproto3.ErrorResponse {
	return &pgproto3.ErrorResponse{
		Severity: "FATAL", SeverityUnlocalized: "FATAL", Code: code,
		Message: "planted-message", Detail: "planted-detail", Hint: "planted-hint",
		InternalQuery: "planted-query", Where: "planted-where",
		SchemaName: "planted-schema", TableName: "planted-table", ColumnName: "planted-column",
		DataTypeName: "planted-type", ConstraintName: "planted-constraint",
		File: "planted-file", Routine: "planted-routine",
	}
}

// startDSN is a connection string to address with planted credentials.
func startDSN(address, sslmode string) string {
	return (&url.URL{
		Scheme: "postgres", User: url.UserPassword("planted-user", "planted-password"),
		Host: address, Path: "/planted-database",
		RawQuery: url.Values{"sslmode": {sslmode}, "default_query_exec_mode": {"simple_protocol"}}.Encode(),
	}).String()
}

// startVersions returns the applied versions 0 to last without the skipped
// ones, newest first as goose reads them.
func startVersions(last int64, skipped ...int64) []int64 {
	var versions []int64
next:
	for v := last; v >= 0; v-- {
		for _, skip := range skipped {
			if v == skip {
				continue next
			}
		}
		versions = append(versions, v)
	}
	return versions
}

// startFailStatements fails every statement that belongs to a migration.
func startFailStatements(failure *pgproto3.ErrorResponse, hangup bool) func(string) (*pgproto3.ErrorResponse, bool) {
	return func(sql string) (*pgproto3.ErrorResponse, bool) {
		if strings.Contains(sql, "CREATE TABLE") {
			return failure, hangup
		}
		return nil, false
	}
}

// requireStartFailure runs the webhooks role, which opens its store first,
// and requires exactly want as its failure and none of hidden in anything
// that the error or the log can print.
func requireStartFailure(t *testing.T, cfg *config.Config, opener StoreOpener, want string, hidden ...string) {
	t.Helper()
	var logs lockedBuffer
	cfg.Roles = config.Roles{config.RoleWebhooks: true}
	options := &slog.HandlerOptions{Level: slog.LevelDebug, AddSource: true}
	// A role that starts instead of failing would serve until its context
	// ends: bound it, so a regression fails here instead of hanging the
	// package.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err := Run(ctx, cfg, Options{
		Logger: slog.New(slog.NewTextHandler(&logs, options)), StoreOpener: opener,
	})
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal("Run did not fail within a minute")
	}
	if err == nil {
		t.Fatal("Run succeeded")
	}
	slog.New(slog.NewTextHandler(&logs, options)).Error("failed", "error", err)
	slog.New(slog.NewJSONHandler(&logs, options)).Error("failed", "error", err)
	printed := logs.String() + fmt.Sprintf("\n%v\n%+v\n%#v\n%q\n", err, err, err, err)
	for e := errors.Unwrap(err); e != nil; e = errors.Unwrap(e) {
		printed += fmt.Sprintf("%v\n%+v\n%#v\n", e, e, e)
	}
	for _, secret := range append(hidden, startPlanted, "CREATE TABLE", ".sql") {
		if strings.Contains(printed, secret) {
			t.Errorf("the failure prints %q", secret)
		}
	}
	if got := err.Error(); got != "server: webhooks failed: "+want {
		t.Errorf("Run failed with %q, want reason %q", got, want)
	}
}

// TestRunReportsFailedConnection: a database that cannot be used is reported
// by category, and by code where the server gave one.
func TestRunReportsFailedConnection(t *testing.T) {
	closedAddress := net.JoinHostPort("127.0.0.1", strconv.Itoa(testport.Reserve(t, 1)[0]))
	certificate, _ := edgeTestCertificate(t)
	const neutral = "the database connection failed; check its TLS settings and that the address is a PostgreSQL server"

	for _, tc := range []struct {
		name, sslmode string
		server        *dbtest.FakePostgres // nil: nothing listens
		want          string
	}{
		{"nothing listens", "disable", nil, "the database is unreachable"},
		{"nothing listens, with a TLS fallback", "prefer", nil, "the database is unreachable"},
		{"wrong password", "disable", &dbtest.FakePostgres{Refuse: startRefusal("28P01")}, "database authentication failed (SQLSTATE 28P01)"},
		{"no access rule, with a TLS fallback", "prefer", &dbtest.FakePostgres{Refuse: startRefusal("28000")}, "database authentication failed (SQLSTATE 28000)"},
		{"missing database", "disable", &dbtest.FakePostgres{Refuse: startRefusal("3D000")}, "the configured database does not exist (SQLSTATE 3D000)"},
		{"too many connections", "disable", &dbtest.FakePostgres{Refuse: startRefusal("53300")}, "the database refused the connection (SQLSTATE 53300)"},
		{"no TLS", "require", &dbtest.FakePostgres{}, neutral},
		{"unknown certificate", "verify-full", &dbtest.FakePostgres{TLS: &tls.Config{Certificates: []tls.Certificate{certificate}}}, "the database's TLS certificate was not accepted"},
		{"no code", "disable", &dbtest.FakePostgres{Refuse: startRefusal("")}, neutral},
		{"lower case code", "disable", &dbtest.FakePostgres{Refuse: startRefusal("28p01")}, neutral},
		{"long code", "disable", &dbtest.FakePostgres{Refuse: startRefusal("28P01X")}, neutral},
		{"code with a newline", "disable", &dbtest.FakePostgres{Refuse: startRefusal("28P0\n")}, neutral},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address := closedAddress
			if tc.server != nil {
				address = tc.server.Start(t)
			}
			hidden := []string{address, "28p01", "28P01X", "28P0\n"}
			requireStartFailure(t, &config.Config{Database: config.Database{URL: startDSN(address, tc.sslmode)}}, nil, tc.want, hidden...)
		})
	}

	t.Run("unknown host", func(t *testing.T) {
		requireStartFailure(t, &config.Config{}, func(ctx context.Context, _ config.Role) (*db.Store, error) {
			cfg, err := pgxpool.ParseConfig(startDSN("planted-host.example.com:5432", "disable"))
			if err != nil {
				return nil, errors.New("test connection string does not parse")
			}
			cfg.ConnConfig.LookupFunc = func(_ context.Context, host string) ([]string, error) {
				return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
			}
			return db.OpenPool(ctx, cfg, db.Secrets{})
		}, "the database is unreachable: its host name does not resolve")
	})
	t.Run("invalid connection string", func(t *testing.T) {
		requireStartFailure(t, &config.Config{Database: config.Database{URL: "postgres://planted-user:planted-password@planted-host:bad/"}}, nil, "invalid connection string")
	})
}

// TestRunReportsFailedMigration: the failure names the migration, and the
// code or a fixed category, but never the statement or the server's text.
func TestRunReportsFailedMigration(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server dbtest.FakePostgres
		want   string
	}{
		{"code", dbtest.FakePostgres{Applied: startVersions(18), Answer: startFailStatements(startRefusal("42P07"), false)}, "migration 19 failed (SQLSTATE 42P07)"},
		{"odd code", dbtest.FakePostgres{Applied: startVersions(18), Answer: startFailStatements(startRefusal("42p07"), false)}, "migration 19 failed (no SQLSTATE)"},
		{"lost connection", dbtest.FakePostgres{Applied: startVersions(18), Answer: startFailStatements(nil, true)}, "migration 19 failed (connection lost)"},
		{"before any migration", dbtest.FakePostgres{Answer: func(sql string) (*pgproto3.ErrorResponse, bool) {
			if strings.Contains(sql, "is_applied") {
				return startRefusal("42501"), false
			}
			return nil, false
		}}, "applying the migrations failed (SQLSTATE 42501)"},
		{"install key", dbtest.FakePostgres{Applied: startVersions(1000), Answer: func(sql string) (*pgproto3.ErrorResponse, bool) {
			if strings.Contains(sql, "install_keys") {
				return startRefusal("42501"), false
			}
			return nil, false
		}}, "setting up the install key failed (SQLSTATE 42501)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address := tc.server.Start(t)
			requireStartFailure(t, &config.Config{Database: config.Database{URL: startDSN(address, "disable")}}, nil, tc.want, address, "42p07")
		})
	}
}

// TestRunReportsSkippedMigrations: a database that skipped lower numbers
// lists them, or says so without numbers when it cannot be asked again.
func TestRunReportsSkippedMigrations(t *testing.T) {
	applied := startVersions(22, 19, 20, 21)
	for _, tc := range []struct {
		name   string
		server dbtest.FakePostgres
		want   string
	}{
		{"listed", dbtest.FakePostgres{Applied: applied}, "the database is at migration 22 but lacks 19, 20, 21; migrations are applied in number order only"},
		{"second query fails", dbtest.FakePostgres{Applied: applied, Answer: func(sql string) (*pgproto3.ErrorResponse, bool) {
			if strings.Contains(sql, "version_id") && !strings.Contains(sql, "is_applied") {
				return startRefusal("57014"), false
			}
			return nil, false
		}}, "applying the migrations failed, and the applied ones could not be read; a lower number may be missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address := tc.server.Start(t)
			requireStartFailure(t, &config.Config{Database: config.Database{URL: startDSN(address, "disable")}}, nil, tc.want, address)
		})
	}
}

// TestRunKeepsFixedFailureNames: the names that callers already know stay,
// and an error of unknown origin still shows only its type.
func TestRunKeepsFixedFailureNames(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("planted: %w", db.ErrMasterKeyMismatch), "master_key_mismatch"},
		{fmt.Errorf("planted: %w", context.Canceled), "canceled"},
		{fmt.Errorf("planted: %w", context.DeadlineExceeded), "deadline_exceeded"},
		{fmt.Errorf("planted: %w", errors.New("planted-cause")), "*fmt.wrapError"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			requireStartFailure(t, &config.Config{}, func(context.Context, config.Role) (*db.Store, error) {
				return nil, tc.err
			}, tc.want)
		})
	}
}

// TestRunReportsRealMigrationFailures runs the default store opener against
// PostgreSQL: the newest migration fails on its own tables when its row is
// gone, and removed lower rows are listed. It needs BBRAFT_TEST_DATABASE_URL.
func TestRunReportsRealMigrationFailures(t *testing.T) {
	dsn, master := newRunTestDatabase(t)
	store, err := db.Open(t.Context(), dsn, db.Secrets{MasterKey: master})
	if err != nil {
		t.Fatal("open failed")
	}
	t.Cleanup(store.Close)
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	var last int64
	if err := store.Pool().QueryRow(t.Context(), `SELECT max(version_id) FROM goose_db_version`).Scan(&last); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Database: config.Database{URL: dsn}, Secrets: config.Secrets{MasterKey: master}}

	if _, err := store.Pool().Exec(t.Context(), `DELETE FROM goose_db_version WHERE version_id = $1`, last); err != nil {
		t.Fatal(err)
	}
	// 42P07 is duplicate_table, 42701 duplicate_column: a later migration may
	// start with either, so take the one PostgreSQL gives.
	err = Run(t.Context(), &config.Config{Roles: config.Roles{config.RoleWebhooks: true}, Database: cfg.Database, Secrets: cfg.Secrets}, Options{})
	if err == nil || !strings.HasPrefix(err.Error(), fmt.Sprintf("server: webhooks failed: migration %d failed (SQLSTATE 42", last)) {
		t.Fatalf("Run = %v, want migration %d to fail with its code", err, last)
	}

	if _, err := store.Pool().Exec(t.Context(), `INSERT INTO goose_db_version (version_id, is_applied) VALUES ($1, true)`, last); err != nil {
		t.Fatal(err)
	}
	// Migration numbers have gaps by design (each phase owns a block), so the
	// lower rows are read, never worked out by arithmetic: remove the first
	// and third applied versions below the newest.
	var found, low, high int64
	if err := store.Pool().QueryRow(t.Context(), `
		SELECT count(*), coalesce(min(version_id), 0), coalesce(max(version_id), 0) FROM (
			SELECT DISTINCT version_id FROM goose_db_version
			WHERE is_applied AND version_id > 0 AND version_id < $1
			ORDER BY version_id DESC LIMIT 3) AS below`, last).Scan(&found, &low, &high); err != nil {
		t.Fatal(err)
	}
	if found != 3 {
		t.Fatalf("%d applied migrations below %d, want 3", found, last)
	}
	if _, err := store.Pool().Exec(t.Context(), `DELETE FROM goose_db_version WHERE version_id IN ($1, $2)`, low, high); err != nil {
		t.Fatal(err)
	}
	requireStartFailure(t, cfg, nil, fmt.Sprintf(
		"the database is at migration %d but lacks %d, %d; migrations are applied in number order only", last, low, high))
}
