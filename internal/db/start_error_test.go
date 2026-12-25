package db_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// requireStartError requires err to be a StartError with exactly this reason
// whose text holds none of hidden.
func requireStartError(t *testing.T, err error, reason string, hidden ...string) {
	t.Helper()
	failure, ok := errors.AsType[*db.StartError](err)
	if !ok {
		t.Fatalf("the failure is a %T, want a StartError", err)
	}
	if failure.Reason() != reason {
		t.Errorf("reason = %q, want %q", failure.Reason(), reason)
	}
	printed := fmt.Sprintf("%v %+v %#v", err, err, err)
	for _, secret := range hidden {
		if strings.Contains(printed, secret) {
			t.Errorf("the failure prints %q", secret)
		}
	}
}

// TestListenJobsReportsRefusedConnection makes the database refuse new
// connections: the job listener's failure says so by its SQLSTATE, as a
// failure to open the store does, so a role that cannot start says why. It
// needs BBRAFT_TEST_DATABASE_URL.
func TestListenJobsReportsRefusedConnection(t *testing.T) {
	s := dbtestOpen(t)
	database := s.Pool().Config().ConnConfig.Database
	// A session cannot refuse connections to its own database.
	admin := s.Pool().Config().ConnConfig.Copy()
	admin.Database = "postgres"
	conn, err := pgx.ConnectConfig(t.Context(), admin)
	if err != nil {
		t.Fatal("connect to the postgres database failed")
	}
	defer conn.Close(context.WithoutCancel(t.Context()))
	if _, err := conn.Exec(t.Context(),
		"ALTER DATABASE "+pgx.Identifier{database}.Sanitize()+" WITH ALLOW_CONNECTIONS false"); err != nil {
		t.Fatalf("refuse connections: %v", err)
	}

	l, err := s.ListenJobs(t.Context(), time.Second)
	if err == nil {
		l.Close()
		t.Fatal("listening on a database that refuses connections succeeded")
	}
	requireStartError(t, err, "the database refused the connection (SQLSTATE 55000)", database)
}

// TestMigrateReportsSkippedVersions removes the three highest applied rows
// below the newest migration: the failure lists exactly those. Migration
// numbers have gaps by design (each phase owns a block of numbers), so the
// rows are read from goose_db_version, never worked out as last-1, last-2,
// last-3. It needs BBRAFT_TEST_DATABASE_URL.
func TestMigrateReportsSkippedVersions(t *testing.T) {
	s := dbtestOpen(t)
	last := phase1SchemaVersion(t, s)
	rows, err := s.Pool().Query(t.Context(), `
		SELECT DISTINCT version_id FROM goose_db_version
		WHERE is_applied AND version_id > 0 AND version_id < $1
		ORDER BY version_id DESC LIMIT 3`, last)
	if err != nil {
		t.Fatal(err)
	}
	below, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		t.Fatal(err)
	}
	if len(below) != 3 {
		t.Fatalf("%d applied migrations below %d, want 3", len(below), last)
	}
	slices.Sort(below)
	if _, err := s.Pool().Exec(t.Context(),
		`DELETE FROM goose_db_version WHERE version_id = ANY ($1)`, below); err != nil {
		t.Fatal(err)
	}
	requireStartError(t, s.Migrate(t.Context()), fmt.Sprintf(
		"the database is at migration %d but lacks %d, %d, %d; migrations are applied in number order only",
		last, below[0], below[1], below[2]))
}

// TestMigrateReportsFailedVersion applies migrations that really fail, with
// secrets in the statement, its values and the server's message. It needs
// BBRAFT_TEST_DATABASE_URL.
func TestMigrateReportsFailedVersion(t *testing.T) {
	for _, tc := range []struct {
		name, statement, code string
	}{
		{"duplicate table", "CREATE TABLE planted_table (id int);\nCREATE TABLE planted_table (id int);", "42P07"},
		{"constraint", "CREATE TABLE planted_table (planted_column text CONSTRAINT planted_check CHECK (planted_column = ''));\nINSERT INTO planted_table VALUES ('planted_value');", "23514"},
		{"raised", "-- +goose StatementBegin\nDO $$ BEGIN RAISE EXCEPTION 'planted_message' USING DETAIL = 'planted_detail', HINT = 'planted_hint', ERRCODE = 'P0001'; END $$;\n-- +goose StatementEnd", "P0001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			last := phase1SchemaVersion(t, s)
			// Only the version above the applied ones runs; goose needs
			// no file for the applied ones.
			next := last + 1
			err := db.MigrateFSForTest(t.Context(), s, fstest.MapFS{
				fmt.Sprintf("%05d_planted.sql", next): {Data: []byte("-- +goose Up\n" + tc.statement + "\n")},
			})
			requireStartError(t, err, fmt.Sprintf("migration %d failed (SQLSTATE %s)", next, tc.code), "planted", "CREATE", ".sql")

			// Callers still reach the cause.
			if server, ok := errors.AsType[*pgconn.PgError](err); !ok || server.Code != tc.code {
				t.Error("the failure lost the server's error")
			}
			if _, ok := errors.AsType[*goose.PartialError](err); !ok {
				t.Error("the failure lost goose's error")
			}
			if version := phase1SchemaVersion(t, s); version != last {
				t.Errorf("schema version = %d after a failed migration, want %d", version, last)
			}
		})
	}
}
