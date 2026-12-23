package db

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pressly/goose/v3"
)

// startErrorServer is a server error with planted text around code.
func startErrorServer(code string) error {
	return &pgconn.PgError{Code: code, Message: "planted", Detail: "planted", Hint: "planted", Where: "planted", InternalQuery: "planted"}
}

// TestConnectReason covers failures with several attempts: pgx joins one
// error per host and per TLS fallback.
func TestConnectReason(t *testing.T) {
	dial := &net.OpError{Op: "dial", Err: errors.New("planted")}
	lookup := &net.DNSError{Err: "planted", Name: "planted"}
	read := &net.OpError{Op: "read", Err: errors.New("planted")}
	const neutral = "the database connection failed; check its TLS settings and that the address is a PostgreSQL server"
	for _, tc := range []struct {
		name     string
		attempts []error
		want     string
	}{
		{"all dials fail", []error{dial, dial}, "the database is unreachable"},
		{"a dial and a lookup fail", []error{lookup, dial}, "the database is unreachable"},
		{"all lookups fail", []error{lookup, lookup}, "the database is unreachable: its host name does not resolve"},
		{"one host connected", []error{dial, read}, neutral},
		{"unknown", []error{errors.New("planted")}, neutral},
		{"an answer beats silence", []error{startErrorServer("28P01"), dial}, "database authentication failed (SQLSTATE 28P01)"},
		{"an answer beats a timeout", []error{context.DeadlineExceeded, startErrorServer("3D000")}, "the configured database does not exist (SQLSTATE 3D000)"},
		{"the last answer wins", []error{startErrorServer("28000"), startErrorServer("53300")}, "the database refused the connection (SQLSTATE 53300)"},
		{"an odd code is no answer", []error{startErrorServer("28P01"), startErrorServer("28p01")}, "database authentication failed (SQLSTATE 28P01)"},
		{"timeout", []error{dial, context.DeadlineExceeded}, "the database connection timed out (deadline_exceeded)"},
		{"certificate", []error{x509.UnknownAuthorityError{}}, "the database's TLS certificate was not accepted"},
		{"canceled", []error{startErrorServer("28P01"), context.Canceled}, "canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := make([]error, len(tc.attempts))
			for i, attempt := range tc.attempts {
				wrapped[i] = fmt.Errorf("planted: %w", attempt)
			}
			cause := fmt.Errorf("planted: %w", errors.Join(wrapped...))
			failure := connectError(cause)
			if failure.Reason() != tc.want {
				t.Errorf("reason = %q, want %q", failure.Reason(), tc.want)
			}
			for _, attempt := range tc.attempts {
				if !errors.Is(failure, attempt) {
					t.Errorf("the failure lost its cause %T", attempt)
				}
			}
			if printed := fmt.Sprintf("%v %+v %#v %q", failure, failure, failure, failure); strings.Contains(printed, "planted") {
				t.Errorf("the failure prints its cause: %s", printed)
			}
		})
	}
}

// TestStepError covers what a failed migration step shows for each cause.
func TestStepError(t *testing.T) {
	partial := func(err error) error {
		return fmt.Errorf("planted: %w", &goose.PartialError{
			Failed: &goose.MigrationResult{Source: &goose.Source{Path: "planted.sql", Version: 19}}, Err: err,
		})
	}
	for _, tc := range []struct {
		name  string
		err   error
		want  string
		known bool
	}{
		{"code", partial(startErrorServer("42P07")), "migration 19 failed (SQLSTATE 42P07)", true},
		{"the statement's code, not the rollback's", partial(errors.Join(startErrorServer("42P07"), startErrorServer("25P01"))), "migration 19 failed (SQLSTATE 42P07)", true},
		{"odd code and a failed rollback", partial(errors.Join(startErrorServer("42p07"), io.EOF)), "migration 19 failed (no SQLSTATE)", true},
		{"timeout", partial(context.DeadlineExceeded), "migration 19 failed (deadline_exceeded)", true},
		{"canceled", partial(context.Canceled), "migration 19 failed (canceled)", true},
		{"lost connection", partial(io.ErrUnexpectedEOF), "migration 19 failed (connection lost)", true},
		{"unknown migration failure", partial(errors.New("planted")), "migration 19 failed (no SQLSTATE)", true},
		{"step code", startErrorServer("42501"), "step failed (SQLSTATE 42501)", true},
		{"step timeout", context.DeadlineExceeded, "deadline_exceeded", true},
		{"step canceled", context.Canceled, "canceled", true},
		{"step unknown", errors.New("planted"), "step failed", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure, known := stepError("step", tc.err)
			if failure.Reason() != tc.want || known != tc.known {
				t.Errorf("stepError = %q, %t; want %q, %t", failure.Reason(), known, tc.want, tc.known)
			}
			if !errors.Is(failure, tc.err) {
				t.Error("the failure lost its cause")
			}
		})
	}
}

// TestValidSQLState: only five characters of 0-9 and A-Z are a code.
func TestValidSQLState(t *testing.T) {
	for code, want := range map[string]bool{
		"42P07": true, "00000": true, "ZZZZZ": true,
		"": false, "42P0": false, "42P070": false, "42p07": false,
		"42P0\n": false, "42P 7": false, "42P0é": false, "42Pé": false, "\x1b[31m": false,
	} {
		if got := validSQLState(code); got != want {
			t.Errorf("validSQLState(%q) = %t, want %t", code, got, want)
		}
	}
}

// TestSkippedVersions: only known versions below the highest applied one
// are skipped, whatever order the database lists its versions in.
func TestSkippedVersions(t *testing.T) {
	sources := []*goose.Source{{Version: 1}, {Version: 2}, {Version: 3}, {Version: 4}}
	for _, tc := range []struct {
		name    string
		applied []int64
		highest int64
		missing []string
	}{
		{"nothing applied", nil, 0, nil},
		{"pending above", []int64{2, 1, 0}, 2, nil},
		{"skipped", []int64{0, 4, 2}, 4, []string{"1", "3"}},
		{"newer database", []int64{9, 4, 3, 1, 0}, 9, []string{"2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			highest, missing := skippedVersions(sources, tc.applied)
			if highest != tc.highest || !slices.Equal(missing, tc.missing) {
				t.Errorf("skippedVersions = %d, %v; want %d, %v", highest, missing, tc.highest, tc.missing)
			}
		})
	}
}
