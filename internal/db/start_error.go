package db

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pressly/goose/v3"
)

// StartError is a failure to open or migrate the database. It says what
// failed in fixed text, migration numbers and SQLSTATE codes only, so it can
// be shown to an operator: the driver's and goose's own text can hold SQL,
// row values or the connection string. That text stays in the cause, which
// errors.Is and errors.AsType reach and which must not be printed.
type StartError struct {
	reason string // safe by construction: built in this file only
	cause  error
}

// Reason returns what failed, on one line and without a package prefix.
func (e *StartError) Reason() string { return e.reason }

// Error implements error with the safe reason only.
func (e *StartError) Error() string { return "db: " + e.reason }

// GoString keeps the cause out of %#v.
func (e *StartError) GoString() string { return e.Error() }

// Unwrap returns the cause. Its text is not safe to print.
func (e *StartError) Unwrap() error { return e.cause }

// connectError describes a failure to open the database.
func connectError(err error) *StartError {
	if errors.Is(err, context.Canceled) {
		return &StartError{reason: "canceled", cause: err}
	}
	return &StartError{reason: connectReason(err), cause: err}
}

// connectReason picks one reason out of a failed connection, which can hold
// an error per host and, with a TLS fallback, two per host. A server that
// answered with a code says more than one that did not answer, and pgx stops
// at the answer that settles the matter, so the last code wins. Unreachable
// is claimed only when no attempt got as far as a connection.
func connectReason(err error) string {
	if codes := sqlStates(err); len(codes) > 0 {
		code := codes[len(codes)-1]
		what := "the database refused the connection"
		switch {
		case strings.HasPrefix(code, "28"): // invalid authorization
			what = "database authentication failed"
		case code == "3D000": // invalid catalog name
			what = "the configured database does not exist"
		}
		return what + " (SQLSTATE " + code + ")"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "the database connection timed out (deadline_exceeded)"
	}
	if certificateRefused(err) {
		return "the database's TLS certificate was not accepted"
	}
	attempts := connectAttempts(err)
	switch {
	case !slices.ContainsFunc(attempts, func(err error) bool { return !unresolved(err) }):
		return "the database is unreachable: its host name does not resolve"
	case !slices.ContainsFunc(attempts, func(err error) bool { return !unresolved(err) && !undialed(err) }):
		return "the database is unreachable"
	}
	return "the database connection failed; check its TLS settings and that the address is a PostgreSQL server"
}

// connectAttempts splits a failed connection into the errors of its
// attempts: pgx joins them, even a single one.
func connectAttempts(err error) []error {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			return joined.Unwrap()
		}
	}
	return []error{err}
}

// unresolved reports whether a connection attempt ended at its host name.
func unresolved(err error) bool {
	_, ok := errors.AsType[*net.DNSError](err)
	return ok
}

// undialed reports whether a connection attempt ended before it had a
// network connection.
func undialed(err error) bool {
	op, ok := errors.AsType[*net.OpError](err)
	return ok && op.Op == "dial"
}

// certificateRefused reports whether this side rejected the server's
// certificate. pgx verifies some modes itself and then returns the x509
// error without the tls one.
func certificateRefused(err error) bool {
	if _, ok := errors.AsType[*tls.CertificateVerificationError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); ok {
		return true
	}
	if _, ok := errors.AsType[x509.HostnameError](err); ok {
		return true
	}
	_, ok := errors.AsType[x509.CertificateInvalidError](err)
	return ok
}

// stepError describes a failed step of [Store.Migrate]. known is false when
// the cause gave neither a code nor a category.
func stepError(step string, err error) (failure *StartError, known bool) {
	if partial, ok := errors.AsType[*goose.PartialError](err); ok && partial.Failed != nil && partial.Failed.Source != nil {
		detail := failureDetail(err)
		if detail == "" {
			detail = "no SQLSTATE"
		}
		return &StartError{
			reason: fmt.Sprintf("migration %d failed (%s)", partial.Failed.Source.Version, detail),
			cause:  err,
		}, true
	}
	if _, ok := errors.AsType[*pgconn.ConnectError](err); ok {
		return connectError(err), true
	}
	switch detail := failureDetail(err); detail {
	case "":
		return &StartError{reason: step + " failed", cause: err}, false
	case "canceled", "deadline_exceeded":
		return &StartError{reason: detail, cause: err}, true
	default:
		return &StartError{reason: step + " failed (" + detail + ")", cause: err}, true
	}
}

// migrateError describes a failed goose run. goose reports skipped lower
// numbers as plain text, so when the cause explains nothing the numbers are
// worked out from the known sources and the applied versions.
func migrateError(ctx context.Context, pool *pgxpool.Pool, sources []*goose.Source, err error) error {
	const step = "applying the migrations"
	failure, known := stepError(step, err)
	if known {
		return failure
	}
	applied, queryErr := appliedVersions(ctx, pool)
	if queryErr != nil {
		failure.reason = step + " failed, and the applied ones could not be read; a lower number may be missing"
		return failure
	}
	if highest, missing := skippedVersions(sources, applied); len(missing) > 0 {
		failure.reason = fmt.Sprintf("the database is at migration %d but lacks %s; migrations are applied in number order only",
			highest, strings.Join(missing, ", "))
	}
	return failure
}

// appliedVersions reads the versions goose has recorded, as goose does. It
// doesn't take goose's lock, which another role may hold for minutes.
func appliedVersions(ctx context.Context, pool *pgxpool.Pool) ([]int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := pool.Query(ctx, "SELECT version_id FROM "+goose.DefaultTablename)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// skippedVersions returns the highest applied version and the known ones
// below it that were never applied, in number order.
func skippedVersions(sources []*goose.Source, applied []int64) (highest int64, missing []string) {
	if len(applied) == 0 {
		return 0, nil
	}
	highest = slices.Max(applied)
	for _, source := range sources { // ordered by version
		if source.Version < highest && !slices.Contains(applied, source.Version) {
			missing = append(missing, strconv.FormatInt(source.Version, 10))
		}
	}
	return highest, missing
}

// failureDetail names why a statement failed: its code, or a fixed category
// when the server gave none, or nothing. The first code is the statement's;
// later ones come from cleaning up after it.
func failureDetail(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	if codes := sqlStates(err); len(codes) > 0 {
		return "SQLSTATE " + codes[0]
	}
	if _, ok := errors.AsType[*pgconn.PgError](err); ok {
		// The server answered, with a code that isn't one. A connection
		// lost while cleaning up is not why the statement failed.
		return ""
	}
	_, network := errors.AsType[*net.OpError](err)
	if network || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) || errors.Is(err, driver.ErrBadConn) {
		return "connection lost"
	}
	return ""
}

// sqlStates returns the well-formed codes of every server error in err's
// tree, in order. The code comes from the other side of the connection, so
// anything but five characters of 0-9 and A-Z is left out.
func sqlStates(err error) []string {
	if err == nil {
		return nil
	}
	if server, ok := err.(*pgconn.PgError); ok {
		if !validSQLState(server.Code) {
			return nil
		}
		return []string{server.Code}
	}
	switch wrapper := err.(type) {
	case interface{ Unwrap() error }:
		return sqlStates(wrapper.Unwrap())
	case interface{ Unwrap() []error }:
		var codes []string
		for _, inner := range wrapper.Unwrap() {
			codes = append(codes, sqlStates(inner)...)
		}
		return codes
	}
	return nil
}

// validSQLState reports whether code has the shape of an SQLSTATE.
func validSQLState(code string) bool {
	return len(code) == 5 && !strings.ContainsFunc(code, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'A' || r > 'Z')
	})
}
