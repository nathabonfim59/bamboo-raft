package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// txLockTimeout is how long one statement of a transaction that calls
// [setLockTimeoutTx] may wait for a lock (a row lock or an advisory lock)
// before PostgreSQL ends it with SQLSTATE 55P03 (lock_not_available). It is
// set on the transactions that take the sandbox row lock on a busy path (the
// output appends and the accepts of a resume, a stop, an internal stop and a
// deletion), so a lock that is held for good fails them with an error instead
// of blocking them for good. 55P03 means nothing was written; the caller may
// try again.
const txLockTimeout = 10 * time.Second

// setLockTimeoutTx applies [txLockTimeout] to the rest of the transaction. It
// must be the first statement of the transaction, so that every lock wait after
// it, the advisory spool lock included, is bounded. The error of a timed out
// wait is returned by the later statement as the normal wrapped pgx error;
// nothing is translated.
func setLockTimeoutTx(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = '%dms'", txLockTimeout.Milliseconds())); err != nil {
		return fmtError("set lock timeout", err)
	}
	return nil
}

// IsStatementTimeout reports whether err, anywhere in its chain, is
// PostgreSQL's query_canceled (SQLSTATE 57014): a statement ran past a
// statement_timeout of the session (one an operator may set for the server's
// role or in PGOPTIONS), most often while it waited for a row lock. The
// transaction rolled back and nothing was written. A caller whose own context
// ended gets the same code from the driver's cancel request; it tells the two
// apart by checking its context first.
func IsStatementTimeout(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "57014"
}

// IsLockTimeout reports whether err, anywhere in its chain, is PostgreSQL's
// lock_not_available (SQLSTATE 55P03): a wait for a lock ran past
// [txLockTimeout]. The transaction rolled back and nothing was written, so the
// same call may be tried again.
func IsLockTimeout(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == "55P03"
}
