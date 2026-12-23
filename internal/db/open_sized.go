package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// OpenSized is [Open] with a pool size for a role that needs more connections
// than pgxpool's default (the larger of 4 and the number of CPUs): maxConns is
// the pool's most connections unless the connection string sets
// pool_max_conns itself, which always wins. A maxConns below 1 changes
// nothing, so OpenSized(ctx, url, secrets, 0) is Open.
func OpenSized(ctx context.Context, connString string, secrets Secrets, maxConns int32) (*Store, error) {
	return OpenSizedIdle(ctx, connString, secrets, maxConns, 0)
}

// OpenSizedIdle is [OpenSized] for a handle that is seldom busy: a connection
// idle for longer than maxIdle is closed (pgxpool looks once a minute), unless
// the connection string sets pool_max_conn_idle_time itself, which always
// wins. A maxIdle of 0 keeps pgxpool's default of 30 minutes.
func OpenSizedIdle(ctx context.Context, connString string, secrets Secrets, maxConns int32, maxIdle time.Duration) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(connString)
	if err != nil {
		// As in Open: the cause may echo the connection string.
		return nil, &StartError{reason: "invalid connection string"}
	}
	if maxConns > 0 && !setsPoolParam(connString, "pool_max_conns") {
		cfg.MaxConns = maxConns
	}
	if maxIdle > 0 && !setsPoolParam(connString, "pool_max_conn_idle_time") {
		cfg.MaxConnIdleTime = maxIdle
	}
	return OpenPool(ctx, cfg, secrets)
}

// setsPoolMaxConns reports whether a connection string, of either form, names
// the pool_max_conns parameter. The driver decides: pgx.ParseConfig keeps the
// parameters it does not know in RuntimeParams, and pgxpool.ParseConfig takes
// the pool_* ones out of there. Spaces, quotes and the text appearing in a
// value or a name do not matter to it.
func setsPoolMaxConns(connString string) bool {
	return setsPoolParam(connString, "pool_max_conns")
}

// setsPoolParam reports whether a connection string, of either form, names
// the pool parameter name, as [setsPoolMaxConns] does for pool_max_conns.
func setsPoolParam(connString, name string) bool {
	cfg, err := pgx.ParseConfig(connString)
	if err != nil {
		return false
	}
	_, ok := cfg.RuntimeParams[name]
	return ok
}
