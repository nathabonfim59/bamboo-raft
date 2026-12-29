package db

// Quick tunnels: which ports of a sandbox somebody gave a public address with a
// Cloudflare quick tunnel (package quicktunnel). The row is written before the
// guest is asked, so that a tunnel nobody knows of cannot be left, and goes when
// the tunnel was ended.
//
// A tunnel is due to end when the person who opened it may not use the sandbox,
// when the sandbox's wallet is suspended and when the policy denies it
// (policies.go). A [JobAccess] ends it, queued by the change or by VM
// reconciliation, which sees it for as long as the row is there.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MaxTunnels is how many quick tunnels one sandbox may have.
const MaxTunnels = 8

var (
	// ErrTooManyTunnels means that a sandbox has [MaxTunnels] already.
	ErrTooManyTunnels = errors.New("db: too many quick tunnels")
	// ErrTunnelDenied means that the person may not have the tunnel: the policy
	// denies it, or they lost the use of the sandbox while it was opened.
	ErrTunnelDenied = errors.New("db: the person may not have a quick tunnel")
)

// Tunnel is one quick tunnel.
type Tunnel struct {
	Port int
	// URL is empty while the tunnel is being opened.
	URL string
}

// tunnelDueSQL says, for a sandbox s and a tunnel t, that the tunnel must end.
func tunnelDueSQL() string {
	return `NOT (` + walletOpenSQL + ` AND ` + personUsesSandboxSQL("t.added_by") + ` AND ` +
		policyAllowedSQL(PolicyQuickTunnels, "t.added_by") + `)`
}

// tunnelsDueSQL says that a sandbox s has a tunnel that must end.
func tunnelsDueSQL() string {
	return `EXISTS (SELECT 1 FROM sandbox_tunnels t WHERE t.sandbox_id = s.id AND ` + tunnelDueSQL() + `)`
}

// OpenTunnel records that person opens a tunnel to a port, before the guest is
// asked. A port that has one already becomes theirs. It returns [ErrTunnelDenied],
// [ErrTooManyTunnels] or, for no such sandbox of owner, [ErrNotFound].
func (s *Store) OpenTunnel(ctx context.Context, owner uuid.UUID, sandboxID string, person uuid.UUID, port int) error {
	return s.runTx(ctx, "open tunnel", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO sandbox_tunnels (sandbox_id, owner_id, port, added_by) VALUES ($1, $2, $3, $4)
			ON CONFLICT (sandbox_id, port) DO UPDATE SET added_by = EXCLUDED.added_by`,
			sandboxID, owner, port, person); err != nil {
			return fmtError("open tunnel", err)
		}
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM sandbox_tunnels WHERE sandbox_id = $1`, sandboxID).Scan(&n); err != nil {
			return fmtError("count tunnels", err)
		}
		if n > MaxTunnels {
			return ErrTooManyTunnels
		}
		return tunnelAllowedTx(ctx, tx, sandboxID, port)
	})
}

// tunnelAllowedTx returns [ErrTunnelDenied] for a tunnel that is due to end, and
// [ErrNotFound] for one that is not there.
func tunnelAllowedTx(ctx context.Context, tx pgx.Tx, sandboxID string, port int) error {
	var due bool
	if err := tx.QueryRow(ctx, `SELECT `+tunnelDueSQL()+` FROM sandbox_tunnels t JOIN sandboxes s ON s.id = t.sandbox_id
		WHERE t.sandbox_id = $1 AND t.port = $2`, sandboxID, port).Scan(&due); err != nil {
		return errNoRows("read a tunnel", err)
	}
	if due {
		return ErrTunnelDenied
	}
	return nil
}

// SetTunnelURL records the address of a tunnel that runs now. When it was closed
// or became due meanwhile it returns [ErrNotFound] or [ErrTunnelDenied], and the
// caller ends the tunnel.
func (s *Store) SetTunnelURL(ctx context.Context, owner uuid.UUID, sandboxID string, port int, url string) error {
	return s.runTx(ctx, "set tunnel url", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		if err := tunnelAllowedTx(ctx, tx, sandboxID, port); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE sandbox_tunnels SET url = $3 WHERE sandbox_id = $1 AND port = $2`,
			sandboxID, port, url); err != nil {
			return fmtError("set tunnel url", err)
		}
		return nil
	})
}

// Tunnels lists the tunnels of a sandbox of owner, by port.
func (s *Store) Tunnels(ctx context.Context, owner uuid.UUID, sandboxID string) ([]Tunnel, error) {
	return s.tunnels(ctx, owner, sandboxID, `true`)
}

// DueTunnels lists the tunnels of a sandbox that must end.
func (s *Store) DueTunnels(ctx context.Context, owner uuid.UUID, sandboxID string) ([]Tunnel, error) {
	return s.tunnels(ctx, owner, sandboxID, tunnelDueSQL())
}

func (s *Store) tunnels(ctx context.Context, owner uuid.UUID, sandboxID, condition string) ([]Tunnel, error) {
	rows, err := s.pool.Query(ctx, `SELECT t.port, COALESCE(t.url, '') FROM sandbox_tunnels t JOIN sandboxes s ON s.id = t.sandbox_id
		WHERE t.sandbox_id = $1 AND s.owner_id = $2 AND `+condition+` ORDER BY t.port`, sandboxID, owner)
	if err != nil {
		return nil, fmtError("list tunnels", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Tunnel])
	if err != nil {
		return nil, fmtError("list tunnels", err)
	}
	return out, nil
}

// CloseTunnel forgets a tunnel that was ended. One that is not there is no error.
func (s *Store) CloseTunnel(ctx context.Context, owner uuid.UUID, sandboxID string, port int) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM sandbox_tunnels WHERE sandbox_id = $1 AND owner_id = $2 AND port = $3`,
		sandboxID, owner, port); err != nil {
		return fmtError("close tunnel", err)
	}
	return nil
}

// TunnelsEnded forgets the tunnels of [Store.DueTunnels] once they were ended. One
// that somebody who may have it opened again meanwhile stays.
func (s *Store) TunnelsEnded(ctx context.Context, owner uuid.UUID, sandboxID string, ended []Tunnel) error {
	ports := make([]int, len(ended))
	for i, t := range ended {
		ports[i] = t.Port
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM sandbox_tunnels t USING sandboxes s
		WHERE s.id = t.sandbox_id AND s.id = $1 AND s.owner_id = $2 AND t.port = ANY($3) AND `+tunnelDueSQL(),
		sandboxID, owner, ports); err != nil {
		return fmtError("forget ended tunnels", err)
	}
	return nil
}
