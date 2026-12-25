package db

// Hosted ports: the rows behind the public HTTPS routes of a sandbox. The
// store keeps only the SHA-256 of an access token; the API derives the token
// itself and passes its hash in. Writes notify [EdgeRoutesChannel] through the
// schema's triggers, so the edge needs no second write path.

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// EdgeRoutesChannel is the NOTIFY channel on which a changed route announces
// itself. The payload is the sandbox's subdomain, or empty when it has none.
const EdgeRoutesChannel = "bbraft_edge_routes"

// MaxHostedPorts is how many ports one sandbox may have visible at once.
// Hidden ports do not count.
const MaxHostedPorts = 50

var (
	// ErrTooManyHostedPorts means hosting one more port would pass
	// [MaxHostedPorts].
	ErrTooManyHostedPorts = errors.New("db: too many hosted ports")

	// ErrHostedPortNotFound means the port was never hosted on the sandbox.
	ErrHostedPortNotFound = errors.New("db: hosted port not found")

	// errInvalidHostedPort rejects a spec the API should never have passed.
	errInvalidHostedPort = errors.New("db: invalid hosted port")
)

// HostedPortSpec is what one host request asks of a port. Every request sets
// all of it again.
type HostedPortSpec struct {
	// Port is the port inside the sandbox, 1 to 65535.
	Port int
	// Title is the display title; nil stores none.
	Title *string
	// Public removes the access gate and retires the current token.
	Public bool
	// Localhost says the service listens on the sandbox's loopback only.
	Localhost bool
	// TokenSHA256 returns the SHA-256 of the port's access token at epoch.
	// It is required unless Public. It may run more than once, so it must be
	// a pure function of epoch.
	TokenSHA256 func(epoch uint) []byte
}

// HostedPort is one hosted port row.
type HostedPort struct {
	Port      int
	Title     *string
	Public    bool
	Localhost bool
	// TokenEpoch selects the current access token.
	TokenEpoch uint
	// Hidden ports are not routed and not listed.
	Hidden    bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EdgeRoute is what the edge needs to decide one request: where the sandbox
// is and how its route is gated.
type EdgeRoute struct {
	SandboxID string
	OwnerID   uuid.UUID
	// NodeID is the node running the sandbox, nil when it has none.
	NodeID *string
	State  SandboxState
	// Public routes need no token.
	Public bool
	// Localhost routes are relayed to the sandbox's loopback.
	Localhost bool
	// TokenSHA256 is the hash a presented token must match. It is nil for a
	// public route and for a desktop that never had a token; a nil hash
	// matches no token.
	TokenSHA256 []byte
	// Hidden routes must answer like unknown ones.
	Hidden bool
}

const hostedPortCols = `port, title, public, localhost, token_epoch, hidden_at IS NOT NULL, created_at, updated_at`

func scanHostedPort(row scanner) (HostedPort, error) {
	var (
		h     HostedPort
		epoch int64
	)
	if err := row.Scan(&h.Port, &h.Title, &h.Public, &h.Localhost, &epoch, &h.Hidden, &h.CreatedAt, &h.UpdatedAt); err != nil {
		return HostedPort{}, err
	}
	h.TokenEpoch = uint(epoch)
	return h, nil
}

// validate rejects a spec that would break the table's rules.
func (spec HostedPortSpec) validate() error {
	if spec.Port < 1 || spec.Port > 65535 {
		return fmt.Errorf("%w: port out of range", errInvalidHostedPort)
	}
	if !spec.Public && spec.TokenSHA256 == nil {
		return fmt.Errorf("%w: a protected port needs a token hash", errInvalidHostedPort)
	}
	return nil
}

// HostPort hosts one port of a live sandbox, or updates and un-hides it.
//
// A protected port stores the hash of its token at the current epoch, so
// hosting it again keeps the same token. A public port stores no hash and
// moves to the next epoch, so a later protected call mints a new token.
//
// A missing, foreign or deleted sandbox answers [ErrNotFound]. Making a port
// visible when [MaxHostedPorts] already are answers [ErrTooManyHostedPorts].
func (s *Store) HostPort(ctx context.Context, owner uuid.UUID, sandboxID string, spec HostedPortSpec) (HostedPort, error) {
	if owner == uuid.Nil() {
		return HostedPort{}, ErrNoOwner
	}
	if err := spec.validate(); err != nil {
		return HostedPort{}, err
	}
	var out HostedPort
	err := s.runTx(ctx, "host port", func(ctx context.Context, tx pgx.Tx) error {
		// The sandbox row lock serializes host calls, so the cap cannot be
		// passed by two of them and a deletion cannot slip in between.
		if err := lockHostingSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var (
			epoch  int64
			hidden bool
		)
		err := tx.QueryRow(ctx,
			`SELECT token_epoch, hidden_at IS NOT NULL FROM hosted_ports WHERE sandbox_id = $1 AND port = $2`,
			sandboxID, spec.Port).Scan(&epoch, &hidden)
		exists := err == nil
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("host port read", err)
		}
		if !exists || hidden {
			var visible int
			if err := tx.QueryRow(ctx,
				`SELECT count(*) FROM hosted_ports WHERE sandbox_id = $1 AND hidden_at IS NULL`,
				sandboxID).Scan(&visible); err != nil {
				return fmtError("host port count", err)
			}
			if visible >= MaxHostedPorts {
				return ErrTooManyHostedPorts
			}
		}
		var hash []byte
		if spec.Public {
			epoch++
		} else {
			hash = spec.TokenSHA256(uint(epoch))
			if len(hash) != sha256.Size {
				return fmt.Errorf("%w: token hash length", errInvalidHostedPort)
			}
		}
		out, err = scanHostedPort(tx.QueryRow(ctx, `
			INSERT INTO hosted_ports (owner_id, sandbox_id, port, title, public, localhost, token_sha256, token_epoch)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
			ON CONFLICT (sandbox_id, port) DO UPDATE SET
				title = EXCLUDED.title,
				public = EXCLUDED.public,
				localhost = EXCLUDED.localhost,
				token_sha256 = EXCLUDED.token_sha256,
				token_epoch = EXCLUDED.token_epoch,
				hidden_at = NULL,
				updated_at = now()
			RETURNING `+hostedPortCols,
			owner, sandboxID, spec.Port, spec.Title, spec.Public, spec.Localhost, hash, epoch))
		if err != nil {
			return fmtError("host port write", err)
		}
		return nil
	})
	if err != nil {
		return HostedPort{}, err
	}
	return out, nil
}

// HostedPorts returns every hosted port of the owner's sandbox, hidden ones
// included, ascending by port. It does not require the sandbox to be live (an
// idempotent create replay reads the ports of a sandbox deleted since), so
// callers that must not see deleted sandboxes check that first. A foreign
// sandbox has no ports.
func (s *Store) HostedPorts(ctx context.Context, owner uuid.UUID, sandboxID string) ([]HostedPort, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	rows, err := s.pool.Query(ctx,
		`SELECT `+hostedPortCols+` FROM hosted_ports WHERE owner_id = $1 AND sandbox_id = $2 ORDER BY port`,
		owner, sandboxID)
	if err != nil {
		return nil, fmtError("list hosted ports", err)
	}
	defer rows.Close()
	var out []HostedPort
	for rows.Next() {
		h, err := scanHostedPort(rows)
		if err != nil {
			return nil, fmtError("list hosted ports scan", err)
		}
		out = append(out, h)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list hosted ports rows", err)
	}
	return out, nil
}

// RenewHostedPortTokens is [Store.HostedPorts] for an answer that writes the
// ports' URLs: it first stores the token hash of each protected port whose token
// was retired (migration 00076: someone lost the use of the sandbox, the epoch
// moved and the hash went), at the port's current epoch, so that the URL it
// answers works. tokenSHA256 returns the hash of a port's token at an epoch; it
// must be a pure function. The rows are read in the same transaction, under the
// locks of the renewal, so a retirement that comes after it retires what it
// wrote.
func (s *Store) RenewHostedPortTokens(ctx context.Context, owner uuid.UUID, sandboxID string, tokenSHA256 func(port int, epoch uint) []byte) ([]HostedPort, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	var out []HostedPort
	err := s.runTx(ctx, "renew hosted port tokens", func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT port, token_epoch FROM hosted_ports
			WHERE owner_id = $1 AND sandbox_id = $2 AND NOT public AND token_sha256 IS NULL
			ORDER BY port FOR UPDATE`, owner, sandboxID)
		if err != nil {
			return fmtError("read retired hosted tokens", err)
		}
		type retired struct {
			Port  int
			Epoch int64
		}
		due, err := pgx.CollectRows(rows, pgx.RowToStructByPos[retired])
		if err != nil {
			return fmtError("read retired hosted tokens", err)
		}
		for _, r := range due {
			hash := tokenSHA256(r.Port, uint(r.Epoch))
			if len(hash) != sha256.Size {
				return fmt.Errorf("%w: token hash length", errInvalidHostedPort)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE hosted_ports SET token_sha256 = $4
				WHERE sandbox_id = $1 AND port = $2 AND token_epoch = $3 AND token_sha256 IS NULL AND NOT public`,
				sandboxID, r.Port, r.Epoch, hash); err != nil {
				return fmtError("renew hosted token", err)
			}
		}
		rows, err = tx.Query(ctx,
			`SELECT `+hostedPortCols+` FROM hosted_ports WHERE owner_id = $1 AND sandbox_id = $2 ORDER BY port`,
			owner, sandboxID)
		if err != nil {
			return fmtError("list hosted ports", err)
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (HostedPort, error) { return scanHostedPort(row) })
		if err != nil {
			return fmtError("list hosted ports", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// HideHostedPort stops routing a port of a live sandbox, keeping its token
// epoch and hash. Hiding a hidden port changes nothing and succeeds. A
// missing, foreign or deleted sandbox answers [ErrNotFound]; a port that was
// never hosted answers [ErrHostedPortNotFound].
func (s *Store) HideHostedPort(ctx context.Context, owner uuid.UUID, sandboxID string, port int) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "hide hosted port", func(ctx context.Context, tx pgx.Tx) error {
		if err := lockHostingSandboxTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE hosted_ports SET
				updated_at = CASE WHEN hidden_at IS NULL THEN now() ELSE updated_at END,
				hidden_at = COALESCE(hidden_at, now())
			WHERE sandbox_id = $1 AND port = $2`, sandboxID, port)
		if err != nil {
			return fmtError("hide hosted port", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrHostedPortNotFound
		}
		return nil
	})
}

// walletOpenSQL says that the wallet of a sandbox s, a person or an
// organization, is not suspended. Every read of the edge has it: a suspended
// account's sandboxes have no address on the network.
const walletOpenSQL = `NOT EXISTS (SELECT 1 FROM accounts w WHERE w.id = s.owner_id AND w.suspended_at IS NOT NULL)`

// EdgeRoute resolves the route of one hosted port by the sandbox's current
// subdomain. It is not owner-scoped: the edge only knows the host name. An
// unknown subdomain, a deleted sandbox, one of a suspended account and a port
// never hosted answer [ErrNotFound]; a hidden port is returned with Hidden set.
func (s *Store) EdgeRoute(ctx context.Context, subdomain string, port int) (EdgeRoute, error) {
	return scanEdgeRoute(s.pool.QueryRow(ctx, `
		SELECT s.id, s.owner_id, s.node_id, s.state, h.public, h.localhost, h.token_sha256, h.hidden_at IS NOT NULL
		FROM sandboxes s JOIN hosted_ports h ON h.sandbox_id = s.id AND h.port = $2
		WHERE s.subdomain = $1 AND s.deleted_at IS NULL AND `+walletOpenSQL, subdomain, port))
}

// EdgeDesktopRoute resolves the desktop route of a sandbox by its current
// subdomain. The desktop is always relayed to the sandbox's loopback and is
// never hidden. An unknown subdomain, a deleted sandbox and one of a suspended
// account answer [ErrNotFound].
func (s *Store) EdgeDesktopRoute(ctx context.Context, subdomain string) (EdgeRoute, error) {
	return scanEdgeRoute(s.pool.QueryRow(ctx, `
		SELECT s.id, s.owner_id, s.node_id, s.state, s.desktop_public, true, s.desktop_token_sha256, false
		FROM sandboxes s
		WHERE s.subdomain = $1 AND s.deleted_at IS NULL AND `+walletOpenSQL, subdomain))
}

func scanEdgeRoute(row scanner) (EdgeRoute, error) {
	var r EdgeRoute
	err := row.Scan(&r.SandboxID, &r.OwnerID, &r.NodeID, &r.State, &r.Public, &r.Localhost, &r.TokenSHA256, &r.Hidden)
	if err != nil {
		return EdgeRoute{}, errNoRows("edge route", err)
	}
	return r, nil
}

// lockHostingSandboxTx locks one live sandbox of owner for a hosting write.
func lockHostingSandboxTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	var id string
	err := tx.QueryRow(ctx,
		`SELECT id FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL FOR NO KEY UPDATE`,
		sandboxID, owner).Scan(&id)
	if err != nil {
		return errNoRows("lock sandbox for hosting", err)
	}
	return nil
}

// validateCreateHostedPorts checks the ports a create asks for, before its
// transaction.
func validateCreateHostedPorts(specs []HostedPortSpec) error {
	if len(specs) > MaxHostedPorts {
		return ErrTooManyHostedPorts
	}
	seen := make(map[int]bool, len(specs))
	for _, spec := range specs {
		if err := spec.validate(); err != nil {
			return err
		}
		if seen[spec.Port] {
			return fmt.Errorf("%w: duplicate port", errInvalidHostedPort)
		}
		seen[spec.Port] = true
	}
	return nil
}

// insertCreateHostedPortsTx writes the ports of a new sandbox inside its
// create transaction. Every row starts at epoch zero.
func insertCreateHostedPortsTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, specs []HostedPortSpec) error {
	for _, spec := range specs {
		var hash []byte
		if !spec.Public {
			hash = spec.TokenSHA256(0)
			if len(hash) != sha256.Size {
				return fmt.Errorf("%w: token hash length", errInvalidHostedPort)
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO hosted_ports (owner_id, sandbox_id, port, title, public, localhost, token_sha256)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			owner, sandboxID, spec.Port, spec.Title, spec.Public, spec.Localhost, hash); err != nil {
			return fmtError("create sandbox hosted port", err)
		}
	}
	return nil
}
