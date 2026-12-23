package db

// Raw ports: the guest ports a sandbox's owner wants reachable over plain TCP
// or UDP. A row is the desired publication and lives until the owner closes
// the port. Its host, host port and published generation describe where the
// node forwards it during one boot; they are written by
// [Store.SetRawPortPublished], fenced by node and lifecycle generation.
//
// Nothing in Go clears them when a boot ends. The trigger
// sandboxes_clear_raw_ports (migration 00018, function
// bbraft_clear_raw_ports) does it in the transaction that ends the boot: a
// move out of ready, idle and running, a new lifecycle generation, a move to
// another node or an accepted deletion. So every stop, failure and node-loss
// path is covered without a statement of its own.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MaxRawPorts is how many raw ports one sandbox may have.
const MaxRawPorts = 32

// Raw port protocols, as stored.
const (
	ProtocolTCP = "tcp"
	ProtocolUDP = "udp"
)

var (
	// ErrTooManyRawPorts means opening one more port would pass
	// [MaxRawPorts].
	ErrTooManyRawPorts = errors.New("db: too many raw ports")

	// ErrRawPortNotFound means the port is not open on the sandbox.
	ErrRawPortNotFound = errors.New("db: raw port not found")

	// ErrRawPortStale means the sandbox is no longer the boot the node
	// published on: it stopped, resumed or moved. Nothing is written.
	ErrRawPortStale = errors.New("db: sandbox boot changed; raw port publication is stale")

	// errInvalidRawPort rejects input the caller should have refused.
	errInvalidRawPort = errors.New("db: invalid raw port")
)

// RawPort is one raw port row.
type RawPort struct {
	// GuestPort is the port inside the sandbox.
	GuestPort int
	// Protocol is [ProtocolTCP] or [ProtocolUDP].
	Protocol string
	// Host and HostPort are where the current boot forwards the port from;
	// both nil while it is not published.
	Host      *string
	HostPort  *int
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Published reports whether the port is reachable right now.
func (p RawPort) Published() bool { return p.Host != nil && p.HostPort != nil }

// RawPortPublication is what a node answered to one publish call, with the
// boot it was made for.
type RawPortPublication struct {
	Owner     uuid.UUID
	SandboxID string
	GuestPort int
	Protocol  string
	// NodeID and Generation identify the boot the node published on.
	NodeID     string
	Generation int64
	Host       string
	HostPort   int
}

const rawPortCols = `guest_port, protocol, host, host_port, created_at, updated_at`

func scanRawPort(row scanner) (RawPort, error) {
	var p RawPort
	err := row.Scan(&p.GuestPort, &p.Protocol, &p.Host, &p.HostPort, &p.CreatedAt, &p.UpdatedAt)
	return p, err
}

func validateRawPort(guestPort int, protocol string) error {
	if guestPort < 1 || guestPort > 65535 {
		return fmt.Errorf("%w: port out of range", errInvalidRawPort)
	}
	if protocol != ProtocolTCP && protocol != ProtocolUDP {
		return fmt.Errorf("%w: unknown protocol", errInvalidRawPort)
	}
	return nil
}

// OpenRawPort records that the owner wants a port of a live sandbox reachable.
// Opening an open port returns its row unchanged and created false. A missing,
// foreign or deleted sandbox answers [ErrNotFound]; one port past
// [MaxRawPorts] answers [ErrTooManyRawPorts].
func (s *Store) OpenRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) (port RawPort, created bool, err error) {
	if owner == uuid.Nil() {
		return RawPort{}, false, ErrNoOwner
	}
	if err := validateRawPort(guestPort, protocol); err != nil {
		return RawPort{}, false, err
	}
	err = s.runTx(ctx, "open raw port", func(ctx context.Context, tx pgx.Tx) error {
		created = false
		// The sandbox row lock serializes opens, so two of them cannot both
		// pass the cap and a deletion cannot slip in between.
		if _, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		var err error
		port, err = scanRawPort(tx.QueryRow(ctx, `SELECT `+rawPortCols+` FROM raw_ports
			WHERE sandbox_id = $1 AND guest_port = $2 AND protocol = $3`,
			sandboxID, guestPort, protocol))
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("open raw port read", err)
		}
		var open int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM raw_ports WHERE sandbox_id = $1`,
			sandboxID).Scan(&open); err != nil {
			return fmtError("open raw port count", err)
		}
		if open >= MaxRawPorts {
			return ErrTooManyRawPorts
		}
		port, err = scanRawPort(tx.QueryRow(ctx, `
			INSERT INTO raw_ports (owner_id, sandbox_id, guest_port, protocol)
			VALUES ($1, $2, $3, $4)
			RETURNING `+rawPortCols,
			owner, sandboxID, guestPort, protocol))
		if err != nil {
			return fmtError("open raw port insert", err)
		}
		created = true
		return nil
	})
	if err != nil {
		return RawPort{}, false, err
	}
	return port, created, nil
}

// RawPorts lists a sandbox's raw ports, ascending by port then protocol. A
// foreign or unknown sandbox has none.
func (s *Store) RawPorts(ctx context.Context, owner uuid.UUID, sandboxID string) ([]RawPort, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+rawPortCols+` FROM raw_ports
		WHERE sandbox_id = $1 AND owner_id = $2
		ORDER BY guest_port, protocol`, sandboxID, owner)
	if err != nil {
		return nil, fmtError("list raw ports", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (RawPort, error) { return scanRawPort(row) })
	if err != nil {
		return nil, fmtError("list raw ports", err)
	}
	return out, nil
}

// CloseRawPort removes one raw port. Closing a port that is not open is not an
// error.
func (s *Store) CloseRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM raw_ports
		WHERE sandbox_id = $1 AND owner_id = $2 AND guest_port = $3 AND protocol = $4`,
		sandboxID, owner, guestPort, protocol); err != nil {
		return fmtError("close raw port", err)
	}
	return nil
}

// DiscardRawPort undoes an [Store.OpenRawPort] whose first publish failed: it
// removes the port only while it is not published, so a concurrent request
// that did publish it keeps it.
func (s *Store) DiscardRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM raw_ports
		WHERE sandbox_id = $1 AND owner_id = $2 AND guest_port = $3 AND protocol = $4 AND host IS NULL`,
		sandboxID, owner, guestPort, protocol); err != nil {
		return fmtError("discard raw port", err)
	}
	return nil
}

// SetRawPortPublished stores where a node forwards one open port, only while
// the sandbox is still the live, ready, idle or running boot named by NodeID
// and Generation. A missing, foreign or deleted sandbox answers
// [ErrNotFound], any other mismatch [ErrRawPortStale], and a port closed
// meanwhile [ErrRawPortNotFound].
func (s *Store) SetRawPortPublished(ctx context.Context, p RawPortPublication) (RawPort, error) {
	if p.Owner == uuid.Nil() {
		return RawPort{}, ErrNoOwner
	}
	if err := validateRawPort(p.GuestPort, p.Protocol); err != nil {
		return RawPort{}, err
	}
	if p.Host == "" || p.HostPort < 1 || p.HostPort > 65535 {
		return RawPort{}, fmt.Errorf("%w: node answered no usable address", errInvalidRawPort)
	}
	var out RawPort
	err := s.runTx(ctx, "set raw port published", func(ctx context.Context, tx pgx.Tx) error {
		if err := fenceRawPortBootTx(ctx, tx, p.Owner, p.SandboxID, p.NodeID, p.Generation); err != nil {
			return err
		}
		var err error
		out, err = scanRawPort(tx.QueryRow(ctx, `
			UPDATE raw_ports SET host = $5, host_port = $6, published_generation = $7, updated_at = now()
			WHERE sandbox_id = $1 AND owner_id = $2 AND guest_port = $3 AND protocol = $4
			RETURNING `+rawPortCols,
			p.SandboxID, p.Owner, p.GuestPort, p.Protocol, p.Host, p.HostPort, p.Generation))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRawPortNotFound
		}
		if err != nil {
			return fmtError("set raw port published", err)
		}
		return nil
	})
	if err != nil {
		return RawPort{}, err
	}
	return out, nil
}

// ClearRawPortPublished forgets where one port is forwarded from, fenced like
// [Store.SetRawPortPublished]. It is for a publish that failed while the
// sandbox stays running, so an address of an earlier start is not shown. A
// port closed meanwhile is not an error.
func (s *Store) ClearRawPortPublished(ctx context.Context, owner uuid.UUID, sandboxID, nodeID string, generation int64, guestPort int, protocol string) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "clear raw port published", func(ctx context.Context, tx pgx.Tx) error {
		if err := fenceRawPortBootTx(ctx, tx, owner, sandboxID, nodeID, generation); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE raw_ports SET host = NULL, host_port = NULL, published_generation = NULL, updated_at = now()
			WHERE sandbox_id = $1 AND owner_id = $2 AND guest_port = $3 AND protocol = $4 AND host IS NOT NULL`,
			sandboxID, owner, guestPort, protocol); err != nil {
			return fmtError("clear raw port published", err)
		}
		return nil
	})
}

// fenceRawPortBootTx locks the owner's sandbox row and requires it to be the
// running boot on nodeID at generation.
func fenceRawPortBootTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID, nodeID string, generation int64) error {
	sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
	if err != nil {
		return err
	}
	if sbx.NodeID == nil || *sbx.NodeID != nodeID || sbx.LifecycleGeneration != generation {
		return ErrRawPortStale
	}
	switch sbx.State {
	case StateReady, StateIdle, StateRunning:
		return nil
	default:
		return ErrRawPortStale
	}
}
