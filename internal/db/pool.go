package db

// The warm pool's store. A pool VM is a VM booted in advance from a node's
// default image at a standard machine type, with no owner and no hostname and
// its SSH ingress held; a later create takes it. Its row (pool_vms) holds a
// reservation on its node from the insert until the delete, each in one
// transaction with the row, so nodes.reserved_* is always the sum of the live
// sandboxes' reservations and the pool rows'.
//
// Pool rows are not jobs (they have no owner). Whoever acts on a row holds
// its lease (lease_token, lease_until), claimed with FOR UPDATE SKIP LOCKED
// so that lifecycle replicas never work one row twice. A row left in
// "creating" by a crash is claimed again when its lease runs out.
//
// The number of VMs of a type is kept under its target by counting and
// inserting in one transaction behind an advisory lock per type, so two
// fillers on two replicas cannot both see room for the last VM.
//
// Lock order: a transaction that changes a node's reservation and pool rows
// locks the node row (FOR UPDATE) before any of its pool rows
// ([lockPoolRowNodeTx], [dropNodePoolVMsTx], [yieldPoolTx], [Store.ForgetNode]);
// [Store.InsertPoolVM] reserves on the node before it inserts the row. One
// order, so two such transactions never wait on each other in a cycle.

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// States of a pool VM row.
const (
	// PoolCreating: the row and the reservation exist; CreateVM has not
	// finished.
	PoolCreating = "creating"
	// PoolReady: a READY pool VM nobody holds; a create may take it.
	PoolReady = "ready"
	// PoolTaken: a create took the VM; the sandbox row holds the reservation.
	PoolTaken = "taken"
	// PoolDeleting: the VM is being deleted; DeleteVM is retried until it
	// succeeds, then the row is dropped.
	PoolDeleting = "deleting"
)

// ErrPoolFull means the type already has its target of creating and ready
// VMs on usable nodes.
var ErrPoolFull = errors.New("db: warm pool is full")

// PoolVM is one row of pool_vms.
type PoolVM struct {
	// ID is a bx_ sandbox id: the VM's sandbox_id on the node.
	ID          string
	NodeID      string
	MachineType string
	// Image is the VM's image, set when it is ready.
	Image string
	// MachineID is the guest's machine id (see CreateVMRequest.machine_id).
	MachineID string
	State     string
	Reserved  Resources
	CreatedAt time.Time
	// ReadyAt is when the VM became ready; nil before.
	ReadyAt *time.Time
	// LeaseToken and LeaseUntil name whoever acts on the row; nil when
	// nobody does.
	LeaseToken *uuid.UUID
	LeaseUntil *time.Time
	// TakenBySandbox is the sandbox that took the VM (state taken).
	TakenBySandbox string
	// Agents is the set of agent harnesses installed in the VM before it
	// became ready: canonical provider names, sorted, joined by commas; ""
	// for none (-pool.agents). It is the set the VM was inserted for.
	Agents string
}

const poolCols = `id, node_id, machine_type, COALESCE(image, ''), machine_id, state,
	reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
	created_at, ready_at, lease_token, lease_until, COALESCE(taken_by_sandbox, ''), agents`

func scanPoolVM(row scanner) (PoolVM, error) {
	var v PoolVM
	err := row.Scan(&v.ID, &v.NodeID, &v.MachineType, &v.Image, &v.MachineID, &v.State,
		&v.Reserved.VCPUs, &v.Reserved.MemoryMiB, &v.Reserved.DiskGiB,
		&v.CreatedAt, &v.ReadyAt, &v.LeaseToken, &v.LeaseUntil, &v.TakenBySandbox, &v.Agents)
	return v, err
}

// poolNodeUsable is the SQL condition (on nodes n, with $fresh microseconds
// as the placeholder named by its argument) of a node that may hold pool VMs:
// seen recently, not forgotten, and with both the assign and the environment
// features.
func poolNodeUsable(fresh string) string {
	return `(n.last_seen_at >= now() - ` + fresh + ` * interval '1 microsecond'
		AND n.forgotten_at IS NULL
		AND 'assign' = ANY(n.features) AND 'environment' = ANY(n.features))`
}

// poolStale is the SQL condition (on pool_vms p and nodes n) of a ready VM
// that must be replaced: older than the max age given as microseconds by the
// placeholder named by maxAge, from an image other than its node's default,
// or on a node that was forgotten or lacks the assign or environment feature,
// or whose agent set (pool_vms.agents) is not the one named by the placeholder
// agents: the server's current -pool.agents (a status read passes p.agents, so
// the set is not a reason there). It is the one stale condition: the replacer claims these rows
// ([Store.ClaimPoolWork]), pool status counts them ([Store.PoolStatus]) and a
// take never hands one out ([takePoolVMTx]). Freshness is not part of it: node
// loss owns the rows of a node that stopped answering.
//
// The image term spares a node with an empty default_image: no node reports
// one (the node agent picks its first image when none is configured, and the
// nodev1 conformance suite refuses an empty default image), so it only keeps
// a row of a node that never said its image from being replaced forever.
func poolStale(maxAge, agents string) string {
	return `(p.ready_at < now() - ` + maxAge + ` * interval '1 microsecond'
		OR (n.default_image <> '' AND p.image IS DISTINCT FROM n.default_image)
		OR p.agents <> ` + agents + `
		OR n.forgotten_at IS NOT NULL
		OR NOT ('assign' = ANY(n.features) AND 'environment' = ANY(n.features)))`
}

// lockPoolRowNodeTx locks the node row of pool row id (FOR UPDATE), before
// the caller touches the pool row: the lock order of this file. It answers
// the node's id, and false when the row (or its node) is gone.
func lockPoolRowNodeTx(ctx context.Context, tx pgx.Tx, id string) (string, bool, error) {
	var nodeID string
	err := tx.QueryRow(ctx, `
		SELECT n.id FROM pool_vms p JOIN nodes n ON n.id = p.node_id
		WHERE p.id = $1 FOR UPDATE OF n`, id).Scan(&nodeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmtError("lock pool vm node", err)
	}
	return nodeID, true, nil
}

// InsertPoolVMParams describes one pool VM to add.
type InsertPoolVMParams struct {
	// ID is the new VM's bx_ sandbox id.
	ID string
	// NodeID is the node that holds it; it must be fresh, not forgotten and
	// have the assign and environment features.
	NodeID      string
	MachineType string
	Reserve     Resources
	// Target is the number of creating and ready VMs of the type the pool
	// may hold on usable nodes; the insert is refused with [ErrPoolFull]
	// when they already number Target.
	Target int
	// Agents is the agent set the VM will be installed with (see
	// [PoolVM.Agents]): the server's canonical -pool.agents.
	Agents string
	// Fresh is how recent a node's inventory must be to count and to hold.
	Fresh time.Duration
	// Lease is how long the caller holds the new row before another worker
	// may claim it; Token names the holder.
	Lease time.Duration
	Token uuid.UUID
}

// InsertPoolVM adds a creating row and reserves its resources on its node, in
// one transaction behind the type's advisory lock, and returns the row
// (with its new machine id). It answers [ErrPoolFull] when the type is at
// its target, [ErrNoCapacity] when the node is full and [ErrNodeGone] when the
// node is gone or not usable for pool VMs.
func (s *Store) InsertPoolVM(ctx context.Context, p InsertPoolVMParams) (PoolVM, error) {
	if p.ID == "" || p.NodeID == "" || p.MachineType == "" || p.Token == uuid.Nil() || p.Lease <= 0 || p.Target <= 0 {
		return PoolVM{}, errors.New("db: a pool VM needs an id, a node, a type, a token, a lease and a target")
	}
	machineID, err := newMachineID()
	if err != nil {
		return PoolVM{}, fmtError("pool machine id", err)
	}
	var out PoolVM
	err = s.runTx(ctx, "insert pool vm", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('bbraft.pool:' || $1, 0))`,
			p.MachineType); err != nil {
			return fmtError("pool lock", err)
		}
		var have int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM pool_vms p JOIN nodes n ON n.id = p.node_id
			WHERE p.machine_type = $1 AND p.state IN ('creating', 'ready')
			  AND `+poolNodeUsable("$2"), p.MachineType, p.Fresh.Microseconds()).Scan(&have); err != nil {
			return fmtError("pool count", err)
		}
		if have >= p.Target {
			return ErrPoolFull
		}
		var usable bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM nodes n WHERE n.id = $1 AND `+poolNodeUsable("$2")+`)`,
			p.NodeID, p.Fresh.Microseconds()).Scan(&usable); err != nil {
			return fmtError("pool node", err)
		}
		if !usable {
			return ErrNodeGone
		}
		if err := reserveNodeTx(ctx, tx, p.NodeID, p.Reserve); err != nil {
			return err
		}
		out, err = scanPoolVM(tx.QueryRow(ctx, `
			INSERT INTO pool_vms (id, node_id, machine_type, machine_id, state,
				reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
				lease_token, lease_until, agents)
			VALUES ($1, $2, $3, $4, 'creating', $5, $6, $7, $8, now() + $9 * interval '1 microsecond', $10)
			RETURNING `+poolCols,
			p.ID, p.NodeID, p.MachineType, machineID,
			p.Reserve.VCPUs, p.Reserve.MemoryMiB, p.Reserve.DiskGiB, p.Token, p.Lease.Microseconds(), p.Agents))
		if err != nil {
			return fmtError("insert pool vm", err)
		}
		return nil
	})
	if err != nil {
		return PoolVM{}, err
	}
	return out, nil
}

// RenewPoolLease extends the lease of a row the caller holds. [ErrConflict]
// when the lease was lost: the row is gone or another worker claimed it.
func (s *Store) RenewPoolLease(ctx context.Context, id string, token uuid.UUID, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE pool_vms SET lease_until = now() + $3 * interval '1 microsecond'
		WHERE id = $1 AND lease_token = $2 AND state IN ('creating', 'deleting')`,
		id, token, lease.Microseconds())
	if err != nil {
		return fmtError("renew pool lease", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// MarkPoolVMReady turns a creating row the caller holds into a ready one with
// the VM's image and ends the lease. [ErrConflict] when the lease was lost.
func (s *Store) MarkPoolVMReady(ctx context.Context, id string, token uuid.UUID, image string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE pool_vms SET state = 'ready', image = $3, ready_at = now(),
			lease_token = NULL, lease_until = NULL
		WHERE id = $1 AND lease_token = $2 AND state = 'creating'`, id, token, image)
	if err != nil {
		return fmtError("mark pool vm ready", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// MarkPoolVMDeleting turns a row the caller holds (creating or deleting) into
// a deleting one, kept under the caller's lease for lease more. A VM that
// could not be created, or must go, is deleted from this state until DeleteVM
// succeeds. [ErrConflict] when the lease was lost.
func (s *Store) MarkPoolVMDeleting(ctx context.Context, id string, token uuid.UUID, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE pool_vms SET state = 'deleting', lease_until = now() + $3 * interval '1 microsecond'
		WHERE id = $1 AND lease_token = $2 AND state IN ('creating', 'deleting')`,
		id, token, lease.Microseconds())
	if err != nil {
		return fmtError("mark pool vm deleting", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// MarkPoolVMReleased ends the lease of a row the caller holds and keeps its
// state, so that the next round claims it at once (for a deleting row whose
// DeleteVM failed). A lost lease is not an error: someone else has it.
func (s *Store) MarkPoolVMReleased(ctx context.Context, id string, token uuid.UUID) error {
	if _, err := s.pool.Exec(ctx, `
		UPDATE pool_vms SET lease_token = NULL, lease_until = NULL
		WHERE id = $1 AND lease_token = $2 AND state IN ('creating', 'deleting')`, id, token); err != nil {
		return fmtError("release pool lease", err)
	}
	return nil
}

// DropPoolVM deletes the row of a VM the caller holds (creating or deleting)
// and releases its reservation, in one transaction. [ErrConflict] when the
// lease was lost.
func (s *Store) DropPoolVM(ctx context.Context, id string, token uuid.UUID) error {
	return s.runTx(ctx, "drop pool vm", func(ctx context.Context, tx pgx.Tx) error {
		if _, ok, err := lockPoolRowNodeTx(ctx, tx, id); err != nil || !ok {
			return cmp.Or(err, ErrConflict)
		}
		row, err := scanPoolVM(tx.QueryRow(ctx, `
			DELETE FROM pool_vms
			WHERE id = $1 AND lease_token = $2 AND state IN ('creating', 'deleting')
			RETURNING `+poolCols, id, token))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return fmtError("drop pool vm", err)
		}
		return releaseNodeTx(ctx, tx, &row.NodeID, row.Reserved)
	})
}

// DropReadyPoolVM deletes a ready row nobody holds and releases its
// reservation: reconciliation found its VM missing. A row that is no longer
// ready (taken meanwhile, or already claimed) is left alone and reported as
// [ErrConflict].
func (s *Store) DropReadyPoolVM(ctx context.Context, id string) error {
	return s.runTx(ctx, "drop ready pool vm", func(ctx context.Context, tx pgx.Tx) error {
		if _, ok, err := lockPoolRowNodeTx(ctx, tx, id); err != nil || !ok {
			return cmp.Or(err, ErrConflict)
		}
		row, err := scanPoolVM(tx.QueryRow(ctx, `
			DELETE FROM pool_vms WHERE id = $1 AND state = 'ready'
			RETURNING `+poolCols, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return fmtError("drop ready pool vm", err)
		}
		return releaseNodeTx(ctx, tx, &row.NodeID, row.Reserved)
	})
}

// MarkReadyPoolVMDeleting turns a ready row nobody holds into a deleting one
// (reconciliation found its VM failed or stopped); the replacer deletes the
// VM and drops the row. [ErrConflict] when the row is no longer ready.
func (s *Store) MarkReadyPoolVMDeleting(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE pool_vms SET state = 'deleting', lease_token = NULL, lease_until = NULL
		WHERE id = $1 AND state = 'ready'`, id)
	if err != nil {
		return fmtError("mark ready pool vm deleting", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrConflict
	}
	return nil
}

// ClaimPoolWorkParams selects what [Store.ClaimPoolWork] picks up.
type ClaimPoolWorkParams struct {
	// Token names the holder of the claimed rows; Lease is how long it holds
	// them.
	Token uuid.UUID
	Lease time.Duration
	// MaxAge: a ready VM older than this is stale.
	MaxAge time.Duration
	// Agents is the server's current agent set (canonical, see
	// [PoolVM.Agents]): a ready VM with another set is stale.
	Agents string
	// Limit bounds the rows claimed in one call.
	Limit int
}

// ClaimPoolWork claims, with FOR UPDATE SKIP LOCKED, up to Limit rows that
// need work and returns them with their new lease:
//
//   - a creating row whose lease ran out (the filler crashed or hung);
//   - a deleting row nobody holds, or whose lease ran out;
//   - a ready row that is stale ([poolStale]): older than MaxAge, or whose
//     image is not its node's default image, or whose agent set is not
//     Agents, or whose node was forgotten or
//     lost the assign or environment feature (such rows are not counted
//     against the target, so nothing else would ever release their
//     reservation). It becomes deleting in the same statement, so a take
//     (which wants ready rows) never gets it afterwards. Freshness is not a
//     condition: node loss owns the rows of a node that stopped answering.
//
// Rows of a take (taken) are never claimed.
func (s *Store) ClaimPoolWork(ctx context.Context, p ClaimPoolWorkParams) ([]PoolVM, error) {
	if p.Token == uuid.Nil() || p.Lease <= 0 || p.MaxAge <= 0 {
		return nil, errors.New("db: claiming pool work needs a token, a lease and a max age")
	}
	limit := clamp(p.Limit, 1, 100, 10)
	rows, err := s.pool.Query(ctx, `
		WITH c AS (
			SELECT p.id AS cid FROM pool_vms p JOIN nodes n ON n.id = p.node_id
			WHERE (p.state = 'creating' AND (p.lease_until IS NULL OR p.lease_until < now()))
			   OR (p.state = 'deleting' AND (p.lease_until IS NULL OR p.lease_until < now()))
			   OR (p.state = 'ready' AND `+poolStale("$3", "$5")+`)
			ORDER BY p.created_at, p.id
			LIMIT $4
			FOR UPDATE OF p SKIP LOCKED)
		UPDATE pool_vms v SET
			state = CASE WHEN v.state = 'ready' THEN 'deleting' ELSE v.state END,
			lease_token = $1, lease_until = now() + $2 * interval '1 microsecond'
		FROM c WHERE v.id = c.cid
		RETURNING `+poolCols,
		p.Token, p.Lease.Microseconds(), p.MaxAge.Microseconds(), limit, p.Agents)
	if err != nil {
		return nil, fmtError("claim pool work", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolVM, error) { return scanPoolVM(r) })
	if err != nil {
		return nil, fmtError("claim pool work", err)
	}
	return out, nil
}

// PoolVMs lists every pool row, oldest first.
func (s *Store) PoolVMs(ctx context.Context) ([]PoolVM, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+poolCols+` FROM pool_vms ORDER BY created_at, id`)
	if err != nil {
		return nil, fmtError("list pool vms", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolVM, error) { return scanPoolVM(r) })
	if err != nil {
		return nil, fmtError("list pool vms", err)
	}
	return out, nil
}

// PoolVMsOnNode lists a node's pool rows, oldest first.
func (s *Store) PoolVMsOnNode(ctx context.Context, nodeID string) ([]PoolVM, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+poolCols+` FROM pool_vms WHERE node_id = $1 ORDER BY created_at, id`, nodeID)
	if err != nil {
		return nil, fmtError("list node pool vms", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolVM, error) { return scanPoolVM(r) })
	if err != nil {
		return nil, fmtError("list node pool vms", err)
	}
	return out, nil
}

// PoolCount is the number of creating and ready pool VMs of one type on one
// usable node.
type PoolCount struct {
	NodeID      string
	MachineType string
	Creating    int
	Ready       int
}

// PoolCounts counts the creating and ready pool VMs per node and type on
// usable nodes (fresh, not forgotten, with assign and environment).
func (s *Store) PoolCounts(ctx context.Context, fresh time.Duration) ([]PoolCount, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT p.node_id, p.machine_type,
			count(*) FILTER (WHERE p.state = 'creating'),
			count(*) FILTER (WHERE p.state = 'ready')
		FROM pool_vms p JOIN nodes n ON n.id = p.node_id
		WHERE p.state IN ('creating', 'ready') AND `+poolNodeUsable("$1")+`
		GROUP BY p.node_id, p.machine_type
		ORDER BY p.node_id, p.machine_type`, fresh.Microseconds())
	if err != nil {
		return nil, fmtError("count pool vms", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolCount, error) {
		var c PoolCount
		err := r.Scan(&c.NodeID, &c.MachineType, &c.Creating, &c.Ready)
		return c, err
	})
	if err != nil {
		return nil, fmtError("count pool vms", err)
	}
	return out, nil
}

// PoolStatusRow is the pool of one machine type on one node, for
// `bbraft-server pool status`.
type PoolStatusRow struct {
	NodeID      string
	MachineType string
	// Creating, Ready, Taken and Deleting count the rows in each state.
	Creating, Ready, Taken, Deleting int
	// Stale counts the ready rows the replacer deletes next ([poolStale]):
	// older than the max age, from an image other than the node's default, or
	// on a node that is forgotten or lacks the assign or environment feature,
	// or installed for another agent set than the configured one.
	Stale int
	// OtherSet counts the creating and ready rows installed for another
	// agent set than the one asked about (-pool.agents): a role running with
	// another value than the roles that fill the pool leaves these rows, which
	// no take hands out and the replacer retires. They are in Stale too when
	// ready.
	OtherSet int
	// Reserved is what the rows still hold on the node.
	Reserved Resources
}

// PoolStatus counts every pool row per node and machine type, whatever the
// node's state, and sums their reservations. maxAge and agents (the configured
// -pool.agents, canonical) decide which ready rows are stale, by the same
// condition as [Store.ClaimPoolWork]. Read-only.
func (s *Store) PoolStatus(ctx context.Context, maxAge time.Duration, agents string) ([]PoolStatusRow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT p.node_id, p.machine_type,
			count(*) FILTER (WHERE p.state = 'creating'),
			count(*) FILTER (WHERE p.state = 'ready'),
			count(*) FILTER (WHERE p.state = 'taken'),
			count(*) FILTER (WHERE p.state = 'deleting'),
			count(*) FILTER (WHERE p.state = 'ready' AND `+poolStale("$1", "$2")+`),
			count(*) FILTER (WHERE p.state IN ('creating', 'ready') AND p.agents <> $2),
			COALESCE(sum(p.reserved_vcpus), 0)::bigint,
			COALESCE(sum(p.reserved_memory_mib), 0)::bigint,
			COALESCE(sum(p.reserved_disk_gib), 0)::bigint
		FROM pool_vms p JOIN nodes n ON n.id = p.node_id
		GROUP BY p.node_id, p.machine_type
		ORDER BY p.node_id, p.machine_type`, maxAge.Microseconds(), agents)
	if err != nil {
		return nil, fmtError("pool status", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolStatusRow, error) {
		var c PoolStatusRow
		var vcpus, mem, disk int64
		err := r.Scan(&c.NodeID, &c.MachineType, &c.Creating, &c.Ready, &c.Taken, &c.Deleting,
			&c.Stale, &c.OtherSet, &vcpus, &mem, &disk)
		c.Reserved = Resources{VCPUs: uint32(vcpus), MemoryMiB: uint64(mem), DiskGiB: uint64(disk)}
		return c, err
	})
	if err != nil {
		return nil, fmtError("pool status", err)
	}
	return out, nil
}

// DropNodePoolVMs deletes every pool row of nodeID that no create has taken
// and releases their reservations, in one transaction, and returns how many.
// The node is lost, forgotten or short of disk: its VMs, if any are left, are
// deleted by VM reconciliation, which deletes a pool VM without a row.
func (s *Store) DropNodePoolVMs(ctx context.Context, nodeID string) (int, error) {
	var n int
	err := s.runTx(ctx, "drop node pool vms", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		n, err = dropNodePoolVMsTx(ctx, tx, nodeID)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// dropNodePoolVMsTx is [Store.DropNodePoolVMs] inside the caller's
// transaction. It locks the node row first (the lock order of this file; a
// caller that holds it already, [Store.ForgetNode], loses nothing).
func dropNodePoolVMsTx(ctx context.Context, tx pgx.Tx, nodeID string) (int, error) {
	if _, err := tx.Exec(ctx, `SELECT 1 FROM nodes WHERE id = $1 FOR UPDATE`, nodeID); err != nil {
		return 0, fmtError("drop node pool vms lock node", err)
	}
	rows, err := tx.Query(ctx, `
		DELETE FROM pool_vms WHERE node_id = $1 AND state <> 'taken'
		RETURNING reserved_vcpus, reserved_memory_mib, reserved_disk_gib`, nodeID)
	if err != nil {
		return 0, fmtError("drop node pool vms", err)
	}
	held, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Resources, error) {
		var res Resources
		err := r.Scan(&res.VCPUs, &res.MemoryMiB, &res.DiskGiB)
		return res, err
	})
	if err != nil {
		return 0, fmtError("drop node pool vms", err)
	}
	var sum Resources
	for _, r := range held {
		sum.VCPUs += r.VCPUs
		sum.MemoryMiB += r.MemoryMiB
		sum.DiskGiB += r.DiskGiB
	}
	if err := releaseNodeTx(ctx, tx, &nodeID, sum); err != nil {
		return 0, err
	}
	return len(held), nil
}

// TrimPoolVMs marks ready VMs of machineType deleting, oldest first, while the
// type holds more than target creating and ready VMs on usable nodes (the
// operator lowered -pool.size), and returns them with the caller's lease. It
// counts and claims in one transaction behind the type's advisory lock, so
// two replicas do not both trim.
func (s *Store) TrimPoolVMs(ctx context.Context, machineType string, target int, fresh time.Duration, token uuid.UUID, lease time.Duration) ([]PoolVM, error) {
	if machineType == "" || token == uuid.Nil() || lease <= 0 || target < 0 {
		return nil, errors.New("db: trimming the pool needs a type, a token and a lease")
	}
	var out []PoolVM
	err := s.runTx(ctx, "trim pool vms", func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('bbraft.pool:' || $1, 0))`,
			machineType); err != nil {
			return fmtError("pool lock", err)
		}
		var have int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM pool_vms p JOIN nodes n ON n.id = p.node_id
			WHERE p.machine_type = $1 AND p.state IN ('creating', 'ready')
			  AND `+poolNodeUsable("$2"), machineType, fresh.Microseconds()).Scan(&have); err != nil {
			return fmtError("pool count", err)
		}
		if have <= target {
			return nil
		}
		rows, err := tx.Query(ctx, `
			WITH c AS (
				SELECT p.id AS cid FROM pool_vms p JOIN nodes n ON n.id = p.node_id
				WHERE p.machine_type = $1 AND p.state = 'ready' AND `+poolNodeUsable("$2")+`
				ORDER BY p.ready_at, p.id
				LIMIT $3
				FOR UPDATE OF p SKIP LOCKED)
			UPDATE pool_vms v SET state = 'deleting',
				lease_token = $4, lease_until = now() + $5 * interval '1 microsecond'
			FROM c WHERE v.id = c.cid
			RETURNING `+poolCols,
			machineType, fresh.Microseconds(), have-target, token, lease.Microseconds())
		if err != nil {
			return fmtError("trim pool vms", err)
		}
		out, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (PoolVM, error) { return scanPoolVM(r) })
		if err != nil {
			return fmtError("trim pool vms", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ErrNoPoolVM means a create that asked for a pool VM
// ([CreateSandboxParams.TakePool]) found none ready for it; nothing was
// written, and the caller goes on with an ordinary create.
var ErrNoPoolVM = errors.New("db: no ready pool vm")

// takePoolVMTx takes the oldest ready pool VM of p's machine type and size, in
// the caller's create transaction, on a node usable for pool VMs (fresh, not
// forgotten, with assign and environment), and never a stale one
// ([poolStale], with maxAge and agents): so never one older than maxAge, from
// an image other than its node's default or with another agent set than
// agents (the server's -pool.agents). The row becomes taken
// by the sandbox of the same id, and its reservation moves to the sandbox
// row: nodes.reserved_* stays as it is and the pool row's reserved_* drops to
// 0 (a row's reserved_* is what it still holds on its node). It answers the
// row as it was before the take, with its reservation, or [ErrNoPoolVM].
// SKIP LOCKED: two creates never take one VM; the second looks at the next
// row or creates normally.
func takePoolVMTx(ctx context.Context, tx pgx.Tx, machineType string, need Resources, fresh, maxAge time.Duration, agents string) (PoolVM, error) {
	if maxAge <= 0 {
		return PoolVM{}, errors.New("db: a pool take needs a max age")
	}
	vm, err := scanPoolVM(tx.QueryRow(ctx, `
		WITH c AS (
			SELECT p.id AS cid FROM pool_vms p JOIN nodes n ON n.id = p.node_id
			WHERE p.state = 'ready' AND p.machine_type = $1
			  AND p.reserved_vcpus = $3 AND p.reserved_memory_mib = $4 AND p.reserved_disk_gib = $5
			  AND `+poolNodeUsable("$2")+`
			  AND NOT `+poolStale("$6", "$7")+`
			ORDER BY p.ready_at, p.id
			LIMIT 1
			FOR UPDATE OF p SKIP LOCKED)
		SELECT `+poolCols+` FROM pool_vms WHERE id = (SELECT cid FROM c)`,
		machineType, fresh.Microseconds(), need.VCPUs, need.MemoryMiB, need.DiskGiB, maxAge.Microseconds(), agents))
	if errors.Is(err, pgx.ErrNoRows) {
		return PoolVM{}, ErrNoPoolVM
	}
	if err != nil {
		return PoolVM{}, fmtError("take pool vm", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE pool_vms SET state = 'taken', taken_by_sandbox = id,
			reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0,
			lease_token = NULL, lease_until = NULL
		WHERE id = $1`, vm.ID); err != nil {
		return PoolVM{}, fmtError("take pool vm", err)
	}
	return vm, nil
}

// yieldPoolTx makes room for need on nodeID, in the caller's create
// transaction, by giving up ready pool VMs: it locks the node row, then the
// node's ready rows oldest first (FOR UPDATE SKIP LOCKED: a row a concurrent
// take holds is not counted), keeps as few as cover what the node lacks,
// turns them deleting with reserved_* 0 and no lease, releases what they held
// and reserves need. It answers the yielded ids (the provision job deletes
// their VMs before its CreateVM), [ErrNoCapacity] when the node's ready pool
// VMs are not enough (nothing changes) and [ErrNotFound] when the node row is
// gone.
func yieldPoolTx(ctx context.Context, tx pgx.Tx, nodeID string, need Resources) ([]string, error) {
	var total, reserved Resources
	err := tx.QueryRow(ctx, `
		SELECT total_vcpus, total_memory_mib, total_disk_gib,
			reserved_vcpus, reserved_memory_mib, reserved_disk_gib
		FROM nodes WHERE id = $1 FOR UPDATE`, nodeID).
		Scan(&total.VCPUs, &total.MemoryMiB, &total.DiskGiB, &reserved.VCPUs, &reserved.MemoryMiB, &reserved.DiskGiB)
	if err != nil {
		return nil, errNoRows("yield pool lock node", err)
	}
	rows, err := tx.Query(ctx, `
		SELECT id, reserved_vcpus, reserved_memory_mib, reserved_disk_gib FROM pool_vms
		WHERE node_id = $1 AND state = 'ready'
		ORDER BY ready_at, id
		FOR UPDATE SKIP LOCKED`, nodeID)
	if err != nil {
		return nil, fmtError("yield pool vms", err)
	}
	type held struct {
		id  string
		res Resources
	}
	ready, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (held, error) {
		var h held
		err := r.Scan(&h.id, &h.res.VCPUs, &h.res.MemoryMiB, &h.res.DiskGiB)
		return h, err
	})
	if err != nil {
		return nil, fmtError("yield pool vms", err)
	}
	var (
		ids   []string
		freed Resources
	)
	for _, h := range ready {
		if covers(total, reserved, freed, need) {
			break
		}
		ids = append(ids, h.id)
		freed = freed.add(h.res)
	}
	if !covers(total, reserved, freed, need) {
		return nil, ErrNoCapacity
	}
	if _, err := tx.Exec(ctx, `
		UPDATE pool_vms SET state = 'deleting',
			reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0,
			lease_token = NULL, lease_until = NULL
		WHERE id = ANY($1)`, ids); err != nil {
		return nil, fmtError("yield pool vms", err)
	}
	if err := releaseNodeTx(ctx, tx, &nodeID, freed); err != nil {
		return nil, err
	}
	if err := reserveNodeTx(ctx, tx, nodeID, need); err != nil {
		return nil, err
	}
	return ids, nil
}

// covers reports whether a node with total and reserved has room for need
// once freed is released.
func covers(total, reserved, freed, need Resources) bool {
	fits := func(t, r, f, n uint64) bool { return r-min(f, r)+n <= t }
	return fits(uint64(total.VCPUs), uint64(reserved.VCPUs), uint64(freed.VCPUs), uint64(need.VCPUs)) &&
		fits(total.MemoryMiB, reserved.MemoryMiB, freed.MemoryMiB, need.MemoryMiB) &&
		fits(total.DiskGiB, reserved.DiskGiB, freed.DiskGiB, need.DiskGiB)
}

// add sums two reservations.
func (r Resources) add(o Resources) Resources {
	return Resources{VCPUs: r.VCPUs + o.VCPUs, MemoryMiB: r.MemoryMiB + o.MemoryMiB, DiskGiB: r.DiskGiB + o.DiskGiB}
}

// PoolVM reads one pool row; [ErrNotFound] when there is none.
func (s *Store) PoolVM(ctx context.Context, id string) (PoolVM, error) {
	vm, err := scanPoolVM(s.pool.QueryRow(ctx, `SELECT `+poolCols+` FROM pool_vms WHERE id = $1`, id))
	if err != nil {
		return PoolVM{}, errNoRows("read pool vm", err)
	}
	return vm, nil
}

// DropTakenPoolVM deletes the row of a pool VM that sandboxID took: the VM is
// the sandbox's now (assigned, or deleted by the take's fallback). Its
// reserved_* is 0 since the take; anything left is released all the same. A
// row that is gone, or not taken by sandboxID, is left alone without error.
func (s *Store) DropTakenPoolVM(ctx context.Context, sandboxID string) error {
	return s.runTx(ctx, "drop taken pool vm", func(ctx context.Context, tx pgx.Tx) error {
		if _, ok, err := lockPoolRowNodeTx(ctx, tx, sandboxID); err != nil || !ok {
			return err
		}
		row, err := scanPoolVM(tx.QueryRow(ctx, `
			DELETE FROM pool_vms WHERE id = $1 AND state = 'taken' AND taken_by_sandbox = $1
			RETURNING `+poolCols, sandboxID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("drop taken pool vm", err)
		}
		return releaseNodeTx(ctx, tx, &row.NodeID, row.Reserved)
	})
}

// DropYieldedPoolVM deletes the deleting row id on nodeID whose VM the caller
// has deleted (a create yielded it) and releases whatever it still holds (0
// since the yield). A row that is gone, on another node or in another state
// is left alone without error.
func (s *Store) DropYieldedPoolVM(ctx context.Context, id, nodeID string) error {
	return s.runTx(ctx, "drop yielded pool vm", func(ctx context.Context, tx pgx.Tx) error {
		if _, ok, err := lockPoolRowNodeTx(ctx, tx, id); err != nil || !ok {
			return err
		}
		row, err := scanPoolVM(tx.QueryRow(ctx, `
			DELETE FROM pool_vms WHERE id = $1 AND node_id = $2 AND state = 'deleting'
			RETURNING `+poolCols, id, nodeID))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("drop yielded pool vm", err)
		}
		return releaseNodeTx(ctx, tx, &row.NodeID, row.Reserved)
	})
}

// SweepTakenPoolVMs deletes the taken rows whose sandbox is gone, deleted or
// past its first boot (no longer init, provisioning, provisioned, cloning or
// archiving), and answers how many. The provision job drops the row itself
// once the VM is the sandbox's; this catches a job that ended without doing
// so. Their reserved_* is 0 since the take, so nothing is released, and the
// VM is never touched: it belongs to the sandbox, whose deletion erases it.
func (s *Store) SweepTakenPoolVMs(ctx context.Context) (int, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM pool_vms p WHERE p.state = 'taken'
		  AND NOT EXISTS (
			SELECT 1 FROM sandboxes s
			WHERE s.id = p.taken_by_sandbox AND s.deleted_at IS NULL
			  AND s.state IN ('init', 'provisioning', 'provisioned', 'cloning', 'archiving'))`)
	if err != nil {
		return 0, fmtError("sweep taken pool vms", err)
	}
	return int(tag.RowsAffected()), nil
}
