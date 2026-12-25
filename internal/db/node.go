package db

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// Resources is one machine shape: the same numbers machinetype resolves for
// a sandbox size, kept here so the store stays independent of that package.
type Resources struct {
	VCPUs     uint32
	MemoryMiB uint64
	DiskGiB   uint64
}

// Node is the stored inventory of one registered node.
type Node struct {
	ID           string
	CPUModel     string
	QEMUVersion  string
	DefaultImage string
	Total        Resources
	Reserved     Resources
	LastSeenAt   time.Time
	CreatedAt    time.Time
	UpdatedAt    time.Time
	// ObjectStoreOK is false while the node is known to lack a usable object
	// store (it refused a manifest restore with FAILED_PRECONDITION although
	// it had the image); placement for manifest restores skips it.
	// ObjectStoreCheckedAt is when the flag last changed, nil if never.
	ObjectStoreOK        bool
	ObjectStoreCheckedAt *time.Time
	// SelfFenceSeconds is the node's self-fence (Info self_fence_seconds:
	// 0 means it never fences) and LazyRestore whether it restores
	// manifests lazily. Nil means not reported.
	SelfFenceSeconds *uint32
	LazyRestore      *bool
	// Features are the capabilities the node last reported (the Feature
	// constants), sorted.
	Features []string
	// ForgottenAt is when the operator declared the node destroyed
	// (bbraft-server node forget); nil for a node that is not.
	ForgottenAt *time.Time
	// CacheEpoch is the last DropChunks epoch the node reported completing
	// (Info cache_epoch, then DropChunks answers); 0 if none.
	CacheEpoch uint64
	// MemoryKeyPublic and MemoryKeyID are the public key a memory snapshot key
	// is sealed to and its id, as the node last reported them (Info
	// memory_key_public, memory_key_id); empty for a node without memory
	// snapshots. They are public by nature, never a secret.
	MemoryKeyPublic []byte
	MemoryKeyID     string
	// PoolReady is what the node's ready pool VMs hold, which a create may
	// make them give up (set by [Store.NodesWithPoolRoom] only; zero
	// elsewhere).
	PoolReady Resources
}

// Node features: one per capability boolean of the node's Info answer.
const (
	// FeatureAssign: the node has AssignVM and CreateVMRequest.pool (the warm
	// pool).
	FeatureAssign = "assign"
	// FeatureCommandOutput: the node journals command output (the capture
	// fields of Exec and StartProcess, CollectOutput, ReadCommandOutput).
	FeatureCommandOutput = "command_output"
	FeatureDesktop       = "desktop"
	// FeatureEnvironment: the node has ApplyEnvironment and hold_ingress.
	FeatureEnvironment = "environment"
	// FeatureErase: the node has EraseSandbox and DropChunks.
	FeatureErase      = "erase"
	FeatureGuestCalls = "guest_calls"
	FeatureHealth     = "health"
	// FeatureLogins: the node has RemoveSSHKeys and the wipe of a creator's
	// logins (ApplyEnvironment with wipe_creator_logins).
	FeatureLogins = "logins"
	// FeatureMemorySnapshots: the node keeps guest memory encrypted on its disk
	// (SuspendVM with memory, StartVM from a memory snapshot, DropMemory).
	FeatureMemorySnapshots = "memory_snapshots"
	FeaturePortStreams     = "port_streams"
	FeatureProcesses       = "processes" // ListProcesses and SandboxStats
	FeatureRawPorts        = "raw_ports"
	// FeatureSSHIngress: the node has SetSSHIngress, which closes a VM's SSH
	// ingress with its open connections and opens it again.
	FeatureSSHIngress = "ssh_ingress"
)

// Has reports whether the node last reported feature.
func (n Node) Has(feature string) bool { return slices.Contains(n.Features, feature) }

// Free is the capacity not reserved yet, never negative.
func (n Node) Free() Resources {
	return Resources{
		VCPUs:     n.Total.VCPUs - min(n.Reserved.VCPUs, n.Total.VCPUs),
		MemoryMiB: n.Total.MemoryMiB - min(n.Reserved.MemoryMiB, n.Total.MemoryMiB),
		DiskGiB:   n.Total.DiskGiB - min(n.Reserved.DiskGiB, n.Total.DiskGiB),
	}
}

// NodeInfo is the inventory payload the nodehub role writes from a node's
// Info RPC plus connection freshness.
//
// Capacity.VCPUs and Capacity.MemoryMiB are the node's TOTAL offer after its
// host reserve. Capacity.DiskGiB is not used: disk is reported as
// DiskFreeGiB, the disk still available to NEW sandboxes at report time,
// which the node already nets against its own outstanding disk reservations.
type NodeInfo struct {
	ID           string
	CPUModel     string
	QEMUVersion  string
	DefaultImage string
	Capacity     Resources
	DiskFreeGiB  uint64
	SeenAt       time.Time
	// SelfFenceSeconds and LazyRestore are the node's Info fields of the
	// same name; nil stores NULL (not reported). The node contract has no
	// presence for them, so the inventory writer always sets both: an old
	// node reads as 0 and false, and a self-fence of 0 means none.
	SelfFenceSeconds *uint32
	LazyRestore      *bool
	// Features replaces the node's stored features; nil stores none.
	Features []string
	// CacheEpoch is the node's Info cache_epoch, stored as reported (a new
	// data directory reports 0 again); nil keeps the stored value.
	CacheEpoch *uint64
	// MemoryKeyPublic and MemoryKeyID replace the stored node memory key as
	// reported; empty stores NULL (the node has none).
	MemoryKeyPublic []byte
	MemoryKeyID     string
	// MemorySnapshotBytes is the node's Info memory_snapshot_bytes. It only
	// decides [Store.UpsertNodeInfo]'s erase for a node that reports the
	// feature off: 0 means the node holds none (budget 0 erased them), more
	// means it still holds them (a key helper that failed keeps its files).
	MemorySnapshotBytes uint64
}

const nodeCols = `id, cpu_model, qemu_version, default_image,
	total_vcpus, total_memory_mib, total_disk_gib,
	reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
	last_seen_at, created_at, updated_at, objstore_ok, objstore_checked_at,
	self_fence_seconds, lazy_restore, features, forgotten_at, cache_epoch,
	memory_key_public, memory_key_id`

func scanNode(row scanner) (Node, error) {
	var (
		n          Node
		fence      *int64
		cacheEpoch int64
		keyID      *string
	)
	err := row.Scan(&n.ID, &n.CPUModel, &n.QEMUVersion, &n.DefaultImage,
		&n.Total.VCPUs, &n.Total.MemoryMiB, &n.Total.DiskGiB,
		&n.Reserved.VCPUs, &n.Reserved.MemoryMiB, &n.Reserved.DiskGiB,
		&n.LastSeenAt, &n.CreatedAt, &n.UpdatedAt, &n.ObjectStoreOK, &n.ObjectStoreCheckedAt,
		&fence, &n.LazyRestore, &n.Features, &n.ForgottenAt, &cacheEpoch,
		&n.MemoryKeyPublic, &keyID)
	if err == nil && fence != nil {
		n.SelfFenceSeconds = new(uint32(max(*fence, 0)))
	}
	n.CacheEpoch = uint64(max(cacheEpoch, 0)) // the schema keeps it >= 0
	if keyID != nil {
		n.MemoryKeyID = *keyID
	}
	return n, err
}

// UpsertNodeInfo inserts or refreshes a node's inventory. Reservation
// counters are never touched: a node that reports smaller totals keeps its
// live reservations (they belong to running sandboxes and are released only
// by their owners), so accounting never silently frees another VM's room.
//
// vCPUs and memory are stored as the reported totals. Disk is different: the
// node reports free disk already net of its own reservations, so storing it
// as the total would make placement subtract the reservations a second time.
// total_disk_gib is instead set to the reported free plus the reservations
// the row holds at that instant, in this one statement under the row lock, so
// total - reserved equals the reported free at the report baseline. Later
// ReserveCapacity and ReleaseSandboxReservation calls move that difference
// once each. A reservation the node has not seen yet, or a deletion it has
// not finished, can skew the baseline until the next poll; node admission
// remains the authority.
//
// The observation time is also the node's last_up_at, the clock node-loss
// detection reads ([Store.LostNodes]); [Store.TouchNodeSeen] never moves it.
// self_fence_seconds and lazy_restore are replaced by every report, NULL
// included; a self-fence beyond the integer column is stored as its
// maximum (about 68 years, which reads the same: far too late). features is
// replaced by every report too, and cache_epoch when the report carries it.
//
// A node that is new or back is announced on [NodesChannel].
func (s *Store) UpsertNodeInfo(ctx context.Context, info NodeInfo) error {
	features := info.Features
	if features == nil {
		features = []string{} // the column is NOT NULL
	}
	var fence *int64
	if info.SelfFenceSeconds != nil {
		fence = new(min(int64(*info.SelfFenceSeconds), math.MaxInt32))
	}
	var cacheEpoch *int64
	if info.CacheEpoch != nil {
		cacheEpoch = new(int64(min(*info.CacheEpoch, math.MaxInt64)))
	}
	// Empty reports store NULL, so a node that lost the capability or its key
	// leaves nothing to seal a key to.
	var keyPublic []byte
	if len(info.MemoryKeyPublic) > 0 {
		keyPublic = info.MemoryKeyPublic
	}
	var keyID *string
	if info.MemoryKeyID != "" {
		keyID = &info.MemoryKeyID
	}
	// One transaction: snapshots made for another key than the one reported
	// can never be opened on this node again and are erased first (lock
	// order: sandbox, memory row, node), then the row is written.
	return s.runTx(ctx, "upsert node info", func(ctx context.Context, tx pgx.Tx) error {
		switch nodeMemoryErase(info) {
		case memoryEraseAll:
			// Feature off and nothing held: the node keeps none, in any state,
			// and hides memory_refused: the reason is the server's own.
			if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfNode(info.ID), MemoryRefusedNodeDisabled); err != nil {
				return err
			}
		case memoryEraseOtherKey:
			if _, err := s.eraseMemoryTx(ctx, tx, MemoryOfNodeOtherKey(info.ID, info.MemoryKeyID), MemoryRefusedVersion); err != nil {
				return err
			}
		case memoryEraseNone:
			// Feature off, files held: a node whose key helper failed keeps
			// its snapshots so a fixable mistake does not destroy suspended
			// RAM, and it reports no key (or a stale one) meanwhile, so the
			// key rule would erase them all. A key that really changed is
			// erased when the feature comes back and reports it.
		}
		return upsertNodeInfoTx(ctx, tx, info, features, fence, cacheEpoch, keyPublic, keyID)
	})
}

// memoryErase is what an inventory report does to the node's memory snapshots.
type memoryErase int

const (
	memoryEraseNone     memoryErase = iota // feature off, files held
	memoryEraseAll                         // feature off, none held: node_disabled
	memoryEraseOtherKey                    // feature on: the other-key rule, version
)

// nodeMemoryErase decides the erase of [Store.UpsertNodeInfo] from the report.
func nodeMemoryErase(info NodeInfo) memoryErase {
	switch {
	case slices.Contains(info.Features, FeatureMemorySnapshots):
		return memoryEraseOtherKey
	case info.MemorySnapshotBytes == 0:
		return memoryEraseAll
	}
	return memoryEraseNone
}

// upsertNodeInfoTx is the write of [Store.UpsertNodeInfo].
func upsertNodeInfoTx(ctx context.Context, tx pgx.Tx, info NodeInfo, features []string, fence, cacheEpoch *int64, keyPublic []byte, keyID *string) error {
	// All parts of the statement see the row as it was before.
	_, err := tx.Exec(ctx, `
		WITH upserted AS (
		INSERT INTO nodes (id, cpu_model, qemu_version, default_image,
			total_vcpus, total_memory_mib, total_disk_gib, last_seen_at, last_up_at, created_at, updated_at,
			self_fence_seconds, lazy_restore, features, cache_epoch, cache_epoch_at,
			memory_key_public, memory_key_id)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, now(), now(), $9, $10, $11,
			COALESCE($14::bigint, 0), CASE WHEN $14::bigint IS NULL THEN NULL ELSE now() END,
			$15::bytea, $16::text)
		ON CONFLICT (id) DO UPDATE SET
			cpu_model = EXCLUDED.cpu_model,
			qemu_version = EXCLUDED.qemu_version,
			default_image = EXCLUDED.default_image,
			total_vcpus = EXCLUDED.total_vcpus,
			total_memory_mib = EXCLUDED.total_memory_mib,
			total_disk_gib = EXCLUDED.total_disk_gib + nodes.reserved_disk_gib,
			last_seen_at = EXCLUDED.last_seen_at,
			last_up_at = EXCLUDED.last_seen_at,
			self_fence_seconds = EXCLUDED.self_fence_seconds,
			lazy_restore = EXCLUDED.lazy_restore,
			features = EXCLUDED.features,
			cache_epoch = COALESCE($14::bigint, nodes.cache_epoch),
			cache_epoch_at = CASE WHEN $14::bigint IS NULL THEN nodes.cache_epoch_at ELSE now() END,
			memory_key_public = EXCLUDED.memory_key_public,
			memory_key_id = EXCLUDED.memory_key_id,
			updated_at = now()
		RETURNING id)
		SELECT pg_notify($12, id) FROM upserted
		WHERE NOT EXISTS (SELECT FROM nodes WHERE id = $1 AND last_seen_at >= $13)`,
		info.ID, info.CPUModel, info.QEMUVersion, info.DefaultImage,
		info.Capacity.VCPUs, info.Capacity.MemoryMiB, info.DiskFreeGiB, info.SeenAt,
		fence, info.LazyRestore, features,
		NodesChannel, info.SeenAt.Add(-NodeBackAfter), cacheEpoch, keyPublic, keyID)
	if err != nil {
		return fmtError("upsert node info", err)
	}
	return nil
}

// TouchNodeSeen refreshes connection freshness without changing inventory.
// It leaves last_up_at alone: the inventory writer calls it with the epoch to
// mark a disconnected node stale, which must not make a short blip look like
// a node gone for good.
func (s *Store) TouchNodeSeen(ctx context.Context, id string, at time.Time) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE nodes SET last_seen_at = $2, updated_at = now() WHERE id = $1`, id, at)
	if err != nil {
		return fmtError("touch node seen", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// Node returns one node's inventory.
func (s *Store) Node(ctx context.Context, id string) (Node, error) {
	row := s.pool.QueryRow(ctx, `SELECT `+nodeCols+` FROM nodes WHERE id = $1`, id)
	n, err := scanNode(row)
	if err != nil {
		return Node{}, errNoRows("select node", err)
	}
	return n, nil
}

// NodeHasFeature reports whether nodeID last reported feature. An unknown
// node has none.
func (s *Store) NodeHasFeature(ctx context.Context, nodeID, feature string) (bool, error) {
	var has bool
	err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM nodes WHERE id = $1 AND $2 = ANY(features))`,
		nodeID, feature).Scan(&has)
	if err != nil {
		return false, fmtError("select node feature", err)
	}
	return has, nil
}

// Nodes lists every registered node's inventory by id.
func (s *Store) Nodes(ctx context.Context) ([]Node, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+nodeCols+` FROM nodes ORDER BY id`)
	if err != nil {
		return nil, fmtError("list nodes", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Node, error) { return scanNode(row) })
	if err != nil {
		return nil, fmtError("list nodes", err)
	}
	return out, nil
}

// NodesWithCapacity lists fresh nodes with at least need free, most free
// vCPUs first. Freshness is last_seen_at within freshWithin; the caller
// combines it with live Hub connectivity.
func (s *Store) NodesWithCapacity(ctx context.Context, need Resources, freshWithin time.Duration) ([]Node, error) {
	cutoff := time.Now().Add(-freshWithin)
	rows, err := s.pool.Query(ctx, `SELECT `+nodeCols+` FROM nodes
		WHERE last_seen_at >= $4
		  AND total_vcpus - reserved_vcpus >= $1
		  AND total_memory_mib - reserved_memory_mib >= $2
		  AND total_disk_gib - reserved_disk_gib >= $3
		ORDER BY total_vcpus - reserved_vcpus DESC, id`,
		need.VCPUs, need.MemoryMiB, need.DiskGiB, cutoff)
	if err != nil {
		return nil, fmtError("list nodes with capacity", err)
	}
	defer rows.Close()
	var nodes []Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmtError("scan node", err)
		}
		nodes = append(nodes, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list nodes with capacity", err)
	}
	return nodes, nil
}

// NodesWithPoolRoom is [Store.NodesWithCapacity] counting the ready pool
// VMs of each node as room, since a create may make them give it up: fresh
// nodes whose free capacity plus their ready pool rows' reservations cover
// need, each with PoolReady set. A node that has room without them is listed
// too.
func (s *Store) NodesWithPoolRoom(ctx context.Context, need Resources, freshWithin time.Duration) ([]Node, error) {
	cutoff := time.Now().Add(-freshWithin)
	rows, err := s.pool.Query(ctx, `
		WITH pr AS (
			SELECT node_id AS pr_node, sum(reserved_vcpus)::bigint AS pr_vcpus,
				sum(reserved_memory_mib)::bigint AS pr_memory, sum(reserved_disk_gib)::bigint AS pr_disk
			FROM pool_vms WHERE state = 'ready' GROUP BY node_id)
		SELECT `+nodeCols+`, COALESCE(pr_vcpus, 0), COALESCE(pr_memory, 0), COALESCE(pr_disk, 0)
		FROM nodes LEFT JOIN pr ON pr_node = id
		WHERE last_seen_at >= $4
		  AND total_vcpus - reserved_vcpus + COALESCE(pr_vcpus, 0) >= $1
		  AND total_memory_mib - reserved_memory_mib + COALESCE(pr_memory, 0) >= $2
		  AND total_disk_gib - reserved_disk_gib + COALESCE(pr_disk, 0) >= $3
		ORDER BY total_vcpus - reserved_vcpus DESC, id`,
		need.VCPUs, need.MemoryMiB, need.DiskGiB, cutoff)
	if err != nil {
		return nil, fmtError("list nodes with pool room", err)
	}
	nodes, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Node, error) {
		var room Resources
		n, err := scanNode(withExtra{r, []any{&room.VCPUs, &room.MemoryMiB, &room.DiskGiB}})
		n.PoolReady = room
		return n, err
	})
	if err != nil {
		return nil, fmtError("list nodes with pool room", err)
	}
	return nodes, nil
}

// withExtra scans the columns of a row that follow the ones the wrapped
// scanner's caller asks for into extra.
type withExtra struct {
	row   scanner
	extra []any
}

// Scan scans dest, then extra.
func (w withExtra) Scan(dest ...any) error {
	return w.row.Scan(append(dest, w.extra...)...)
}

// ReserveCapacity atomically adds add to nodeID's reservation counters,
// refusing with [ErrNoCapacity] when the totals would be exceeded. It is
// safe under concurrency: the row update serializes competing reservations.
func (s *Store) ReserveCapacity(ctx context.Context, nodeID string, add Resources) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE nodes SET
			reserved_vcpus = reserved_vcpus + $2,
			reserved_memory_mib = reserved_memory_mib + $3,
			reserved_disk_gib = reserved_disk_gib + $4,
			updated_at = now()
		WHERE id = $1
		  AND reserved_vcpus + $2 <= total_vcpus
		  AND reserved_memory_mib + $3 <= total_memory_mib
		  AND reserved_disk_gib + $4 <= total_disk_gib`,
		nodeID, add.VCPUs, add.MemoryMiB, add.DiskGiB)
	if err != nil {
		return fmtError("reserve capacity", err)
	}
	if tag.RowsAffected() == 0 {
		// Either the node is unknown or it is full; callers treat both
		// as placement failure.
		return ErrNoCapacity
	}
	return nil
}

// ReleaseCapacity subtracts sub from nodeID's reservation counters,
// clamping at zero so a release is never lost to a missing or rebuilt node.
// Prefer [Store.ReleaseSandboxReservation] for sandbox-owned reservations:
// it releases exactly once and cannot double-free.
func (s *Store) ReleaseCapacity(ctx context.Context, nodeID string, sub Resources) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE nodes SET
			reserved_vcpus = GREATEST(reserved_vcpus - $2, 0),
			reserved_memory_mib = GREATEST(reserved_memory_mib - $3, 0),
			reserved_disk_gib = GREATEST(reserved_disk_gib - $4, 0),
			updated_at = now()
		WHERE id = $1`,
		nodeID, sub.VCPUs, sub.MemoryMiB, sub.DiskGiB)
	if err != nil {
		return fmtError("release capacity", err)
	}
	return nil
}

// ReleaseSandboxReservation returns one sandbox's reservation to its node
// exactly once: in a single transaction it locks the sandbox row, subtracts
// the stored reservation counters from the node and zeroes them on the
// sandbox row, so failure-cleanup and repeated job delivery can never
// double-release. The sandbox must exist and belong to owner; a second call
// finds zeroed counters and does nothing. It applies to live and deleted
// sandboxes alike.
func (s *Store) ReleaseSandboxReservation(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	return s.runTx(ctx, "release sandbox reservation", func(ctx context.Context, tx pgx.Tx) error {
		var (
			nodeID     *string
			vcpus, mem int64
			disk       int64
		)
		err := tx.QueryRow(ctx, `
			SELECT node_id, reserved_vcpus, reserved_memory_mib, reserved_disk_gib
			FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR UPDATE`,
			sandboxID, owner).Scan(&nodeID, &vcpus, &mem, &disk)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("release reservation select", err)
		}
		if vcpus == 0 && mem == 0 && disk == 0 {
			return nil // already released
		}
		if nodeID != nil {
			if _, err := tx.Exec(ctx, `
				UPDATE nodes SET
					reserved_vcpus = GREATEST(reserved_vcpus - $2, 0),
					reserved_memory_mib = GREATEST(reserved_memory_mib - $3, 0),
					reserved_disk_gib = GREATEST(reserved_disk_gib - $4, 0),
					updated_at = now()
				WHERE id = $1`, *nodeID, vcpus, mem, disk); err != nil {
				return fmtError("release reservation node", err)
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandboxes SET reserved_vcpus = 0, reserved_memory_mib = 0,
				reserved_disk_gib = 0, updated_at = now()
			WHERE id = $1`, sandboxID); err != nil {
			return fmtError("release reservation clear", err)
		}
		return nil
	})
}

// MarkNodeObjectStore records whether nodeID has a usable object store. A
// manifest restore refused with FAILED_PRECONDITION on a node that has the
// manifest's image marks it false; a later successful SnapshotVM or manifest
// restore marks it true again. objstore_checked_at moves only when the flag
// changes, so the success path can call this on every snapshot cheaply. An
// unknown node answers [ErrNotFound].
func (s *Store) MarkNodeObjectStore(ctx context.Context, nodeID string, ok bool) error {
	var exists bool
	err := s.pool.QueryRow(ctx, `
		WITH changed AS (
			UPDATE nodes SET objstore_ok = $2, objstore_checked_at = now(), updated_at = now()
			WHERE id = $1 AND objstore_ok IS DISTINCT FROM $2
			RETURNING id)
		SELECT EXISTS (SELECT 1 FROM changed) OR EXISTS (SELECT 1 FROM nodes WHERE id = $1)`,
		nodeID, ok).Scan(&exists)
	if err != nil {
		return fmtError("mark node object store", err)
	}
	if !exists {
		return ErrNotFound
	}
	return nil
}
