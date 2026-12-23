package db

// Process samples (migration 00027): the last sample of each sandbox that a
// node reported, the claim of a node's poll round, and the expiry. A sample
// comes from inside a VM, which is not trusted; the poller cleans it before it
// reaches this file, and the schema checks bound it again.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"uuid"
)

// Limits of a stored sample (the schema checks the same).
const (
	// ProcessSampleKeep is how long the last sample of a sandbox is kept and
	// shown.
	ProcessSampleKeep = 7 * 24 * time.Hour
	// ProcessSampleStale is how long ago, by the database's clock, a sample must
	// have been stored for one of the same node with an older time to replace it:
	// the node's clock was set back, and without this its samples would be dropped
	// until it catches up. It is three poll intervals (30 s each). One poll, from
	// its claim to its write, ends within two, so an older sample that a healthy
	// node sent late arrives before a newer stored one is that old. And a row that
	// a healthy node refreshes every interval gets there only after three rounds
	// without a sample.
	ProcessSampleStale = 90 * time.Second
	// MaxSampleProcesses is the most processes a sample holds.
	MaxSampleProcesses = 12
	// DefaultProcessSampleBatch is how many expired samples one delete removes.
	DefaultProcessSampleBatch = 1000
)

// SampleProcess is one process of a stored sample: only what the stored list of
// the API shows. The command line is cut at 120 characters and may hold a
// secret.
type SampleProcess struct {
	PID         int32   `json:"pid"`
	CPUPercent  float64 `json:"cpu"`
	MemoryBytes int64   `json:"mem"`
	Command     string  `json:"cmd"`
}

// ProcessSample is the last sample of one sandbox.
type ProcessSample struct {
	SandboxID string
	// OwnerID is read from the sandbox by the write, never given.
	OwnerID uuid.UUID
	// NodeID is the node that answered. SampledAt is that node's clock.
	NodeID    string
	SampledAt time.Time

	ProcessesTotal int
	// Processes are the busiest, at most [MaxSampleProcesses].
	Processes []SampleProcess

	// The gauges of the sample.
	VCPUs             int
	CPUPercent        float64
	MemoryUsedBytes   int64
	MemoryTotalBytes  int64
	DiskUsedBytes     int64
	DiskTotalBytes    int64
	IOPressurePercent float64
}

// ClaimProcessPoll takes the node's poll round for this server: it succeeds
// when the last claim is older than interval (database time), so of several
// servers one polls a round. It reports false when the round is taken. An
// unknown node answers [ErrNotFound]. A claim that is taken and then fails
// (the node does not answer) costs that node one round, which is fine.
func (s *Store) ClaimProcessPoll(ctx context.Context, nodeID string, interval time.Duration) (bool, error) {
	if interval <= 0 {
		return false, fmt.Errorf("db: process poll interval %v is not positive", interval)
	}
	var at time.Time
	err := s.pool.QueryRow(ctx, `
		INSERT INTO node_process_polls (node_id, claimed_at) VALUES ($1, now())
		ON CONFLICT (node_id) DO UPDATE SET claimed_at = now()
			WHERE node_process_polls.claimed_at <= now() - $2 * interval '1 second'
		RETURNING claimed_at`, nodeID, interval.Seconds()).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" {
		return false, ErrNotFound
	}
	if err != nil {
		return false, fmtError("claim process poll", err)
	}
	return true, nil
}

// MonitoredSandboxes returns which of ids are sandboxes on nodeID that are not
// deleted and have monitoring on: the ones a sample may be looked at for. It
// reads nothing else about the others.
func (s *Store) MonitoredSandboxes(ctx context.Context, nodeID string, ids []string) (map[string]struct{}, error) {
	if len(ids) == 0 {
		return map[string]struct{}{}, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM sandboxes
		WHERE id = ANY ($1) AND node_id = $2 AND monitoring AND deleted_at IS NULL`, ids, nodeID)
	if err != nil {
		return nil, fmtError("read monitored sandboxes", err)
	}
	defer rows.Close()
	out := make(map[string]struct{}, len(ids))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmtError("scan monitored sandbox", err)
		}
		out[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read monitored sandboxes", err)
	}
	return out, nil
}

// StoreProcessSamples writes the samples nodeID reported in one statement and
// returns the ones the database accepted, with their owner: the one place that
// decides what counts as accepted.
//
// A sample is stored only when its sandbox is not deleted, has monitoring on
// (checked here, in the statement, not before) and its row names nodeID. A
// sample of a sandbox that already has one replaces it when it comes from
// another node (the clocks of two nodes differ, so after a move the newer time
// of the old node proves nothing) or is newer than the stored one from the same
// node. It also replaces one that was stored [ProcessSampleStale] ago or longer
// and has another time: then the node's clock went back. Two samples of one
// sandbox in a call: the newer wins.
//
// The statement takes the sandbox rows FOR NO KEY UPDATE, as AppendSegment
// does: a deletion's UPDATE of deleted_at waits for it or it waits for the
// deletion and then sees the row deleted and writes nothing. Without the lock a
// statement that began before the deletion committed could write a sample
// after it, which the deletion's records step would never see. The wait is
// bounded by the lock timeout.
//
// The rows are written in the order of their sandbox ids. Two servers can write
// the samples of one node at once (a late poll and the next one), and in different
// orders they would wait for each other's rows: PostgreSQL ends one of the two
// statements, and its round is lost.
func (s *Store) StoreProcessSamples(ctx context.Context, nodeID string, samples []ProcessSample) ([]ProcessSample, error) {
	newest := make(map[string]ProcessSample, len(samples))
	for _, sample := range samples {
		if have, ok := newest[sample.SandboxID]; !ok || sample.SampledAt.After(have.SampledAt) {
			newest[sample.SandboxID] = sample
		}
	}
	if len(newest) == 0 {
		return nil, nil
	}
	n := len(newest)
	cols := struct {
		id, processes                          []string
		sampledAt                              []time.Time
		total, vcpus                           []int32
		cpu, ioPressure                        []float64
		memUsed, memTotal, diskUsed, diskTotal []int64
	}{
		id: make([]string, 0, n), processes: make([]string, 0, n), sampledAt: make([]time.Time, 0, n),
		total: make([]int32, 0, n), vcpus: make([]int32, 0, n),
		cpu: make([]float64, 0, n), ioPressure: make([]float64, 0, n),
		memUsed: make([]int64, 0, n), memTotal: make([]int64, 0, n),
		diskUsed: make([]int64, 0, n), diskTotal: make([]int64, 0, n),
	}
	for _, id := range slices.Sorted(maps.Keys(newest)) {
		sample := newest[id]
		list := sample.Processes
		if list == nil {
			list = []SampleProcess{}
		}
		raw, err := jsonMarshal(list)
		if err != nil {
			return nil, err
		}
		cols.id = append(cols.id, sample.SandboxID)
		cols.sampledAt = append(cols.sampledAt, sample.SampledAt)
		// The poller bounds these; the clamp keeps a wrong value from wrapping
		// into a valid one.
		cols.total = append(cols.total, int32(max(0, min(sample.ProcessesTotal, math.MaxInt32))))
		cols.vcpus = append(cols.vcpus, int32(max(0, min(sample.VCPUs, math.MaxInt32))))
		cols.processes = append(cols.processes, string(raw))
		cols.cpu = append(cols.cpu, sample.CPUPercent)
		cols.ioPressure = append(cols.ioPressure, sample.IOPressurePercent)
		cols.memUsed = append(cols.memUsed, sample.MemoryUsedBytes)
		cols.memTotal = append(cols.memTotal, sample.MemoryTotalBytes)
		cols.diskUsed = append(cols.diskUsed, sample.DiskUsedBytes)
		cols.diskTotal = append(cols.diskTotal, sample.DiskTotalBytes)
	}
	var stored []ProcessSample
	err := s.runTx(ctx, "store process samples", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var err error
		stored, err = storeProcessSamplesTx(ctx, tx, nodeID, newest, cols.id, cols.sampledAt, cols.total, cols.processes,
			cols.vcpus, cols.cpu, cols.memUsed, cols.memTotal, cols.diskUsed, cols.diskTotal, cols.ioPressure)
		return err
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(stored, func(a, b ProcessSample) int { return strings.Compare(a.SandboxID, b.SandboxID) })
	return stored, nil
}

// storeProcessSamplesTx is the statement of [Store.StoreProcessSamples].
func storeProcessSamplesTx(ctx context.Context, tx pgx.Tx, nodeID string, newest map[string]ProcessSample,
	ids []string, sampledAt []time.Time, total []int32, processes []string, vcpus []int32, cpu []float64,
	memUsed, memTotal, diskUsed, diskTotal []int64, ioPressure []float64) ([]ProcessSample, error) {
	rows, err := tx.Query(ctx, `
		INSERT INTO process_samples (sandbox_id, owner_id, node_id, sampled_at, processes_total, processes, vcpus,
			cpu_percent, memory_used_bytes, memory_total_bytes, disk_used_bytes, disk_total_bytes, io_pressure_percent)
		SELECT i.id, s.owner_id, $1::text, i.sampled_at, i.total, i.processes::jsonb, i.vcpus,
			i.cpu, i.mem_used, i.mem_total, i.disk_used, i.disk_total, i.io_pressure
		FROM unnest($2::text[], $3::timestamptz[], $4::int[], $5::text[], $6::int[],
			$7::float8[], $8::bigint[], $9::bigint[], $10::bigint[], $11::bigint[], $12::float8[])
			AS i(id, sampled_at, total, processes, vcpus, cpu, mem_used, mem_total, disk_used, disk_total, io_pressure)
		JOIN sandboxes s ON s.id = i.id
		WHERE s.deleted_at IS NULL AND s.monitoring AND s.node_id = $1::text
		ORDER BY i.id
		FOR NO KEY UPDATE OF s
		ON CONFLICT (sandbox_id) DO UPDATE SET
			owner_id = EXCLUDED.owner_id, node_id = EXCLUDED.node_id, sampled_at = EXCLUDED.sampled_at,
			processes_total = EXCLUDED.processes_total, processes = EXCLUDED.processes, vcpus = EXCLUDED.vcpus,
			cpu_percent = EXCLUDED.cpu_percent, memory_used_bytes = EXCLUDED.memory_used_bytes,
			memory_total_bytes = EXCLUDED.memory_total_bytes, disk_used_bytes = EXCLUDED.disk_used_bytes,
			disk_total_bytes = EXCLUDED.disk_total_bytes, io_pressure_percent = EXCLUDED.io_pressure_percent,
			stored_at = now()
		WHERE process_samples.node_id <> EXCLUDED.node_id OR process_samples.sampled_at < EXCLUDED.sampled_at
			OR (process_samples.stored_at <= now() - $13 * interval '1 second'
				AND process_samples.sampled_at <> EXCLUDED.sampled_at)
		RETURNING sandbox_id, owner_id`,
		nodeID, ids, sampledAt, total, processes, vcpus, cpu,
		memUsed, memTotal, diskUsed, diskTotal, ioPressure, ProcessSampleStale.Seconds())
	if err != nil {
		return nil, fmtError("store process samples", err)
	}
	defer rows.Close()
	var stored []ProcessSample
	for rows.Next() {
		var (
			sandboxID string
			owner     uuid.UUID
		)
		if err := rows.Scan(&sandboxID, &owner); err != nil {
			return nil, fmtError("scan stored process sample", err)
		}
		sample := newest[sandboxID]
		sample.OwnerID = owner
		stored = append(stored, sample)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("store process samples", err)
	}
	return stored, nil
}

// LastProcessSample returns the sandbox's last sample when it was taken at or
// after notBefore. No sample, one that is older and a sandbox that is not the
// owner's answer [ErrNotFound]. It does not look at the sandbox row: the caller
// has checked it.
func (s *Store) LastProcessSample(ctx context.Context, owner uuid.UUID, sandboxID string, notBefore time.Time) (ProcessSample, error) {
	if owner == uuid.Nil() {
		return ProcessSample{}, ErrNoOwner
	}
	var (
		out ProcessSample
		raw []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT sandbox_id, owner_id, node_id, sampled_at, processes_total, processes, vcpus, cpu_percent,
			memory_used_bytes, memory_total_bytes, disk_used_bytes, disk_total_bytes, io_pressure_percent
		FROM process_samples
		WHERE sandbox_id = $1 AND owner_id = $2 AND sampled_at >= $3`, sandboxID, owner, notBefore).Scan(
		&out.SandboxID, &out.OwnerID, &out.NodeID, &out.SampledAt, &out.ProcessesTotal, &raw, &out.VCPUs,
		&out.CPUPercent, &out.MemoryUsedBytes, &out.MemoryTotalBytes, &out.DiskUsedBytes, &out.DiskTotalBytes,
		&out.IOPressurePercent)
	if errors.Is(err, pgx.ErrNoRows) {
		return ProcessSample{}, ErrNotFound
	}
	if err != nil {
		return ProcessSample{}, fmtError("read process sample", err)
	}
	if err := jsonUnmarshal(raw, &out.Processes); err != nil {
		return ProcessSample{}, err
	}
	return out, nil
}

// DeleteExpiredProcessSamples removes the samples taken before cutoff, batch at
// a time, and returns how many it removed. It is safe to run from several
// servers at once.
func (s *Store) DeleteExpiredProcessSamples(ctx context.Context, cutoff time.Time, batch int) (int64, error) {
	if batch <= 0 {
		batch = DefaultProcessSampleBatch
	}
	var total int64
	for {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		tag, err := s.pool.Exec(ctx, `
			DELETE FROM process_samples WHERE sandbox_id IN (
				SELECT sandbox_id FROM process_samples WHERE sampled_at < $1
				ORDER BY sampled_at LIMIT $2 FOR UPDATE SKIP LOCKED)`, cutoff, batch)
		if err != nil {
			return total, fmtError("delete expired process samples", err)
		}
		total += tag.RowsAffected()
		if tag.RowsAffected() < int64(batch) {
			return total, nil
		}
	}
}

// CommandIDsOf returns which of commandIDs are command records of the owner's
// sandbox, in one query. The ids come from a node, which only knows ids it was
// given for its own sandboxes; this keeps a wrong one out of an answer.
func (s *Store) CommandIDsOf(ctx context.Context, owner uuid.UUID, sandboxID string, commandIDs []string) (map[string]struct{}, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	out := make(map[string]struct{}, len(commandIDs))
	if len(commandIDs) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM command_records
		WHERE sandbox_id = $1 AND owner_id = $2 AND id = ANY ($3)`, sandboxID, owner, commandIDs)
	if err != nil {
		return nil, fmtError("read command ids", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmtError("scan command id", err)
		}
		out[id] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read command ids", err)
	}
	return out, nil
}
