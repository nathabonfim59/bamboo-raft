package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	// maxCommandProcessID is the last process id: they are uint32 on the wire.
	maxCommandProcessID = 1<<32 - 1
	// copiedCommandIDFloor is below every id a copy begins with and above what
	// a counter that started at 1 reaches. A copy's counter below it has not
	// jumped yet, one at or above it has, whatever the clock says by then.
	copiedCommandIDFloor = 1_000_000_000
	// maxCommandSources bounds the walk from a copy to the sandboxes its disk
	// came through.
	maxCommandSources = 64
)

// nextCommandIDTx takes the next process id of sbx, whose row the caller holds
// locked: 1 for the first command of a sandbox with a disk of its own, then one
// more each time. At the uint32 maximum the counter stays put and the answer is
// [ErrCommandIDExhausted].
//
// A copy (a fork, or a sandbox created from a snapshot) does not begin at 1. Its
// disk holds the source's process records, and StartProcess returns the record
// of an id it knows instead of starting anything. So the copy's counter jumps
// once, at its first command, to the unix time, or to one above the source's
// last id if that is higher (the source is a copy itself and started more
// commands than seconds went by). Copies made before this rule jump at their
// next command.
//
// What is left: a source that was ahead of the clock and whose counter can no
// longer be read. Its copies begin at the clock, on ids the source used.
//
// The source may be another account's (a share code). Its last id is used here
// only and must not reach a log, an error or an answer.
func nextCommandIDTx(ctx context.Context, tx pgx.Tx, sbx Sandbox) (uint32, error) {
	first := int64(1)
	if sbx.FromManifestKey != "" || sbx.FromSnapshotID != "" {
		var now, last int64
		if err := tx.QueryRow(ctx, `
			SELECT floor(extract(epoch FROM now()))::bigint,
				COALESCE((SELECT last_process_id FROM command_process_counters WHERE sandbox_id = $1), 0)`,
			sbx.ID).Scan(&now, &last); err != nil {
			return 0, fmtError("read command process id", err)
		}
		if last < copiedCommandIDFloor {
			used, err := sourceCommandIDTx(ctx, tx, sbx.FromManifestKey, sbx.FromSnapshotID)
			if err != nil {
				return 0, err
			}
			first = max(now, used+1, copiedCommandIDFloor)
		}
	}
	if first > maxCommandProcessID {
		return 0, ErrCommandIDExhausted
	}
	// At the maximum the conflict update matches no row.
	var id int64
	err := tx.QueryRow(ctx, `
		INSERT INTO command_process_counters (sandbox_id, last_process_id)
		VALUES ($1, $2)
		ON CONFLICT (sandbox_id) DO UPDATE
			SET last_process_id = greatest(command_process_counters.last_process_id + 1, $2)
			WHERE command_process_counters.last_process_id < $3
		RETURNING last_process_id`, sbx.ID, first, int64(maxCommandProcessID)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrCommandIDExhausted
	}
	if err != nil {
		return 0, fmtError("allocate command process id", err)
	}
	return uint32(id), nil
}

// sourceCommandIDTx returns the highest process id that can be on a disk copied
// from the generation fromManifest or the node-local save fromSnapshot, as far
// as counters tell; 0 when none can be read. The source's row and counter
// outlive its deletion. A source that is a copy and has not jumped itself (it
// may have run nothing) still has the processes of its own source on the disk,
// so the walk goes on until a counter that jumped or a disk that is no copy.
func sourceCommandIDTx(ctx context.Context, tx pgx.Tx, fromManifest, fromSnapshot string) (int64, error) {
	var highest int64
	for range maxCommandSources {
		// Both lookups use a unique index: a manifest key names the chain and
		// the number of its generation.
		query, args := `SELECT sandbox_id FROM saved_snapshots WHERE artifact_id = $1`, []any{fromSnapshot}
		if fromManifest != "" {
			chain, generation, err := snapformat.ParseManifestKey(fromManifest)
			if err != nil {
				return highest, nil // names no generation of ours: nothing to read
			}
			query = `SELECT sandbox_id FROM snapshots WHERE chain_id = $1::uuid AND generation = $2`
			args = []any{chain, int64(generation)}
		}
		var last int64
		err := tx.QueryRow(ctx, `
			SELECT s.from_manifest_key, s.from_snapshot_id, COALESCE(c.last_process_id, 0)
			FROM sandboxes s LEFT JOIN command_process_counters c ON c.sandbox_id = s.id
			WHERE s.id = (`+query+`)`, args...).Scan(&fromManifest, &fromSnapshot, &last)
		if errors.Is(err, pgx.ErrNoRows) {
			return highest, nil
		}
		if err != nil {
			return 0, fmtError("read the copied disk's process ids", err)
		}
		highest = max(highest, last)
		if last >= copiedCommandIDFloor || fromManifest == "" && fromSnapshot == "" {
			return highest, nil
		}
	}
	return highest, nil
}
