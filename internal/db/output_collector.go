package db

// What the output collector (internal/cmdlog/collector) reads and locks next
// to AppendSegment and FinishOutput: the state of a command it only knows by
// the node's ids, the spool page by page, which stored objects have a row, and
// the locks that keep the mover and the sweep to one instance.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// OutputCommandState is what the store knows of a captured command's output.
type OutputCommandState struct {
	// OwnerID is the account the sandbox belongs to.
	OwnerID uuid.UUID
	// StoredStdout and StoredStderr are where the next segment of each stream
	// must start.
	StoredStdout int64
	StoredStderr int64
	// Complete: FinishOutput was done; no segment is taken any more.
	Complete bool
	// HasGap: at least one segment is a gap, of any reason.
	HasGap bool
}

// OutputCommand reads the output state of one command by the ids a node
// reports. It has no owner parameter because the caller is the collector,
// which learns the owner here; API handlers use [Store.CommandByID]. Whatever
// [Store.AppendSegment] would refuse (an unknown or deleted sandbox, an
// unknown command, one of another sandbox, one that is not captured) answers
// [ErrOutputRefused]. It takes no lock.
func (s *Store) OutputCommand(ctx context.Context, sandboxID, commandID string) (OutputCommandState, error) {
	var st OutputCommandState
	err := s.pool.QueryRow(ctx, `
		SELECT r.owner_id, r.stored_stdout, r.stored_stderr,
		       r.output_complete_at IS NOT NULL,
		       EXISTS (SELECT 1 FROM command_output_segments g
		               WHERE g.command_id = r.id AND g.kind = 'gap')
		FROM command_records r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.id = $1 AND r.sandbox_id = $2 AND r.captured
			AND s.deleted_at IS NULL`, commandID, sandboxID).
		Scan(&st.OwnerID, &st.StoredStdout, &st.StoredStderr, &st.Complete, &st.HasGap)
	if errors.Is(err, pgx.ErrNoRows) {
		return OutputCommandState{}, ErrOutputRefused
	}
	if err != nil {
		return OutputCommandState{}, fmtError("read output state", err)
	}
	return st, nil
}

// SpoolCursor is the position of a spooled segment in the mover's order,
// oldest first.
type SpoolCursor struct {
	CreatedAt time.Time
	CommandID string
	Stream    OutputStream
	Start     int64
}

// SpooledAfter returns up to limit spooled segments after the cursor, oldest
// first, with their data; nil starts at the oldest. It is
// [Store.SpooledSegments] with a position, so that a segment that can't be
// uploaded does not hide the ones behind it. Every segment can hold
// outsegment.MaxEncoded bytes, so limit is clamped to 1..16 (0: 4).
func (s *Store) SpooledAfter(ctx context.Context, after *SpoolCursor, limit int) ([]OutputSegment, error) {
	var (
		at     *time.Time
		cmd    string
		stream int16
		start  int64
	)
	if after != nil {
		at, cmd, stream, start = &after.CreatedAt, after.CommandID, int16(after.Stream), after.Start
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+segmentCols+` FROM command_output_segments
		WHERE spooled
			AND ($1::timestamptz IS NULL
			     OR (created_at, command_id, stream, start_offset) > ($1, $2, $3, $4))
		ORDER BY created_at, command_id, stream, start_offset
		LIMIT $5`, at, cmd, stream, start, clamp(limit, 1, 16, 4))
	if err != nil {
		return nil, fmtError("read spool", err)
	}
	defer rows.Close()
	var out []OutputSegment
	for rows.Next() {
		seg, err := scanSegment(rows)
		if err != nil {
			return nil, fmtError("scan spool", err)
		}
		out = append(out, seg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read spool", err)
	}
	return out, nil
}

// OutputObject names a stored output object and the segment its key claims.
type OutputObject struct {
	Key       string
	CommandID string
	Stream    OutputStream
	Start     int64
}

// StoredOutputObjects returns the keys among objs that their segment's row
// names. A key that is missing from the answer has no row: the caller may
// delete the object when it is old enough. An error says nothing about any of
// them.
func (s *Store) StoredOutputObjects(ctx context.Context, objs []OutputObject) (map[string]bool, error) {
	stored := make(map[string]bool, len(objs))
	if len(objs) == 0 {
		return stored, nil
	}
	var (
		keys     = make([]string, len(objs))
		commands = make([]string, len(objs))
		streams  = make([]int16, len(objs))
		starts   = make([]int64, len(objs))
	)
	for i, o := range objs {
		keys[i], commands[i], streams[i], starts[i] = o.Key, o.CommandID, int16(o.Stream), o.Start
	}
	rows, err := s.pool.Query(ctx, `
		SELECT g.object_key
		FROM unnest($1::text[], $2::text[], $3::smallint[], $4::bigint[])
			AS q (object_key, command_id, stream, start_offset)
		JOIN command_output_segments g USING (command_id, stream, start_offset, object_key)`,
		keys, commands, streams, starts)
	if err != nil {
		return nil, fmtError("check output objects", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, fmtError("scan output object", err)
		}
		stored[key] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("check output objects", err)
	}
	return stored, nil
}

// OutputJob is a piece of output upkeep that one instance does at a time.
type OutputJob string

const (
	// OutputMover uploads spooled segments.
	OutputMover OutputJob = "mover"
	// OutputSweep deletes objects that have no row.
	OutputSweep OutputJob = "sweep"
	// OutputRetention deletes command records past their retention, with
	// their segments.
	OutputRetention OutputJob = "retention"
	// OutputAgentRetention sweeps the tool results of idle sandboxes' agent
	// events and erases the agent rows of sandboxes whose data expired.
	OutputAgentRetention OutputJob = "agent-retention"
)

// outputJobLockKey is the advisory lock of one job ($1). The schema is part of
// it, so installs sharing a database do not block each other.
const outputJobLockKey = `hashtextextended('bbraft-output:' || current_schema() || ':' || $1, 0)`

// OutputLockJobs returns every OutputJob. One process can hold the locks of all
// of them at once, each on a connection of its own.
func OutputLockJobs() []OutputJob {
	return []OutputJob{OutputMover, OutputSweep, OutputRetention, OutputAgentRetention}
}

// TryLockOutputJob makes the caller the only one doing job, without waiting:
// locked is false when another process already is. The lock is a session
// advisory lock on a dedicated connection, so it also ends if this process
// dies. release must be called when locked is true.
func (s *Store) TryLockOutputJob(ctx context.Context, job OutputJob) (release func(), locked bool, err error) {
	if !slices.Contains(OutputLockJobs(), job) {
		return nil, false, fmt.Errorf("db: unknown output job %q", job)
	}
	conn, err := pgx.ConnectConfig(ctx, s.pool.Config().ConnConfig)
	if err != nil {
		// Not wrapped: connection errors can echo the connection string.
		return nil, false, errors.New("db: output job lock: connect failed")
	}
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(`+outputJobLockKey+`)`, string(job)).Scan(&locked); err != nil {
		closeConn(conn)
		return nil, false, fmtError("output job lock", err)
	}
	if !locked {
		closeConn(conn)
		return nil, false, nil
	}
	return func() {
		// Unlock explicitly: closing returns before the server has ended the
		// session, and the next holder must not find the lock still held.
		ctx, cancel := context.WithTimeout(context.Background(), listenerCloseTimeout)
		defer cancel()
		_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock(`+outputJobLockKey+`)`, string(job)) // closing the connection releases it too
		closeConn(conn)
	}, true, nil
}
