package db

// Stored command output (Phase 4). A captured command's bytes live as
// immutable segments indexed by (command, stream, start offset); the row of
// the command says how far each stream is stored, which is also the offset the
// next segment must start at. The node delivers at least once and two
// collectors may overlap, so the store itself refuses what does not continue
// at its stored offset: that compare-and-set is what makes a re-delivery or a
// second writer harmless.
//
// Every write locks the sandbox row FOR NO KEY UPDATE first and the command
// row second, the order [Store.ObserveCommand] uses (it takes the sandbox FOR
// UPDATE). An accepted deletion updates the sandbox row, so it serializes
// with every append: once the deletion committed, no segment can be inserted
// for that sandbox.
//
// The sandbox lock is FOR NO KEY UPDATE and not FOR SHARE on purpose. A new
// FOR SHARE locker joins a share-locked row without queueing behind a waiting
// FOR UPDATE, so appenders that never pause would keep the resume, stop or
// deletion of their sandbox (which take FOR UPDATE) waiting for ever.
// FOR NO KEY UPDATE conflicts with FOR UPDATE and with itself, so appenders and
// those operations wait in the same queue and neither side starves: a waiting
// deletion gets its turn after the appends ahead of it, and appends that
// arrive later wait behind it. It still lets the key share locks of
// foreign-key checks (an insert that references the sandbox or its account)
// through, so it does not collide with the account-first order of the quota
// admissions. The price is that appends of one sandbox take turns.
//
// The transactions here wait at most [txLockTimeout] for a lock. SQLSTATE
// 55P03 comes back as the ordinary wrapped error and means nothing was
// written, try again.

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// OutputStream is one of a command's two output streams, as stored.
type OutputStream int16

const (
	// StreamStdout is the standard output.
	StreamStdout OutputStream = 1
	// StreamStderr is the standard error.
	StreamStderr OutputStream = 2
)

func (s OutputStream) valid() bool { return s == StreamStdout || s == StreamStderr }

// SegmentKind says whether a segment holds bytes or marks missing ones.
type SegmentKind string

const (
	// SegmentData holds bytes of the outsegment format.
	SegmentData SegmentKind = "data"
	// SegmentGap says a range was not kept; see [GapReason].
	SegmentGap SegmentKind = "gap"
)

// GapReason is why a gap exists.
type GapReason string

const (
	// GapNode: the node reported the gap itself.
	GapNode GapReason = "node"
	// GapBudget: the account's hourly budget was spent.
	GapBudget GapReason = "budget"
	// GapSpool: the spool was full for the account.
	GapSpool GapReason = "spool"
	// GapLost: the collector could not recover the range.
	GapLost GapReason = "lost"
)

func (r GapReason) valid() bool {
	switch r {
	case GapNode, GapBudget, GapSpool, GapLost:
		return true
	}
	return false
}

// Errors reported by the output store, returned unwrapped like the others.
var (
	// ErrOutputRefused means the store takes no output for this command: the
	// sandbox is deleted or unknown, the command is unknown, was not
	// captured, or belongs to another sandbox. The collector discards it.
	ErrOutputRefused = errors.New("db: output refused")

	// ErrOutputOffset means the segment does not start at the stream's stored
	// offset (or the command's output is already complete). The caller learns
	// the stored offset from the same call and carries on from there.
	ErrOutputOffset = errors.New("db: output offset mismatch")

	// ErrOutputBudget means the account's hourly output budget has no room
	// for the segment. Nothing was written; the caller appends a gap.
	ErrOutputBudget = errors.New("db: output hourly budget exhausted")

	// ErrSpoolCapped means the install's spool cannot take the segment.
	// Nothing was written and nothing is lost: the caller waits for room.
	ErrSpoolCapped = errors.New("db: output spool at its install cap")

	// ErrSpoolFull means the install's spool is more than half full and the
	// account is over its own cap. Nothing was written; the caller appends a
	// gap with reason spool.
	ErrSpoolFull = errors.New("db: output spool full for the account")

	// ErrInvalidOutput rejects a segment or an end that is malformed.
	ErrInvalidOutput = errors.New("db: invalid output segment")
)

// OutputSegment is one stored run of a stream. Inline is set for data kept in
// Postgres, ObjectKey for data kept in the object store; a gap has neither.
// OwnerID, SandboxID and CommandID are filled by the readers.
type OutputSegment struct {
	OwnerID      uuid.UUID
	SandboxID    string
	CommandID    string
	Stream       OutputStream
	Start        int64
	End          int64
	Kind         SegmentKind
	GapReason    GapReason
	ObjectKey    string
	Inline       []byte
	EncodedBytes int64
	Spooled      bool
	CreatedAt    time.Time
}

// OutputLimits are the limits an append is checked against, in encoded bytes.
// A negative HourlyBudget means no budget; zero allows nothing. The spool
// limits only matter for a spooled segment.
type OutputLimits struct {
	// HourlyBudget is the most encoded data one account may add per hour
	// (database time).
	HourlyBudget int64
	// SpoolInstallCap is the most the install may hold as spooled segments.
	SpoolInstallCap int64
	// SpoolAccountCap is the most one account may hold as spooled segments
	// once the install's spool is more than half full.
	SpoolAccountCap int64
}

// AppendSegmentParams is one segment of a captured command. The owner is the
// sandbox's. Fill Kind, then GapReason for a gap or exactly one of ObjectKey
// and Inline for data; EncodedBytes of inline data is its length (it may be
// left 0), of an object the size of the object. Spooled needs inline data.
type AppendSegmentParams struct {
	SandboxID string
	CommandID string
	Stream    OutputStream
	Start     int64
	End       int64
	Kind      SegmentKind
	GapReason GapReason
	ObjectKey string
	Inline    []byte
	// EncodedBytes is the stored size of the data (charged to the budget).
	EncodedBytes int64
	// Spooled marks inline data that waits for an object upload.
	Spooled bool
	Limits  OutputLimits
	// SinkWindow, when positive, asks whether the data may be shipped to the
	// optional log sink and, if so, records the sandbox's shipped-until bound
	// ahead of time ([Store.AppendSegmentShip]). 0: no sink for output.
	SinkWindow time.Duration
}

// validate checks the segment's own shape; the schema checks the same.
func (p *AppendSegmentParams) validate() error {
	if p.CommandID == "" || p.SandboxID == "" || !p.Stream.valid() ||
		p.Start < 0 || p.End <= p.Start {
		return ErrInvalidOutput
	}
	switch p.Kind {
	case SegmentGap:
		if !p.GapReason.valid() || p.ObjectKey != "" || p.Inline != nil ||
			p.EncodedBytes != 0 || p.Spooled {
			return ErrInvalidOutput
		}
	case SegmentData:
		if p.GapReason != "" || (p.ObjectKey == "") == (p.Inline == nil) {
			return ErrInvalidOutput
		}
		if p.Inline != nil {
			if p.EncodedBytes != 0 && p.EncodedBytes != int64(len(p.Inline)) {
				return ErrInvalidOutput
			}
			p.EncodedBytes = int64(len(p.Inline))
		}
		if p.EncodedBytes <= 0 || (p.Spooled && p.Inline == nil) {
			return ErrInvalidOutput
		}
	default:
		return ErrInvalidOutput
	}
	return nil
}

// advisory-lock key suffix that serializes spool admissions of one schema.
const spoolLockName = ":output_spool"

// AppendSegment stores one segment in one transaction and returns the
// stream's stored offset afterwards. It locks the sandbox row FOR NO KEY UPDATE
// (a deletion's UPDATE serializes with it and queues fairly behind it; see the
// file header for why not FOR SHARE), then the command row, and refuses
// with [ErrOutputRefused] when the sandbox is deleted or missing, the command
// is unknown or not captured, or it belongs to another sandbox. A segment that
// does not start at the stored offset answers [ErrOutputOffset] together with
// the stored offset; so does any segment once the command's output is
// complete. Data is then charged to the account's hourly budget
// ([ErrOutputBudget]) and, when spooled, to the spool ([ErrSpoolCapped],
// [ErrSpoolFull]):
//
//  1. install total + n over the install cap: ErrSpoolCapped;
//  2. install total + n over half the install cap and account total + n over
//     the account cap: ErrSpoolFull;
//  3. otherwise it is stored.
//
// So below half of the install cap one account may exceed its own cap. Over
// a limit nothing is written. A gap costs nothing. Concurrent appends cannot
// both pass a limit that has room for one: the budget row and an advisory lock
// for the spool serialize them. The wait for a lock is bounded by
// [txLockTimeout]: SQLSTATE 55P03 means nothing was written, try again.
func (s *Store) AppendSegment(ctx context.Context, p AppendSegmentParams) (int64, error) {
	res, err := s.AppendSegmentShip(ctx, p)
	return res.Stored, err
}

// AppendSegmentShip is [Store.AppendSegment] that also says, when
// p.SinkWindow is positive, whether the stored data may be copied to the log
// sink (see appendSinkTx). Its Stored and error are AppendSegment's.
func (s *Store) AppendSegmentShip(ctx context.Context, p AppendSegmentParams) (AppendResult, error) {
	if err := p.validate(); err != nil {
		return AppendResult{}, err
	}
	var (
		stored int64
		ship   SinkShip
	)
	err := s.runTx(ctx, "append output segment", func(ctx context.Context, tx pgx.Tx) error {
		ship = SinkShip{}
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		owner, cmd, err := lockOutputCommandTx(ctx, tx, p.SandboxID, p.CommandID)
		if err != nil {
			return err
		}
		stored = cmd.storedStdout
		if p.Stream == StreamStderr {
			stored = cmd.storedStderr
		}
		if cmd.complete || p.Start != stored {
			return ErrOutputOffset
		}
		if p.Kind == SegmentData {
			if err := chargeOutputBudgetTx(ctx, tx, owner, p.EncodedBytes, p.Limits.HourlyBudget); err != nil {
				return err
			}
			if p.Spooled {
				if err := chargeSpoolTx(ctx, tx, owner, p.EncodedBytes, p.Limits); err != nil {
					return err
				}
			}
		}
		var key, reason *string
		if p.ObjectKey != "" {
			key = &p.ObjectKey
		}
		if p.GapReason != "" {
			reason = new(string(p.GapReason))
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO command_output_segments (
				owner_id, sandbox_id, command_id, stream, start_offset, end_offset,
				kind, gap_reason, object_key, inline_data, encoded_bytes, spooled)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
			owner, p.SandboxID, p.CommandID, int16(p.Stream), p.Start, p.End,
			string(p.Kind), reason, key, p.Inline, p.EncodedBytes, p.Spooled); err != nil {
			return fmtError("insert output segment", err)
		}
		col := "stored_stdout"
		if p.Stream == StreamStderr {
			col = "stored_stderr"
		}
		if _, err := tx.Exec(ctx,
			`UPDATE command_records SET `+col+` = $2 WHERE id = $1`,
			p.CommandID, p.End); err != nil {
			return fmtError("advance stored output", err)
		}
		stored = p.End
		if p.Kind == SegmentData && p.SinkWindow > 0 {
			var err error
			if ship, err = s.appendSinkTx(ctx, tx, owner, p); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrOutputOffset) {
			return AppendResult{Stored: stored}, err
		}
		return AppendResult{}, err
	}
	return AppendResult{Stored: stored, Sink: ship}, nil
}

// outputCommandState is what a write needs to know of a locked command.
type outputCommandState struct {
	storedStdout, storedStderr int64
	complete                   bool
}

// lockOutputCommandTx takes the sandbox row FOR NO KEY UPDATE and the command
// row FOR UPDATE and returns the sandbox's owner and the command's output state.
// Anything that makes the command unfit for output answers [ErrOutputRefused].
func lockOutputCommandTx(ctx context.Context, tx pgx.Tx, sandboxID, commandID string) (uuid.UUID, outputCommandState, error) {
	var owner uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT owner_id FROM sandboxes
		WHERE id = $1 AND deleted_at IS NULL
		FOR NO KEY UPDATE`, sandboxID).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.UUID{}, outputCommandState{}, ErrOutputRefused
	}
	if err != nil {
		return uuid.UUID{}, outputCommandState{}, fmtError("lock output sandbox", err)
	}
	var (
		st       outputCommandState
		captured bool
		done     *time.Time
	)
	err = tx.QueryRow(ctx, `
		SELECT captured, stored_stdout, stored_stderr, output_complete_at
		FROM command_records
		WHERE id = $1 AND sandbox_id = $2 AND owner_id = $3
		FOR UPDATE`, commandID, sandboxID, owner).Scan(&captured, &st.storedStdout, &st.storedStderr, &done)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.UUID{}, outputCommandState{}, ErrOutputRefused
	}
	if err != nil {
		return uuid.UUID{}, outputCommandState{}, fmtError("lock output command", err)
	}
	if !captured {
		return uuid.UUID{}, outputCommandState{}, ErrOutputRefused
	}
	st.complete = done != nil
	return owner, st, nil
}

// chargeOutputBudgetTx adds n encoded bytes to the owner's usage of the
// current hour (database time) unless that would pass budget. The conflict
// update re-checks the limit on the latest row, so concurrent charges cannot
// both pass a budget with room for one.
func chargeOutputBudgetTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, n, budget int64) error {
	var total int64
	err := tx.QueryRow(ctx, `
		INSERT INTO output_usage (owner_id, hour, encoded_bytes)
		SELECT $1::uuid, date_trunc('hour', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC', $2::bigint
		WHERE $3::bigint < 0 OR $2::bigint <= $3::bigint
		ON CONFLICT (owner_id, hour) DO UPDATE
			SET encoded_bytes = output_usage.encoded_bytes + EXCLUDED.encoded_bytes
			WHERE $3::bigint < 0 OR output_usage.encoded_bytes + EXCLUDED.encoded_bytes <= $3::bigint
		RETURNING encoded_bytes`, owner, n, budget).Scan(&total)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOutputBudget
	}
	if err != nil {
		return fmtError("charge output budget", err)
	}
	return nil
}

// chargeSpoolTx admits n spooled bytes of owner or refuses; see AppendSegment
// for the rules. An advisory lock (per schema, held to the end of the
// transaction) serializes every spool admission of the install, so two
// accounts cannot both take the last room.
func chargeSpoolTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, n int64, lim OutputLimits) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || $1, 0))`,
		spoolLockName); err != nil {
		return fmtError("lock output spool", err)
	}
	var install, account int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(sum(encoded_bytes), 0)::bigint,
		       COALESCE(sum(encoded_bytes) FILTER (WHERE owner_id = $1), 0)::bigint
		FROM output_spool`, owner).Scan(&install, &account); err != nil {
		return fmtError("read output spool", err)
	}
	switch {
	case install+n > lim.SpoolInstallCap:
		return ErrSpoolCapped
	case 2*(install+n) > lim.SpoolInstallCap && account+n > lim.SpoolAccountCap:
		return ErrSpoolFull
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO output_spool (owner_id, encoded_bytes) VALUES ($1, $2)
		ON CONFLICT (owner_id) DO UPDATE
			SET encoded_bytes = output_spool.encoded_bytes + EXCLUDED.encoded_bytes`,
		owner, n); err != nil {
		return fmtError("charge output spool", err)
	}
	return nil
}

// FinishOutputParams is the end of a captured command's output.
type FinishOutputParams struct {
	SandboxID string
	CommandID string
	// NodeStatus is the node's exact status: exited, killed, stopped or lost
	// (cmdlog.NodeStatusName).
	NodeStatus string
	// Observation carries the final API status, exit, finish time, the total
	// sizes of both streams (StdoutBytes, StderrBytes) and Truncated; its
	// Status must be a final one.
	Observation CommandObservation
}

// FinishOutput records the end of a command's output: node_status, the final
// status with exit and finish time (merged like [Store.FinalizeCommand], so
// the first final status wins), the total sizes and truncation, and sets
// output_complete_at. It needs the stored offsets to equal the totals; else
// it answers [ErrOutputOffset] with the row as it is, and the caller keeps
// appending. It is idempotent: a second call changes nothing and returns the
// row. The refusals are those of [Store.AppendSegment], and so is the bounded
// wait for a lock: SQLSTATE 55P03 means nothing was written, try again.
func (s *Store) FinishOutput(ctx context.Context, p FinishOutputParams) (CommandRecord, error) {
	switch p.NodeStatus {
	case "exited", "killed", "stopped", "lost":
	default:
		return CommandRecord{}, ErrInvalidOutput
	}
	if err := p.Observation.validate(); err != nil {
		return CommandRecord{}, err
	}
	if p.Observation.Status == CommandRunning {
		return CommandRecord{}, ErrInvalidCommandStatus
	}
	var (
		rec       CommandRecord
		offsetErr bool
	)
	err := s.runTx(ctx, "finish command output", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		owner, _, err := lockOutputCommandTx(ctx, tx, p.SandboxID, p.CommandID)
		if err != nil {
			return err
		}
		cmd, err := scanCommandRecord(tx.QueryRow(ctx,
			`SELECT `+commandRecordCols+` FROM command_records WHERE id = $1`, p.CommandID))
		if err != nil {
			return fmtError("read output command", err)
		}
		if cmd.OutputCompleteAt != nil {
			rec = cmd
			return nil
		}
		if cmd.StoredStdout != p.Observation.StdoutBytes || cmd.StoredStderr != p.Observation.StderrBytes {
			rec, offsetErr = cmd, true
			return nil
		}
		if _, err = updateCommandObservedTx(ctx, tx, owner, p.SandboxID, cmd, p.Observation); err != nil {
			return err
		}
		rec, err = scanCommandRecord(tx.QueryRow(ctx, `
			UPDATE command_records
			SET node_status = $2, output_complete_at = now()
			WHERE id = $1
			RETURNING `+commandRecordCols, p.CommandID, p.NodeStatus))
		if err != nil {
			return fmtError("complete command output", err)
		}
		return nil
	})
	if err != nil {
		return CommandRecord{}, err
	}
	if offsetErr {
		return rec, ErrOutputOffset
	}
	return rec, nil
}

// CommandByID reads one command by owner, sandbox and command id, whatever
// its mode. An unknown or foreign command, or a deleted, foreign or unknown
// sandbox, answers [ErrNotFound]. It works while the sandbox is archived.
func (s *Store) CommandByID(ctx context.Context, owner uuid.UUID, sandboxID, commandID string) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	rec, err := scanCommandRecord(s.pool.QueryRow(ctx, `
		SELECT `+commandRecordColsQualified+` FROM command_records r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.owner_id = $1 AND r.sandbox_id = $2 AND r.id = $3
			AND s.deleted_at IS NULL`, owner, sandboxID, commandID))
	if err != nil {
		return CommandRecord{}, errNoRows("read command", err)
	}
	return rec, nil
}

// segmentCols are the columns every segment reader selects.
const segmentCols = `owner_id, sandbox_id, command_id, stream, start_offset,
	end_offset, kind, gap_reason, object_key, inline_data, encoded_bytes,
	spooled, created_at`

func scanSegment(row scanner) (OutputSegment, error) {
	var (
		seg    OutputSegment
		stream int16
		kind   string
		reason *string
		key    *string
	)
	err := row.Scan(&seg.OwnerID, &seg.SandboxID, &seg.CommandID, &stream,
		&seg.Start, &seg.End, &kind, &reason, &key, &seg.Inline,
		&seg.EncodedBytes, &seg.Spooled, &seg.CreatedAt)
	if err != nil {
		return OutputSegment{}, err
	}
	seg.Stream = OutputStream(stream)
	seg.Kind = SegmentKind(kind)
	if reason != nil {
		seg.GapReason = GapReason(*reason)
	}
	if key != nil {
		seg.ObjectKey = *key
	}
	return seg, nil
}

// SegmentsFrom returns up to limit segments of one stream of a command whose
// range reaches past offset (end > offset), in offset order: the segment that
// holds offset first, then the ones after it. limit is clamped to 1..1000
// (0: 100). before bounds the range from above: only segments that start
// before it are returned, so a reader that needs a few bytes does not load a
// batch of 4 MiB segments; before <= offset means no bound. An unknown or
// foreign command or sandbox answers [ErrNotFound]; a command without
// segments there answers an empty list.
func (s *Store) SegmentsFrom(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, stream OutputStream, offset, before int64, limit int) ([]OutputSegment, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	if !stream.valid() {
		return nil, ErrInvalidOutput
	}
	offset = max(offset, 0)
	if before <= offset {
		before = math.MaxInt64
	}
	if _, err := s.CommandByID(ctx, owner, sandboxID, commandID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+segmentCols+` FROM command_output_segments
		WHERE command_id = $1 AND stream = $2 AND end_offset > $3 AND start_offset < $4
		ORDER BY start_offset
		LIMIT $5`, commandID, int16(stream), offset, before, clamp(limit, 1, 1000, 100))
	if err != nil {
		return nil, fmtError("read output segments", err)
	}
	defer rows.Close()
	var out []OutputSegment
	for rows.Next() {
		seg, err := scanSegment(rows)
		if err != nil {
			return nil, fmtError("scan output segment", err)
		}
		out = append(out, seg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read output segments", err)
	}
	return out, nil
}

// HistoryCursor is the keyset position of a history page: the last row it
// returned. Rows are ordered newest first by (CreatedAt, ID), and CreatedAt
// never changes, so the cursor stays valid while rows are added.
type HistoryCursor struct {
	CreatedAt time.Time
	ID        string
}

// CommandHistoryParams selects one page of a sandbox's command history.
type CommandHistoryParams struct {
	SandboxID string
	// Modes limits the page to these modes; empty means all.
	Modes []CommandMode
	// Q, when set, keeps commands whose recorded text contains it, in any
	// case. It is a plain substring: %, _ and \ match themselves.
	Q string
	// Limit is clamped to 1..100 (0: 20).
	Limit int
	// After continues after the last row of the previous page.
	After *HistoryCursor
	// HidePrivate leaves out what ran while only the sandbox's creator could
	// use it ([CommandRecord.Private]).
	HidePrivate bool
	// MaxBytes bounds the free text of the page (see [HistoryPageMaxBytes]);
	// zero or negative means the default. Tests make it small.
	MaxBytes int
}

// HistoryPageMaxBytes is the most free text one page of the command history
// holds: the command, cwd, log paths, signal and node status of its rows, 1 MiB.
// A page ends early, with a cursor, when the next row would pass it; a page
// always holds at least one row, and a row is up to 64 KiB of command text plus
// 4 KiB of cwd, so the bound is met by every row.
const HistoryPageMaxBytes = 1 << 20

// historyTextBytes is the free text a row holds: what the bound of a page counts.
func historyTextBytes(r *CommandRecord) int {
	n := len(r.Command) + len(r.LogPath) + len(r.ErrLogPath) + len(r.NodeStatus)
	if r.Cwd != nil {
		n += len(*r.Cwd)
	}
	if r.Signal != nil {
		n += len(*r.Signal)
	}
	return n
}

// collectHistoryPage reads rows with next (ok is false at the end of the
// result) until limit rows are kept, or the free text of the kept rows would pass
// maxBytes (the first row is always kept), and returns the cursor of the last row
// kept when another row follows. The row that passes the bound is dropped at
// once, and next is not called again: the rest of the result is never decoded or
// held. (pgx streams a result one DataRow at a time; what the server has sent
// beyond that is read and discarded when the rows are closed, never kept.)
func collectHistoryPage(next func() (rec CommandRecord, ok bool, err error), limit, maxBytes int) ([]CommandRecord, *HistoryCursor, error) {
	var (
		out  []CommandRecord
		used int
	)
	for {
		rec, ok, err := next()
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return out, nil, nil
		}
		size := historyTextBytes(&rec)
		if len(out) >= limit || (len(out) > 0 && used+size > maxBytes) {
			last := out[len(out)-1]
			return out, &HistoryCursor{CreatedAt: last.CreatedAt, ID: last.CommandID}, nil
		}
		out = append(out, rec)
		used += size
	}
}

// CommandHistory returns one page of the sandbox's commands, newest first,
// and the cursor of the next page (nil on the last). Records that never left
// the starting state are not history and are never returned. An unknown,
// foreign or deleted sandbox answers [ErrNotFound].
func (s *Store) CommandHistory(ctx context.Context, owner uuid.UUID, p CommandHistoryParams) ([]CommandRecord, *HistoryCursor, error) {
	if owner == uuid.Nil() {
		return nil, nil, ErrNoOwner
	}
	if !storableText(p.Q) {
		return nil, nil, ErrInvalidCommand
	}
	var modes []string
	for _, m := range slices.Compact(slices.Sorted(slices.Values(p.Modes))) {
		if !m.valid() {
			return nil, nil, ErrInvalidCommandMode
		}
		modes = append(modes, string(m))
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM sandboxes
		               WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)`,
		p.SandboxID, owner).Scan(&exists); err != nil {
		return nil, nil, fmtError("history sandbox", err)
	}
	if !exists {
		return nil, nil, ErrNotFound
	}
	limit := clamp(p.Limit, 1, 100, 20)
	var (
		afterAt *time.Time
		afterID string
	)
	if p.After != nil {
		afterAt, afterID = &p.After.CreatedAt, p.After.ID
	}
	pattern := ""
	if p.Q != "" {
		pattern = "%" + escapeLike(p.Q) + "%"
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+commandRecordCols+` FROM command_records
		WHERE owner_id = $1 AND sandbox_id = $2 AND status <> 'starting'
			AND ($3::text[] IS NULL OR mode = ANY ($3))
			AND ($4::text = '' OR command ILIKE $4)
			AND ($5::timestamptz IS NULL OR (created_at, id) < ($5, $6))
			AND NOT ($8 AND private)
		ORDER BY created_at DESC, id DESC
		LIMIT $7`, owner, p.SandboxID, modes, pattern, afterAt, afterID, limit+1, p.HidePrivate)
	if err != nil {
		return nil, nil, fmtError("read command history", err)
	}
	defer rows.Close()
	maxBytes := p.MaxBytes
	if maxBytes <= 0 {
		maxBytes = HistoryPageMaxBytes
	}
	out, next, err := collectHistoryPage(func() (CommandRecord, bool, error) {
		if !rows.Next() {
			return CommandRecord{}, false, rows.Err()
		}
		rec, err := scanCommandRecord(rows)
		if err != nil {
			return CommandRecord{}, false, fmtError("scan command history", err)
		}
		return rec, true, nil
	}, limit, maxBytes)
	if err != nil {
		return nil, nil, fmtError("read command history", err)
	}
	return out, next, nil
}

// SpooledSegments returns up to limit spooled segments, oldest first, for the
// mover that uploads them. limit is clamped to 1..1000 (0: 100).
func (s *Store) SpooledSegments(ctx context.Context, limit int) ([]OutputSegment, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+segmentCols+` FROM command_output_segments
		WHERE spooled
		ORDER BY created_at, command_id, stream, start_offset
		LIMIT $1`, clamp(limit, 1, 1000, 100))
	if err != nil {
		return nil, fmtError("read spooled segments", err)
	}
	defer rows.Close()
	var out []OutputSegment
	for rows.Next() {
		seg, err := scanSegment(rows)
		if err != nil {
			return nil, fmtError("scan spooled segment", err)
		}
		out = append(out, seg)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("read spooled segments", err)
	}
	return out, nil
}

// UnspoolSegment records that a spooled segment now lives in the object
// objectKey: it sets the key, clears the inline data and the spooled flag,
// and the spool counter drops by the segment's size. It reports whether the
// segment still exists under that key. False means the row is gone (its
// sandbox's output was erased meanwhile), its sandbox is deleted, or it holds
// another key, so the caller deletes the object it just wrote. Calling it
// again for the same key is true and changes nothing. The sandbox row is
// locked FOR NO KEY UPDATE first, as in AppendSegment, so the deletion fence
// (deleted_at) is checked in this transaction: an upload that finished after
// the fence never becomes part of the index. The wait for a lock is bounded by
// [txLockTimeout]: SQLSTATE 55P03 means nothing was written, try again.
func (s *Store) UnspoolSegment(ctx context.Context, commandID string, stream OutputStream, start int64, objectKey string) (bool, error) {
	if objectKey == "" || !stream.valid() {
		return false, ErrInvalidOutput
	}
	var ok bool
	err := s.runTx(ctx, "unspool output segment", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		var sandboxID string
		err := tx.QueryRow(ctx, `
			SELECT s.id FROM command_output_segments g JOIN sandboxes s ON s.id = g.sandbox_id
			WHERE g.command_id = $1 AND g.stream = $2 AND g.start_offset = $3 AND s.deleted_at IS NULL
			FOR NO KEY UPDATE OF s`, commandID, int16(stream), start).Scan(&sandboxID)
		if errors.Is(err, pgx.ErrNoRows) {
			ok = false // no such row, or its sandbox is deleted
			return nil
		}
		if err != nil {
			return fmtError("lock unspool sandbox", err)
		}
		tag, err := tx.Exec(ctx, `
			UPDATE command_output_segments
			SET object_key = $4, inline_data = NULL, spooled = false
			WHERE command_id = $1 AND stream = $2 AND start_offset = $3 AND spooled`,
			commandID, int16(stream), start, objectKey)
		if err != nil {
			return fmtError("unspool output segment", err)
		}
		if tag.RowsAffected() == 1 {
			ok = true
			return nil
		}
		err = tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM command_output_segments
			               WHERE command_id = $1 AND stream = $2 AND start_offset = $3
			                 AND object_key = $4 AND NOT spooled)`,
			commandID, int16(stream), start, objectKey).Scan(&ok)
		if err != nil {
			return fmtError("check unspooled segment", err)
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return ok, nil
}

// PruneOutputUsage deletes the hourly usage rows of hours before cutoff and
// returns how many it removed. Usage of the current hour is never needed
// after it ended, so the sweep may run at any pace.
func (s *Store) PruneOutputUsage(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM output_usage WHERE hour < $1`, cutoff)
	if err != nil {
		return 0, fmt.Errorf("db: prune output usage: %w", err)
	}
	return tag.RowsAffected(), nil
}
