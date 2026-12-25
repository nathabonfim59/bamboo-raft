package db

// Durable detached command records (B2.1). Allocation commits the command
// row and its per-sandbox process id before StartProcess is called, so an
// ambiguous start keeps the id and retries with it, and a process id is never
// handed out twice. The row stores identity, node log metadata, byte counts
// and state only: the request's environment is never persisted, and output
// bytes stay on the sandbox.

import (
	"context"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// MaxCommandProcessID is the largest process id the node contract and the
// command_records.check allow.
const MaxCommandProcessID uint32 = 1<<32 - 1

// maxStoredCommandBytes bounds the command text kept in the record. The
// pinned CommandRecord keeps the first 64 KiB; the API keeps the full text
// for StartProcess and stores only this prefix.
const maxStoredCommandBytes = 64 * 1024

// CommandMode says how a command was run. Only detached commands are
// addressed by a process id; the others by their command id.
type CommandMode string

const (
	// CommandModeSync is a command run to its end within one request.
	CommandModeSync CommandMode = "sync"
	// CommandModeStream is a command whose output is relayed as it is written.
	CommandModeStream CommandMode = "stream"
	// CommandModeDetached marks a command started with StartProcess.
	CommandModeDetached CommandMode = "detached"
	// CommandModeProcess is a process the platform itself started and
	// captured (the setup scripts); it is kept shorter than the others.
	CommandModeProcess CommandMode = "process"
)

// valid reports whether m is one of the four modes.
func (m CommandMode) valid() bool {
	switch m {
	case CommandModeSync, CommandModeStream, CommandModeDetached, CommandModeProcess:
		return true
	}
	return false
}

// CommandStatus is the durable command state. The pinned wire enum is
// running, exited, lost, killed, failed and timed_out. CommandStarting is
// internal: it means the id and record were committed but no StartProcess
// observation has confirmed the process yet. It must never be emitted as a
// pinned CommandRecord status.
type CommandStatus string

const (
	// CommandStarting is the internal pre-observation state.
	CommandStarting CommandStatus = "starting"
	// CommandRunning mirrors ProcessState RUNNING.
	CommandRunning CommandStatus = "running"
	// CommandExited mirrors ProcessState EXITED with an exit result.
	CommandExited CommandStatus = "exited"
	// CommandLost mirrors ProcessState LOST (the VM stopped or died).
	CommandLost CommandStatus = "lost"
	// CommandKilled marks a process ended by a stop or signal.
	CommandKilled CommandStatus = "killed"
	// CommandFailed marks a start that definitely failed.
	CommandFailed CommandStatus = "failed"
	// CommandTimedOut marks a command ended by its timeout.
	CommandTimedOut CommandStatus = "timed_out"
)

// Errors reported by the command store. They are returned unwrapped so
// callers compare with errors.Is.
var (
	// ErrInvalidCommand rejects command text, or a cwd, that is not valid
	// UTF-8 or contains a NUL byte, a cwd over [MaxCommandPathBytes], and
	// observations with a negative pid, stdout or stderr byte count.
	ErrInvalidCommand = errors.New("db: invalid command text")

	// ErrInvalidCommandStatus rejects an observation with an unknown or
	// non-observable status.
	ErrInvalidCommandStatus = errors.New("db: invalid command status")

	// ErrCommandIDExhausted means the sandbox handed out process id
	// 4294967295; no further id can be allocated and the counter does not
	// wrap or change.
	ErrCommandIDExhausted = errors.New("db: command process ids exhausted")

	// ErrInvalidCommandMode rejects a mode the operation does not start (for
	// example StartCommand with the detached mode).
	ErrInvalidCommandMode = errors.New("db: invalid command mode")

	// ErrSandboxMoved means the sandbox is no longer as the caller saw it on the
	// node it is about to call: it is on another one, or it is starting again,
	// there or elsewhere. No record was written; the caller may look again.
	ErrSandboxMoved = errors.New("db: sandbox is on another node")
)

// CommandRecord is one durable detached command. Command is the recorded
// prefix of the request (up to 64 KiB on a UTF-8 boundary). Byte counts are
// the last observation's sizes, never output payload. StartedAt is always
// set: allocation time until the node reports its canonical start time.
// FinishedAt is nil while open, and stays nil for a LOST process whose finish
// time the node did not record (Process.finished_at_unix_ms is 0 for LOST);
// the pinned CommandRecord.finishedAt allows null.
type CommandRecord struct {
	CommandID string
	OwnerID   uuid.UUID
	SandboxID string
	// ProcessID is 0 for a command that has none (sync, stream and process
	// commands without a reserved id); a real id is at least 1.
	ProcessID       uint32
	Mode            CommandMode
	Command         string
	Cwd             *string
	Status          CommandStatus
	PID             int32
	ExitCode        *int32
	Signal          *string
	StartedAt       time.Time
	FinishedAt      *time.Time
	StdoutBytes     int64
	StderrBytes     int64
	OutputTruncated bool
	LogPath         string
	ErrLogPath      string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	// Captured: the node journals this command's output, so segments may
	// exist. NodeStatus is the node's exact end status (cmdlog.NodeExited and
	// the like), "" until known. StoredStdout and StoredStderr are the bytes
	// of each stream the segment index holds, gaps included.
	// OutputCompleteAt is when the index was complete up to the totals.
	Captured         bool
	NodeStatus       string
	StoredStdout     int64
	StoredStderr     int64
	OutputCompleteAt *time.Time
	// NodeID is the node the command was started on, which holds its journal
	// even after the sandbox moved. "" only on records older than the column,
	// none of which was captured.
	NodeID string
	// Private: it ran, at least in part, while only the sandbox's creator could
	// use the sandbox. Nobody else reads it, or its output.
	Private bool
}

// AllocateCommandParams is one detached start. Env is deliberately absent:
// environment values are never part of the command record.
type AllocateCommandParams struct {
	SandboxID string
	Command   string
	Cwd       *string
	// Captured records that the start asks the node to journal the output.
	Captured bool
	// NodeID is the node the caller will start the command on. When the
	// sandbox is on another one by now, or starting again, the start is refused
	// with [ErrSandboxMoved]. "" takes the sandbox's node.
	NodeID string
}

// CommandObservation is what the server learned from StartProcess, GetProcess
// or KillProcess. StartedAt is the node's canonical time; nil keeps the
// record's value. Cwd, when set, is the node's canonical working directory
// and replaces the request's value while the record is open. FinishedAt nil
// on a final status defaults to now, except for LOST, where nil means the
// node did not record a finish time and is stored as NULL. Byte counts and
// OutputTruncated merge monotonically, so a stale observation cannot shrink
// or un-truncate a record.
//
// The guest decides Signal and partly the times, and the node reports Cwd,
// LogPath and ErrLogPath, so a value a record can't hold is dropped instead of
// refusing the observation (see [CommandObservation.Cleaned]): a Signal that is
// not storable text or longer than 32 bytes is recorded as no signal, with
// Status as given, a Cwd, LogPath or ErrLogPath that fails
// [CommandPathStorable] counts as nil or empty, and a StartedAt or FinishedAt
// before 1970 or after the year 9999 counts as nil.
type CommandObservation struct {
	Status          CommandStatus
	PID             int32
	ExitCode        *int32
	Signal          *string
	StartedAt       *time.Time
	FinishedAt      *time.Time
	Cwd             *string
	LogPath         string
	ErrLogPath      string
	StdoutBytes     int64
	StderrBytes     int64
	OutputTruncated bool
}

// maxStoredSignalBytes bounds the recorded exit signal, which is a name such as
// SIGKILL.
const maxStoredSignalBytes = 32

// CommandSignalStorable reports whether an exit signal's name can be kept in a
// command record and answered: storable text of at most 32 bytes. The guest
// writes it, so [CommandObservation.Cleaned] and the API's answers drop one
// that fails it, and only the name: the exit's status is decided without it.
func CommandSignalStorable(signal string) bool {
	return len(signal) <= maxStoredSignalBytes && storableText(signal)
}

// Cleaned returns obs without the signal and the times a record can't hold, as
// every observation is merged. It is exported for stores that stand in for this
// one in tests.
func (obs CommandObservation) Cleaned() CommandObservation {
	if obs.Signal != nil && !CommandSignalStorable(*obs.Signal) {
		obs.Signal = nil
	}
	if obs.Cwd != nil && !CommandPathStorable(*obs.Cwd) {
		obs.Cwd = nil
	}
	if !CommandPathStorable(obs.LogPath) {
		obs.LogPath = ""
	}
	if !CommandPathStorable(obs.ErrLogPath) {
		obs.ErrLogPath = ""
	}
	if obs.StartedAt != nil && !storableTime(*obs.StartedAt) {
		obs.StartedAt = nil
	}
	if obs.FinishedAt != nil && !storableTime(*obs.FinishedAt) {
		obs.FinishedAt = nil
	}
	return obs
}

const commandRecordCols = `id, owner_id, sandbox_id, process_id, mode, command,
	cwd, status, pid, exit_code, signal, started_at, finished_at, stdout_bytes,
	stderr_bytes, output_truncated, log_path, err_log_path, created_at, updated_at,
	captured, node_status, stored_stdout, stored_stderr, output_complete_at, node_id,
	private`

// commandRecordColsQualified is [commandRecordCols] for reads that join the
// sandbox row, where the column names would otherwise be ambiguous.
const commandRecordColsQualified = `r.id, r.owner_id, r.sandbox_id, r.process_id,
	r.mode, r.command, r.cwd, r.status, r.pid, r.exit_code, r.signal,
	r.started_at, r.finished_at, r.stdout_bytes, r.stderr_bytes,
	r.output_truncated, r.log_path, r.err_log_path, r.created_at, r.updated_at,
	r.captured, r.node_status, r.stored_stdout, r.stored_stderr, r.output_complete_at,
	r.node_id, r.private`

func scanCommandRecord(row scanner) (CommandRecord, error) {
	var (
		rec        CommandRecord
		processID  *int64
		mode       string
		nodeStatus *string
		nodeID     *string
	)
	err := row.Scan(&rec.CommandID, &rec.OwnerID, &rec.SandboxID, &processID,
		&mode, &rec.Command, &rec.Cwd, &rec.Status, &rec.PID, &rec.ExitCode,
		&rec.Signal, &rec.StartedAt, &rec.FinishedAt, &rec.StdoutBytes,
		&rec.StderrBytes, &rec.OutputTruncated, &rec.LogPath, &rec.ErrLogPath,
		&rec.CreatedAt, &rec.UpdatedAt, &rec.Captured, &nodeStatus,
		&rec.StoredStdout, &rec.StoredStderr, &rec.OutputCompleteAt, &nodeID, &rec.Private)
	if err != nil {
		return CommandRecord{}, err
	}
	if processID != nil {
		rec.ProcessID = uint32(*processID)
	}
	if nodeStatus != nil {
		rec.NodeStatus = *nodeStatus
	}
	if nodeID != nil {
		rec.NodeID = *nodeID
	}
	rec.Mode = CommandMode(mode)
	return rec, nil
}

// AllocateCommand atomically reserves the next process id for one sandbox and
// commits its command record. The sandbox row is locked for the whole
// transaction, so a concurrent deletion or stop serializes against this
// allocation. An unknown, foreign or deleted sandbox answers [ErrNotFound]; a
// sandbox that is not ready, idle or running answers [ErrInvalidState]. With
// p.NodeID set, one that is not on that node or is starting answers
// [ErrSandboxMoved]. A
// failed allocation consumes no process id because the counter update rolls
// back with the transaction. Ids go up by one from 1; those of a sandbox with a
// copied disk begin at a large number (nextCommandIDTx).
//
// The returned row is CommandStarting. The caller keeps the full command text
// for StartProcess and must retry an ambiguous start with the same ProcessID.
func (s *Store) AllocateCommand(ctx context.Context, owner uuid.UUID, p AllocateCommandParams) (CommandRecord, error) {
	return s.insertCommand(ctx, owner, "allocate command", insertCommandParams{
		SandboxID: p.SandboxID,
		Mode:      CommandModeDetached,
		Command:   p.Command,
		Cwd:       p.Cwd,
		Captured:  p.Captured,
		WithID:    true,
		NodeID:    p.NodeID,
	})
}

// StartCommandParams is one sync, stream or process command. Like
// [AllocateCommandParams] it never carries the environment.
type StartCommandParams struct {
	SandboxID string
	// Mode is sync, stream or process; detached commands start through
	// [Store.AllocateCommand].
	Mode    CommandMode
	Command string
	Cwd     *string
	// Captured records that the start asks the node to journal the output.
	Captured bool
	// NodeID is as in [AllocateCommandParams].
	NodeID string
}

// StartCommand commits the record of a sync, stream or process command
// before the node call, so the command id can name its journal. The row has
// no process id. Sandbox lock, state check and text rules are those of
// [Store.AllocateCommand]: an unknown, foreign or deleted sandbox answers
// [ErrNotFound], one that is not ready, idle or running [ErrInvalidState], a
// mode other than sync, stream or process [ErrInvalidCommandMode]. The row is
// CommandStarting.
func (s *Store) StartCommand(ctx context.Context, owner uuid.UUID, p StartCommandParams) (CommandRecord, error) {
	switch p.Mode {
	case CommandModeSync, CommandModeStream, CommandModeProcess:
	default:
		return CommandRecord{}, ErrInvalidCommandMode
	}
	return s.insertCommand(ctx, owner, "start command", insertCommandParams{
		SandboxID: p.SandboxID,
		Mode:      p.Mode,
		Command:   p.Command,
		Cwd:       p.Cwd,
		Captured:  p.Captured,
		NodeID:    p.NodeID,
	})
}

// insertCommandParams is what AllocateCommand and StartCommand share.
type insertCommandParams struct {
	SandboxID string
	Mode      CommandMode
	Command   string
	Cwd       *string
	Captured  bool
	// WithID hands out the sandbox's next process id with the row.
	WithID bool
	// NodeID is the node the caller will call, "" for the sandbox's.
	NodeID string
}

// insertCommand validates the text, locks the sandbox, checks its state and
// inserts the record (with the next process id when asked to).
func (s *Store) insertCommand(ctx context.Context, owner uuid.UUID, name string, p insertCommandParams) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	command, err := commandTextForRecord(p.Command)
	if err != nil {
		return CommandRecord{}, err
	}
	var cwdDB any
	if p.Cwd != nil {
		if !CommandPathStorable(*p.Cwd) {
			return CommandRecord{}, ErrInvalidCommand
		}
		cwdDB = *p.Cwd
	}
	var rec CommandRecord
	err = s.runTx(ctx, name, func(ctx context.Context, tx pgx.Tx) error {
		sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, p.SandboxID)
		if err != nil {
			return err
		}
		switch {
		case readyishState(sbx.State):
		case p.NodeID != "" && StartingState(sbx.State):
			return ErrSandboxMoved // the caller saw it ready a moment ago
		default:
			return ErrInvalidState
		}
		if p.NodeID != "" && (sbx.NodeID == nil || *sbx.NodeID != p.NodeID) {
			return ErrSandboxMoved
		}
		rec, err = insertCommandTx(ctx, tx, sbx, owner, command, cwdDB, p)
		return err
	})
	if err != nil {
		return CommandRecord{}, err
	}
	return rec, nil
}

// insertCommandTx inserts the record into the locked sandbox sbx, with the next
// process id when asked to. command is the text for the record, cwd nil or a
// storable path.
func insertCommandTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, owner uuid.UUID, command string, cwd any, p insertCommandParams) (CommandRecord, error) {
	if p.Captured && sbx.NodeID == nil {
		return CommandRecord{}, ErrInvalidState // no node can journal it
	}
	var processID any
	if p.WithID {
		id, err := nextCommandIDTx(ctx, tx, sbx)
		if err != nil {
			return CommandRecord{}, err
		}
		processID = int64(id)
	}
	rec, err := scanCommandRecord(tx.QueryRow(ctx, `
		INSERT INTO command_records (
			id, owner_id, sandbox_id, process_id, mode, command, cwd, status, captured, node_id, private)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'starting', $8, $9, $10)
		RETURNING `+commandRecordCols,
		ids.New("cmd_", 12), owner, p.SandboxID, processID, string(p.Mode),
		command, cwd, p.Captured, sbx.NodeID, sbx.recordsPrivate()))
	if err != nil {
		return CommandRecord{}, fmtError("insert command record", err)
	}
	return rec, nil
}

// ObserveCommand records what the node reported for one command. The sandbox
// row is locked first (so a concurrent deletion fences the write), then the
// record row. Starting and running rows move to any observation; the first
// final status is sticky. Later observations still merge monotonic byte
// counts, OutputTruncated and non-empty log paths, but never change a final
// status, exit, signal, pid or finish time. Reverse-order observations are
// therefore safe and return the current row without an error. An unknown,
// foreign or deleted sandbox or process answers [ErrNotFound]. Archived and
// other non-deleted sandboxes may still record a late LOST observation; a
// LOST observation without a node finish time leaves FinishedAt nil.
func (s *Store) ObserveCommand(ctx context.Context, owner uuid.UUID, sandboxID string, processID uint32, obs CommandObservation) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	if processID == 0 {
		return CommandRecord{}, ErrNotFound
	}
	return s.observeCommand(ctx, owner, sandboxID, commandSelector{processID: processID}, obs)
}

// FinalizeCommand is [Store.ObserveCommand] for a command addressed by its
// command id, which is the only address a sync or stream command has. The
// rules are the same, since both run one implementation: the first final
// status wins, counts and truncation merge, and an unknown or foreign command
// or sandbox answers [ErrNotFound].
func (s *Store) FinalizeCommand(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, obs CommandObservation) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	if commandID == "" {
		return CommandRecord{}, ErrNotFound
	}
	return s.observeCommand(ctx, owner, sandboxID, commandSelector{commandID: commandID}, obs)
}

// commandSelector names the command row an observation applies to: by process
// id when set, else by command id.
type commandSelector struct {
	processID uint32
	commandID string
}

// where returns the WHERE clause (after owner = $1 AND sandbox_id = $2) and
// its argument.
func (c commandSelector) where() (string, any) {
	if c.commandID != "" {
		return "id = $3", c.commandID
	}
	return "process_id = $3", int64(c.processID)
}

// validate checks the observation's own fields.
func (obs CommandObservation) validate() error {
	if !obs.Status.observable() {
		return ErrInvalidCommandStatus
	}
	// A cwd that can't be kept is not refused here: the node reports it, so
	// [CommandObservation.Cleaned] drops it.
	if obs.PID < 0 || obs.StdoutBytes < 0 || obs.StderrBytes < 0 {
		return ErrInvalidCommand
	}
	return nil
}

// updateCommandObservedTx merges obs into the locked row current and writes
// the result.
func updateCommandObservedTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, current CommandRecord, obs CommandObservation) (CommandRecord, error) {
	next := mergeCommandObservation(current, obs, time.Now())
	rec, err := scanCommandRecord(tx.QueryRow(ctx, `
		UPDATE command_records SET
			status = $4, pid = $5, exit_code = $6, signal = $7,
			started_at = $8, finished_at = $9, cwd = $15,
			stdout_bytes = $10, stderr_bytes = $11,
			output_truncated = $12, log_path = $13,
			err_log_path = $14, output_complete_at = $16, updated_at = now()
		WHERE id = $1 AND owner_id = $2 AND sandbox_id = $3
		RETURNING `+commandRecordCols,
		current.CommandID, owner, sandboxID, next.Status, next.PID,
		next.ExitCode, next.Signal, next.StartedAt, next.FinishedAt,
		next.StdoutBytes, next.StderrBytes, next.OutputTruncated,
		next.LogPath, next.ErrLogPath, next.Cwd, next.OutputCompleteAt))
	if err != nil {
		return CommandRecord{}, fmtError("update command record", err)
	}
	return rec, nil
}

// observeCommand is the one implementation behind ObserveCommand and
// FinalizeCommand.
func (s *Store) observeCommand(ctx context.Context, owner uuid.UUID, sandboxID string, sel commandSelector, obs CommandObservation) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	if err := obs.validate(); err != nil {
		return CommandRecord{}, err
	}
	var rec CommandRecord
	err := s.runTx(ctx, "observe command", func(ctx context.Context, tx pgx.Tx) error {
		var state SandboxState
		err := tx.QueryRow(ctx, `
			SELECT state FROM sandboxes
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
			FOR UPDATE`, sandboxID, owner).Scan(&state)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("lock command sandbox", err)
		}
		cond, arg := sel.where()
		current, err := scanCommandRecord(tx.QueryRow(ctx, `
			SELECT `+commandRecordCols+` FROM command_records
			WHERE owner_id = $1 AND sandbox_id = $2 AND `+cond+`
			FOR UPDATE`, owner, sandboxID, arg))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmtError("lock command record", err)
		}
		rec, err = updateCommandObservedTx(ctx, tx, owner, sandboxID, current, obs)
		return err
	})
	if err != nil {
		return CommandRecord{}, err
	}
	return rec, nil
}

// CommandRecord reads one command by owner, sandbox and process id. Unknown,
// foreign, deleted-sandbox and process-id-zero lookups answer [ErrNotFound],
// never another owner's row. It works while the sandbox is archived, matching
// the pinned status endpoint.
func (s *Store) CommandRecord(ctx context.Context, owner uuid.UUID, sandboxID string, processID uint32) (CommandRecord, error) {
	if owner == uuid.Nil() {
		return CommandRecord{}, ErrNoOwner
	}
	if processID == 0 {
		return CommandRecord{}, ErrNotFound
	}
	rec, err := scanCommandRecord(s.pool.QueryRow(ctx, `
		SELECT `+commandRecordColsQualified+` FROM command_records r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.owner_id = $1 AND r.sandbox_id = $2 AND r.process_id = $3
			AND s.deleted_at IS NULL`, owner, sandboxID, processID))
	if errors.Is(err, pgx.ErrNoRows) {
		return CommandRecord{}, ErrNotFound
	}
	if err != nil {
		return CommandRecord{}, fmtError("read command record", err)
	}
	return rec, nil
}

// observable reports whether obs is a status the node can report or the
// server can record for a definite start failure. CommandStarting is never an
// observation.
func (c CommandStatus) observable() bool {
	switch c {
	case CommandRunning, CommandExited, CommandLost, CommandKilled,
		CommandFailed, CommandTimedOut:
		return true
	}
	return false
}

// mergeCommandObservation applies obs on top of cur. State fields only move
// while cur is open; terminal state (status, pid, exit, signal, start and
// finish times, cwd) is sticky. Counts, truncation and log paths merge on
// every observation so a late or out-of-order read cannot lose the node's
// final metadata. obs is cleaned first ([CommandObservation.Cleaned]).
func mergeCommandObservation(cur CommandRecord, obs CommandObservation, now time.Time) CommandRecord {
	obs = obs.Cleaned()
	next := cur
	next.StdoutBytes = max(cur.StdoutBytes, obs.StdoutBytes)
	next.StderrBytes = max(cur.StderrBytes, obs.StderrBytes)
	next.OutputTruncated = cur.OutputTruncated || obs.OutputTruncated
	if obs.LogPath != "" {
		next.LogPath = obs.LogPath
	}
	if obs.ErrLogPath != "" {
		next.ErrLogPath = obs.ErrLogPath
	}
	open := cur.Status == CommandStarting || cur.Status == CommandRunning
	if !open {
		return next
	}
	if obs.StartedAt != nil {
		next.StartedAt = *obs.StartedAt
	}
	if obs.Cwd != nil {
		next.Cwd = obs.Cwd
	}
	if obs.PID > 0 {
		next.PID = obs.PID
	}
	if obs.Status == CommandRunning {
		next.Status = CommandRunning
		next.ExitCode = nil
		next.Signal = nil
		next.FinishedAt = nil
		return next
	}
	next.Status = obs.Status
	next.ExitCode = obs.ExitCode
	next.Signal = obs.Signal
	if obs.Status == CommandLost {
		// Process.finished_at_unix_ms is 0 for LOST, and the pinned
		// CommandRecord.finishedAt may be null: keep an unknown finish
		// unknown instead of fabricating one.
		next.ExitCode = nil
		next.Signal = nil
		if obs.FinishedAt != nil {
			finished := *obs.FinishedAt
			next.FinishedAt = &finished
		} else {
			next.FinishedAt = nil
		}
		return next
	}
	if obs.Status == CommandFailed {
		// A definite start failure has no exit result to report, and no
		// output to wait for.
		next.ExitCode = nil
		next.Signal = nil
		if next.Captured && next.OutputCompleteAt == nil &&
			max(next.StoredStdout, next.StoredStderr, next.StdoutBytes, next.StderrBytes) == 0 {
			next.OutputCompleteAt = &now
		}
	}
	finished := now
	if obs.FinishedAt != nil {
		finished = *obs.FinishedAt
	}
	next.FinishedAt = &finished
	return next
}

// commandTextForRecord validates the text and cuts the stored command to
// maxStoredCommandBytes without splitting a rune. The full text stays with
// the caller for StartProcess.
func commandTextForRecord(command string) (string, error) {
	if !storableText(command) {
		return "", ErrInvalidCommand
	}
	if len(command) <= maxStoredCommandBytes {
		return command, nil
	}
	cut := maxStoredCommandBytes
	for cut > 0 && !utf8.RuneStart(command[cut]) {
		cut--
	}
	return command[:cut], nil
}

// CommandRecordedText is what a command record keeps of command, the stored
// form (cut to 64 KiB on a rune boundary), and false when the text can't be
// recorded at all. The API compares a text a node reports with the record by it.
func CommandRecordedText(command string) (string, bool) {
	recorded, err := commandTextForRecord(command)
	return recorded, err == nil
}

// MaxCommandPathBytes is the longest working directory or log path a command
// record holds (and the API accepts a cwd of). Linux has no longer path
// (PATH_MAX is 4096).
const MaxCommandPathBytes = 4096

// CommandPathStorable reports whether a working directory or log path can be
// kept in a command record: valid UTF-8 without a NUL, at most
// [MaxCommandPathBytes] bytes. The API checks a request's cwd with it, and
// every path a node reports (cwd, log path, error log path) that fails it is
// dropped.
func CommandPathStorable(path string) bool {
	return len(path) <= MaxCommandPathBytes && storableText(path)
}

// storableText reports whether s can be stored in a PostgreSQL text column
// and is valid UTF-8. NUL is valid UTF-8 but text cannot hold it; leaving it
// to the insert would surface as an internal error instead of a rejected
// request.
func storableText(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

// storableTime reports whether t is in the years 1970 to 9999. PostgreSQL
// refuses some later times, and others wrap around in the driver's
// microseconds and would be stored as a wrong time.
func storableTime(t time.Time) bool {
	return !t.Before(time.Unix(0, 0)) && t.UTC().Year() <= 9999
}
