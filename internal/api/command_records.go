package api

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// CommandSyncCaptureBytes is the most of each stream a synchronous command asks
// the node to keep (Capture.max_stream_bytes). It equals the most the sync
// answer carries, so what the history holds is what the caller was given.
const CommandSyncCaptureBytes = 8 << 20

// commandRecordWriteTimeout bounds a record write made after the request's
// own context may be gone. The write must outlive a client that went away,
// but never hang on a stuck database.
const commandRecordWriteTimeout = 10 * time.Second

// CommandRecords is the durable record of sync and stream commands, and the
// two facts that decide whether a command is recorded and captured. The
// accepted [*db.Store] satisfies it directly.
type CommandRecords interface {
	// StartCommand commits the starting record of a sync or stream command.
	StartCommand(ctx context.Context, owner uuid.UUID, p db.StartCommandParams) (db.CommandRecord, error)
	// FinalizeCommand merges one observation by command id; the first final
	// status wins.
	FinalizeCommand(ctx context.Context, owner uuid.UUID, sandboxID, commandID string, obs db.CommandObservation) (db.CommandRecord, error)
	// SandboxMonitoring reports whether the sandbox records command history.
	SandboxMonitoring(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
	// NodeHasFeature reports whether the node last reported feature.
	NodeHasFeature(ctx context.Context, nodeID, feature string) (bool, error)
}

// CommandRecordsContract keeps the database facade inside the contract.
var _ CommandRecords = (*db.Store)(nil)

// commandRun is one command's record and capture decision. The zero value is
// a command with no record: monitoring is off, or the handler has no records.
type commandRun struct {
	h         *commandsHandler
	owner     uuid.UUID
	sandboxID string
	record    db.CommandRecord
	recorded  bool
	captured  bool
}

// commandCapture is the answer to "does this command get a row and a journal".
type commandCapture struct {
	monitoring bool
	captured   bool
}

// captureDecision reads the sandbox's monitoring flag and the node's
// command_output feature. With monitoring off nothing is recorded and nothing
// captured. A node without the feature, or one whose features cannot be read,
// gets a row with captured false: the history then says the output was not
// kept. A failure to read the monitoring flag is an error: guessing "on" could
// store what the owner switched off.
func (h *commandsHandler) captureDecision(ctx context.Context, owner uuid.UUID, nodeID, sandboxID string) (commandCapture, *apierr.Error) {
	monitoring, err := h.records.SandboxMonitoring(ctx, owner, sandboxID)
	switch {
	case errors.Is(err, db.ErrNotFound):
		return commandCapture{}, commandNotFound()
	case err != nil:
		h.logger.ErrorContext(ctx, "api: command monitoring flag failed",
			"sandbox_id", sandboxID, "error", commandErrorName(err))
		return commandCapture{}, commandInternal()
	}
	if !monitoring {
		return commandCapture{}, nil
	}
	capture := commandCapture{monitoring: true}
	has, err := h.records.NodeHasFeature(ctx, nodeID, db.FeatureCommandOutput)
	switch {
	case err != nil:
		h.logger.WarnContext(ctx, "api: command node features unavailable, output is not captured",
			"node_id", nodeID, "error", commandErrorName(err))
	default:
		capture.captured = has
	}
	return capture, nil
}

// beginCommand commits the row of a sync or stream command before the node is
// called. With monitoring off it returns a run without a row.
func (h *commandsHandler) beginCommand(ctx context.Context, owner uuid.UUID, target CommandTarget, sandboxID string, mode db.CommandMode, request CommandRequest) (*commandRun, *apierr.Error) {
	run := &commandRun{h: h, owner: owner, sandboxID: sandboxID}
	capture, apiErr := h.captureDecision(ctx, owner, target.NodeID, sandboxID)
	if apiErr != nil {
		return nil, apiErr
	}
	if !capture.monitoring {
		return run, nil
	}
	record, err := h.records.StartCommand(ctx, owner, db.StartCommandParams{
		SandboxID: sandboxID,
		Mode:      mode,
		Command:   request.Command,
		Cwd:       request.Cwd,
		Captured:  capture.captured,
		NodeID:    target.NodeID,
	})
	switch {
	case err == nil:
	case errors.Is(err, db.ErrNotFound):
		return nil, commandNotFound()
	case errors.Is(err, db.ErrInvalidState):
		return nil, commandNotReady(target.State)
	case errors.Is(err, db.ErrSandboxMoved):
		return nil, commandStarting("") // nothing was started: a repeat finds it
	case errors.Is(err, db.ErrInvalidCommand):
		return nil, invalidCommandJSON()
	default:
		h.logger.ErrorContext(ctx, "api: command record insert failed",
			"sandbox_id", sandboxID, "error", commandErrorName(err))
		return nil, commandInternal()
	}
	run.record = record
	run.recorded = true
	run.captured = capture.captured
	return run, nil
}

// commandID is the record's id, "" without a record.
func (r *commandRun) commandID() string {
	if !r.recorded {
		return ""
	}
	return r.record.CommandID
}

// apply puts the journal's name and cap on an Exec request. Without a
// captured record the request is left alone.
func (r *commandRun) apply(req *nodev1.ExecRequest, maxStreamBytes uint64) {
	if !r.captured {
		return
	}
	req.CommandId = r.record.CommandID
	req.Capture = &nodev1.Capture{Enabled: true, MaxStreamBytes: maxStreamBytes}
}

// write runs one record write under a context that survives the request but is
// bounded. A failure is logged by class only: the command already ran, so the
// caller's answer does not change.
func (r *commandRun) write(ctx context.Context, what string, obs db.CommandObservation) {
	if !r.recorded {
		return
	}
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandRecordWriteTimeout)
	defer cancel()
	if _, err := r.h.records.FinalizeCommand(wctx, r.owner, r.sandboxID, r.record.CommandID, obs); err != nil {
		r.h.logger.WarnContext(ctx, "api: command record write failed",
			"what", what, "command_id", r.record.CommandID, "error", commandErrorName(err))
	}
}

// running moves the row to running: the node said started.
func (r *commandRun) running(ctx context.Context, startedAt time.Time) {
	r.write(ctx, "running", db.CommandObservation{Status: db.CommandRunning, StartedAt: &startedAt})
}

// commandOutputCounts are what the handler saw of one command's output.
type commandOutputCounts struct {
	stdout, stderr int64
	// truncated: more than the history's limit was written to a stream, so
	// less than the whole output reached the history. It is not set by the
	// memory budget cutting an answer alone.
	truncated bool
}

// exited records the node's exit event. The status comes from cmdlog.APIStatus
// only. Without a journal the history holds no output, which the record says.
func (r *commandRun) exited(ctx context.Context, exit *nodev1.ExecEvent_Exit, counts commandOutputCounts) {
	status, err := cmdlog.APIStatus(nodev1.CommandStatus_COMMAND_STATUS_EXITED, exit)
	if err != nil {
		return // cannot happen: the status is a constant
	}
	finished := time.Now().UTC()
	obs := db.CommandObservation{
		Status:          status,
		FinishedAt:      &finished,
		StdoutBytes:     counts.stdout,
		StderrBytes:     counts.stderr,
		OutputTruncated: counts.truncated || !r.captured,
	}
	if exit.ExitCode != nil && !exit.GetTimedOut() {
		obs.ExitCode = new(*exit.ExitCode)
	}
	if signal := exit.GetSignal(); signal != "" {
		obs.Signal = new(signal)
	}
	r.write(ctx, "exit", obs)
}

// callerGone records that the Exec's caller went away. The contract records
// that as KILLED, which maps to killed. A captured command is left to the
// collector, which gets the node's own end; without a journal nobody else will
// write it.
func (r *commandRun) callerGone(ctx context.Context, counts commandOutputCounts) {
	if r.captured {
		return
	}
	status, err := cmdlog.APIStatus(nodev1.CommandStatus_COMMAND_STATUS_KILLED, nil)
	if err != nil {
		return
	}
	finished := time.Now().UTC()
	r.write(ctx, "caller gone", db.CommandObservation{
		Status:          status,
		FinishedAt:      &finished,
		StdoutBytes:     counts.stdout,
		StderrBytes:     counts.stderr,
		OutputTruncated: true,
	})
}

// startFailed records a start the node definitely refused: the command never
// ran, so it has no exit and no output.
func (r *commandRun) startFailed(ctx context.Context) {
	finished := time.Now().UTC()
	r.write(ctx, "start failed", db.CommandObservation{
		Status:     db.CommandFailed,
		FinishedAt: &finished,
	})
}

// execStartDefinite reports whether an Exec failure before the started event
// proves the command never ran. The documented refusals qualify, and so does a
// capacity refusal, which the caller is told to retry; any other failure
// (a lost link) may have started it and is left to the collector or the sweep.
func execStartDefinite(err error) bool {
	if processStartDefinite(err) {
		return true
	}
	return status.Code(err) == codes.ResourceExhausted
}

// commandRecordHidden reports whether a stop answer holds null instead of the
// record: the sandbox keeps no command history. A handler without records
// shows the record.
func (h *commandsHandler) commandRecordHidden(ctx context.Context, owner uuid.UUID, sandboxID string) bool {
	if h.records == nil {
		return false
	}
	on, err := h.records.SandboxMonitoring(ctx, owner, sandboxID)
	if err != nil {
		// The record is the owner's own; showing it on a read failure leaks
		// nothing the status endpoint does not already show.
		h.logger.WarnContext(ctx, "api: command monitoring flag failed",
			"sandbox_id", sandboxID, "error", commandErrorName(err))
		return false
	}
	return !on
}

// errCommandRecordsRequired is the constructor error for a missing store.
var errCommandRecordsRequired = errors.New("api: command handler needs command records")
