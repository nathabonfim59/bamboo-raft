package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// deletionWaitLevel says what `delete --wait` waits for.
type deletionWaitLevel string

const (
	// deletionWaitReleased waits until every node step of the operation is done:
	// the VM and its disk are gone from every node that held the sandbox and its
	// place is free again. The other steps (command output, records, snapshots,
	// the node caches) go on in the background.
	deletionWaitReleased deletionWaitLevel = "released"
	// deletionWaitGone waits until the operation is completed: every step has
	// proved its part. With the default collector grace this takes about a day.
	deletionWaitGone deletionWaitLevel = "gone"
)

// deletionGoneTimeout is how long `--wait=gone` waits when --wait-timeout does not
// say: a deletion with snapshots takes one collector grace and one round.
const deletionGoneTimeout = 48 * time.Hour

// deletionPollBackoff is how many poll intervals the pause between two polls
// grows to: 2 s becomes 30 s, so a wait of a day is not forty thousand requests.
const deletionPollBackoff = 15

// parseDeletionWaitLevel reads the value of --wait. A usage error otherwise.
func parseDeletionWaitLevel(value string) (deletionWaitLevel, error) {
	switch deletionWaitLevel(value) {
	case deletionWaitReleased, deletionWaitGone:
		return deletionWaitLevel(value), nil
	}
	return "", &UsageError{Err: fmt.Errorf("--wait takes released (the default) or gone, not %q", escapeControl(cutRunes(value, 40), false))}
}

// deletionWaitResult is the last answer of a wait. Legacy is set when Steps holds
// only the operation: the server has no steps route, or the deletion was accepted
// already completed.
type deletionWaitResult struct {
	Steps  api.DeletionStepsResponse
	Legacy bool
}

// answer is what `--json` prints: the deletion.steps answer, or on a server
// without steps the operation answer it has.
func (r deletionWaitResult) answer() any {
	if r.Legacy {
		return api.NewDeletionOperationResponse(r.Steps.Operation)
	}
	return r.Steps
}

// deletionReleased reports whether the node steps are all done. An operation
// without any step is not released unless it is completed: its steps may not be
// readable yet.
func deletionReleased(r api.DeletionStepsResponse) bool {
	if r.Operation.Status == api.DeletionCompleted {
		return true
	}
	if len(r.Steps) == 0 {
		return false
	}
	for _, s := range r.Steps {
		if s.Step == "node" && s.Status != "done" {
			return false
		}
	}
	return true
}

// deletionWaiter polls one deletion operation.
type deletionWaiter struct {
	a      *App
	client APIClient
	// quiet: no progress and no notes on standard error (the run command).
	quiet bool
	// legacy: the server has no steps route; the v1 operation is polled and only
	// completed ends the wait.
	legacy bool
	// seen is what was last reported for each step, so a change is reported once.
	seen     map[string]string
	expected string
}

// poll reads the operation with its steps. A server whose steps route is
// missing (404) is asked for the v1 operation instead, once; when that is 404
// too the operation does not exist and the error is the answer.
func (w *deletionWaiter) poll(ctx context.Context, id string) (api.DeletionStepsResponse, error) {
	if !w.legacy {
		resp, err := w.client.DeletionSteps(ctx, id)
		if err == nil {
			return resp, nil
		}
		apiErr, ok := errors.AsType[*APIError](err)
		if !ok || apiErr.Status != http.StatusNotFound {
			return resp, err
		}
		op, v1err := w.client.GetDeletionOperation(ctx, id)
		if v1err != nil {
			return api.DeletionStepsResponse{}, v1err
		}
		w.legacy = true
		w.note("this server has no deletion steps: waiting for the operation to complete\n")
		return api.DeletionStepsResponse{Operation: op.Operation}, nil
	}
	op, err := w.client.GetDeletionOperation(ctx, id)
	if err != nil {
		return api.DeletionStepsResponse{}, err
	}
	return api.DeletionStepsResponse{Operation: op.Operation}, nil
}

// note writes a line on standard error unless the waiter is quiet.
func (w *deletionWaiter) note(format string, args ...any) {
	if !w.quiet {
		w.a.promptf(format, args...)
	}
}

// report writes, on standard error, what changed since the last poll: the time
// the server expects the deletion to be done, and each step that changed.
func (w *deletionWaiter) report(r api.DeletionStepsResponse) {
	if w.quiet {
		return
	}
	if e := r.Operation.ExpectedBy; e != nil {
		if text := e.UTC().Format(time.RFC3339); text != w.expected {
			w.expected = text
			w.a.promptf("expected by %s\n", text)
		}
	}
	for _, s := range r.Steps {
		name := escapeControl(s.Step, false)
		if s.Target != "" {
			name += " " + escapeControl(s.Target, false)
		}
		state := escapeControl(s.Status, false)
		if s.Wait != "" {
			state += " (waiting: " + escapeControl(s.Wait, false) + ")"
		}
		if w.seen[name] != state {
			w.seen[name] = state
			w.a.promptf("%s: %s\n", name, state)
		}
	}
}

// waitDeletion polls the owner-scoped operation until the level is reached,
// the timeout ends, or the operation is blocked (the server retries it by itself;
// `deletion status` shows what waits). Every answer must be for the same
// operation, a sandbox deletion of the same target, so that a foreign record can
// never be reported as this deletion. A timeout and a cancellation are CLIError
// with the code timeout and cancelled; the deletion goes on in the server.
func (a *App) waitDeletion(ctx context.Context, client APIClient, initial api.DeletionOperation, targetID string, level deletionWaitLevel, timeout time.Duration, quiet bool) (deletionWaitResult, error) {
	waitCtx, cancel := context.WithTimeoutCause(ctx, timeout, errWaitTimeout)
	defer cancel()
	if initial.Kind != api.DeletionKindSandbox || initial.TargetID != targetID {
		return deletionWaitResult{}, &CLIError{Code: "invalid_response", Message: "deletion answer is for a different sandbox"}
	}
	switch initial.Status {
	case api.DeletionCompleted:
		// Accepted already completed (nothing was left to erase): nothing to wait for.
		return deletionWaitResult{Steps: api.DeletionStepsResponse{Operation: initial}, Legacy: true}, nil
	case api.DeletionBlocked:
		return deletionWaitResult{}, deletionBlocked(initial.ID)
	case api.DeletionPending, api.DeletionProcessing:
	default:
		return deletionWaitResult{}, deletionUnknownStatus(initial)
	}
	w := &deletionWaiter{a: a, client: client, quiet: quiet, seen: map[string]string{}}
	interval := a.opts.PollInterval
	for {
		resp, err := w.poll(waitCtx, initial.ID)
		if err != nil {
			if waitCtx.Err() != nil {
				return deletionWaitResult{}, deletionWaitFailure(waitCtx, initial.ID, waitCtx.Err())
			}
			return deletionWaitResult{}, err
		}
		op := resp.Operation
		if op.ID != initial.ID || op.Kind != api.DeletionKindSandbox || op.TargetID != targetID {
			return deletionWaitResult{}, &CLIError{Code: "invalid_response", Message: "deletion poll returned a different operation"}
		}
		w.report(resp)
		result := deletionWaitResult{Steps: resp, Legacy: w.legacy}
		switch op.Status {
		case api.DeletionCompleted:
			return result, nil
		case api.DeletionPending, api.DeletionProcessing, api.DeletionBlocked:
		default:
			return deletionWaitResult{}, deletionUnknownStatus(op)
		}
		if level == deletionWaitReleased && !w.legacy && deletionReleased(resp) {
			return result, nil
		}
		if op.Status == api.DeletionBlocked {
			return deletionWaitResult{}, deletionBlocked(op.ID)
		}
		if err := sleepCtx(waitCtx, interval); err != nil {
			return deletionWaitResult{}, deletionWaitFailure(waitCtx, initial.ID, err)
		}
		interval = nextDeletionPoll(interval, a.opts.PollInterval)
	}
}

// deletionWaitFailure is the error of a wait that ended without an answer. It
// names the operation, the only id it prints, and says the deletion goes on.
func deletionWaitFailure(ctx context.Context, operationID string, err error) error {
	hint := "; the deletion continues, `bbraft deletion status " + operationID + "` shows it"
	if errors.Is(context.Cause(ctx), errWaitTimeout) {
		return &CLIError{Code: "timeout", Message: "timed out waiting for deletion " + operationID + hint}
	}
	if errors.Is(err, context.Canceled) {
		return &CLIError{Code: "cancelled", Message: "wait for deletion " + operationID + " cancelled" + hint}
	}
	return err
}

// deletionTimeoutExit gives a timed out wait the exit status 124 that docs say a
// timeout has; every other error is as it came.
func deletionTimeoutExit(err error) error {
	if cliErr, ok := errors.AsType[*CLIError](err); ok && cliErr.Code == "timeout" {
		return &ExitError{Code: 124, Err: err}
	}
	return err
}

// deletionBlocked is the error of a blocked operation: it is not a deleted
// sandbox, and the server tries the waiting step again by itself.
func deletionBlocked(operationID string) error {
	return &CLIError{
		Code:    "deletion_blocked",
		Message: fmt.Sprintf("deletion operation %s is blocked; the server retries automatically, `bbraft deletion status %s` shows what waits", escapeControl(operationID, false), escapeControl(operationID, false)),
	}
}

// deletionUnknownStatus is the error of a status the API does not define.
func deletionUnknownStatus(op api.DeletionOperation) error {
	return &CLIError{Code: "invalid_response", Message: fmt.Sprintf("deletion operation %s has unknown status %q", escapeControl(op.ID, false), escapeControl(string(op.Status), false))}
}

// nextDeletionPoll is the pause after the one of length cur: twice as long, up
// to deletionPollBackoff times the base interval.
func nextDeletionPoll(cur, base time.Duration) time.Duration {
	return min(cur*2, base*deletionPollBackoff)
}
