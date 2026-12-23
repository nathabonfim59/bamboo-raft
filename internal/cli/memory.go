package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
)

// memoryNoteEvent is a one-line notice in JSON mode.
type memoryNoteEvent struct {
	Event   string `json:"event"`
	Message string `json:"message"`
}

// note prints one notice: a line, or a JSON event.
func (a *App) note(message string) error {
	return a.out.Event(memoryNoteEvent{Event: "note", Message: message}, "%s", message)
}

// memoryHumanSize writes a byte count with a binary unit, one decimal at most.
func memoryHumanSize(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	value, suffix := float64(n), ""
	for _, s := range []string{"KiB", "MiB", "GiB", "TiB"} {
		value /= unit
		suffix = s
		if value < unit {
			break
		}
	}
	if value == float64(int64(value)) {
		return fmt.Sprintf("%d %s", int64(value), suffix)
	}
	return fmt.Sprintf("%.1f %s", value, suffix)
}

// memoryLine is the one human line `stop --memory` ends with.
func memoryLine(m api.SandboxMemoryResponse) string {
	if s := m.Memory; s != nil && s.State == "kept" {
		size := "size unknown"
		if s.SizeBytes != nil {
			size = memoryHumanSize(*s.SizeBytes)
		}
		line := fmt.Sprintf("memory kept: %s, expires %s", size, formatTime(s.ExpiresAt))
		if n := len(m.SuspendedCommands); n > 0 {
			noun := "commands"
			if n == 1 {
				noun = "command"
			}
			line += fmt.Sprintf(" (%d %s suspended)", n, noun)
		}
		return line
	}
	if r := m.Refused; r != nil {
		return fmt.Sprintf("memory not kept: %s (during %s)", r.Reason, r.During)
	}
	return "memory not kept: no reason recorded"
}

// waitStopEnd polls the stop until it is completed or superseded, inside ctx's
// wait. It reports whether it completed.
func (a *App) waitStopEnd(ctx context.Context, client APIClient, id, stopID string) (bool, error) {
	for {
		response, err := client.GetSandboxStop(ctx, id, stopID)
		if err != nil {
			return false, err
		}
		switch response.Stop.Status {
		case api.StopCompleted:
			return true, nil
		case api.StopSuperseded:
			return false, nil
		}
		if err := sleepCtx(ctx, a.opts.PollInterval); err != nil {
			return false, err
		}
	}
}

// reportMemory waits for the suspend's stop to end and prints what became of
// the memory snapshot. In JSON mode it emits the memory answer as one more
// line.
func (a *App) reportMemory(ctx context.Context, client APIClient, id string, response api.SandboxActionResponse) error {
	waitCtx, cancel := a.waitContext(ctx)
	defer cancel()
	if response.Operation == nil {
		return &CLIError{Code: "invalid_response", Message: "suspend response carries no stop"}
	}
	done, err := a.waitStopEnd(waitCtx, client, id, response.Operation.ID)
	if err != nil {
		if waitCtx.Err() != nil {
			return a.waitFailure(waitCtx, "stop of sandbox "+id, waitCtx.Err())
		}
		return err
	}
	if !done {
		return a.note("stop " + response.Operation.ID + " was superseded by a resume; no memory kept")
	}
	memory, err := client.SandboxMemory(waitCtx, id)
	if err != nil {
		return err
	}
	if memory.SandboxID != id {
		return &CLIError{Code: "invalid_response", Message: "memory response returned a different sandbox"}
	}
	if a.out.JSON {
		return a.out.JSONLine(memory)
	}
	return a.out.Humanf("%s", memoryLine(memory))
}

// eraseMemoryForDisk erases the sandbox's memory snapshot before a resume
// from disk. A server without the route (a 404 that is not the API's own
// sandbox not_found) is told in one line and the resume goes on; the sandbox's
// 404 and every other error stop the resume.
func (a *App) eraseMemoryForDisk(ctx context.Context, client APIClient, id string) error {
	_, err := retryWhenBusy(ctx, a.opts.BusyRetryUnit, func(c context.Context) (api.SandboxMemoryResponse, error) {
		return client.EraseSandboxMemory(c, id)
	})
	if err == nil {
		return nil
	}
	if apiErr, ok := errors.AsType[*APIError](err); ok && apiErr.Status == http.StatusNotFound &&
		!(apiErr.Envelope && apiErr.Code == apierr.CodeNotFound) {
		return a.note("this server keeps no memory snapshots; resuming from disk")
	}
	return err
}
