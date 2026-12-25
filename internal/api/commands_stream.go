package api

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"slices"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// commandNDJSONMediaType is the pinned media type of streamed command frames.
const commandNDJSONMediaType = "application/x-ndjson"

// serveStream runs a streamed command as newline-delimited CommandStreamFrame
// lines: exactly one started frame, output, then exactly one exit or error
// frame. Every frame is flushed before the next is written.
//
// Node Exec events have a defined frame order (node.proto), and each stream's
// chunks keep that order. UTF-8 completion replaces that byte order across
// streams: complete runes are emitted as soon as their continuation arrives,
// so a later other-stream frame can precede a rune split across two events.
// At exit or failure the remaining incomplete tails are emitted in their
// original event order, with invalid bytes replaced by U+FFFD.
//
// The first node event is read before the HTTP headers go out, so a failure or
// malformed beginning still answers a normal API error envelope. After the
// started frame, failures become the single terminal error frame because the
// status line is already visible to the client.
//
// The node enforces the requested timeout. The local watchdog fires only after
// the timeout plus a small grace, so a healthy node's timeout exit frame always
// wins; a hung node still leaves one terminal timed-out frame.
//
// The request's API key is read again while the stream runs
// ([auth.WatchKey]). Once it is revoked or expires the Exec RPC is
// canceled, which ends the command as a caller that left would, and the
// stream ends with an api_key_revoked or api_key_expired error frame. A
// teammate's stream, and the command with it, ends the same way with
// sandbox_private within 15 seconds after they lose the use of the sandbox.
func (h *commandsHandler) serveStream(w http.ResponseWriter, r *http.Request, client nodev1.NodeClient, execRequest *nodev1.ExecRequest, run *commandRun) {
	ctx, cancel := h.executionContext(r, execRequest)
	defer cancel()
	ctx, stopKeyWatch := auth.WatchKey(ctx)
	defer stopKeyWatch()
	var counts commandOutputCounts
	startedAt := time.Now().UTC()
	events, err := client.Exec(ctx, execRequest)
	if err != nil {
		h.execStartFailed(w, r, run, err)
		return
	}
	first, err := events.Recv()
	if err != nil {
		if r.Context().Err() != nil {
			run.callerGone(r.Context(), counts)
			return
		}
		if keyErr := auth.KeyEnded(ctx); keyErr != nil {
			run.callerGone(r.Context(), counts)
			apierr.WriteError(w, r, auth.KeyEndedError(keyErr, false))
			return
		}
		h.execStartFailed(w, r, run, err)
		return
	}
	if first.GetStarted() == nil {
		h.writeNodeProtocolError(w, r)
		return
	}

	w.Header().Set("Content-Type", commandNDJSONMediaType)
	encoder := jsontext.NewEncoder(w)
	controller := &frameControl{controller: http.NewResponseController(w), timeout: h.frameTimeout}
	run.running(r.Context(), startedAt)
	if err := writeCommandFrame(encoder, controller, CommandStreamFrame{Type: CommandFrameStarted, CommandID: run.commandID()}); err != nil {
		cancel()
		run.callerGone(r.Context(), counts)
		return
	}

	var stdout, stderr commandUTF8Stream
	var sequence uint64
	for {
		event, recvErr := events.Recv()
		if recvErr != nil {
			if r.Context().Err() != nil {
				run.callerGone(r.Context(), counts)
				return
			}
			if keyErr := auth.KeyEnded(ctx); keyErr != nil {
				run.callerGone(r.Context(), counts)
				if err := h.flushStreamOutput(encoder, controller, &stdout, &stderr); err != nil {
					return
				}
				_ = writeCommandFrame(encoder, controller, commandKeyEndedFrame(keyErr))
				return
			}
			if commandWatchdogExpired(ctx) {
				timedOut := &nodev1.ExecEvent_Exit{TimedOut: true}
				run.exited(r.Context(), timedOut, counts)
				if err := h.flushStreamOutput(encoder, controller, &stdout, &stderr); err != nil {
					cancel()
					return
				}
				_ = writeCommandFrame(encoder, controller, commandExitFrame(timedOut))
				return
			}
			h.logger.WarnContext(r.Context(), "api: command stream failed", "error", commandErrorName(recvErr))
			if err := h.flushStreamOutput(encoder, controller, &stdout, &stderr); err != nil {
				cancel()
				return
			}
			if err := writeCommandFrame(encoder, controller, commandStreamErrorFrame(recvErr)); err != nil {
				cancel()
			}
			return
		}
		switch e := event.GetEvent().(type) {
		case *nodev1.ExecEvent_Started_:
			// A second started means the node lost frame order. The
			// client already saw the first one, so only an error frame
			// can report it.
			cancel()
			h.writeStreamProtocolError(encoder, controller)
			return
		case *nodev1.ExecEvent_Stdout:
			sequence++
			counts.stdout += int64(len(e.Stdout))
			if data := stdout.Write(e.Stdout, sequence); data != "" {
				if err := writeCommandFrame(encoder, controller, commandOutputFrame(CommandFrameStdout, data)); err != nil {
					cancel()
					run.callerGone(r.Context(), counts)
					return
				}
			}
		case *nodev1.ExecEvent_Stderr:
			sequence++
			counts.stderr += int64(len(e.Stderr))
			if data := stderr.Write(e.Stderr, sequence); data != "" {
				if err := writeCommandFrame(encoder, controller, commandOutputFrame(CommandFrameStderr, data)); err != nil {
					cancel()
					run.callerGone(r.Context(), counts)
					return
				}
			}
		case *nodev1.ExecEvent_Exit_:
			if e.Exit == nil {
				cancel()
				h.writeStreamProtocolError(encoder, controller)
				return
			}
			// The row is final before the exit frame leaves, so a client
			// that saw the exit finds the final record.
			run.exited(r.Context(), e.Exit, counts)
			if err := h.flushStreamOutput(encoder, controller, &stdout, &stderr); err != nil {
				cancel()
				return
			}
			if err := writeCommandFrame(encoder, controller, commandExitFrame(e.Exit)); err != nil {
				cancel()
			}
			return
		default:
			// An empty or unknown event is a node protocol failure.
			cancel()
			h.writeStreamProtocolError(encoder, controller)
			return
		}
	}
}

// flushStreamOutput emits the remaining incomplete UTF-8 tails in the order
// their first bytes arrived. Complete runes were already emitted as soon as
// their continuation arrived, so only the final invalid/incomplete bytes of
// each stream are left here; invalid bytes become U+FFFD.
func (h *commandsHandler) flushStreamOutput(encoder *jsontext.Encoder, controller *frameControl, stdout, stderr *commandUTF8Stream) error {
	type tail struct {
		kind   CommandFrameType
		stream *commandUTF8Stream
		order  uint64
	}
	tails := make([]tail, 0, 2)
	if stdout.order != 0 {
		tails = append(tails, tail{kind: CommandFrameStdout, stream: stdout, order: stdout.order})
	}
	if stderr.order != 0 {
		tails = append(tails, tail{kind: CommandFrameStderr, stream: stderr, order: stderr.order})
	}
	slices.SortFunc(tails, func(a, b tail) int { return cmp.Compare(a.order, b.order) })
	for _, pending := range tails {
		if data := pending.stream.Flush(); data != "" {
			if err := writeCommandFrame(encoder, controller, commandOutputFrame(pending.kind, data)); err != nil {
				return err
			}
		}
	}
	return nil
}

// writeStreamProtocolError emits the single terminal error frame for a
// malformed node stream after the started frame went out.
func (h *commandsHandler) writeStreamProtocolError(encoder *jsontext.Encoder, controller *frameControl) {
	h.logger.Warn("api: command node stream is malformed after started")
	_ = writeCommandFrame(encoder, controller, commandProtocolErrorFrame())
}

// frameControl is what a handler writes NDJSON frames through: the response
// controller and the deadline of one frame.
type frameControl struct {
	controller *http.ResponseController
	timeout    time.Duration
}

// writeCommandFrame marshals one frame and flushes it, under the deadline of one
// frame. The encoder terminates every top-level value with a newline, which is
// the NDJSON frame separator. A failed flush or a frame the client does not take
// in time is a writer failure: the caller cancels the remote RPC.
func writeCommandFrame(encoder *jsontext.Encoder, controller *frameControl, frame CommandStreamFrame) error {
	return writeFrameDeadline(encoder, controller.controller, controller.timeout, frame)
}

// writeFrameDeadline is the one way a handler of an endless stream writes a
// frame: the write deadline is set for this frame only (a stream may be quiet
// for hours) and taken back after it, so the next wait and the next request on
// the connection have none. ErrNotSupported is the standard ResponseWriter
// behaviour for httptest and wrappers without deadlines.
func writeFrameDeadline(encoder *jsontext.Encoder, controller *http.ResponseController, timeout time.Duration, frame any) (err error) {
	d := &writeDeadlines{control: controller, piece: timeout}
	if err := d.arm(); err != nil {
		return err
	}
	defer func() {
		if clearErr := d.clear(); clearErr != nil && err == nil {
			err = clearErr
		}
	}()
	if err = json.MarshalEncode(encoder, frame); err != nil {
		return err
	}
	return d.flush()
}

// commandOutputFrame is one stdout or stderr chunk.
func commandOutputFrame(kind CommandFrameType, data string) CommandStreamFrame {
	return CommandStreamFrame{Type: kind, Data: data}
}

// commandExitFrame is the terminal frame of a command that reached an exit
// event. A timeout or signal carries an explicit null exitCode.
func commandExitFrame(exit *nodev1.ExecEvent_Exit) CommandStreamFrame {
	timedOut := exit.GetTimedOut()
	exitCode := Null[int]()
	success := false
	if !timedOut && exit.ExitCode != nil {
		exitCode = Some(int(*exit.ExitCode))
		success = *exit.ExitCode == 0 && exit.GetSignal() == "" && !exit.GetOomKilled()
	}
	return CommandStreamFrame{
		Type:     CommandFrameExit,
		ExitCode: exitCode,
		Success:  Some(success),
		TimedOut: Some(timedOut),
	}
}

// commandStreamErrorFrame is the terminal frame for a node failure after the
// started frame. A command may already have run, so it is never retryable.
func commandStreamErrorFrame(err error) CommandStreamFrame {
	apiErr := commandNodeError(err)
	return CommandStreamFrame{
		Type:      CommandFrameError,
		Error:     apiErr.Code,
		Message:   apiErr.Message,
		Retryable: Some(false),
	}
}

// commandKeyEndedFrame is the terminal frame of a stream whose API key was
// revoked or expired. The command was ended with the stream, so it is not
// retryable with the same key.
func commandKeyEndedFrame(keyErr error) CommandStreamFrame {
	apiErr := auth.KeyEndedError(keyErr, true)
	return CommandStreamFrame{
		Type:      CommandFrameError,
		Error:     apiErr.Code,
		Message:   apiErr.Message,
		Retryable: Some(false),
	}
}

// commandProtocolErrorFrame is the terminal frame for a malformed node stream.
func commandProtocolErrorFrame() CommandStreamFrame {
	return CommandStreamFrame{
		Type:      CommandFrameError,
		Error:     apierr.CodeSandboxDirectFailed,
		Message:   "the sandbox machine sent an invalid stream",
		Retryable: Some(false),
	}
}
