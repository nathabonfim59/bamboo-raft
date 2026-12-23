package node

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// execCaptured is Exec with a journal. The command and its live stream behave
// as without one, except that a stop, a delete, a fence or a reset of the VM
// ends the RPC with UNAVAILABLE at the moment the journal is closed: the
// caller never gets output that the journal does not know of.
func (m *Manager) execCaptured(req *nodev1.ExecRequest, stream grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	if !outjournal.ValidCommandID(req.GetCommandId()) {
		return status.Errorf(codes.InvalidArgument, "bad command_id %q", req.GetCommandId())
	}
	journaled, err := m.work.enter(req.GetSandboxId(), "Exec", nil)
	if err != nil {
		return err
	}
	defer journaled()
	v, err := m.lookup(req.GetSandboxId())
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	c := &capture{
		v: v, commandID: req.GetCommandId(), textSum: sha256.Sum256([]byte(req.GetCommand())),
		maxBytes: req.GetCapture().GetMaxStreamBytes(), ctx: ctx, cancel: cancel,
	}
	v.mu.Lock()
	client, env, err := c.admitLocked()
	v.mu.Unlock()
	if err != nil {
		return err
	}
	defer c.forget()
	if err := m.createJournal(c); err != nil {
		return err
	}
	// Leaves nothing of a command that never reported its start.
	defer c.journal.Abandon()
	// From here on this call writes to the journal only (work.go).
	journaled()

	guest, err := client.Exec(ctx, &guestv1.ExecRequest{
		Command:        req.GetCommand(),
		Cwd:            req.GetCwd(),
		Env:            mergeEnv(env, req.GetEnv()),
		TimeoutSeconds: req.GetTimeoutSeconds(),
	})
	if err != nil {
		return m.execLost(c, stream.Context(), err)
	}
	started, exited := false, false
	// The group leader's pid is known from the Started frame until the RPC
	// returns.
	defer func() { m.output.running.clear(v.id, c.pid, c.commandID) }()
	for {
		ev, err := guest.Recv()
		if err != nil {
			switch {
			case exited:
				return nil // the caller has the exit; nothing changes it
			case errors.Is(err, io.EOF):
				err = status.Error(codes.Internal, "guest protocol: event stream ended before exit")
			}
			return m.execLost(c, stream.Context(), err)
		}
		if err := checkExecFrame(ev, &started, &exited); err != nil {
			return m.execLost(c, stream.Context(), err)
		}
		if err := m.journalExec(c, ev); err != nil {
			return err
		}
		if err := stream.Send(ev); err != nil {
			if !exited {
				m.endExec(c, nodev1.CommandStatus_COMMAND_STATUS_KILLED)
			}
			return err
		}
	}
}

// journalExec takes one frame into c's journal. An error means that the node
// ended the command before the frame: it must not be sent. A discarded
// journal takes nothing, and the live stream goes on.
func (m *Manager) journalExec(c *capture, ev *nodev1.ExecEvent) error {
	switch e := ev.GetEvent().(type) {
	case *nodev1.ExecEvent_Started_:
		c.journal.Start(m.now())
		c.pid = e.Started.GetPid()
		m.output.running.set(c.v.id, c.pid, c.commandID)
	case *nodev1.ExecEvent_Stdout:
		c.journal.Append(outjournal.Stdout, e.Stdout)
	case *nodev1.ExecEvent_Stderr:
		c.journal.Append(outjournal.Stderr, e.Stderr)
	case *nodev1.ExecEvent_Exit_:
		if c.journal.Finish(outjournal.End{Status: nodev1.CommandStatus_COMMAND_STATUS_EXITED, Exit: e.Exit}) {
			return nil // it ended by itself first, whatever happens to the VM
		}
	}
	// A cut is set before its end is recorded, so a frame that came too late
	// for the journal always finds it.
	return c.cutBefore()
}

// execLost records why an Exec's guest stream ended without an exit, and
// returns the RPC's error.
func (m *Manager) execLost(c *capture, caller context.Context, err error) error {
	if cut := c.cutBefore(); cut != nil {
		return cut
	}
	switch {
	case caller.Err() != nil:
		m.endExec(c, nodev1.CommandStatus_COMMAND_STATUS_KILLED)
	case c.v.endingVM():
		m.endExec(c, nodev1.CommandStatus_COMMAND_STATUS_STOPPED)
	default:
		m.endExec(c, nodev1.CommandStatus_COMMAND_STATUS_LOST)
	}
	return err
}

// endExec records the end of a started Exec that did not end by itself. The
// node's shutdown cancels every RPC and is no such end: the next node process
// decides then.
func (m *Manager) endExec(c *capture, st nodev1.CommandStatus) {
	if _, started := c.journal.Started(); !started || m.stopping() {
		return
	}
	c.journal.Finish(outjournal.End{Status: st, Truncated: true})
}
