package node

import (
	"context"
	"crypto/sha256"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// startCallTimeout bounds the guest's StartProcess.
	startCallTimeout = 30 * time.Second
	// lookCallTimeout bounds a GetProcess the node makes for itself.
	lookCallTimeout = 10 * time.Second
)

// startCaptured is StartProcess with a journal. The start runs on a goroutine
// and a context of the Manager's, so a caller that leaves can't strand a
// process without a follower; calls with the same ids meanwhile share it.
func (m *Manager) startCaptured(ctx context.Context, req *nodev1.StartProcessRequest) (*nodev1.Process, error) {
	if !outjournal.ValidCommandID(req.GetCommandId()) {
		return nil, status.Errorf(codes.InvalidArgument, "bad command_id %q", req.GetCommandId())
	}
	if req.GetProcessId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "process_id must be at least 1")
	}
	// The start runs on a context of the Manager's, which an erase cancels.
	startCtx, cancel := context.WithCancelCause(m.ctx)
	leave, err := m.work.enter(req.GetSandboxId(), "StartProcess", cancel)
	if err != nil {
		cancel(nil)
		return nil, err
	}
	owned := false
	defer func() {
		if !owned { // else runStart does it
			leave()
			cancel(nil)
		}
	}()
	v, err := m.lookup(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	c := &capture{
		ctx: startCtx, cancel: cancel, leave: leave,
		v: v, commandID: req.GetCommandId(), processID: req.GetProcessId(),
		textSum:  sha256.Sum256([]byte(req.GetCommand())),
		maxBytes: req.GetCapture().GetMaxStreamBytes(), done: make(chan struct{}),
	}
	running, err := m.beginStart(c, req)
	if err != nil {
		return nil, err
	}
	owned = running == c
	select {
	case <-running.done:
		if running.err != nil {
			return nil, erasedError(running.ctx, v.id, running.err)
		}
		return proto.CloneOf(running.proc), nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-m.ctx.Done():
		return nil, status.Error(codes.Unavailable, "the node is shutting down")
	}
}

// beginStart starts c, or returns the start in flight that c repeats.
func (m *Manager) beginStart(c *capture, req *nodev1.StartProcessRequest) (*capture, error) {
	v := c.v
	v.mu.Lock()
	defer v.mu.Unlock()
	if other := v.startLocked(c.processID); other != nil {
		if other.commandID != c.commandID || other.textSum != c.textSum {
			return nil, status.Errorf(codes.AlreadyExists, "process %d is command %s", c.processID, other.commandID)
		}
		return other, nil
	}
	client, env, err := c.admitLocked()
	if err != nil {
		return nil, err
	}
	greq := &guestv1.StartProcessRequest{
		ProcessId: req.GetProcessId(),
		Command:   req.GetCommand(),
		Cwd:       req.GetCwd(),
		Env:       mergeEnv(env, req.GetEnv()),
	}
	if !m.goSessionWork(func() { m.runStart(c, client, greq) }) {
		delete(v.captures, c)
		return nil, status.Error(codes.Unavailable, "the node is shutting down")
	}
	return c, nil
}

// startLocked returns the captured start in flight of a process. v.mu must be
// held.
func (v *vm) startLocked(processID uint32) *capture {
	for c := range v.captures {
		if c.processID == processID {
			return c
		}
	}
	return nil
}

// runStart runs one start to its outcome and hands the journal to a follower.
func (m *Manager) runStart(c *capture, client guestv1.GuestClient, greq *guestv1.StartProcessRequest) {
	defer c.cancel(nil)
	defer c.leave()
	c.proc, c.err = m.startOnce(c, client, greq)
	if c.err != nil {
		c.mu.Lock()
		if c.cut != nil {
			c.err = c.cut.err
		}
		c.mu.Unlock()
	}
	// The journal is followed from here on, also one whose start is unclear:
	// the follower settles it. Leaving captures and looking for the session
	// are one step, so a session that begins now either sees the start in
	// flight and leaves the journal to it, or is the one found here. No other
	// start of this process can begin before that, so the journal is the one.
	//
	// The pid is in the running commands before the caller has it, held by
	// the follower from here on, so ListProcesses names the command as soon
	// as StartProcess returned.
	v := c.v
	j := m.startJournal(c)
	v.mu.Lock()
	delete(v.captures, c)
	if s := v.session; s != nil && j != nil {
		seed := m.seedRunning(c, j)
		if !m.goSessionWork(func() { m.follow(s, j, seed) }) {
			m.output.running.clear(v.id, seed, j.Spec().Command)
		}
	}
	v.mu.Unlock()
	close(c.done)
}

// seedRunning sets the pid of a start that succeeded in the running commands
// and returns it, or returns 0: for a failed start, one whose journal is not
// its own, and a process that is not running. The follower that gets the
// journal holds the entry; whoever has none to give it to clears it.
func (m *Manager) seedRunning(c *capture, j *outjournal.Journal) int32 {
	p := c.proc
	if c.err != nil || c.journal != j || j.Ended() || p.GetProcessId() != c.processID ||
		p.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING || p.GetPid() <= 0 {
		return 0
	}
	m.output.running.set(c.v.id, p.GetPid(), j.Spec().Command)
	return p.GetPid()
}

// startJournal returns the journal that was left to a start which is over, or
// nil: whoever sees a start in flight leaves its process to it. A start that
// was refused has no journal of its own, but its process can be another
// command's that runs.
func (m *Manager) startJournal(c *capture) *outjournal.Journal {
	j := c.journal
	if j == nil {
		j, _ = m.output.store.ByProcess(c.v.id, c.processID)
	}
	if j == nil || j.Ended() {
		return nil
	}
	return j
}

// startOnce applies StartProcess's repeat rules, which need no guest while
// there is a journal, and starts the process if it is new.
func (m *Manager) startOnce(c *capture, client guestv1.GuestClient, greq *guestv1.StartProcessRequest) (*nodev1.Process, error) {
	store := m.output.store
	if j, ok := store.Get(c.v.id, c.commandID); ok {
		if spec := j.Spec(); spec.ProcessID != c.processID || spec.TextSum != c.textSum {
			return nil, status.Errorf(codes.AlreadyExists, "command %s is another command", c.commandID)
		}
		// A session that begins meanwhile leaves this journal to c.
		c.mu.Lock()
		c.journal = j
		c.mu.Unlock()
		p, err := guestProcess(c.ctx, client, c.processID)
		if err == nil {
			j.Start(j.Created()) // if an earlier start had no clear answer
			return p, nil
		}
		if status.Code(err) != codes.NotFound {
			return nil, err
		}
		if _, started := j.Started(); started || j.OtherBoot() {
			return nil, status.Errorf(codes.AlreadyExists, "command %s ran before and process %d is gone", c.commandID, c.processID)
		}
		// The earlier start never reached the guest: this one is the first.
		j.Abandon()
	} else if j, ok := store.ByProcess(c.v.id, c.processID); ok {
		return nil, status.Errorf(codes.AlreadyExists, "process %d is command %s", c.processID, j.Spec().Command)
	}
	// Without a journal only process_id counts: a process that exists is
	// returned and never captured again.
	if p, err := guestProcess(c.ctx, client, c.processID); status.Code(err) != codes.NotFound {
		return p, err
	}
	if err := m.createJournal(c); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(c.ctx, startCallTimeout)
	defer cancel()
	p, err := client.StartProcess(ctx, greq)
	if err != nil {
		// The guest may have started it all the same.
		found, lookErr := guestProcess(c.ctx, client, c.processID)
		if lookErr != nil {
			if status.Code(lookErr) == codes.NotFound {
				// It did not and will not: on one connection the guest sees
				// the start's cancellation before this question, starts
				// nothing for a cancelled call, and answers only after a
				// start that is under way. That leaves a guest that still
				// had the request of a connection that was replaced since:
				// such a process runs without a journal, as if it had been
				// started without capture.
				c.journal.Abandon()
			}
			return nil, err
		}
		p = found
	}
	c.journal.Start(m.now())
	if err := c.cutBefore(); err != nil {
		return nil, err
	}
	return p, nil
}

// guestProcess asks the guest for a process's record.
func guestProcess(ctx context.Context, client guestv1.GuestClient, id uint32) (*nodev1.Process, error) {
	ctx, cancel := context.WithTimeout(ctx, lookCallTimeout)
	defer cancel()
	out, err := client.GetProcess(ctx, &guestv1.GetProcessRequest{ProcessId: id, LimitBytes: 1})
	if err != nil {
		return nil, err
	}
	return checkProcess(out.GetProcess(), id)
}

// checkProcess refuses a record that can't be process id's: the guest is
// controlled by the sandbox.
func checkProcess(p *nodev1.Process, id uint32) (*nodev1.Process, error) {
	if p == nil || p.GetProcessId() != id || !validProcessState(p.GetState()) {
		return nil, status.Errorf(codes.Internal, "guest protocol: invalid record of process %d", id)
	}
	return p, nil
}
