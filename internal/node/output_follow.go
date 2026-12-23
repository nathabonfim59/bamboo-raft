package node

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// followEvery is how often a follower looks at its process and the size
	// of its logs, and how long it waits after an error.
	followEvery = time.Second
	// followWindow is how much of a log one GetProcess reads.
	followWindow = 256 << 10
	// outputDrainBound bounds StopVM's wait for the output of a VM's detached
	// processes, all together.
	outputDrainBound = 10 * time.Second
)

// Why a follower stops reading the guest for now.
var (
	errNoRoom     = errors.New("node: no room in the output journal")
	errStreamFull = errors.New("node: an output stream takes no more")
	errLogMoved   = errors.New("node: a process log is shorter than its journal")
)

// followClaim is the right to write a detached process's journal. done is
// closed when it ends.
type followClaim struct {
	session *readySession // nil for StopVM's drain
	done    chan struct{}
}

// claim waits until nobody else follows j and takes it. ok is false when ctx
// ended first, or when a follower of s or of a newer session has it.
func (o *outputs) claim(ctx context.Context, j *outjournal.Journal, s *readySession) (release func(), ok bool) {
	mine := &followClaim{session: s, done: make(chan struct{})}
	for {
		o.mu.Lock()
		held := o.followers[j]
		if held == nil {
			if o.followers == nil {
				o.followers = map[*outjournal.Journal]*followClaim{}
			}
			o.followers[j] = mine
			o.mu.Unlock()
			return func() {
				o.mu.Lock()
				delete(o.followers, j)
				o.mu.Unlock()
				close(mine.done)
			}, true
		}
		o.mu.Unlock()
		if s != nil && held.session != nil && held.session.gen >= s.gen {
			return nil, false
		}
		select {
		case <-held.done: // an ended session's follower, about to return
		case <-ctx.Done():
			return nil, false
		}
	}
}

// followSession starts a follower for every detached process of the session's
// VM whose journal has no end. One whose start is still in flight is left to
// that start.
func (m *Manager) followSession(s *readySession) {
	for _, j := range m.unfinishedProcesses(s.sandboxID) {
		s.vm.mu.Lock()
		starting := s.vm.startLocked(j.Spec().ProcessID) != nil
		s.vm.mu.Unlock()
		if !starting {
			m.goSessionWork(func() { m.follow(s, j, 0) })
		}
	}
}

// follow copies a detached process's output into its journal until the
// process or the session ends. The end of the session is not the end of the
// process: it records nothing then.
//
// seed is the pid that the start handing the process over set in the running
// commands for it (see seedRunning), 0 for none: the follower holds that entry
// from the start and gives it back like one it set itself.
func (m *Manager) follow(s *readySession, j *outjournal.Journal, seed int32) {
	f := &follower{client: s.client, j: j, id: j.Spec().ProcessID, running: &m.output.running, sandbox: s.sandboxID, pid: seed}
	release, ok := m.output.claim(s.ctx, j, s)
	if !ok {
		// Another follower has the process, with a hold of its own.
		f.forget()
		return
	}
	defer release()
	// The command is no longer known to run once its follower stops.
	defer f.forget()
	for s.ctx.Err() == nil && !j.Ended() {
		f.step(s.ctx)
	}
}

// follower reads one detached process for its journal. The guest is
// controlled by the sandbox: no size or offset it names is trusted further
// than "read there", and what is kept is bounded by the journal.
type follower struct {
	client guestv1.GuestClient
	j      *outjournal.Journal
	id     uint32
	// running and sandbox: where the follower tells ListProcesses which
	// group leader runs this command (see runningCommands). pid is the one
	// it set, 0 for none.
	running *runningCommands
	sandbox string
	pid     int32
}

// observe takes a record of the process into the running commands: a RUNNING
// record with a pid sets the command's leader, any other record removes it.
func (f *follower) observe(p *nodev1.Process) {
	if f.running == nil {
		return
	}
	if p.GetState() == nodev1.ProcessState_PROCESS_STATE_RUNNING && p.GetPid() > 0 && !f.j.Ended() {
		if f.pid != p.GetPid() {
			f.forget()
			f.running.set(f.sandbox, p.GetPid(), f.j.Spec().Command)
			f.pid = p.GetPid()
		}
		return
	}
	f.forget()
}

// forget removes the command from the running commands.
func (f *follower) forget() {
	if f.running != nil && f.pid != 0 {
		f.running.clear(f.sandbox, f.pid, f.j.Spec().Command)
		f.pid = 0
	}
}

// step looks at the process and then follows it one way: to its end if it
// ended, with AttachProcess, or by windows when one stream takes no more. It
// returns when something changed or went wrong, never without having waited
// or made progress.
//
// A sandbox can put something that is not a regular file in a log's place. The
// guest reads that as an empty log, so the stream is cut and the end recorded
// like any other. A guest from before that answers INTERNAL for as long as the
// file is there: the journal then gets its end when the VM's does. A guest that
// never answers a process whose start is not confirmed does not keep it open
// for ever either: endUnconfirmed (output_restart.go) ends it LOST.
func (f *follower) step(ctx context.Context) {
	p, err := f.look(ctx)
	switch {
	case status.Code(err) == codes.NotFound:
		f.gone()
		return
	case err != nil:
		pause(ctx, followEvery)
		return
	}
	if p.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING {
		if f.close(ctx, p) != nil {
			pause(ctx, followEvery)
		}
		return
	}
	outFull, errFull := f.full(outjournal.Stdout), f.full(outjournal.Stderr)
	switch {
	case outFull && errFull:
		// Only the end is missing.
	case outFull || errFull:
		// An attached stream would bring both logs.
		err = f.copy(ctx, p, false)
	default:
		var ended *nodev1.Process
		if ended, err = f.attach(ctx); ended != nil {
			err = f.close(ctx, ended)
		}
	}
	switch {
	case f.j.Ended(), errors.Is(err, errStreamFull):
		// The next step differs.
	case errors.Is(err, errNoRoom):
		// The guest's log keeps the bytes. The process can end meanwhile.
		wctx, cancel := context.WithTimeout(ctx, followEvery)
		defer cancel()
		if err := f.j.WaitRoom(wctx); err != nil && wctx.Err() == nil {
			pause(ctx, followEvery)
		}
	default:
		pause(ctx, followEvery)
	}
}

// full reports whether a stream takes no more, ever.
func (f *follower) full(stream outjournal.Stream) bool {
	_, capped := f.j.Offer(stream, nil)
	return capped
}

// look asks for the process's record and cuts the streams whose log is
// shorter than the journal. It also records the start of a process whose
// start had no clear answer.
func (f *follower) look(ctx context.Context) (*nodev1.Process, error) {
	out, err := f.window(ctx, f.j.End(outjournal.Stdout), f.j.End(outjournal.Stderr), 1)
	if err != nil {
		return nil, err
	}
	f.j.Start(f.j.Created())
	return out.GetProcess(), nil
}

// window reads both logs from the given offsets, at most limit bytes each. A
// log that ends before its offset is shorter than it was: capture of that
// stream stops.
func (f *follower) window(ctx context.Context, outAt, errAt int64, limit uint32) (*nodev1.ProcessOutput, error) {
	ctx, cancel := context.WithTimeout(ctx, lookCallTimeout)
	defer cancel()
	out, err := f.client.GetProcess(ctx, &guestv1.GetProcessRequest{
		ProcessId: f.id, StdoutOffset: &outAt, StderrOffset: &errAt, LimitBytes: limit,
	})
	if err != nil {
		return nil, err
	}
	if _, err := checkProcess(out.GetProcess(), f.id); err != nil {
		return nil, err
	}
	f.observe(out.GetProcess())
	if out.GetStdoutOffset() > outAt || out.GetStderrOffset() > errAt {
		return nil, status.Error(codes.Internal, "guest protocol: process output from a later offset")
	}
	if outAt != skipLog && out.GetStdoutOffset() < outAt {
		f.j.CutStream(outjournal.Stdout)
	}
	if errAt != skipLog && out.GetStderrOffset() < errAt {
		f.j.CutStream(outjournal.Stderr)
	}
	return out, nil
}

// skipLog is an offset at which no log has anything to read.
const skipLog int64 = math.MaxInt64

// copy reads each stream from the journal's end up to the size p has for it.
// With last nothing will be read later, so what the journal does not take
// becomes a gap; without, errNoRoom asks to come back.
func (f *follower) copy(ctx context.Context, p *nodev1.Process, last bool) error {
	for stream, size := range [2]int64{p.GetStdoutSize(), p.GetStderrSize()} {
		if err := f.copyStream(ctx, outjournal.Stream(stream), size, last); err != nil {
			return err
		}
	}
	return nil
}

func (f *follower) copyStream(ctx context.Context, stream outjournal.Stream, size int64, last bool) error {
	if size < f.j.End(stream) {
		f.j.CutStream(stream)
		return nil
	}
	for !f.full(stream) && f.j.End(stream) < size {
		at := f.j.End(stream)
		from := [2]int64{skipLog, skipLog}
		from[stream] = at
		out, err := f.window(ctx, from[0], from[1], uint32(min(followWindow, size-at)))
		if err != nil {
			return err
		}
		data := [2][]byte{out.GetStdout(), out.GetStderr()}[stream]
		if len(data) == 0 {
			// The log had size bytes and now ends here.
			f.j.CutStream(stream)
			return nil
		}
		data = data[:min(int64(len(data)), size-at)]
		if n, capped := f.j.Offer(stream, data); n < len(data) && !capped {
			if !last {
				return errNoRoom
			}
			break
		}
	}
	if last {
		f.j.Gap(stream, size)
	}
	return nil
}

// close takes what an ended process's logs still hold and records its end.
func (f *follower) close(ctx context.Context, p *nodev1.Process) error {
	if err := f.copy(ctx, p, true); err != nil {
		return err
	}
	if p.GetState() == nodev1.ProcessState_PROCESS_STATE_EXITED && p.GetExit() != nil {
		f.j.Finish(outjournal.End{Status: nodev1.CommandStatus_COMMAND_STATUS_EXITED, Exit: p.GetExit()})
	} else {
		f.j.Finish(outjournal.End{Status: nodev1.CommandStatus_COMMAND_STATUS_LOST, Truncated: true})
	}
	return nil
}

// gone settles a journal whose process the guest does not know: it never
// started, or nobody will see its end.
func (f *follower) gone() {
	if _, started := f.j.Started(); started || f.j.OtherBoot() {
		f.j.Finish(outjournal.End{Status: nodev1.CommandStatus_COMMAND_STATUS_LOST, Truncated: true})
		return
	}
	f.j.Abandon()
}

// attach follows the process with AttachProcess from the journal's end. It
// returns the record of a process that ended, or why it stopped.
func (f *follower) attach(ctx context.Context) (*nodev1.Process, error) {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	outAt, errAt := f.j.End(outjournal.Stdout), f.j.End(outjournal.Stderr)
	st, err := f.client.AttachProcess(ctx, &guestv1.AttachProcessRequest{ProcessId: f.id, StdoutOffset: outAt, StderrOffset: errAt})
	if err != nil {
		return nil, err
	}
	// The stream says nothing when a log gets shorter.
	wg.Go(func() {
		for ctx.Err() == nil {
			pause(ctx, followEvery)
			if f.j.Ended() { // discarded, or ended with its VM
				cancel()
			} else if ctx.Err() == nil {
				_, _ = f.look(ctx) // an error shows on the stream or at the next look
			}
		}
	})
	attached, exited := false, false
	var outNext, errNext int64
	for {
		ev, err := st.Recv()
		if err != nil {
			return nil, err
		}
		if err := checkProcessFrame(ev, f.id, &attached, &exited, &outNext, &errNext); err != nil {
			return nil, err
		}
		switch e := ev.GetEvent().(type) {
		case *nodev1.ProcessEvent_Attached_:
			if outNext != outAt || errNext != errAt {
				return nil, errLogMoved
			}
		case *nodev1.ProcessEvent_Stdout:
			err = f.offer(outjournal.Stdout, e.Stdout.GetData())
		case *nodev1.ProcessEvent_Stderr:
			err = f.offer(outjournal.Stderr, e.Stderr.GetData())
		case *nodev1.ProcessEvent_Exit:
			return e.Exit, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// offer gives the journal a chunk of the attached stream. After an error the
// stream is ahead of the journal and must be opened again.
func (f *follower) offer(stream outjournal.Stream, data []byte) error {
	switch n, capped := f.j.Offer(stream, data); {
	case capped:
		return errStreamFull
	case n < len(data):
		return errNoRoom
	}
	return nil
}

// stopCommands ends a VM's captured commands for a StopVM that is past
// refusing. With a client, which is the guest connection the VM had while it
// was READY, it first takes the detached processes' output up to now, for at
// most outputDrainBound: a process whose output is complete then ends without
// `truncated`. Execs go on until the cut.
func (m *Manager) stopCommands(v *vm, client guestv1.GuestClient) {
	if client != nil {
		m.drainProcesses(v, client)
	}
	m.endCommands(m.commandsOf(v), nodev1.CommandStatus_COMMAND_STATUS_STOPPED)
}

// drainProcesses reads every detached process of v up to the size its logs
// have when it is asked, and records its end. What is left without an end was
// not read completely.
func (m *Manager) drainProcesses(v *vm, client guestv1.GuestClient) {
	ctx, cancel := context.WithTimeout(m.ctx, outputDrainBound)
	defer cancel()
	var wg sync.WaitGroup
	starting := map[uint32]bool{}
	for _, c := range v.captured() {
		if c.processID == 0 {
			continue
		}
		starting[c.processID] = true
		wg.Go(func() {
			select {
			case <-c.done:
				if j := m.startJournal(c); j != nil {
					m.drainProcess(ctx, client, j)
				}
			case <-ctx.Done():
			}
		})
	}
	for _, j := range m.unfinishedProcesses(v.id) {
		if !starting[j.Spec().ProcessID] {
			wg.Go(func() { m.drainProcess(ctx, client, j) })
		}
	}
	wg.Wait()
}

func (m *Manager) drainProcess(ctx context.Context, client guestv1.GuestClient, j *outjournal.Journal) {
	release, ok := m.output.claim(ctx, j, nil) // the session's follower is leaving
	if !ok {
		return
	}
	defer release()
	f := &follower{client: client, j: j, id: j.Spec().ProcessID}
	p, err := f.look(ctx)
	switch {
	case status.Code(err) == codes.NotFound:
		f.gone()
	case err != nil:
	case p.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING:
		_ = f.close(ctx, p) // the cut records what this could not
	case f.copy(ctx, p, true) == nil:
		j.Finish(outjournal.End{Status: nodev1.CommandStatus_COMMAND_STATUS_STOPPED})
	}
}
