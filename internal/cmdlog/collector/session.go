package collector

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// violation is an event that breaks the order CollectOutput promises. The
// stream is closed and another one starts from the acknowledged offsets.
type violation string

func (v violation) Error() string { return "collector: node broke the contract: " + string(v) }

// lane runs steps of commands, at most limit at once; more wait in order.
type lane struct {
	limit, running int
	queue          []*command
}

// session is one CollectOutput stream and the commands it delivers.
type session struct {
	c      *Collector
	nodeID string
	client NodeClient
	stream grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent]
	ctx    context.Context // ends with the lease, or when the drain is over

	mu       sync.Mutex
	commands map[cmdKey]*command
	held     int64 // received bytes in memory
	closing  bool
	active   int           // commands with op set
	idle     chan struct{} // closed once closing and active == 0
	workers  sync.WaitGroup

	lookups, appends, transfers lane
	// turns has an entry for every sandbox with a command in the append lane;
	// its other commands wait here.
	turns map[string][]*command
	// recovering counts the commands that hold a range read back from the
	// journal, which the node's window does not bound; more wait.
	recovering  int
	recoverWait []*command

	acks     map[cmdKey]*nodev1.OutputAck
	ackOrder []cmdKey
	ackWake  chan struct{}
}

// collect opens one stream and serves it until it breaks, the lease is lost or
// ctx ends. It returns why the stream ended, nil when ctx ended. Nothing it
// started is left when it returns.
func (c *Collector) collect(ctx context.Context, l *lease) error {
	client, err := c.o.Dial(l.nodeID)
	if err != nil {
		return err
	}
	defer client.Close()
	sctx, cancel := context.WithCancel(l.ctx)
	defer cancel()
	// Opening may wait for a connection; ctx must be able to end that. Later
	// the stream outlives ctx for the drain.
	opened := context.AfterFunc(ctx, cancel)
	stream, err := client.CollectOutput(sctx)
	opened()
	if err != nil {
		return err
	}
	s := &session{
		c: c, nodeID: l.nodeID, client: client, stream: stream, ctx: sctx,
		commands:  map[cmdKey]*command{},
		idle:      make(chan struct{}),
		lookups:   lane{limit: c.o.Lookups},
		appends:   lane{limit: c.o.Appends},
		transfers: lane{limit: c.o.Transfers},
		turns:     map[string][]*command{},
		acks:      map[cmdKey]*nodev1.OutputAck{},
		ackWake:   make(chan struct{}, 1),
	}
	received := make(chan error, 1)
	go func() { received <- s.receive() }()
	flush, acked := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(acked)
		s.sendAcks(flush)
	}()

	ended := false
	select {
	case err = <-received:
		ended = true
	case <-ctx.Done():
	case <-sctx.Done():
	}

	// Let what runs finish: it is paid for, and what it stores now need not be
	// sent again.
	s.close()
	drain := time.NewTimer(c.o.DrainTimeout)
	defer drain.Stop()
	select {
	case <-s.idle:
	case <-drain.C:
	case <-sctx.Done():
	}
	close(flush)
	if !ended {
		// The stream still works: the node gets the last acks and confirms.
		if waitFor(sctx, acked, closeTimeout) && stream.CloseSend() == nil {
			timer := time.NewTimer(closeTimeout)
			select {
			case <-received:
				ended = true
			case <-timer.C:
			case <-sctx.Done():
			}
			timer.Stop()
		}
	}
	cancel()
	s.workers.Wait()
	<-acked
	if !ended {
		<-received
	}
	s.abandon()
	return err
}

// waitFor waits for done, at most d, and reports whether it came.
func waitFor(ctx context.Context, done <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
	case <-ctx.Done():
	}
	return false
}

// --- Events -----------------------------------------------------------------------

// receive files the node's events until the stream ends or breaks the
// contract. It never waits for anything but the node.
func (s *session) receive() error {
	for {
		ev, err := s.stream.Recv()
		if errors.Is(err, io.EOF) {
			return errors.New("collector: the node ended the stream")
		}
		if err != nil {
			return err
		}
		if err := s.event(ev); err != nil {
			return err
		}
	}
}

// event files one event.
func (s *session) event(ev *nodev1.OutputEvent) error {
	key := cmdKey{ev.GetSandboxId(), ev.GetCommandId()}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil // nobody will store it; the next stream brings it again
	}
	cmd := s.commands[key]
	if st := ev.GetStarted(); st != nil {
		if cmd != nil {
			return violation("started twice")
		}
		if st.GetStdoutOffset() < 0 || st.GetStderrOffset() < 0 {
			return violation("started at a negative offset")
		}
		cmd = &command{key: key, startedAt: st.GetStartedAtUnixMs()}
		for i, offset := range []int64{st.GetStdoutOffset(), st.GetStderrOffset()} {
			cmd.streams[i] = streamState{received: offset, acked: offset}
		}
		s.commands[key] = cmd
		s.schedule(cmd)
		return nil
	}
	if cmd == nil {
		// The node sent it before it read our discard.
		return nil
	}
	if cmd.finished != nil {
		return violation("an event after finished")
	}
	switch e := ev.GetEvent().(type) {
	case *nodev1.OutputEvent_Chunk:
		from, data := e.Chunk.GetOffset(), e.Chunk.GetData()
		if len(data) == 0 {
			return violation("an empty chunk")
		}
		if err := s.add(cmd, e.Chunk.GetStream(), from, from+int64(len(data)), data); err != nil {
			return err
		}
	case *nodev1.OutputEvent_Gap:
		if e.Gap.GetTo() <= e.Gap.GetFrom() {
			return violation("an empty gap")
		}
		if err := s.add(cmd, e.Gap.GetStream(), e.Gap.GetFrom(), e.Gap.GetTo(), nil); err != nil {
			return err
		}
	case *nodev1.OutputEvent_Finished:
		for i, end := range []int64{e.Finished.GetStdoutBytes(), e.Finished.GetStderrBytes()} {
			st := &cmd.streams[i]
			// The node skips what was acknowledged above what it had sent, up
			// to the stream's end.
			if end != st.received && (end < st.received || end > st.acked) {
				return violation("finished away from a stream's end")
			}
			st.received = end
		}
		cmd.finished = e.Finished
	default:
		return nil // an event of a later contract
	}
	s.schedule(cmd)
	return nil
}

// add files the bytes or the gap [from, to) of one stream. Callers hold s.mu.
func (s *session) add(cmd *command, stream nodev1.OutputStream, from, to int64, data []byte) error {
	var st *streamState
	switch stream {
	case nodev1.OutputStream_OUTPUT_STREAM_STDOUT:
		st = &cmd.streams[0]
	case nodev1.OutputStream_OUTPUT_STREAM_STDERR:
		st = &cmd.streams[1]
	default:
		return violation("output without a stream")
	}
	if from != st.received && (from < st.received || from > st.acked) {
		return violation("output that does not continue")
	}
	if from > st.received && len(st.spans) > 0 {
		// Can't happen: acknowledged output is not in memory. A hole here
		// would put bytes at wrong offsets, so don't go on.
		return violation("output that skips what is not stored")
	}
	st.received = to
	if cmd.complete {
		// Nothing more is taken for it; only the node's count matters.
		st.stored = max(st.stored, to)
		s.ack(cmd, false)
		return nil
	}
	st.spans = append(st.spans, span{from: from, to: to, data: data, at: time.Now()})
	s.held += int64(len(data))
	if cmd.loaded {
		s.held -= st.trim()
	}
	if s.held > window {
		return violation("more unacknowledged output than the window")
	}
	return nil
}

// --- Acks -------------------------------------------------------------------------

// ack queues an ack of what the store holds of cmd; with finished also of its
// end. Acks of one command that wait are merged. Callers hold s.mu and call it
// only with offsets the store confirmed.
func (s *session) ack(cmd *command, finished bool) {
	a := s.ackOf(cmd.key)
	for i, p := range []*int64{&a.StdoutOffset, &a.StderrOffset} {
		st := &cmd.streams[i]
		*p = max(*p, st.stored)
		st.acked = max(st.acked, st.stored)
	}
	a.Finished = a.Finished || finished
}

// discard tells the node to forget cmd and forgets it here. Callers hold s.mu.
func (s *session) discard(cmd *command) {
	s.ackOf(cmd.key).Discard = true
	s.forget(cmd)
}

// ackOf returns the waiting ack of a command. Callers hold s.mu.
func (s *session) ackOf(key cmdKey) *nodev1.OutputAck {
	a := s.acks[key]
	if a == nil {
		a = &nodev1.OutputAck{SandboxId: key.sandbox, CommandId: key.command}
		s.acks[key] = a
		s.ackOrder = append(s.ackOrder, key)
	}
	select {
	case s.ackWake <- struct{}{}:
	default:
	}
	return a
}

// forget drops everything kept of cmd. Callers hold s.mu.
func (s *session) forget(cmd *command) {
	cmd.gone = true
	for i := range cmd.streams {
		for _, sp := range cmd.streams[i].spans {
			s.held -= int64(len(sp.data))
		}
		cmd.streams[i].spans = nil
	}
	if cmd.timer != nil {
		cmd.timer.Stop()
	}
	s.settled(cmd)
	delete(s.commands, cmd.key)
}

// sendAcks sends the queued acks in order. After flush is closed it sends what
// is left and returns.
func (s *session) sendAcks(flush <-chan struct{}) {
	for last := false; ; {
		s.mu.Lock()
		acks, order := s.acks, s.ackOrder
		s.acks, s.ackOrder = map[cmdKey]*nodev1.OutputAck{}, nil
		s.mu.Unlock()
		for _, key := range order {
			if s.stream.Send(acks[key]) != nil {
				return // receive learns why
			}
		}
		if last {
			return
		}
		select {
		case <-s.ackWake:
		case <-flush:
			last = true
		case <-s.ctx.Done():
			return
		}
	}
}

// --- Scheduling ---------------------------------------------------------------------

// schedule starts the command's next step, or a timer for it, unless one runs
// or it waits for a retry. Once s.ctx has ended (the lease is lost) nothing is
// started: collect may not have closed the session yet. Callers hold s.mu.
func (s *session) schedule(cmd *command) {
	if cmd.active || cmd.rest || cmd.gone || s.ctx.Err() != nil || (s.closing && !s.mustEnd(cmd)) {
		return
	}
	if cmd.timer != nil {
		cmd.timer.Stop()
		cmd.timer = nil
	}
	next, stream, wait := cmd.plan(time.Now(), s.c.o.SegmentMax, s.c.o.FlushDelay)
	switch next {
	case opNone:
		if wait > 0 {
			s.wake(cmd, wait)
		}
		return
	case opRecover:
		if cmd.recoverWait {
			return
		}
		if !cmd.recovering {
			if s.recovering == s.c.o.Transfers {
				cmd.recoverWait = true
				s.recoverWait = append(s.recoverWait, cmd)
				return
			}
			s.recovering++
			cmd.recovering = true
		}
	}
	cmd.op, cmd.active = next, true
	if cmd.seg == nil && (next == opAppend || next == opRecover) {
		cmd.turn = stream
	}
	s.active++
	switch next {
	case opLookup:
		s.push(&s.lookups, cmd)
	case opPut, opRecover:
		s.push(&s.transfers, cmd)
	case opAppend, opFinish:
		waiting, busy := s.turns[cmd.key.sandbox]
		if busy {
			s.turns[cmd.key.sandbox] = append(waiting, cmd)
			return
		}
		s.turns[cmd.key.sandbox] = nil
		s.push(&s.appends, cmd)
	}
}

// mustEnd reports whether cmd still gets a step while the session closes: its
// object is up, and only the row makes that of use. Callers hold s.mu and cmd
// is not active.
func (s *session) mustEnd(cmd *command) bool {
	return cmd.seg != nil && cmd.seg.state == segUploaded
}

// wake schedules cmd after d. Callers hold s.mu.
func (s *session) wake(cmd *command, d time.Duration) {
	var timer *time.Timer
	timer = time.AfterFunc(d, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if cmd.timer != timer {
			return // replaced meanwhile
		}
		cmd.timer, cmd.rest = nil, false
		s.schedule(cmd)
	})
	cmd.timer = timer
}

// push runs cmd's step in l, or queues it. Callers hold s.mu.
func (s *session) push(l *lane, cmd *command) {
	if l.running == l.limit {
		l.queue = append(l.queue, cmd)
		return
	}
	l.running++
	s.workers.Go(func() {
		for cmd := cmd; cmd != nil; cmd = s.pop(l) {
			s.step(cmd)
		}
	})
}

// pop returns the next command that waits for l; nil ends the worker.
func (s *session) pop(l *lane) *command {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(l.queue) == 0 {
		l.running--
		return nil
	}
	cmd := l.queue[0]
	l.queue[0] = nil
	l.queue = l.queue[1:]
	return cmd
}

// step runs one step of cmd and schedules the next. A step queued before s.ctx
// ended does not run after.
func (s *session) step(cmd *command) {
	s.mu.Lock()
	skip := cmd.gone || s.ctx.Err() != nil || s.closing && !s.mustEnd(cmd)
	next := cmd.op
	s.mu.Unlock()
	var wait time.Duration
	if !skip {
		switch next {
		case opLookup:
			wait = s.lookup(cmd)
		case opAppend:
			wait = s.append(cmd)
		case opPut:
			s.put(cmd)
		case opRecover:
			wait = s.recover(cmd)
		case opFinish:
			wait = s.finish(cmd)
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	cmd.op, cmd.active = opNone, false
	s.active--
	if next == opAppend || next == opFinish {
		sandbox := cmd.key.sandbox
		if waiting := s.turns[sandbox]; len(waiting) > 0 {
			s.turns[sandbox] = waiting[1:]
			s.push(&s.appends, waiting[0])
		} else {
			delete(s.turns, sandbox)
		}
	}
	switch {
	case cmd.gone:
	case wait > 0:
		if !s.closing { // else it is given up: the next stream brings it again
			cmd.rest = true
			s.wake(cmd, wait)
		}
	default:
		s.schedule(cmd)
	}
	if s.closing && s.active == 0 {
		s.becomeIdle()
	}
}

// settled frees the recovery slot of cmd, if it holds one, for the next
// command that waits. Callers hold s.mu.
func (s *session) settled(cmd *command) {
	if !cmd.recovering {
		return
	}
	cmd.recovering = false
	s.recovering--
	for len(s.recoverWait) > 0 && s.recovering < s.c.o.Transfers {
		next := s.recoverWait[0]
		s.recoverWait = s.recoverWait[1:]
		next.recoverWait = false
		s.schedule(next) // takes the slot if it still needs one
	}
}

// close stops everything that has not started. Steps that run go on.
func (s *session) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closing = true
	for _, cmd := range s.commands {
		if cmd.timer != nil {
			cmd.timer.Stop()
			cmd.timer, cmd.rest = nil, false
		}
		if !cmd.active && s.mustEnd(cmd) {
			s.schedule(cmd)
		}
	}
	if s.active == 0 {
		s.becomeIdle()
	}
}

// becomeIdle says that the drain is over. Callers hold s.mu.
func (s *session) becomeIdle() {
	select {
	case <-s.idle:
	default:
		close(s.idle)
	}
}

// abandon gives up the objects of segments that were not stored. Nothing runs
// any more.
func (s *session) abandon() {
	for _, cmd := range s.commands {
		if cmd.seg != nil {
			s.c.drop(cmd.seg)
		}
	}
}
