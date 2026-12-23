package outjournal

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of the CollectOutput stream (node.proto, "Command output").
const (
	// MaxChunk is the most data of one OutputChunk.
	MaxChunk = 256 << 10
	// FlushBytes is how much waiting output of a stream is sent at once.
	FlushBytes = 1 << 20
	// FlushAge is how long the first waiting byte may wait.
	FlushAge = 30 * time.Second
	// MaxWindow is the most unacknowledged chunk data of one stream.
	MaxWindow = 8 << 20
	// MaxRead bounds ReadCommandOutputRequest.limit.
	MaxRead = 1 << 20
	// retryAfter is how long a command waits after its journal failed a read.
	retryAfter = time.Second
)

// collectHub is the store's record of its CollectOutput streams. Lock order:
// hub.mu, then a journal's lock, then the store's. Nothing of the write path,
// the syncer or a Watch ever takes hub.mu, and nothing sends or reads output
// under it.
type collectHub struct {
	mu   sync.Mutex
	cur  *collector   // the only stream whose acks count
	live []*collector // streams whose handler has not returned
	// senders are the streams whose sender runs. It can outlive the handler
	// for a moment, so this is not live.
	senders map[*collector]struct{}
}

// collector is one CollectOutput stream.
type collector struct {
	s      *Store
	stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent]
	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{} // closed when the handler returned

	held   atomic.Int64 // unacknowledged chunk data: the window in use
	serves atomic.Int64 // calls of serve, for tests of the cost
	ops    atomic.Int64 // steps of the timer bookkeeping, likewise

	turnMu sync.Mutex // a leaf; nothing is sent or read under it
	turn   *turn      // the event the sender is busy with, nil between two
}

// turn is one event of the sender, from before it looks at the journal until
// Send returned.
type turn struct {
	sandbox string
	over    chan struct{}
}

// begin starts the sender's turn for a sandbox. Only the sender calls it.
func (c *collector) begin(sandbox string) {
	c.turnMu.Lock()
	defer c.turnMu.Unlock()
	c.turn = &turn{sandbox: sandbox, over: make(chan struct{})}
}

// end ends the sender's turn, if it has one.
func (c *collector) end() {
	c.turnMu.Lock()
	defer c.turnMu.Unlock()
	if c.turn != nil {
		close(c.turn.over)
		c.turn = nil
	}
}

// awaitSenders waits until no stream is busy with an event of the sandbox. The
// caller has dropped its journals, so a turn that begins later finds nothing to
// send. A peer that does not read can hold a Send for as long as its stream
// lives: ctx bounds the wait.
func (s *Store) awaitSenders(ctx context.Context, sandbox string) error {
	h := &s.collect
	h.mu.Lock()
	senders := slices.Collect(maps.Keys(h.senders))
	h.mu.Unlock()
	for _, c := range senders {
		c.turnMu.Lock()
		t := c.turn
		c.turnMu.Unlock()
		if t == nil || t.sandbox != sandbox {
			continue
		}
		select {
		case <-t.over:
		case <-ctx.Done():
			return fmt.Errorf("outjournal: an event is still being sent: %w", context.Cause(ctx))
		}
	}
	return nil
}

var errReplaced = status.Error(codes.Aborted, "a newer CollectOutput stream replaced this one")

// Collect serves one CollectOutput stream (node.proto): events of every
// journal, acks applied as they arrive. A newer stream replaces the older.
//
// Goroutines: the handler (this call) only waits; a receiver applies acks; a
// sender builds and sends the events. The handler returns at once when the
// stream is cut, ends or the store closes, also while Send is blocked on flow
// control. The receiver and the sender end right after that: gRPC fails their
// Recv and Send when the handler returned, and the sender also watches the
// stream's context. Neither touches a journal's acks or the hub after the
// handler returned: the receiver's acks count only while the stream is the
// current one.
func (s *Store) Collect(stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent]) error {
	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	c := &collector{s: s, stream: stream, ctx: ctx, cancel: cancel, done: make(chan struct{})}
	h := &s.collect

	h.mu.Lock()
	if s.quitting() {
		h.mu.Unlock()
		return status.Error(codes.Unavailable, "output store closed")
	}
	older := slices.Clone(h.live)
	h.live = append(h.live, c)
	h.cur = c // from here on the older streams' acks are ignored
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		if h.cur == c {
			h.cur = nil
		}
		h.live = slices.DeleteFunc(h.live, func(o *collector) bool { return o == c })
		h.mu.Unlock()
		close(c.done)
	}()

	for _, o := range older {
		o.cancel(errReplaced)
	}
	for _, o := range older {
		select {
		case <-o.done:
		case <-ctx.Done():
			return causeStatus(ctx)
		case <-s.quit:
			return status.Error(codes.Unavailable, "output store closed")
		}
	}

	eof := make(chan struct{})
	go func() {
		for {
			ack, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				close(eof) // every ack before it was applied
				return
			}
			if err != nil {
				cancel(status.Errorf(codes.Unavailable, "collect stream: receive: %v", err))
				return
			}
			c.apply(ack)
		}
	}()
	sent := make(chan error, 1)
	h.mu.Lock()
	if h.senders == nil {
		h.senders = map[*collector]struct{}{}
	}
	h.senders[c] = struct{}{}
	h.mu.Unlock()
	go func() {
		defer func() {
			h.mu.Lock()
			delete(h.senders, c)
			h.mu.Unlock()
		}()
		defer c.end() // a turn that ended with the stream
		sent <- c.send()
	}()

	var err error
	select {
	case <-ctx.Done():
		return causeStatus(ctx)
	case <-eof:
	case err = <-sent:
		err = status.Errorf(codes.Unavailable, "collect stream: send: %v", err)
	case <-s.quit:
		err = status.Error(codes.Unavailable, "output store closed")
	}
	// A cut always wins. A stream that is no longer the current one had its
	// acks ignored, so it ends with ABORTED whether or not its cut reached the
	// context yet: not even a client's CloseSend may turn that into OK.
	if ctx.Err() != nil || !c.current() {
		return causeStatus(ctx)
	}
	return err
}

// current reports whether the stream is the one whose acks count.
func (c *collector) current() bool {
	h := &c.s.collect
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cur == c
}

// quitting reports whether Close was called.
func (s *Store) quitting() bool {
	select {
	case <-s.quit:
		return true
	default:
		return false
	}
}

// causeStatus is the status a stream ends with after its context ended.
func causeStatus(ctx context.Context) error {
	if ctx.Err() == nil {
		return errReplaced
	}
	if cause := context.Cause(ctx); cause != nil {
		if st, ok := status.FromError(cause); ok {
			return st.Err()
		}
	}
	return status.Error(codes.Unavailable, "collect stream ended")
}

// apply takes one ack from the client. It decides under the hub's lock, so an
// ack that comes after the cut changes nothing. Nothing the client sends can
// fail: bad ids and unknown commands are ignored, offsets are clamped by the
// journal.
func (c *collector) apply(ack *nodev1.OutputAck) {
	h := &c.s.collect
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cur != c {
		return
	}
	j, ok := c.s.Get(ack.GetSandboxId(), ack.GetCommandId())
	if !ok {
		return
	}
	if ack.GetDiscard() {
		j.Discard()
		return
	}
	j.Ack(ack.GetStdoutOffset(), ack.GetStderrOffset(), ack.GetFinished())
}

// sentRun is a run of chunk data that was sent and is not acknowledged.
type sentRun struct{ from, to int64 }

// cmd is what the sender knows of one command on this stream.
type cmd struct {
	j                 *Journal
	started, finished bool
	gone              bool
	queued            bool     // in the run queue
	inStarved         bool     // in the queue of commands that wait for window
	sent              [2]int64 // where the next piece begins, at least the acked offset
	runs              [2][]sentRun
	drain             [2]int64 // a flush in progress sends up to here
	first             [2]struct {
		pos int64
		due time.Time // when the first waiting byte has waited FlushAge
		ok  bool
	}
	starved [2]bool
	// starvedAt is where a stream was when it began to wait for window; a
	// skip past it ends the wait.
	starvedAt [2]int64
	// wake is when the first waiting byte of a stream has waited long enough;
	// retry is when a stream may be read again after its journal failed. Zero:
	// no wait. Only retry holds back a flush: output that must leave now
	// does not wait for its age.
	wake, retry [2]time.Time
	woken       bool // its turn in the queue of starved commands: one chunk
	turn        int  // the stream to try first
	// Place in the timer heap, -1 when absent, and the key it was put with.
	heapAt  int
	heapDue time.Time
}

// trim forgets the runs below offset and returns the bytes it freed.
func (cm *cmd) trim(i int, offset int64) (freed int64) {
	runs := cm.runs[i]
	k := 0
	for k < len(runs) && runs[k].to <= offset {
		freed += runs[k].to - runs[k].from
		k++
	}
	if k < len(runs) && runs[k].from < offset {
		freed += offset - runs[k].from
		runs[k].from = offset
	}
	if k > 0 {
		cm.runs[i] = slices.Delete(runs, 0, k)
	}
	return freed
}

// add records a sent chunk, joined to the one before when contiguous.
func (cm *cmd) add(i int, from, to int64) {
	if k := len(cm.runs[i]); k > 0 && cm.runs[i][k-1].to == from {
		cm.runs[i][k-1].to = to
		return
	}
	cm.runs[i] = append(cm.runs[i], sentRun{from, to})
}

// wakeKey is the earliest time a stream of the command waits for.
func (cm *cmd) wakeKey() time.Time {
	var key time.Time
	for _, w := range slices.Concat(cm.wake[:], cm.retry[:]) {
		if !w.IsZero() && (key.IsZero() || w.Before(key)) {
			key = w
		}
	}
	return key
}

// timerHeap orders the commands that wait for a time by their earliest one.
type timerHeap []*cmd

func (h timerHeap) Len() int           { return len(h) }
func (h timerHeap) Less(a, b int) bool { return h[a].heapDue.Before(h[b].heapDue) }
func (h timerHeap) Swap(a, b int) {
	h[a], h[b] = h[b], h[a]
	h[a].heapAt, h[b].heapAt = a, b
}
func (h *timerHeap) Push(x any) {
	cm := x.(*cmd)
	cm.heapAt = len(*h)
	*h = append(*h, cm)
}
func (h *timerHeap) Pop() any {
	old := *h
	cm := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	cm.heapAt = -1
	return cm
}

// loop is the state of the sender. Only its goroutine uses it.
type loop struct {
	c       *collector
	w       *Watch
	cmds    map[*Journal]*cmd
	runq    []*cmd // commands with something to look at, in turn
	head    int
	timers  timerHeap
	starved []*cmd // commands that wait for window, in the order they began
	shead   int
	nstarve int  // how many of them are live
	pending *cmd // the one woken, until its turn is over
}

// send builds and sends events until the stream ends. Every command that has
// something to say is in the run queue, and one event of the one at its head
// goes out per turn, after which it goes to the back: commands take turns.
// Watch tells which journals have news, so idle ones cost nothing. A heap holds
// the commands that wait for a time. A command that wants a chunk while the
// window is full, or while others already wait for it, goes to the end of the
// queue of starved commands; whenever the window has room the command at the
// head of that queue gets one turn, which is one chunk, and goes to the end of
// the queue again if it still waits.
func (c *collector) send() error {
	l := &loop{c: c, w: c.s.Watch(), cmds: map[*Journal]*cmd{}}
	defer l.w.Close()
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if c.ctx.Err() != nil {
			return causeStatus(c.ctx)
		}
		for _, j := range l.w.Take() {
			cm := l.cmds[j]
			if cm == nil {
				cm = &cmd{j: j, heapAt: -1}
				l.cmds[j] = cm
			}
			l.enqueue(cm)
		}
		now := time.Now()
		for len(l.timers) > 0 && !l.timers[0].heapDue.After(now) {
			c.ops.Add(1)
			cm := heap.Pop(&l.timers).(*cmd)
			l.enqueue(cm)
		}
		if c.held.Load() < MaxWindow {
			l.wakeStarved()
		}
		if cm := l.pop(); cm != nil {
			// Before the journal is looked at: Erase drops it first and then
			// waits for this turn.
			c.begin(cm.j.spec.Sandbox)
			ev := l.serve(cm, now)
			l.rekey(cm)
			if ev == nil {
				c.end()
				continue
			}
			l.enqueue(cm)
			ev.SandboxId, ev.CommandId = cm.j.spec.Sandbox, cm.j.spec.Command
			if err := c.stream.Send(ev); err != nil {
				return err
			}
			c.end()
			continue
		}
		var wake <-chan time.Time
		if len(l.timers) > 0 {
			c.ops.Add(1)
			timer.Reset(max(time.Until(l.timers[0].heapDue), time.Millisecond))
			wake = timer.C
		}
		select {
		case <-l.w.C():
		case <-wake:
		case <-c.ctx.Done():
		}
		timer.Stop()
	}
}

func (l *loop) enqueue(cm *cmd) {
	if cm.queued || cm.gone {
		return
	}
	cm.queued = true
	l.runq = append(l.runq, cm)
}

func (l *loop) pop() *cmd {
	for l.head < len(l.runq) {
		cm := l.runq[l.head]
		l.runq[l.head] = nil
		l.head++
		if l.head > 64 && l.head*2 > len(l.runq) {
			l.runq = slices.Delete(l.runq, 0, l.head)
			l.head = 0
		}
		cm.queued = false
		if !cm.gone {
			return cm
		}
	}
	return nil
}

// rekey puts the command's earliest wait into the timer heap.
func (l *loop) rekey(cm *cmd) {
	key := cm.wakeKey()
	if cm.gone {
		key = time.Time{}
	}
	switch {
	case key.IsZero() && cm.heapAt >= 0:
		l.c.ops.Add(1)
		heap.Remove(&l.timers, cm.heapAt)
	case key.IsZero():
	case cm.heapAt < 0:
		l.c.ops.Add(1)
		cm.heapDue = key
		heap.Push(&l.timers, cm)
	case !cm.heapDue.Equal(key):
		l.c.ops.Add(1)
		cm.heapDue = key
		heap.Fix(&l.timers, cm.heapAt)
	}
}

// starve puts a command that waits for window at the end of the queue. A
// command stays in the queue while one of its streams is flagged starved.
func (l *loop) starve(cm *cmd) {
	if cm.inStarved || cm.gone {
		return
	}
	cm.inStarved = true
	l.nstarve++
	l.starved = append(l.starved, cm)
}

// wakeStarved gives a turn to the command at the head of the queue. Called
// whenever the window has room. Only one is woken at a time and it keeps the
// head until the turn is over (see serve). No other command sends a chunk
// meanwhile, since they all go to the queue, so the room it was woken for is
// still there when it is served.
func (l *loop) wakeStarved() {
	if l.pending != nil {
		return
	}
	for l.shead < len(l.starved) {
		cm := l.starved[l.shead]
		if !cm.inStarved { // forgotten meanwhile
			l.popStarved()
			continue
		}
		cm.woken = true
		l.pending = cm
		l.enqueue(cm)
		return
	}
}

// popStarved removes the first entry of the queue.
func (l *loop) popStarved() {
	l.starved[l.shead] = nil
	l.shead++
	if l.shead > 64 && l.shead*2 > len(l.starved) {
		l.starved = slices.Delete(l.starved, 0, l.shead)
		l.shead = 0
	}
}

// forget drops a command whose journal is gone and frees its window.
func (l *loop) forget(cm *cmd) {
	cm.gone = true
	if cm.inStarved {
		cm.inStarved = false
		l.nstarve--
	}
	var freed int64
	for i := range cm.runs {
		freed += cm.trim(i, 1<<62)
	}
	l.c.held.Add(-freed)
	delete(l.cmds, cm.j)
}

// serve returns the next event of a command, or nil when it has nothing to
// say now. A command that waits for a time has a wake time (and so a place in
// the heap), one that waits for window is in l.starved; any other waits for
// news from the Watch.
func (l *loop) serve(cm *cmd, now time.Time) *nodev1.OutputEvent {
	c := l.c
	c.serves.Add(1)
	defer func() {
		// The turn is used up, and a turn is one chunk: the command leaves the
		// head of the queue whatever it sent, and goes to the end of the queue
		// if one of its streams still waits for window.
		if !cm.woken {
			return
		}
		cm.woken = false
		l.pending = nil
		if cm.inStarved {
			cm.inStarved = false
			l.nstarve--
			if l.shead < len(l.starved) && l.starved[l.shead] == cm {
				l.popStarved()
			}
			if cm.starved[0] || cm.starved[1] {
				l.starve(cm)
			}
		}
	}()
	st := cm.j.Status()
	if st.Dropped {
		l.forget(cm)
		return nil
	}
	if st.Started.IsZero() {
		return nil
	}
	var freed int64
	for i := range cm.runs {
		freed += cm.trim(i, st.Acked[i])
		cm.sent[i] = max(cm.sent[i], st.Acked[i]) // an ack can skip ahead
	}
	c.held.Add(-freed)
	if !cm.started {
		cm.started = true
		cm.sent = st.Acked
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Started{Started: &nodev1.OutputStarted{
			StartedAtUnixMs: st.Started.UnixMilli(), ProcessId: cm.j.spec.ProcessID,
			StdoutOffset: st.Acked[0], StderrOffset: st.Acked[1],
		}}}
	}
	for i := range cm.wake {
		// Due; else the heap would hand it back at once.
		if !now.Before(cm.wake[i]) {
			cm.wake[i] = time.Time{}
		}
		if !now.Before(cm.retry[i]) {
			cm.retry[i] = time.Time{}
		}
	}
	for k := range 2 {
		i := (cm.turn + k) % 2
		if ev := l.piece(cm, &st, i, now); ev != nil {
			cm.turn = 1 - i
			return ev
		}
	}
	if st.End != nil && !cm.finished && cm.sent[0] >= st.End.StdoutBytes && cm.sent[1] >= st.End.StderrBytes {
		cm.finished = true
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Finished{Finished: st.End}}
	}
	return nil
}

// piece is the next chunk or gap of one stream, or nil. now is the process
// clock; the store's clock only tells how old the first waiting byte is.
func (l *loop) piece(cm *cmd, st *Status, i int, now time.Time) *nodev1.OutputEvent {
	c := l.c
	pos := cm.sent[i]
	if pos >= st.Synced[i] {
		cm.starved[i] = false // nothing left to wait for
		return nil
	}
	if cm.starved[i] {
		switch {
		case pos != cm.starvedAt[i]:
			cm.starved[i] = false // it moved: a gap needs no window
		case cm.woken && c.held.Load() < MaxWindow:
			cm.starved[i] = false // its turn
		default:
			return nil // waits on, in its place in the queue
		}
	}
	if now.Before(cm.retry[i]) {
		return nil
	}
	stream := Stream(i)
	flush := st.End != nil || cm.drain[i] > pos || st.Synced[i]-pos >= FlushBytes
	if !flush {
		// The first waiting byte tells how long the output waited. The due
		// time is worked out once, on the process clock, from an age that
		// is clamped: a store clock that jumped can't stretch the wait.
		if !cm.first[i].ok || cm.first[i].pos != pos {
			p, ok, err := cm.j.Next(stream, pos, 1)
			if err != nil {
				cm.retry[i] = now.Add(retryAfter)
				return nil
			}
			if !ok {
				return nil
			}
			if len(p.Data) == 0 {
				return l.gap(cm, i, p)
			}
			age := min(max(c.s.opts.Now().Sub(p.At), 0), FlushAge)
			cm.first[i].pos, cm.first[i].due, cm.first[i].ok = pos, now.Add(FlushAge-age), true
		}
		if now.Before(cm.first[i].due) {
			cm.wake[i] = cm.first[i].due
			return nil
		}
	}
	// Once a chunk leaves, so does everything synced now: those bytes did
	// not have to wait for their own turn.
	cm.drain[i] = max(cm.drain[i], st.Synced[i])
	left := MaxWindow - c.held.Load()
	p, ok, err := cm.j.Next(stream, pos, int(max(1, min(MaxChunk, left))))
	if err != nil {
		cm.retry[i] = now.Add(retryAfter)
		return nil
	}
	if !ok {
		return nil
	}
	cm.first[i].ok = false
	if len(p.Data) == 0 {
		return l.gap(cm, i, p)
	}
	if left <= 0 || l.nstarve > 0 && !cm.woken {
		// No window, or others wait for it and this is not its turn: to the
		// end of the queue.
		cm.starved[i], cm.starvedAt[i] = true, pos
		l.starve(cm)
		return nil
	}
	cm.sent[i] = p.To
	cm.add(i, p.From, p.To)
	c.held.Add(int64(len(p.Data)))
	return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Chunk{Chunk: &nodev1.OutputChunk{
		Stream: streamName(i), Offset: p.From, Data: p.Data, Seq: p.Seq, AtUnixMs: p.At.UnixMilli(),
	}}}
}

func (l *loop) gap(cm *cmd, i int, p Piece) *nodev1.OutputEvent {
	cm.sent[i] = p.To
	cm.first[i].ok = false
	return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Gap{Gap: &nodev1.OutputGap{
		Stream: streamName(i), From: p.From, To: p.To,
	}}}
}

// streamName maps a Stream to the wire enum.
func streamName(i int) nodev1.OutputStream {
	if i == int(Stdout) {
		return nodev1.OutputStream_OUTPUT_STREAM_STDOUT
	}
	return nodev1.OutputStream_OUTPUT_STREAM_STDERR
}
