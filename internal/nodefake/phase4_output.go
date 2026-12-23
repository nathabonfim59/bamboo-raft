package nodefake

// Phase 4 command output: journals, CollectOutput and ReadCommandOutput
// (node.proto: "Command output").

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Limits of the Phase 4 output contract (node.proto).
const (
	// MaxOutputChunk bounds OutputChunk.data.
	MaxOutputChunk = 256 << 10
	// OutputFlushBytes is how much waiting output is sent at once.
	OutputFlushBytes = 1 << 20
	// MaxUnackedOutput bounds the unacknowledged chunk data of a
	// CollectOutput stream.
	MaxUnackedOutput = 8 << 20
	// MaxReadOutput bounds ReadCommandOutputRequest.limit.
	MaxReadOutput = 1 << 20
	// journalSyncEvery is the journals' sync period.
	journalSyncEvery = time.Second
	// outputPoll is how often followers and the collector look for work.
	outputPoll = 10 * time.Millisecond
)

var commandIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

type journalKey struct{ sandbox, command string }

// journal is one captured command's output. Guarded by Node.mu.
type journal struct {
	key       journalKey
	order     uint64 // creation order
	processID uint32 // 0 for an Exec
	text      string // the command, to recognize a repeated StartProcess
	limit     uint64 // Capture.max_stream_bytes
	started   int64  // unix ms; 0 until the command runs
	streams   [2]journalStream
	writes    uint64    // OutputChunk.seq of the last write
	synced    time.Time // last periodic sync
	truncated bool
	end       *nodev1.OutputFinished // nil while the command runs
	dropped   bool                   // acknowledged, discarded or erased
}

// journalStream is stdout or stderr of a journal.
type journalStream struct {
	segs    []segment // contiguous, from acked to end
	end     int64     // bytes the command wrote so far, gaps included
	acked   int64
	durable int64 // synced up to here
	cut     bool  // the guest's log shrank: no more capture
}

// segment is one kept write, or a gap.
type segment struct {
	from, to int64
	data     []byte // nil for a gap
	seq      uint64
	at       time.Time
}

// streamOf maps the wire enum to an index of journal.streams.
func streamOf(s nodev1.OutputStream) (int, bool) {
	switch s {
	case nodev1.OutputStream_OUTPUT_STREAM_STDOUT:
		return 0, true
	case nodev1.OutputStream_OUTPUT_STREAM_STDERR:
		return 1, true
	}
	return 0, false
}

func streamName(i int) nodev1.OutputStream { return nodev1.OutputStream(i + 1) }

// wantsCapture checks a request's capture fields and reports whether the
// command gets a journal.
func (n *Node) wantsCapture(commandID string, c *nodev1.Capture) (bool, error) {
	if n.DisablePhase4 || !c.GetEnabled() {
		return false, nil
	}
	if !commandIDPattern.MatchString(commandID) {
		return false, status.Errorf(codes.InvalidArgument, "bad command_id %q", commandID)
	}
	return true, nil
}

// newJournalLocked creates a journal for a command about to start. Callers
// hold n.mu.
func (n *Node) newJournalLocked(sandbox, commandID string, processID uint32, text string, limit uint64) (*journal, error) {
	if err := n.startableLocked(sandbox); err != nil { // EraseSandbox may have scanned already
		return nil, err
	}
	key := journalKey{sandbox, commandID}
	if n.journals[key] != nil {
		return nil, status.Errorf(codes.AlreadyExists, "command %s exists", commandID)
	}
	n.journalSeq++
	j := &journal{key: key, order: n.journalSeq, processID: processID, text: text, limit: limit, synced: time.Now()}
	n.journals[key] = j
	return j, nil
}

// checkRepeatLocked refuses a captured StartProcess that uses a command_id or
// a process_id the node knows for another command. Callers hold n.mu.
func (n *Node) checkRepeatLocked(req *nodev1.StartProcessRequest) error {
	j := n.journals[journalKey{req.GetSandboxId(), req.GetCommandId()}]
	if j != nil && (j.processID != req.GetProcessId() || j.text != req.GetCommand()) {
		return status.Errorf(codes.AlreadyExists, "command %s is another command", req.GetCommandId())
	}
	if other := n.journalOfProcessLocked(req.GetSandboxId(), req.GetProcessId()); other != nil && other != j {
		return status.Errorf(codes.AlreadyExists, "process %d is command %s", req.GetProcessId(), other.key.command)
	}
	return nil
}

// journalOfProcessLocked returns the journal of a detached process, if the
// node holds one. Callers hold n.mu.
func (n *Node) journalOfProcessLocked(sandbox string, processID uint32) *journal {
	for key, j := range n.journals {
		if key.sandbox == sandbox && j.processID == processID {
			return j
		}
	}
	return nil
}

// dropJournalLocked removes a journal; its command, if still running, is not
// captured any more. Callers hold n.mu.
func (n *Node) dropJournalLocked(j *journal) {
	if j.dropped {
		return
	}
	j.dropped = true
	for i := range j.streams {
		n.releaseLocked(&j.streams[i], j.streams[i].end)
	}
	delete(n.journals, j.key)
}

// releaseLocked frees a stream's bytes below offset. Callers hold n.mu.
func (n *Node) releaseLocked(s *journalStream, offset int64) {
	for len(s.segs) > 0 && s.segs[0].to <= offset {
		n.journalHeld -= int64(len(s.segs[0].data))
		s.segs = s.segs[1:]
	}
	if len(s.segs) > 0 && s.segs[0].from < offset {
		seg := &s.segs[0]
		if seg.data != nil {
			n.journalHeld -= offset - seg.from
			seg.data = seg.data[offset-seg.from:]
		}
		seg.from = offset
	}
}

// journalRoomLocked is how many more bytes a stream may keep now: below the
// command's cap and the node's budget. Callers hold n.mu.
func (n *Node) journalRoomLocked(j *journal, s *journalStream) (room int64, capped bool) {
	room = int64(1) << 62
	if n.JournalMax > 0 {
		room = max(n.JournalMax-n.journalHeld, 0)
	}
	if j.limit > 0 && j.limit < 1<<62 {
		if left := max(int64(j.limit)-s.end, 0); left <= room {
			return left, true
		}
	}
	return room, false
}

// appendLocked journals one write. What does not fit becomes a gap. Callers
// hold n.mu.
func (n *Node) appendLocked(j *journal, stream int, data []byte) {
	if len(data) == 0 {
		return
	}
	now := time.Now()
	if now.Sub(j.synced) >= journalSyncEvery {
		for i := range j.streams {
			j.streams[i].durable = j.streams[i].end
		}
		j.synced = now
	}
	s := &j.streams[stream]
	j.writes++
	room, _ := n.journalRoomLocked(j, s)
	keep := min(room, int64(len(data)))
	if keep > 0 {
		s.segs = append(s.segs, segment{from: s.end, to: s.end + keep, data: bytes.Clone(data[:keep]), seq: j.writes, at: now})
		s.end += keep
		n.journalHeld += keep
	}
	n.gapLocked(j, s, s.end+int64(len(data))-keep)
}

// gapLocked extends a stream to offset to without keeping the bytes. Callers
// hold n.mu.
func (n *Node) gapLocked(j *journal, s *journalStream, to int64) {
	if to <= s.end {
		return
	}
	if k := len(s.segs); k > 0 && s.segs[k-1].data == nil {
		s.segs[k-1].to = to
	} else {
		s.segs = append(s.segs, segment{from: s.end, to: to})
	}
	s.end = to
	j.truncated = true
}

// finishLocked records how a command ended, once. Callers hold n.mu.
func (n *Node) finishLocked(j *journal, st nodev1.CommandStatus, exit *nodev1.ExecEvent_Exit, truncated bool) {
	if j.end != nil || j.dropped {
		return
	}
	j.truncated = j.truncated || truncated
	for i := range j.streams {
		j.streams[i].durable = j.streams[i].end
	}
	j.end = &nodev1.OutputFinished{
		Status:           st,
		StdoutBytes:      j.streams[0].end,
		StderrBytes:      j.streams[1].end,
		Truncated:        j.truncated,
		FinishedAtUnixMs: time.Now().UnixMilli(),
	}
	if st == nodev1.CommandStatus_COMMAND_STATUS_EXITED {
		j.end.Exit = exit
	}
}

// dropUnsyncedLocked cuts a running command's journal to what was synced, as
// a host crash does. Callers hold n.mu.
func (n *Node) dropUnsyncedLocked(j *journal) {
	for i := range j.streams {
		s := &j.streams[i]
		for k := len(s.segs) - 1; k >= 0 && s.segs[k].to > s.durable; k-- {
			seg := &s.segs[k]
			if seg.from >= s.durable {
				n.journalHeld -= int64(len(seg.data))
				s.segs = s.segs[:k]
				continue
			}
			if seg.data != nil {
				n.journalHeld -= seg.to - s.durable
				seg.data = seg.data[:s.durable-seg.from]
			}
			seg.to = s.durable
		}
		s.end = s.durable
	}
}

// --- Execs ---------------------------------------------------------------------

// execRun is one Exec with its process running.
type execRun struct {
	sandbox string
	command string
	pid     int32 // process group leader
	started int64
	j       *journal // nil without capture
	cut     error    // set when the node ended it: the RPC's status
	over    bool     // the process was reaped: its pid must not be signalled
}

// startExecLocked registers a started Exec. It fails when the VM stopped or
// is being deleted since the call was admitted. Callers hold n.mu.
func (n *Node) startExecLocked(ex *execRun) error {
	if err := n.startableLocked(ex.sandbox); err != nil {
		return err
	}
	n.execs[ex] = struct{}{}
	if ex.j != nil {
		ex.j.started = ex.started
	}
	return nil
}

// startableLocked is readyLocked for something that is about to run in the
// VM: it also refuses a VM that DeleteVM is removing. Callers hold n.mu.
func (n *Node) startableLocked(id string) error {
	if n.closing[id] > 0 {
		return status.Errorf(codes.NotFound, "sandbox %s is being deleted", id)
	}
	return n.readyLocked(id)
}

// cutExecLocked ends an Exec on the node's side with err as the RPC's
// status. Callers hold n.mu.
func (n *Node) cutExecLocked(ex *execRun, st nodev1.CommandStatus, err error) {
	if ex.cut != nil || ex.over {
		return
	}
	ex.cut = err
	if ex.j != nil {
		n.finishLocked(ex.j, st, nil, true)
	}
	killGroup(ex.pid)
}

// endExec records how an Exec ended and returns the RPC's status when the
// node had ended it before.
func (n *Node) endExec(ex *execRun, st nodev1.CommandStatus, exit *nodev1.ExecEvent_Exit) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	ex.over = true
	if ex.cut == nil && ex.j != nil {
		n.finishLocked(ex.j, st, exit, st != nodev1.CommandStatus_COMMAND_STATUS_EXITED)
	}
	return ex.cut
}

// execOutput journals one frame of an Exec and reports whether it may go to
// the caller: not after the node ended the command, as the frame would be in
// no journal.
func (n *Node) execOutput(ex *execRun, stream int, data []byte) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ex.cut != nil {
		return false
	}
	if ex.j != nil && !ex.j.dropped {
		n.appendLocked(ex.j, stream, data)
	}
	return true
}

// endCommandsLocked ends every captured command of a VM that lost its
// processes. With drain, it first takes the detached processes' output up to
// now. Callers hold n.mu.
func (n *Node) endCommandsLocked(id string, st nodev1.CommandStatus, drain bool) {
	for ex := range n.execs {
		// Execs without capture keep their old behaviour: they end when their
		// RPC does.
		if ex.sandbox == id && ex.j != nil {
			n.cutExecLocked(ex, st, status.Errorf(codes.Unavailable, "sandbox %s stopped", id))
		}
	}
	for key, j := range n.journals {
		if key.sandbox != id || j.end != nil || j.processID == 0 {
			continue
		}
		if drain {
			n.followLocked(j, true)
		}
		n.finishLocked(j, st, nil, !drain)
	}
}

// --- Detached processes ------------------------------------------------------------

// follow journals a detached process until it ends.
func (n *Node) follow(j *journal, p *proc) {
	for {
		ended := false
		select {
		case <-p.done:
			ended = true
		default:
		}
		n.mu.Lock()
		if j.end != nil || j.dropped {
			n.mu.Unlock()
			return
		}
		n.followLocked(j, ended)
		if ended {
			if p.rec.State == nodev1.ProcessState_PROCESS_STATE_EXITED {
				n.finishLocked(j, nodev1.CommandStatus_COMMAND_STATUS_EXITED, cloneProcess(p.rec).Exit, false)
			} else {
				n.finishLocked(j, nodev1.CommandStatus_COMMAND_STATUS_LOST, nil, true)
			}
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
		select {
		case <-p.done:
		case <-time.After(outputPoll):
		}
	}
}

// followLocked takes what the process's logs hold past the journal. last
// says that nothing will follow: what the budget has no room for is then a
// gap instead of left for later. Callers hold n.mu.
func (n *Node) followLocked(j *journal, last bool) {
	outRel, errRel := logNames(j.processID)
	for i, rel := range []string{outRel, errRel} {
		s := &j.streams[i]
		if s.cut {
			continue
		}
		p := filepath.Join(n.vmDir(j.key.sandbox), rel)
		size := fileSize(p)
		if size < s.end {
			s.cut, j.truncated = true, true
			continue
		}
		if size == s.end {
			continue
		}
		f, err := os.Open(p)
		if err != nil {
			s.cut, j.truncated = true, true
			continue
		}
		for s.end < size {
			room, capped := n.journalRoomLocked(j, s)
			if room == 0 {
				if capped || last {
					n.gapLocked(j, s, size)
				}
				break // paused: the log still holds the bytes
			}
			buf := make([]byte, min(room, size-s.end, 1<<20))
			k, err := f.ReadAt(buf, s.end)
			n.appendLocked(j, i, buf[:k])
			if err != nil {
				break // shrank meanwhile: the next look sees it
			}
		}
		f.Close()
	}
}

// --- ReadCommandOutput ---------------------------------------------------------------

// ReadCommandOutput implements nodev1.NodeServer (node.proto:
// ReadCommandOutput).
func (n *Node) ReadCommandOutput(_ context.Context, req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
	if err := n.phase4Enabled("ReadCommandOutput"); err != nil {
		return nil, err
	}
	if err := checkSandboxID(req.GetSandboxId()); err != nil {
		return nil, err
	}
	if !commandIDPattern.MatchString(req.GetCommandId()) {
		return nil, status.Errorf(codes.InvalidArgument, "bad command_id %q", req.GetCommandId())
	}
	stream, ok := streamOf(req.GetStream())
	if !ok {
		return nil, status.Errorf(codes.InvalidArgument, "bad stream %s", req.GetStream())
	}
	if req.GetOffset() < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "negative offset %d", req.GetOffset())
	}
	limit := int64(cmp.Or(req.GetLimit(), MaxReadOutput))
	if limit > MaxReadOutput {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is above %d", limit, MaxReadOutput)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	key := journalKey{req.GetSandboxId(), req.GetCommandId()}
	j := n.journals[key]
	if n.unread[key] || j == nil && n.unreadBoxes[key.sandbox] {
		return nil, status.Errorf(codes.Unavailable, "output of command %s can't be read now", req.GetCommandId())
	}
	if j != nil && j.started == 0 {
		return nil, status.Errorf(codes.Unavailable, "command %s: its start is not confirmed yet", req.GetCommandId())
	}
	if j == nil {
		return nil, status.Errorf(codes.NotFound, "no output of command %s", req.GetCommandId())
	}
	s := &j.streams[stream]
	if req.GetOffset() < s.acked {
		return nil, status.Errorf(codes.NotFound, "output of command %s below %d was collected", req.GetCommandId(), s.acked)
	}
	pos := min(req.GetOffset(), s.end)
	out := &nodev1.ReadCommandOutputResponse{Offset: pos, Size: s.end}
	for _, seg := range s.segs {
		if seg.to <= pos {
			continue
		}
		if seg.data == nil {
			if len(out.Data) > 0 {
				break
			}
			pos = seg.to
			out.Offset = pos
			continue
		}
		k := min(limit-int64(len(out.Data)), seg.to-pos)
		out.Data = append(out.Data, seg.data[pos-seg.from:pos-seg.from+k]...)
		pos += k
		if int64(len(out.Data)) == limit {
			break
		}
	}
	out.Done = j.end != nil && pos == s.end
	return out, nil
}

// --- CollectOutput -------------------------------------------------------------------

// collector is one CollectOutput stream.
type collector struct {
	cancel context.CancelCauseFunc
	done   chan struct{} // closed when its handler sends nothing more
}

// collected is what one CollectOutput stream sent of a command.
type collected struct {
	started, finished bool
	sent              [2]int64
	inflight          [2][]segment // sent chunks not fully acknowledged (data unset)
}

// CollectOutput implements nodev1.NodeServer (node.proto: CollectOutput).
func (n *Node) CollectOutput(stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent]) error {
	if err := n.phase4Enabled("CollectOutput"); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(stream.Context())
	defer cancel(nil)
	c := &collector{cancel: cancel, done: make(chan struct{})}
	defer close(c.done)

	n.mu.Lock()
	older := n.collector
	n.collector = c // from here on the older stream's acks are ignored
	life := n.life
	n.mu.Unlock()
	defer func() {
		n.mu.Lock()
		if n.collector == c {
			n.collector = nil
		}
		n.mu.Unlock()
	}()
	stopLife := context.AfterFunc(life, func() { cancel(context.Cause(life)) })
	defer stopLife()
	if older != nil {
		older.cancel(status.Error(codes.Aborted, "a newer CollectOutput stream replaced this one"))
		<-older.done
	}

	acks := make(chan struct{}, 1)
	closed := make(chan struct{})
	go func() {
		for {
			ack, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				close(closed)
				return
			}
			if err != nil {
				cancel(err)
				return
			}
			n.ackOutput(c, ack)
			select {
			case acks <- struct{}{}:
			default:
			}
		}
	}()

	// The sender has its own goroutine: a Send to a client that stopped
	// reading blocks until this handler returns, and a newer stream must not
	// wait for that client.
	sent := make(chan error, 1)
	go func() { sent <- n.sendOutput(ctx, c, stream, acks) }()
	select {
	case <-ctx.Done():
		return causeStatus(ctx)
	case <-closed:
		return nil
	case err := <-sent:
		return err
	}
}

// sendOutput sends a collector's events until ctx ends or a Send fails.
func (n *Node) sendOutput(ctx context.Context, c *collector, stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent], acks <-chan struct{}) error {
	state := map[*journal]*collected{}
	var turn uint64 // order of the command served last
	for {
		if ctx.Err() != nil {
			return causeStatus(ctx)
		}
		ev, order := n.nextOutput(c, state, turn)
		if ev != nil {
			turn = order
			if err := stream.Send(ev); err != nil {
				return err
			}
			continue
		}
		select {
		case <-acks:
		case <-ctx.Done():
		case <-time.After(outputPoll):
		}
	}
}

// nextOutput picks the next event for a collector, taking turns between
// commands from the one after turn, or nil when nothing can go out now.
func (n *Node) nextOutput(c *collector, state map[*journal]*collected, turn uint64) (*nodev1.OutputEvent, uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.collector != c {
		return nil, turn // replaced or restarted: the handler sees it next
	}
	maps.DeleteFunc(state, func(j *journal, _ *collected) bool { return j.dropped })
	unacked := int64(0)
	for j, st := range state {
		for i := range st.inflight {
			acked := j.streams[i].acked
			st.inflight[i] = slices.DeleteFunc(st.inflight[i], func(s segment) bool { return s.to <= acked })
			for _, s := range st.inflight[i] {
				unacked += s.to - s.from
			}
		}
	}
	all := slices.SortedFunc(maps.Values(n.journals), func(a, b *journal) int {
		return cmp.Or(
			-compareBool(a.order > turn, b.order > turn), // later ones first
			cmp.Compare(a.order, b.order))
	})
	for _, j := range all {
		if j.started == 0 {
			continue
		}
		st := state[j]
		if st == nil {
			st = &collected{}
			state[j] = st
		}
		if ev := n.eventLocked(j, st, MaxUnackedOutput-unacked); ev != nil {
			ev.SandboxId, ev.CommandId = j.key.sandbox, j.key.command
			return ev, j.order
		}
	}
	return nil, turn
}

func compareBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return 1
	}
	return -1
}

// eventLocked is the next event of one command on a stream that may still
// send window bytes of data, or nil. Callers hold n.mu.
func (n *Node) eventLocked(j *journal, st *collected, window int64) *nodev1.OutputEvent {
	if !st.started {
		st.started = true
		st.sent = [2]int64{j.streams[0].acked, j.streams[1].acked}
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Started{Started: &nodev1.OutputStarted{
			StartedAtUnixMs: j.started, ProcessId: j.processID,
			StdoutOffset: st.sent[0], StderrOffset: st.sent[1],
		}}}
	}
	for i := range j.streams {
		s := &j.streams[i]
		st.sent[i] = max(st.sent[i], s.acked) // an ack can skip ahead
		pos := st.sent[i]
		k := slices.IndexFunc(s.segs, func(seg segment) bool { return seg.to > pos })
		if k < 0 {
			continue
		}
		first := s.segs[k]
		if first.data == nil {
			if k == len(s.segs)-1 && j.end == nil {
				continue // the gap may still grow
			}
			st.sent[i] = first.to
			return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Gap{Gap: &nodev1.OutputGap{Stream: streamName(i), From: pos, To: first.to}}}
		}
		if j.end == nil && s.end-pos < OutputFlushBytes && time.Since(first.at) < n.OutputFlushAge {
			continue
		}
		var data []byte
		for _, seg := range s.segs[k:] {
			if seg.data == nil || len(data) == MaxOutputChunk {
				break
			}
			from := pos + int64(len(data)) - seg.from
			data = append(data, seg.data[from:min(from+int64(MaxOutputChunk-len(data)), int64(len(seg.data)))]...)
		}
		if int64(len(data)) > window {
			continue // wait for acks
		}
		to := pos + int64(len(data))
		s.durable = max(s.durable, to) // only synced bytes are sent
		st.sent[i] = to
		st.inflight[i] = append(st.inflight[i], segment{from: pos, to: to})
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Chunk{Chunk: &nodev1.OutputChunk{
			Stream: streamName(i), Offset: pos, Data: data, Seq: first.seq, AtUnixMs: first.at.UnixMilli(),
		}}}
	}
	if j.end != nil && !st.finished && st.sent[0] == j.streams[0].end && st.sent[1] == j.streams[1].end {
		st.finished = true
		return &nodev1.OutputEvent{Event: &nodev1.OutputEvent_Finished{Finished: &nodev1.OutputFinished{
			Status: j.end.Status, Exit: j.end.Exit, StdoutBytes: j.end.StdoutBytes, StderrBytes: j.end.StderrBytes,
			Truncated: j.end.Truncated, FinishedAtUnixMs: j.end.FinishedAtUnixMs,
		}}}
	}
	return nil
}

// ackOutput applies one ack, unless its stream was replaced.
func (n *Node) ackOutput(c *collector, ack *nodev1.OutputAck) {
	n.mu.Lock()
	defer n.mu.Unlock()
	j := n.journals[journalKey{ack.GetSandboxId(), ack.GetCommandId()}]
	if n.collector != c || j == nil {
		return
	}
	if ack.GetDiscard() {
		n.dropJournalLocked(j)
		return
	}
	for i, offset := range []int64{ack.GetStdoutOffset(), ack.GetStderrOffset()} {
		s := &j.streams[i]
		if offset = min(offset, s.end); offset > s.acked {
			s.acked = offset
			s.durable = max(s.durable, offset)
			n.releaseLocked(s, offset)
		}
	}
	if ack.GetFinished() && j.end != nil && j.streams[0].acked == j.streams[0].end && j.streams[1].acked == j.streams[1].end {
		n.dropJournalLocked(j)
	}
}
