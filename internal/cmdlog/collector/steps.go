package collector

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// maxReads is how often in a row a journal read may fail for another reason
// than NOT_FOUND before the range counts as lost. Without an end, one broken
// journal would keep its part of the node's window for ever.
const maxReads = 5

// Every step runs alone for its command. It returns how long to wait before
// the command's next step; 0 goes on at once.

// lookup asks the store what it holds of the command.
func (s *session) lookup(cmd *command) time.Duration {
	if !validID(cmd.key.sandbox) || !validID(cmd.key.command) {
		s.refuse(cmd)
		return 0
	}
	st, err := s.c.o.Store.OutputCommand(s.ctx, cmd.key.sandbox, cmd.key.command)
	if errors.Is(err, db.ErrOutputRefused) {
		s.refuse(cmd)
		return 0
	}
	if err != nil {
		return s.storeFailed(cmd, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cmd.fails = 0
	cmd.loaded, cmd.complete, cmd.owner = true, st.Complete, st.OwnerID
	ahead := false
	for i, stored := range []int64{st.StoredStdout, st.StoredStderr} {
		ahead = s.storedAt(cmd, i, stored) || ahead
	}
	if ahead {
		s.ack(cmd, false) // the node skips what is stored
	}
	return 0
}

// storedAt records the offset the store holds stream i up to and reports
// whether that is above what was acknowledged. Callers hold s.mu.
func (s *session) storedAt(cmd *command, i int, stored int64) bool {
	st := &cmd.streams[i]
	st.stored = stored
	if cmd.complete {
		st.stored = max(stored, st.received)
	}
	s.held -= st.trim()
	return st.stored > st.acked
}

// refuse answers discard: the store wants nothing of the command.
func (s *session) refuse(cmd *command) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discard(cmd)
}

// storeFailed counts a failed call to Postgres and returns the wait before the
// next try. Nothing is dropped and nothing acknowledged meanwhile.
func (s *session) storeFailed(cmd *command, err error) time.Duration {
	if s.ctx.Err() != nil {
		return s.c.o.RetryDelay
	}
	if s.c.notice("store", s.nodeID) {
		s.c.log.WarnContext(s.ctx, "output collector: the store failed; output waits on the node",
			"node_id", s.nodeID, "sandbox_id", cmd.key.sandbox, "command_id", cmd.key.command, "error", err)
	}
	if db.IsLockTimeout(err) {
		return s.c.o.RetryDelay // the wait was long already
	}
	cmd.fails++
	return s.c.o.retryDelay(cmd.fails)
}

// build makes the command's next segment from what is in memory.
func (s *session) build(cmd *command) error {
	s.mu.Lock()
	i := cmd.turn
	cmd.turn = 1 - i
	st := &cmd.streams[i]
	first := st.spans[0]
	seg := &segment{stream: i, from: first.from, to: first.to}
	var raw []byte
	if first.data == nil {
		seg.gap = db.GapNode
	} else {
		n, _ := st.run(s.c.o.SegmentMax)
		seg.to = first.from + int64(n)
		if len(first.data) >= n {
			raw = first.data[:n]
		} else {
			raw = make([]byte, 0, n)
			for _, sp := range st.spans {
				if len(raw) == n {
					break
				}
				raw = append(raw, sp.data[:min(len(sp.data), n-len(raw))]...)
			}
		}
	}
	s.mu.Unlock()
	if raw != nil {
		encoded, err := outsegment.Encode(raw)
		if err != nil {
			return err
		}
		seg.encoded = encoded
	}
	cmd.seg = seg
	return nil
}

// append stores the command's segment, after building it if there is none,
// and acknowledges it. A segment that needs a PUT first is left to put.
func (s *session) append(cmd *command) time.Duration {
	if cmd.seg == nil {
		if err := s.build(cmd); err != nil {
			return s.storeFailed(cmd, err)
		}
	}
	seg := cmd.seg
	for {
		if !s.place(cmd) {
			return 0
		}
		p := db.AppendSegmentParams{
			SandboxID: cmd.key.sandbox, CommandID: cmd.key.command,
			Stream: db.OutputStream(seg.stream + 1),
			Start:  seg.from, End: seg.to,
			Kind: db.SegmentData, EncodedBytes: int64(len(seg.encoded)),
			Limits: db.OutputLimits{
				HourlyBudget:    s.c.o.HourlyBudget,
				SpoolInstallCap: s.c.o.SpoolInstallCap,
				SpoolAccountCap: s.c.o.SpoolAccountCap,
			},
		}
		switch {
		case seg.gap != "":
			p.Kind, p.GapReason = db.SegmentGap, seg.gap
		case seg.state == segUploaded:
			p.ObjectKey = seg.key
		default:
			p.Inline, p.Spooled = seg.encoded, seg.state == segSpool
		}
		res, err := s.c.appendSegment(s.ctx, p)
		stored := res.Stored
		switch {
		case err == nil:
			// The only way to an ack of new output: the commit happened.
			s.advance(cmd, stored)
			// The sink's copy comes after the ack is queued and never holds it.
			s.c.shipOutput(cmd, seg, res.Sink)
			return 0
		case errors.Is(err, db.ErrOutputRefused):
			s.c.drop(seg)
			s.refuse(cmd)
			return 0
		case errors.Is(err, db.ErrOutputOffset):
			s.c.drop(seg)
			s.mu.Lock()
			// The right offset is refused only when the output is complete.
			cmd.complete = cmd.complete || stored == seg.from
			s.mu.Unlock()
			s.advance(cmd, stored)
			return 0
		case errors.Is(err, db.ErrOutputBudget):
			s.c.budgets.refused(cmd.owner, int64(len(seg.encoded)))
			s.c.drop(seg)
			seg.toGap(db.GapBudget)
		case errors.Is(err, db.ErrSpoolFull):
			s.c.spoolIsFull(cmd.owner)
			seg.toGap(db.GapSpool)
		case errors.Is(err, db.ErrSpoolCapped):
			// Nothing is dropped. The next try may find the object store
			// working again, so the place is decided anew.
			seg.state, seg.key = segNew, ""
			if s.c.notice("spool-cap") {
				s.c.log.WarnContext(s.ctx, "output collector: the spool is at the install's cap; output waits on the nodes",
					"spool_install_cap", s.c.o.SpoolInstallCap)
			}
			cmd.fails++
			return s.c.o.retryDelay(cmd.fails)
		case db.IsLockTimeout(err):
			return s.storeFailed(cmd, err) // wrote nothing
		default:
			seg.unsure = true // it may have been committed
			return s.storeFailed(cmd, err)
		}
	}
}

// place decides where the command's segment goes and reports whether it can be
// appended now; otherwise it needs a PUT first.
func (s *session) place(cmd *command) bool {
	seg := cmd.seg
	if seg.state == segUploaded && time.Since(seg.putAt) > s.c.o.SweepAge/2 {
		// The sweep could take the object before the row names it.
		seg.state, seg.key = segNew, ""
	}
	if seg.gap != "" || seg.state != segNew {
		return true
	}
	if s.c.budgets.spent(cmd.owner, int64(len(seg.encoded))) {
		seg.toGap(db.GapBudget)
		return true
	}
	if s.c.o.Objects == nil || len(seg.encoded) <= s.c.o.InlineMax {
		return true
	}
	if !s.c.health.allow() {
		seg.state = segSpool
		return true
	}
	seg.state = segPut
	return false
}

// advance records the stored offset after the command's segment was settled,
// and acknowledges it.
func (s *session) advance(cmd *command, stored int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := cmd.seg.stream
	cmd.seg, cmd.fails = nil, 0
	s.settled(cmd)
	s.storedAt(cmd, i, stored)
	s.ack(cmd, false)
}

// put uploads the command's segment. Whatever comes out, the next step is the
// append: of the object, or to the spool.
func (s *session) put(cmd *command) {
	seg := cmd.seg
	if seg.key == "" {
		key, err := objectKey(cmd, seg)
		if err != nil {
			// Not the store's fault, and the mover could do no better; a large
			// inline segment is still a valid one.
			if s.c.notice("key", s.nodeID) {
				s.c.log.ErrorContext(s.ctx, "output collector: no valid object key; kept in the spool", "node_id", s.nodeID)
			}
			seg.state = segSpool
			return
		}
		seg.key = key
	}
	id := segmentID{cmd.key.command, db.OutputStream(seg.stream + 1), seg.from}
	delay := s.c.o.PutRetryDelay
	var err error
	for try := range s.c.o.PutTries {
		if try > 0 {
			// Others found out meanwhile, or there is no time left.
			if s.c.health.failing() || s.isClosing() {
				break
			}
			sleep(s.ctx, delay)
			delay *= 2
		}
		if !s.c.unfenced(s.ctx, cmd.key.sandbox, cmd.key.command) {
			if s.ctx.Err() != nil {
				// The lease or the stream ended, not the sandbox: the segment
				// stays as it is and abandon drops its object.
				return
			}
			// Deleted (or unknown now): no PUT. An earlier try may have
			// written the key; the append that follows from the spool is
			// refused and acknowledged as for any erased sandbox.
			s.c.drop(seg)
			seg.state, seg.key = segSpool, ""
			return
		}
		seg.putAt = time.Now()
		err = s.c.putObject(s.ctx, seg.key, seg.encoded)
		// Deleted while the try ran: its object goes here, however it ended.
		fenced := s.c.dropIfFenced(s.ctx, cmd.key.sandbox, cmd.key.command, seg.key)
		if err == nil {
			s.c.storeWorks()
			if fenced {
				// Nothing is uploaded: the append from the spool that follows
				// is refused and acknowledged as for any erased sandbox.
				seg.state, seg.key = segSpool, ""
			} else {
				seg.state = segUploaded
			}
			return
		}
		if s.ctx.Err() != nil {
			return // the lease or the stream ended; abandon drops the object
		}
		s.c.storeRefused(id, err)
	}
	if !s.c.health.failing() && s.c.notice("put", s.nodeID) {
		s.c.log.WarnContext(s.ctx, "output collector: a segment was not uploaded; it goes to the spool",
			"node_id", s.nodeID, "sandbox_id", cmd.key.sandbox, "command_id", cmd.key.command, "error", err)
	}
	s.c.drop(seg)
	seg.state, seg.key = segSpool, ""
}

func (s *session) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// recover reads what lies between the stored offset and the first byte in
// memory back from the node's journal. The store lost it (a restored
// database); what the node has released as well is a gap.
func (s *session) recover(cmd *command) time.Duration {
	s.mu.Lock()
	i := cmd.turn
	from, to := cmd.streams[i].stored, cmd.streams[i].first()
	s.mu.Unlock()
	if from >= to {
		return 0
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.c.o.PutTimeout)
	defer cancel()
	res, err := s.client.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{
		SandboxId: cmd.key.sandbox, CommandId: cmd.key.command,
		Stream: nodev1.OutputStream(i + 1), Offset: from,
		Limit: uint32(min(to-from, int64(s.c.o.SegmentMax), 1<<20)),
	})
	seg := &segment{stream: i, from: from, to: to}
	switch {
	case status.Code(err) == codes.NotFound:
		seg.gap = db.GapLost
	case err != nil:
		if s.ctx.Err() != nil {
			return s.c.o.RetryDelay
		}
		if status.Code(err) == codes.Unavailable {
			return s.c.o.MaxRetryDelay // the node is away, and with it this stream soon
		}
		if cmd.reads++; cmd.reads < maxReads {
			return s.c.o.retryDelay(cmd.reads)
		}
		seg.gap = db.GapLost
	case res.GetOffset() > from:
		// The node did not keep the bytes in between.
		seg.gap, seg.to = db.GapNode, min(res.GetOffset(), to)
	default:
		data := res.GetData()
		data = data[:min(int64(len(data)), to-from, int64(s.c.o.SegmentMax))]
		if len(data) == 0 || res.GetOffset() < from {
			seg.gap = db.GapLost // its journal ends before what it already sent
			break
		}
		encoded, err := outsegment.Encode(data)
		if err != nil {
			return s.storeFailed(cmd, err)
		}
		seg.to, seg.encoded = from+int64(len(data)), encoded
	}
	cmd.reads = 0
	if seg.gap == db.GapLost && s.c.notice("lost", s.nodeID) {
		s.c.log.WarnContext(s.ctx, "output collector: stored output is missing and the node has released it; recorded as lost",
			"node_id", s.nodeID, "sandbox_id", cmd.key.sandbox, "command_id", cmd.key.command, "bytes", seg.to-seg.from)
	}
	cmd.seg = seg
	return 0
}

// finish records the command's end once everything of it is stored, and
// acknowledges that.
func (s *session) finish(cmd *command) time.Duration {
	fin := cmd.finished
	nodeStatus, err := cmdlog.NodeStatusName(fin.GetStatus())
	var apiStatus db.CommandStatus
	if err == nil {
		apiStatus, err = cmdlog.APIStatus(fin.GetStatus(), fin.GetExit())
	}
	if err != nil {
		// Never guessed: the node keeps the journal for a server that knows
		// the status.
		if s.c.notice("status", s.nodeID) {
			s.c.log.ErrorContext(s.ctx, "output collector: unknown command status; its end is not recorded",
				"node_id", s.nodeID, "sandbox_id", cmd.key.sandbox, "command_id", cmd.key.command, "status", int32(fin.GetStatus()))
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		cmd.stuck = true
		return 0
	}

	// Asked again here because only the index knows the gaps of earlier
	// streams and collectors. With every byte stored no segment can follow, so
	// the answer is final.
	st, err := s.c.o.Store.OutputCommand(s.ctx, cmd.key.sandbox, cmd.key.command)
	if errors.Is(err, db.ErrOutputRefused) {
		s.refuse(cmd)
		return 0
	}
	if err != nil {
		return s.storeFailed(cmd, err)
	}
	sizes := [2]int64{st.StoredStdout, st.StoredStderr}
	if !st.Complete && s.behind(cmd, sizes) {
		return 0 // the next step fetches what is missing
	}
	obs := db.CommandObservation{
		Status:      apiStatus,
		StdoutBytes: sizes[0],
		StderrBytes: sizes[1],
		// A store that holds more than the node says has seen a journal that
		// was cut since; the two can't be told apart from here.
		OutputTruncated: fin.GetTruncated() || st.HasGap ||
			sizes[0] > fin.GetStdoutBytes() || sizes[1] > fin.GetStderrBytes(),
	}
	if cmd.startedAt > 0 {
		obs.StartedAt = new(time.UnixMilli(cmd.startedAt))
	}
	if ms := fin.GetFinishedAtUnixMs(); ms > 0 {
		obs.FinishedAt = new(time.UnixMilli(ms))
	}
	if exit := fin.GetExit(); exit != nil {
		obs.ExitCode = exit.ExitCode
		if exit.GetSignal() != "" {
			obs.Signal = new(exit.GetSignal())
		}
	}
	rec, err := s.c.o.Store.FinishOutput(s.ctx, db.FinishOutputParams{
		SandboxID: cmd.key.sandbox, CommandID: cmd.key.command, NodeStatus: nodeStatus, Observation: obs,
	})
	switch {
	case errors.Is(err, db.ErrOutputRefused):
		s.refuse(cmd)
		return 0
	case errors.Is(err, db.ErrOutputOffset):
		// Another collector stored more in between.
		s.behind(cmd, [2]int64{rec.StoredStdout, rec.StoredStderr})
		cmd.fails++
		return s.c.o.retryDelay(cmd.fails)
	case err != nil:
		return s.storeFailed(cmd, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range cmd.streams {
		// Complete means settled up to the end, whoever stored it. The node
		// takes the end only together with both streams' last offsets.
		st := &cmd.streams[i]
		st.stored = max(st.stored, st.received)
	}
	s.ack(cmd, true)
	s.forget(cmd)
	return 0
}

// behind records the stored offsets and reports whether one of them is below
// the stream's end.
func (s *session) behind(cmd *command, stored [2]int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	behind := false
	for i, offset := range stored {
		s.storedAt(cmd, i, offset)
		behind = behind || cmd.streams[i].stored < cmd.streams[i].received
	}
	return behind
}
