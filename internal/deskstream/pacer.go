package deskstream

import (
	"time"
)

// The backlog rule (docs/desktop-stream.md, "Backlog"). It is a time bound,
// not a frame count: the same at 30 and 60 fps and at any bitrate.
const (
	// MaxBacklog is how long frames may wait, in the streamer and on the
	// path, before everything queued is dropped: about 4-5 frames at 30 fps.
	MaxBacklog = 150 * time.Millisecond
	// ResumeBacklog is the backlog under which a viewer that dropped asks
	// for a keyframe and resumes at it.
	ResumeBacklog = 75 * time.Millisecond
	// StepUpAfter is how long a viewer must go without a drop before its
	// target bitrate steps up (by a quarter), and between two steps.
	StepUpAfter = 10 * time.Second
	// FloorKbps is the lowest target bitrate.
	FloorKbps = floorKbps
	// goodputSharePct is the share of the measured goodput, in percent, a
	// drop sets the target bitrate to.
	goodputSharePct = 70
	// goodputWindow is the window goodput is measured over.
	goodputWindow = 2 * time.Second
	// rttWindow is the window the minimum round trip is taken over.
	rttWindow = 10 * time.Second
	// maxInflight bounds the unacked frames remembered for one viewer.
	maxInflight = 1024
)

type pacerState int

const (
	stateStreaming   pacerState = iota
	stateDraining               // dropped: waiting for the backlog to drain
	stateAwaitingKey            // drained (or new): resumes at the next keyframe
)

// frame is one access unit as a viewer queues it.
type frame struct {
	seq  uint32
	ts   int64 // µs since the Unix epoch, guest clock
	au   *AccessUnit
	cfg  EncoderConfig
	disc bool // frames were dropped before this one
	enq  time.Time
}

type sample struct {
	at time.Time
	n  int64
}

type inflight struct {
	seq   uint32
	at    time.Time
	bytes int64
}

// pacer is one viewer's queue and backlog rule. It does no I/O; the viewer
// guards it with its mutex.
type pacer struct {
	capKbps int
	state   pacerState
	queue   []frame
	// writingSince is when the frame being written left the queue (zero
	// when no write is in progress): a write stuck on a full socket is
	// backlog too.
	writingSince time.Time

	inflight []inflight
	acking   bool
	lastAck  uint32
	acked    bool // lastAck is set
	lastSent uint32
	sentAny  bool
	rtts     []sample // n is the round trip in ns
	lastRTT  time.Duration

	ackedBytes   []sample
	writtenBytes []sample

	target        int
	drops         int64
	droppedFrames int64
	lastDrop      time.Time
	lastStepUp    time.Time
	discNext      bool
}

func newPacer(caps Caps, now time.Time) *pacer {
	return &pacer{capKbps: caps.Kbps, target: caps.Kbps, state: stateAwaitingKey, lastDrop: now, lastStepUp: now}
}

// seqAfter reports whether a comes after b, with wrap-around.
func seqAfter(a, b uint32) bool { return int32(a-b) > 0 }

// minRTT is the smallest round trip in the window, or 0 without samples.
func (p *pacer) minRTT() time.Duration {
	var m int64
	for i, s := range p.rtts {
		if i == 0 || s.n < m {
			m = s.n
		}
	}
	return time.Duration(m)
}

// backlog is how long data waits: the oldest queued frame (or the write in
// progress) in the streamer, plus, for a viewer that acks, how much longer
// than the minimum round trip the oldest unacked frame has been out.
func (p *pacer) backlog(now time.Time) time.Duration {
	var local time.Duration
	if len(p.queue) > 0 {
		local = now.Sub(p.queue[0].enq)
	}
	if !p.writingSince.IsZero() {
		local = max(local, now.Sub(p.writingSince))
	}
	var path time.Duration
	if p.acking && len(p.inflight) > 0 {
		path = max(now.Sub(p.inflight[0].at)-p.minRTT(), 0)
	}
	return local + path
}

// offer applies the backlog rule to one frame from the encoder. It reports
// whether the viewer needs a keyframe now (it has drained after a drop).
func (p *pacer) offer(f frame, now time.Time) (needKey bool) {
	p.maybeStepUp(now)
	if p.state == stateStreaming && p.backlog(now) > MaxBacklog {
		p.drop(now)
		p.state = stateDraining
	}
	if p.state == stateDraining {
		if p.backlog(now) > ResumeBacklog {
			p.droppedFrames++
			return false
		}
		p.state = stateAwaitingKey
		if !f.au.Key {
			p.droppedFrames++
			return true
		}
	}
	if p.state == stateAwaitingKey {
		if !f.au.Key {
			p.droppedFrames++
			return false
		}
		p.state = stateStreaming
		f.disc, p.discNext = p.discNext, false
	}
	f.enq = now
	p.queue = append(p.queue, f)
	return false
}

// drop empties the queue and lowers the target bitrate to goodputShare of
// the goodput measured while the path was full.
func (p *pacer) drop(now time.Time) {
	p.droppedFrames += int64(len(p.queue))
	p.queue = p.queue[:0]
	p.drops++
	p.lastDrop = now
	p.discNext = true
	if gp := p.goodputKbps(now); gp > 0 {
		p.target = gp * goodputSharePct / 100
	} else {
		p.target = p.target * goodputSharePct / 100
	}
	p.target = min(max(p.target, FloorKbps), p.capKbps)
}

// maybeStepUp raises the target by a quarter after StepUpAfter without a
// drop, at most once per StepUpAfter.
func (p *pacer) maybeStepUp(now time.Time) {
	if p.state != stateStreaming || p.target >= p.capKbps ||
		now.Sub(p.lastDrop) < StepUpAfter || now.Sub(p.lastStepUp) < StepUpAfter {
		return
	}
	p.target = min(p.target*5/4, p.capKbps)
	p.lastStepUp = now
}

// next takes the frame to write and marks the write as in progress.
func (p *pacer) next(now time.Time) (frame, bool) {
	if len(p.queue) == 0 {
		return frame{}, false
	}
	f := p.queue[0]
	p.queue[0] = frame{}
	p.queue = p.queue[1:]
	p.writingSince = now
	// From here the viewer may ack it: a fast viewer's ack can come back
	// before the write call returns.
	p.lastSent, p.sentAny = f.seq, true
	return f, true
}

// sent records a frame written to the socket.
func (p *pacer) sent(seq uint32, n int64, now time.Time) {
	p.writingSince = time.Time{}
	p.writtenBytes = appendWindow(p.writtenBytes, sample{now, n}, goodputWindow)
	if p.acked && !seqAfter(seq, p.lastAck) {
		// Acked before the write returned: nothing is in flight. Its round
		// trip is unknown; the goodput counts it.
		p.ackedBytes = appendWindow(p.ackedBytes, sample{now, n}, goodputWindow)
		return
	}
	if len(p.inflight) >= maxInflight {
		p.inflight = p.inflight[1:]
	}
	p.inflight = append(p.inflight, inflight{seq: seq, at: now, bytes: n})
}

// ack records the viewer's cumulative ack of seq. An ack for a frame never
// sent is a violation.
func (p *pacer) ack(seq uint32, now time.Time) error {
	if !p.sentAny || seqAfter(seq, p.lastSent) {
		return violation(CloseOutOfRange, "ack for a frame that was not sent")
	}
	p.acking = true
	if p.acked && !seqAfter(seq, p.lastAck) {
		return nil // stale or repeated
	}
	p.lastAck, p.acked = seq, true
	for len(p.inflight) > 0 && !seqAfter(p.inflight[0].seq, seq) {
		in := p.inflight[0]
		p.inflight = p.inflight[1:]
		rtt := now.Sub(in.at)
		p.lastRTT = rtt
		p.rtts = appendWindow(p.rtts, sample{now, int64(rtt)}, rttWindow)
		p.ackedBytes = appendWindow(p.ackedBytes, sample{now, in.bytes}, goodputWindow)
	}
	return nil
}

// goodputKbps is what reached the viewer (acked) or, without acks, what
// left the streamer over the window, in kbit/s; 0 when unknown.
func (p *pacer) goodputKbps(now time.Time) int {
	src := p.writtenBytes
	if p.acking {
		src = p.ackedBytes
	}
	return rateKbps(src, now)
}

func rateKbps(s []sample, now time.Time) int {
	var n int64
	for _, x := range s {
		if now.Sub(x.at) <= goodputWindow {
			n += x.n
		}
	}
	return int(n * 8 / 1000 / int64(goodputWindow/time.Second))
}

// appendWindow appends s and forgets samples older than w.
func appendWindow(xs []sample, s sample, w time.Duration) []sample {
	i := 0
	for i < len(xs) && s.at.Sub(xs[i].at) > w {
		i++
	}
	xs = append(xs[i:], s)
	return xs
}
