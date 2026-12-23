package deskstream

import (
	"encoding/json/v2"
	"testing"
	"time"
)

// pacerTest is a viewer, not joined to any hub, whose writer the test plays
// by hand: next takes a frame off the queue, done finishes its write.
type pacerTest struct {
	clock *fakeClock
	v     *viewer
	seq   uint32
	start time.Time
}

func newPacerTest(t *testing.T) *pacerTest {
	t.Helper()
	ht := newHubTest(t, Caps{30, 5000})
	return &pacerTest{clock: ht.clock, v: newViewer(ht.hub, newRecConn(), 30, nil), start: ht.clock.Now()}
}

// at moves the clock to ms after the start.
func (pt *pacerTest) at(ms int) {
	pt.clock.Advance(pt.start.Add(time.Duration(ms) * time.Millisecond).Sub(pt.clock.Now()))
}

// offer offers the encoder's next frame; it returns the frame's seq and
// whether the viewer asked for a keyframe.
func (pt *pacerTest) offer(key bool) (uint32, bool) {
	pt.seq++
	au := deltaAU()
	if key {
		au = keyAU()
	}
	return pt.seq, pt.v.offer(frame{seq: pt.seq, au: &au})
}

// take is the writer taking the next frame (its write starts).
func (pt *pacerTest) take(t *testing.T) frame {
	t.Helper()
	pt.v.mu.Lock()
	defer pt.v.mu.Unlock()
	f, ok := pt.v.p.next(pt.clock.Now())
	if !ok {
		t.Fatal("the queue is empty")
	}
	return f
}

// done is the write of f finishing (n bytes).
func (pt *pacerTest) done(f frame, n int64) {
	pt.v.mu.Lock()
	defer pt.v.mu.Unlock()
	pt.v.p.sent(f.seq, n, pt.clock.Now())
}

func (pt *pacerTest) state() (pacerState, int, int64, int64) {
	pt.v.mu.Lock()
	defer pt.v.mu.Unlock()
	return pt.v.p.state, len(pt.v.p.queue), pt.v.p.drops, pt.v.p.droppedFrames
}

func (pt *pacerTest) stats(t *testing.T) statsMsg {
	t.Helper()
	var m statsMsg
	if err := json.Unmarshal(pt.v.statsFor(EncoderConfig{FPS: 30, Kbps: 5000}, 1, 0), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// TestBackpressureSlowReader: the viewer's socket stops taking data (its
// write never finishes). Once the oldest data waits over MaxBacklog the
// queue is dropped and the target bitrate lowered; the stats report it;
// when the write finishes the viewer asks for a keyframe and resumes at it
// with the discontinuity flag.
func TestBackpressureSlowReader(t *testing.T) {
	pt := newPacerTest(t)
	pt.offer(true)
	stuck := pt.take(t) // the write starts and does not finish
	drops := 0
	for i := 1; i <= 8; i++ {
		pt.at(33 * i)
		if _, need := pt.offer(false); need {
			t.Fatalf("frame %d: asked for a keyframe while the write is stuck", i)
		}
		st, q, d, _ := pt.state()
		if 33*i <= int(MaxBacklog/time.Millisecond) {
			if st != stateStreaming || q != i {
				t.Fatalf("at %d ms: state %d, %d queued; want streaming, %d queued", 33*i, st, q, i)
			}
		} else {
			drops = int(d)
			if st != stateDraining || q != 0 {
				t.Fatalf("at %d ms: state %d, %d queued; want draining with an empty queue", 33*i, st, q)
			}
		}
	}
	if drops != 1 {
		t.Fatalf("drops = %d, want 1", drops)
	}
	m := pt.stats(t)
	if m.Drops != 1 || m.DroppedFrames != 5+3 || m.QueueMs < int64(MaxBacklog/time.Millisecond) {
		t.Fatalf("stats after the drop: %+v; want 1 drop, 8 dropped frames, queueMs over %v", m, MaxBacklog)
	}
	if m.TargetKbps != 3500 {
		t.Fatalf("target = %d kbps, want 3500 (70%% of 5000: no goodput measured)", m.TargetKbps)
	}
	if got := pt.v.target.Load(); got != 3500 {
		t.Fatalf("the hub reads a target of %d, want 3500", got)
	}

	// The write finishes: the backlog is gone, the next frame asks for a
	// keyframe, deltas are dropped until it comes.
	pt.at(300)
	pt.done(stuck, 20000)
	if _, need := pt.offer(false); !need {
		t.Fatal("a drained viewer did not ask for a keyframe")
	}
	if _, need := pt.offer(false); need {
		t.Fatal("asked twice for one keyframe")
	}
	seq, _ := pt.offer(true)
	f := pt.take(t)
	if f.seq != seq || !f.au.Key || !f.disc {
		t.Fatalf("resumed at seq %d key %v disc %v, want the keyframe %d with the discontinuity flag", f.seq, f.au.Key, f.disc, seq)
	}
	if hdr := frameHeader(f); hdr[1] != FlagKey|FlagDiscontinuity {
		t.Fatalf("header flags %#x, want key and discontinuity", hdr[1])
	}
	pt.done(f, 20000)
	pt.offer(false)
	if g := pt.take(t); g.disc {
		t.Fatal("the discontinuity flag stayed on")
	}
	if st, _, _, _ := pt.state(); st != stateStreaming {
		t.Fatalf("state %d after the keyframe, want streaming", st)
	}
}

// TestBackpressureAckedPath: the streamer's socket drains but the viewer's
// acks stop (the queue is further down the path). The oldest unacked frame
// past the minimum round trip counts as backlog; the drop sets the target
// to 70% of the acked goodput; acks that come back let the viewer resume.
func TestBackpressureAckedPath(t *testing.T) {
	pt := newPacerTest(t)
	var sent []uint32
	send := func(ms int, key bool) {
		pt.at(ms)
		pt.offer(key)
		f := pt.take(t)
		pt.done(f, 10000)
		sent = append(sent, f.seq)
	}
	for i := range 30 {
		send(33*i, i == 0)
		pt.at(33*i + 20)
		if err := pt.v.ack(sent[len(sent)-1]); err != nil {
			t.Fatal(err)
		}
	}
	// Acks stop. Frame 30 is out at 990 ms; with a 20 ms minimum round
	// trip, the backlog passes 150 ms after 1160 ms.
	for i := 30; ; i++ {
		ms := 33 * i
		pt.at(ms)
		pt.offer(false)
		st, _, _, _ := pt.state()
		if ms <= 1160 {
			if st != stateStreaming {
				t.Fatalf("dropped at %d ms, before the backlog passed %v", ms, MaxBacklog)
			}
			f := pt.take(t)
			pt.done(f, 10000)
			continue
		}
		if st != stateDraining {
			t.Fatalf("at %d ms: state %d, want draining", ms, st)
		}
		break
	}
	// 30 frames of 10000 bytes acked in the 2 s window: 1200 kbps; 70%.
	if m := pt.stats(t); m.TargetKbps != 840 || m.Drops != 1 || m.RTTMs != 20 {
		t.Fatalf("stats after the drop: %+v; want target 840, 1 drop, rtt 20", m)
	}
	// The acks come back: the viewer drains and asks for a keyframe.
	pt.at(1300)
	if err := pt.v.ack(pt.seq - 1); err != nil {
		t.Fatal(err)
	}
	if _, need := pt.offer(false); !need {
		t.Fatal("a drained viewer did not ask for a keyframe")
	}
	pt.offer(true)
	if f := pt.take(t); !f.au.Key || !f.disc {
		t.Fatal("the viewer did not resume at the keyframe")
	}
}

// TestBackpressureStepUp: ten seconds without a drop raise the target by a
// quarter, at most once per ten seconds, up to the cap.
func TestBackpressureStepUp(t *testing.T) {
	pt := newPacerTest(t)
	pt.v.mu.Lock()
	pt.v.p.target = 1000
	pt.v.mu.Unlock()
	pt.offer(true)
	pt.take(t)
	for _, tc := range []struct {
		ms   int
		want int
	}{{5000, 1000}, {10000, 1250}, {15000, 1250}, {20000, 1562}} {
		pt.at(tc.ms)
		pt.v.mu.Lock()
		pt.v.p.writingSince = time.Time{} // the writer keeps up
		pt.v.mu.Unlock()
		pt.offer(false)
		pt.take(t)
		if got := pt.v.target.Load(); got != int64(tc.want) {
			t.Fatalf("target at %d ms = %d, want %d", tc.ms, got, tc.want)
		}
	}
}

// TestAckForUnsentFrame: an ack ahead of what was sent closes the socket.
func TestAckForUnsentFrame(t *testing.T) {
	pt := newPacerTest(t)
	if err := pt.v.ack(1); err == nil {
		t.Fatal("an ack before any frame was accepted")
	}
	pt.offer(true)
	f := pt.take(t)
	pt.done(f, 100)
	if err := pt.v.ack(f.seq); err != nil {
		t.Fatal(err)
	}
	if err := pt.v.ack(f.seq + 5); err == nil {
		t.Fatal("an ack for a frame not sent was accepted")
	}
}
