package deskstream

import (
	"errors"
	"testing"
	"time"
)

// hubTest is a hub on a fake clock and a fake source.
type hubTest struct {
	clock *fakeClock
	src   *fakeSource
	hub   *Hub
}

func newHubTest(t *testing.T, caps Caps) *hubTest {
	t.Helper()
	ht := &hubTest{clock: newFakeClock(), src: newFakeSource()}
	ht.hub = NewHub(HubConfig{
		Source: ht.src, Clock: ht.clock, Caps: caps,
		Size:  func() (int, int) { return 1920, 1080 },
		Grace: 10 * time.Second,
	})
	t.Cleanup(ht.hub.Close)
	return ht
}

// join adds a viewer with a recording conn and no writer: tests read its
// queue.
func (ht *hubTest) join(t *testing.T, fps int) *viewer {
	t.Helper()
	if err := ht.hub.reserve(); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	v := newViewer(ht.hub, newRecConn(), ht.hub.caps.ClampFPS(fps), nil)
	if err := ht.hub.join(v); err != nil {
		t.Fatalf("join: %v", err)
	}
	return v
}

// queued takes every frame the viewer has queued, as the writer would.
func queued(v *viewer) []frame {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []frame
	for {
		f, ok := v.p.next(v.clock.Now())
		if !ok {
			return out
		}
		v.p.sent(f.seq, int64(len(f.au.Data)), v.clock.Now())
		out = append(out, f)
	}
}

func seqs(fs []frame) []uint32 {
	var out []uint32
	for _, f := range fs {
		out = append(out, f.seq)
	}
	return out
}

// TestHubFanOut: one encode, every viewer gets the same frames in order.
func TestHubFanOut(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	a := ht.join(t, 0)
	run := ht.src.next(t)
	b := ht.join(t, 0) // asks for a keyframe: within MinRestart it waits
	if got := ht.hub.Health().Starts; got != 1 {
		t.Fatalf("starts = %d, want 1 (one shared encode)", got)
	}
	run.emit(keyAU())
	run.emit(deltaAU())
	run.emit(deltaAU())
	ga, gb := queued(a), queued(b)
	if len(ga) != 3 || len(gb) != 3 {
		t.Fatalf("viewers got %v and %v, want 3 frames each", seqs(ga), seqs(gb))
	}
	for i := range ga {
		if ga[i].seq != gb[i].seq || ga[i].au != gb[i].au {
			t.Errorf("frame %d differs: %d vs %d", i, ga[i].seq, gb[i].seq)
		}
	}
	if !ga[0].au.Key {
		t.Error("the first frame is not the keyframe")
	}
}

// TestHubLateViewerStartsAtKeyframe: a viewer that joins in the middle of a
// GOP gets no delta frame before a keyframe, and its join asks for one.
func TestHubLateViewerStartsAtKeyframe(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	first := ht.join(t, 0)
	run := ht.src.next(t)
	run.emit(keyAU())
	queued(first)
	ht.clock.Advance(2 * time.Second) // past MinRestart
	run.emit(deltaAU())
	queued(first)
	late := ht.join(t, 0)
	// The late join restarts the encoder for a keyframe.
	run2 := ht.src.next(t)
	run.waitStopped(t)
	run.emit(deltaAU()) // the old encoder's tail: ignored
	run2.emit(deltaAU())
	if got := queued(late); len(got) != 0 {
		t.Fatalf("the late viewer got %v before a keyframe", seqs(got))
	}
	run2.emit(keyAU())
	run2.emit(deltaAU())
	got := queued(late)
	if len(got) != 2 || !got[0].au.Key || got[1].au.Key {
		t.Fatalf("the late viewer got %d frames (first key %v), want the keyframe then a delta", len(got), len(got) > 0 && got[0].au.Key)
	}
}

// TestHubEncoderLifecycle: the first viewer starts the encoder, a second
// shares it, the last one leaving stops it after the grace period (not
// before), and a viewer back within the grace keeps it.
func TestHubEncoderLifecycle(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	ht.src.none(t)
	a := ht.join(t, 0)
	run := ht.src.next(t)
	run.emit(keyAU())
	queued(a)
	ht.clock.Advance(500 * time.Millisecond)
	b := ht.join(t, 0) // within MinRestart: waits; a keyframe comes first
	run.emit(keyAU())
	queued(a)
	queued(b)
	ht.clock.Advance(time.Second)
	if got := ht.hub.Health().Starts; got != 1 {
		t.Fatalf("starts = %d, want 1 (the second viewer shares the encode)", got)
	}
	ht.hub.leave(a)
	ht.hub.leave(b)
	ht.clock.Advance(9 * time.Second)
	if run.stopped() || !ht.hub.Health().Encoding {
		t.Fatal("the encoder stopped before the grace period")
	}
	c := ht.join(t, 0) // back within the grace: its keyframe restarts the encode
	run2 := ht.src.next(t)
	ht.clock.Advance(15 * time.Second)
	if run2.stopped() || !ht.hub.Health().Encoding {
		t.Fatal("the encoder stopped with a viewer")
	}
	ht.hub.leave(c)
	ht.clock.Advance(9 * time.Second)
	if run2.stopped() {
		t.Fatal("the encoder stopped before the grace period")
	}
	ht.clock.Advance(time.Second)
	run2.waitStopped(t)
	if h := ht.hub.Health(); h.Encoding || h.Viewers != 0 {
		t.Fatalf("health after the grace: %+v", h)
	}
	ht.join(t, 0)
	ht.src.next(t) // a new viewer starts it again
}

// TestHubMaxViewers: the fifth viewer is refused before its handshake.
func TestHubMaxViewers(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	for range MaxViewers {
		ht.join(t, 0)
	}
	if err := ht.hub.reserve(); !errors.Is(err, ErrFull) {
		t.Fatalf("reserve over the cap: %v, want ErrFull", err)
	}
}

// TestHubKeyframeRequests: requests coalesce; the encoder restarts at most
// once per MinRestart; a natural keyframe satisfies a waiting request; the
// cost from request to keyframe is in the health document.
func TestHubKeyframeRequests(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	v := ht.join(t, 0)
	run := ht.src.next(t)
	ht.clock.Advance(40 * time.Millisecond)
	run.emit(keyAU())
	queued(v)
	if got := ht.hub.Health().RestartMs; got != 40 {
		t.Errorf("restartMs = %d, want 40 (request to first keyframe)", got)
	}
	// Three requests within MinRestart: one restart, at MinRestart.
	ht.clock.Advance(100 * time.Millisecond)
	ht.hub.RequestKeyframe()
	ht.hub.RequestKeyframe()
	ht.hub.RequestKeyframe()
	if got := ht.hub.Health().Starts; got != 1 {
		t.Fatalf("starts = %d after requests within MinRestart, want 1", got)
	}
	ht.clock.Advance(900 * time.Millisecond)
	run2 := ht.src.next(t)
	if got := ht.hub.Health().Starts; got != 2 {
		t.Fatalf("starts = %d, want 2 (one restart for three requests)", got)
	}
	ht.clock.Advance(25 * time.Millisecond)
	run2.emit(keyAU())
	queued(v)
	if got := ht.hub.Health().RestartMs; got != 925 {
		t.Errorf("restartMs = %d, want 925", got)
	}
	// A request answered by a natural keyframe before MinRestart: no
	// restart.
	ht.clock.Advance(200 * time.Millisecond)
	ht.hub.RequestKeyframe()
	run2.emit(keyAU())
	queued(v)
	ht.clock.Advance(2 * time.Second)
	if got := ht.hub.Health().Starts; got != 2 {
		t.Errorf("starts = %d, want 2", got)
	}
}

// TestHubFPSFromViewers: the encode runs at the highest rate a viewer
// asked for, within the cap.
func TestHubFPSFromViewers(t *testing.T) {
	ht := newHubTest(t, Caps{60, 8000})
	ht.join(t, 15)
	if run := ht.src.next(t); run.cfg.FPS != 15 {
		t.Fatalf("fps = %d, want 15", run.cfg.FPS)
	}
	ht.clock.Advance(2 * time.Second)
	ht.join(t, 120)
	if run := ht.src.next(t); run.cfg.FPS != 60 {
		t.Fatalf("fps = %d, want the cap 60", run.cfg.FPS)
	}
}

// TestHubEncoderFailure: a failed encoder is retried after a second; after
// maxEncoderFailures in a row the viewers are closed with 1011.
func TestHubEncoderFailure(t *testing.T) {
	ht := newHubTest(t, Caps{30, 5000})
	exited := make(chan struct{}, 8)
	ht.hub.exitHook = func() { exited <- struct{}{} }
	v := ht.join(t, 0)
	for i := range maxEncoderFailures {
		run := ht.src.next(t)
		run.fail <- errors.New("ffmpeg died")
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			t.Fatal("the encoder exit was not handled")
		}
		if i < maxEncoderFailures-1 {
			if got := v.c.(*recConn).closedWith(); got != 0 {
				t.Fatalf("failure %d closed the viewer (%d); it must retry", i+1, got)
			}
			ht.clock.Advance(failureRetry)
		}
	}
	if got := v.c.(*recConn).closedWith(); got != CloseInternal {
		t.Fatalf("close code %d, want %d", got, CloseInternal)
	}
}
