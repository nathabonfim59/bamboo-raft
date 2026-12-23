package outjournal

import (
	"bytes"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// collStore opens a store in a temp dir. Call it inside a synctest bubble.
func collStore(t *testing.T) *Store {
	t.Helper()
	s := mustOpen(t, testOptions(t.TempDir()))
	t.Cleanup(func() { mustClose(t, s) })
	return s
}

// kinds names the events of a list, "started", "out", "err", "gap", "finished".
func kinds(evs []*nodev1.OutputEvent) []string {
	var out []string
	for _, ev := range evs {
		switch e := ev.GetEvent().(type) {
		case *nodev1.OutputEvent_Started:
			out = append(out, "started")
		case *nodev1.OutputEvent_Chunk:
			out = append(out, map[nodev1.OutputStream]string{1: "out", 2: "err"}[e.Chunk.GetStream()])
		case *nodev1.OutputEvent_Gap:
			out = append(out, "gap")
		case *nodev1.OutputEvent_Finished:
			out = append(out, "finished")
		}
	}
	return out
}

func eq(a, b []string) bool {
	return len(a) == len(b) && (len(a) == 0 || bytes.Equal([]byte(join(a)), []byte(join(b))))
}

func join(a []string) string {
	var b bytes.Buffer
	for _, s := range a {
		b.WriteString(s + ",")
	}
	return b.String()
}

func chunkOf(t *testing.T, ev *nodev1.OutputEvent) *nodev1.OutputChunk {
	t.Helper()
	if c := ev.GetChunk(); c != nil {
		return c
	}
	t.Fatalf("not a chunk: %v", ev)
	return nil
}

// TestCollectRule1Order: started once, contiguous chunks, finished once and
// last; the next piece begins at the larger of sent and acknowledged, also
// inside a chunk that was not sent yet.
func TestCollectRule1Order(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("hello "))
		j.Append(Stderr, []byte("oops"))
		j.Append(Stdout, []byte("world"))
		j.Finish(exited)
		settle()
		c := env.open(true)
		evs := c.take()
		if got, want := kinds(evs), []string{"started", "out", "err", "finished"}; !eq(got, want) {
			t.Fatalf("events %v, want %v", got, want)
		}
		if got := string(chunkOf(t, evs[1]).Data); got != "hello world" {
			t.Fatalf("stdout %q", got)
		}
		if f := evs[3].GetFinished(); f.GetStdoutBytes() != 11 || f.GetStderrBytes() != 4 || f.GetExit().GetExitCode() != 3 {
			t.Fatalf("finished %v", f)
		}
		// A second stream starts again at the acknowledged offsets: an ack
		// above what was sent skips ahead, inside the chunk.
		c.ack(sbA, "c1", 6, 0)
		synctest.Wait()
		c.cancel()
		synctest.Wait()
		c2 := env.open(true)
		evs = c2.take()
		if got, want := kinds(evs), []string{"started", "out", "err", "finished"}; !eq(got, want) {
			t.Fatalf("second stream: %v, want %v", got, want)
		}
		if st := evs[0].GetStarted(); st.GetStdoutOffset() != 6 || st.GetStderrOffset() != 0 {
			t.Fatalf("started %v", st)
		}
		if c := chunkOf(t, evs[1]); c.GetOffset() != 6 || string(c.GetData()) != "world" {
			t.Fatalf("chunk %v", c)
		}
		// Acks above the end count as the end; finished drops the journal.
		c2.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: "c1", StdoutOffset: 1 << 40, StderrOffset: 1 << 40, Finished: true})
		synctest.Wait()
		if _, ok := s.Get(sbA, "c1"); ok {
			t.Fatal("journal not dropped by finished")
		}
	})
}

// TestCollectRule2Flush: a chunk leaves at 1 MiB, 30 s after the first
// waiting byte arrived, at once at the end, and at most 256 KiB each.
func TestCollectRule2Flush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, pattern(1, 100))
		settle() // 3 s old
		c := env.open(true)
		if got := kinds(c.take()); !eq(got, []string{"started"}) {
			t.Fatalf("early events %v", got)
		}
		collWait(t, 20*time.Second) // 23 s
		if got := kinds(c.take()); len(got) != 0 {
			t.Fatalf("a chunk left at 23 s: %v", got)
		}
		collWait(t, 8*time.Second) // 31 s since the write
		if got := kinds(c.take()); !eq(got, []string{"out"}) {
			t.Fatalf("at 31 s: %v", got)
		}
		// 1 MiB waiting: four chunks of 256 KiB at once.
		j.Append(Stdout, pattern(2, FlushBytes))
		settle()
		evs := c.take()
		if got := kinds(evs); !eq(got, []string{"out", "out", "out", "out"}) {
			t.Fatalf("1 MiB: %v", got)
		}
		for _, ev := range evs {
			if n := len(chunkOf(t, ev).Data); n != MaxChunk {
				t.Fatalf("chunk of %d bytes", n)
			}
		}
		// The end flushes what waits.
		j.Append(Stderr, []byte("x"))
		j.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"err", "finished"}) {
			t.Fatalf("end: %v", got)
		}
	})
}

// TestCollectRule2AgeAfterRestart: the age counts from the write's At, so
// output that waited before a node restart leaves at once.
func TestCollectRule2AgeAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		opts := testOptions(dir)
		s := mustOpen(t, opts)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("old"))
		settle()
		mustClose(t, s)
		time.Sleep(time.Minute)
		s = mustOpen(t, opts)
		t.Cleanup(func() { mustClose(t, s) })
		env := newCollEnv(t, s)
		c := env.open(true)
		if got := kinds(c.take()); !eq(got, []string{"started", "out"}) {
			t.Fatalf("events %v", got)
		}
	})
}

// TestCollectRule2ClockJump: a first waiting byte that lies in the future (the
// clock jumped back) waits at most 30 s, never longer.
func TestCollectRule2ClockJump(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		skew := time.Hour
		opts.Now = func() time.Time { return time.Now().Add(skew) }
		s := mustOpen(t, opts)
		t.Cleanup(func() { mustClose(t, s) })
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(opts.Now())
		j.Append(Stdout, []byte("future"))
		skew = 0 // the clock went back an hour
		settle()
		c := env.open(true)
		collWait(t, 32*time.Second)
		if got := kinds(c.take()); !eq(got, []string{"started", "out"}) {
			t.Fatalf("events %v", got)
		}
	})
}

// TestCollectRule3OnlySynced: bytes leave only once synced; a gap leaves once
// its end is known.
func TestCollectRule3OnlySynced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		settle()
		c := env.open(true)
		c.take()
		j.Append(Stdout, pattern(3, FlushBytes))
		// Written, not yet synced: nothing leaves.
		synctest.Wait()
		if got := kinds(c.take()); len(got) != 0 {
			t.Fatalf("unsynced bytes left: %v", got)
		}
		settle()
		if got := kinds(c.take()); len(got) != 4 {
			t.Fatalf("synced: %v", got)
		}
		// A gap whose end is not known stays; a kept byte after it ends it.
		j.Gap(Stdout, int64(FlushBytes)+500)
		settle()
		if got := kinds(c.take()); len(got) != 0 {
			t.Fatalf("open gap left: %v", got)
		}
		j.Append(Stdout, []byte("after"))
		j.Finish(exited)
		settle()
		evs := c.take()
		if got := kinds(evs); !eq(got, []string{"gap", "out", "finished"}) {
			t.Fatalf("after the gap: %v", got)
		}
		if g := evs[0].GetGap(); g.GetFrom() != FlushBytes || g.GetTo() != FlushBytes+500 {
			t.Fatalf("gap %v", g)
		}
	})
}

// TestCollectRule7Ends: CloseSend applies the acks and ends with OK; the
// store closing ends with UNAVAILABLE; hostile acks change nothing.
func TestCollectRule7Ends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("abc"))
		j.Finish(exited)
		settle()
		c := env.open(true)
		c.take()
		for _, a := range []*nodev1.OutputAck{
			{SandboxId: sbA, CommandId: "c1", StdoutOffset: -5, StderrOffset: -1},
			{SandboxId: "../x", CommandId: "c1", StdoutOffset: 1},
			{SandboxId: sbA, CommandId: "no such", StdoutOffset: 1},
			{SandboxId: sbB, CommandId: "c1", Discard: true},
			{},
		} {
			c.send(a)
		}
		if err, done := c.finished(); done {
			t.Fatalf("hostile acks ended the stream: %v", err)
		}
		if got := j.Status().Acked; got != [2]int64{} {
			t.Fatalf("acked %v", got)
		}
		c.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: "c1", StdoutOffset: 2})
		if err := c.st.CloseSend(); err != nil {
			t.Fatal(err)
		}
		err, done := c.finished()
		if !done || err.Error() != "EOF" {
			t.Fatalf("CloseSend ended with %v (done %v)", err, done)
		}
		if got := j.Status().Acked[0]; got != 2 {
			t.Fatalf("ack before CloseSend not applied: %d", got)
		}

		c2 := env.open(true)
		c2.take()
		mustClose(t, s)
		synctest.Wait()
		err, done = c2.finished()
		if !done || status.Code(err) != codes.Unavailable {
			t.Fatalf("store closed: %v (done %v)", err, done)
		}
		c3 := env.open(true)
		synctest.Wait()
		if err, _ := c3.finished(); status.Code(err) != codes.Unavailable {
			t.Fatalf("closed store: %v", err)
		}
	})
}
