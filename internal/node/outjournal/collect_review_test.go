package outjournal

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// collFake is a server stream that tests drive by hand.
type collFake struct {
	grpc.ServerStream
	ctx  context.Context
	recv func() (*nodev1.OutputAck, error)
	send func(*nodev1.OutputEvent) error
}

func (f *collFake) Context() context.Context          { return f.ctx }
func (f *collFake) Recv() (*nodev1.OutputAck, error)  { return f.recv() }
func (f *collFake) Send(ev *nodev1.OutputEvent) error { return f.send(ev) }

// TestCollectStarvedFIFO: a command that waits for window is woken when the
// window has room, one at a time and in order; none is lost when the first
// one served fills the window again.
func TestCollectStarvedFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 24 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		c := env.open(true)
		var got int64
		count := func() {
			for _, ev := range c.take() {
				if ev.GetCommandId() == "big" {
					got += int64(len(ev.GetChunk().GetData()))
				}
			}
		}
		count()
		if got != MaxWindow {
			t.Fatalf("window not full: %d", got)
		}
		const n = 8
		for i := range n {
			j := mustCreate(t, s, Spec{Command: fmt.Sprintf("s%d", i)})
			j.Start(time.Now())
			j.Append(Stdout, []byte("x"))
			j.Finish(exited)
		}
		settle()
		finished := map[string]bool{}
		// Acks that free so little that the first command woken fills the
		// window again.
		for k := range 5 {
			c.ack(sbA, "big", int64(100*(k+1)), 0)
			for _, ev := range c.take() {
				if ev.GetCommandId() == "big" {
					got += int64(len(ev.GetChunk().GetData()))
				} else if ev.GetFinished() != nil {
					finished[ev.GetCommandId()] = true
				}
			}
		}
		for range 40 {
			for _, ev := range c.take() {
				if ev.GetCommandId() == "big" {
					got += int64(len(ev.GetChunk().GetData()))
				} else if ev.GetFinished() != nil {
					finished[ev.GetCommandId()] = true
				}
			}
			c.ack(sbA, "big", got, 0) // acks only the busy command
			synctest.Wait()
		}
		if len(finished) != n {
			t.Fatalf("%d of %d short commands finished", len(finished), n)
		}
	})
}

// TestCollectDeadlinePerStream: stdout waits since t=0, stderr since t=20:
// stdout leaves at 30, not at 50.
func TestCollectDeadlinePerStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("out"))
		time.Sleep(20 * time.Second)
		j.Append(Stderr, []byte("err"))
		settle() // t = 23
		c := env.open(true)
		c.take()
		collWait(t, 8*time.Second) // t = 31
		if got := kinds(c.take()); !eq(got, []string{"out"}) {
			t.Fatalf("at 31 s: %v", got)
		}
		collWait(t, 20*time.Second) // t = 51
		if got := kinds(c.take()); !eq(got, []string{"err"}) {
			t.Fatalf("at 51 s: %v", got)
		}
	})
}

// TestCollectClockSetBack: a clock set back after the first look must not
// stretch the wait: the due time is worked out once.
func TestCollectClockSetBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		var skew atomic.Int64
		opts.Now = func() time.Time { return time.Now().Add(time.Duration(skew.Load())) }
		s := mustOpen(t, opts)
		t.Cleanup(func() { mustClose(t, s) })
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(opts.Now())
		j.Append(Stdout, []byte("a"))
		settle() // t = 3
		c := env.open(true)
		c.take() // the first look
		skew.Store(int64(-time.Hour))
		j.Append(Stderr, []byte("b")) // news: a second look
		settle()                      // t = 6
		collWait(t, 26*time.Second)   // t = 32
		got := kinds(c.take())
		if len(got) == 0 || got[0] != "out" {
			t.Fatalf("at 32 s: %v", got)
		}
	})
}

// TestCollectRetryPerStream: a journal that can't be read is tried again at
// most once per retry period, however much news comes: acks, here.
func TestCollectRetryPerStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		f := newFaultFS(t, dir)
		s, err := open(testOptions(dir), f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { mustClose(t, s) })
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, pattern(1, 1000))
		j.Finish(exited)
		settle()
		var opens atomic.Int64
		f.setFault(func(op, name string) (int, error) {
			if op == "open" && strings.Contains(name, "/c1/") && strings.HasSuffix(name, ".seg") {
				opens.Add(1)
				return 0, errInjected
			}
			return 0, nil
		})
		c := env.open(true)
		c.take()
		before := opens.Load()
		for i := range 50 {
			c.ack(sbA, "c1", int64(i+1), 0)
			synctest.Wait()
		}
		if got := opens.Load() - before; got > 4 {
			t.Fatalf("%d reads of a failing journal in no time", got)
		}
	})
}

// TestCollectSkipToGapWhenStarved: an ack that skips to a gap while the
// command waits for window lets the gap out: gaps need no window.
func TestCollectSkipToGapWhenStarved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 10 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		c := env.open(true)
		c.take()
		if collHeld(s) != MaxWindow {
			t.Fatalf("window %d", collHeld(s))
		}
		g := mustCreate(t, s, Spec{Command: "g"})
		g.Start(time.Now())
		g.Append(Stdout, []byte("0123456789"))
		g.Gap(Stdout, 1000)
		g.Append(Stdout, []byte("z"))
		g.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"started"}) {
			t.Fatalf("g with a full window: %v", got)
		}
		c.ack(sbA, "g", 10, 0)
		if got := kinds(c.take()); !eq(got, []string{"gap"}) {
			t.Fatalf("g sent %v after the skip", got)
		}
	})
}

// TestCollectIdleCost: the work for timers does not depend on how many
// commands wait for a time; neither does the serving of the others.
func TestCollectIdleCost(t *testing.T) {
	work := func(idle, waiting int) (serves, ops int64) {
		synctest.Test(t, func(t *testing.T) {
			opts := testOptions(t.TempDir())
			opts.MaxBytes = 4 << 30
			s := mustOpen(t, opts)
			t.Cleanup(func() { mustClose(t, s) })
			env := newCollEnv(t, s)
			sandboxes := []string{sbA, sbB, "bx_cccccccc", "bx_dddddddd", "bx_eeeeeeee", "bx_ffffffff"}
			for i := range idle + waiting {
				j := mustCreate(t, s, Spec{Sandbox: sandboxes[i%len(sandboxes)], Command: fmt.Sprintf("i%d", i)})
				j.Start(time.Now())
				if i >= idle {
					j.Append(Stdout, []byte("w")) // waits for its 30 s
				}
			}
			busy := mustCreate(t, s, Spec{Command: "busy"})
			busy.Start(time.Now())
			settle()
			c := env.open(true)
			c.take()
			s.collect.mu.Lock()
			cur := s.collect.cur
			s.collect.mu.Unlock()
			s0, o0 := cur.serves.Load(), cur.ops.Load()
			for i := range 10 { // the waiting ones stay below their 30 s
				busy.Append(Stdout, pattern(uint64(i), FlushBytes+1))
				time.Sleep(1100 * time.Millisecond)
				c.take()
			}
			serves, ops = cur.serves.Load()-s0, cur.ops.Load()-o0
		})
		return
	}
	s1, o1 := work(10, 10)
	s2, o2 := work(1500, 500)
	if s2 > s1+10 {
		t.Errorf("serves: %d with 20 other commands, %d with 2000", s1, s2)
	}
	if o2 > o1+10 {
		t.Errorf("timer work: %d with 10 waiting commands, %d with 500", o1, o2)
	}
}

// TestCollectCutWinsOverEOF: a stream that is no longer the current one when
// its client closes its side ended with its acks ignored: ABORTED, not OK.
func TestCollectCutWinsOverEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		release := make(chan struct{})
		f := &collFake{
			ctx: t.Context(),
			recv: func() (*nodev1.OutputAck, error) {
				<-release
				return nil, io.EOF
			},
			send: func(*nodev1.OutputEvent) error { return nil },
		}
		res := make(chan error, 1)
		go func() { res <- s.Collect(f) }()
		synctest.Wait()
		// A newer stream took the place, and its cut has not reached the
		// older one yet.
		s.collect.mu.Lock()
		s.collect.cur = &collector{}
		s.collect.mu.Unlock()
		close(release)
		if err := <-res; status.Code(err) != codes.Aborted {
			t.Fatalf("cut stream ended with %v", err)
		}
	})
}

// TestCollectStreamErrorsAreUnavailable: an error of Recv or Send ends the
// stream with UNAVAILABLE, not with whatever status the transport made.
func TestCollectStreamErrorsAreUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		boom := status.Error(codes.Internal, "boom")
		f := &collFake{
			ctx:  t.Context(),
			recv: func() (*nodev1.OutputAck, error) { return nil, boom },
			send: func(*nodev1.OutputEvent) error { return boom },
		}
		if err := s.Collect(f); status.Code(err) != codes.Unavailable {
			t.Fatalf("Recv error: %v", err)
		}
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		settle()
		stop := make(chan struct{})
		defer close(stop)
		f = &collFake{
			ctx:  t.Context(),
			recv: func() (*nodev1.OutputAck, error) { <-stop; return nil, boom },
			send: func(*nodev1.OutputEvent) error { return boom },
		}
		if err := s.Collect(f); status.Code(err) != codes.Unavailable {
			t.Fatalf("Send error: %v", err)
		}
	})
}

// Output that waits for its 30 s leaves at once when the command ends.
func TestCollectEndWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("tail"))
		settle()
		c := env.open(true)
		if got := kinds(c.take()); !eq(got, []string{"started"}) {
			t.Fatalf("at first: %v", got)
		}
		j.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"out", "finished"}) {
			t.Fatalf("after the end: %v", got)
		}
	})
}

// So does output that reaches 1 MiB while its first byte waits.
func TestCollectMiBWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("head"))
		settle()
		c := env.open(true)
		c.take()
		j.Append(Stdout, pattern(1, 1<<20))
		settle()
		if got := collTotal(c.take()); got != 1<<20+4 {
			t.Fatalf("%d bytes left, want all", got)
		}
	})
}

// A server that acknowledges chunk by chunk must not let one command with a
// long backlog keep the window from the others.
func TestCollectChunkAcksShareWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 24 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		c := env.open(true)
		if got := collTotal(c.take()); got != MaxWindow {
			t.Fatalf("window %d", got)
		}
		small := mustCreate(t, s, Spec{Command: "small"})
		small.Start(time.Now())
		small.Append(Stdout, []byte("x"))
		small.Finish(exited)
		settle()
		for k := range 60 {
			c.ack(sbA, "big", int64(k+1)*MaxChunk, 0)
			for _, ev := range c.take() {
				if ev.GetCommandId() == "small" && ev.GetFinished() != nil {
					t.Logf("small finished after %d acks", k+1)
					if k > 4 {
						t.Errorf("that is too late")
					}
					return
				}
			}
		}
		t.Error("small got no window in 60 acks of big")
	})
}

// TestCollectOpenFirst goes through the rules once more with the stream open
// and the command already looked at: everything below happens after the
// collector saw the command.
func TestCollectOpenFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		settle()
		c := env.open(true)
		if got := kinds(c.take()); !eq(got, []string{"started"}) {
			t.Fatalf("started: %v", got)
		}
		// Rule 1 and 2: waiting output, an ack that skips ahead into it, then
		// 1 MiB reaches the stream: all leave at once, from the skipped offset.
		j.Append(Stdout, []byte("0123456789"))
		settle()
		c.ack(sbA, "c1", 4, 0)
		j.Append(Stdout, pattern(1, FlushBytes))
		settle()
		evs := c.take()
		if collTotal(evs) != int64(FlushBytes+10-4) {
			t.Fatalf("1 MiB while waiting: %d bytes in %v", collTotal(evs), kinds(evs))
		}
		if first := chunkOf(t, evs[0]); first.GetOffset() != 4 || string(first.GetData()[:6]) != "456789" {
			t.Fatalf("first chunk at %d", first.GetOffset())
		}
		// Rule 3: a gap leaves after the chunk before it, which waits for its
		// age; nothing leaves before.
		j.Append(Stderr, []byte("e"))
		j.Gap(Stderr, 50)
		j.Append(Stderr, []byte("f"))
		settle()
		if got := kinds(c.take()); len(got) != 0 {
			t.Fatalf("before the age: %v", got)
		}
		collWait(t, 31*time.Second)
		if got := kinds(c.take()); !eq(got, []string{"err", "gap", "err"}) {
			t.Fatalf("gap: %v", got)
		}
		j.Append(Stderr, []byte("g"))
		settle()
		// Rule 2: the end flushes what waits for its age.
		j.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"err", "finished"}) {
			t.Fatalf("end: %v", got)
		}
		// Rule 4: the window fills while the stream is open and frees with
		// acks, one chunk at a time.
		j2 := mustCreate(t, s, Spec{Command: "w"})
		j2.Start(time.Now())
		for i := range 10 {
			j2.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		var got int64
		for _, ev := range c.take() {
			if ev.GetCommandId() == "w" {
				got += int64(len(ev.GetChunk().GetData()))
			}
		}
		if collHeld(s) != MaxWindow || got == 0 {
			t.Fatalf("window: %d sent, %d held", got, collHeld(s))
		}
		c.ack(sbA, "w", MaxChunk, 0)
		if n := collTotal(c.take()); n != MaxChunk {
			t.Fatalf("one chunk acked, %d bytes sent", n)
		}
	})
}

// finished comes after the last chunk of both streams, also when only stderr
// still waits for window.
func TestCollectFinishedAfterStarvedStderr(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 9 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		c := env.open(true)
		if got := collTotal(c.take()); got != MaxWindow {
			t.Fatalf("window %d", got)
		}
		j := mustCreate(t, s, Spec{Command: "errs"})
		j.Start(time.Now())
		j.Append(Stderr, []byte("x"))
		j.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"started"}) {
			t.Fatalf("without window: %v", got)
		}
		c.ack(sbA, "big", 9<<20, 0)
		settle()
		var got []string
		for _, ev := range c.take() {
			if ev.GetCommandId() == "errs" {
				got = append(got, kinds([]*nodev1.OutputEvent{ev})...)
			}
		}
		if !eq(got, []string{"err", "finished"}) {
			t.Fatalf("with window: %v", got)
		}
	})
}

// A long stdout does not hold back the same command's stderr.
func TestCollectStreamsTakeTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stderr, []byte("warning"))
		for i := range 16 {
			j.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		j.Finish(exited)
		settle()
		c := env.open(true)
		got := kinds(c.take())
		if at := slices.Index(got, "err"); at < 0 || at > 3 {
			t.Errorf("stderr at %d of %d events in a full window: %v", at, len(got), got)
		}
	})
}

// An ack that the older stream receives after it was replaced changes nothing.
func TestCollectReplacedStreamsAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("0123456789"))
		settle()
		acks := make(chan *nodev1.OutputAck)
		old := &collFake{ctx: t.Context(),
			recv: func() (*nodev1.OutputAck, error) {
				a, ok := <-acks
				if !ok {
					return nil, io.EOF
				}
				return a, nil
			},
			send: func(*nodev1.OutputEvent) error { return nil }}
		ended := make(chan error, 1)
		go func() { ended <- s.Collect(old) }()
		settle()
		ctx, cancel := context.WithCancel(t.Context())
		newer := &collFake{ctx: ctx,
			recv: func() (*nodev1.OutputAck, error) { <-ctx.Done(); return nil, ctx.Err() },
			send: func(*nodev1.OutputEvent) error { return nil }}
		go s.Collect(newer)
		settle()
		if err := <-ended; status.Code(err) != codes.Aborted {
			t.Fatalf("the older stream ended with %v", err)
		}
		acks <- &nodev1.OutputAck{SandboxId: j.Spec().Sandbox, CommandId: j.Spec().Command, StdoutOffset: 5}
		close(acks)
		settle()
		if got := j.Status().Acked[0]; got != 0 {
			t.Errorf("acknowledged up to %d by a replaced stream", got)
		}
		cancel()
		settle()
	})
}

// TestCollectStarvedKeepOrder: commands that wait for window get it in the
// order they began to wait.
func TestCollectStarvedKeepOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 8 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		settle()
		c := env.open(true)
		if got := collTotal(c.take()); got != MaxWindow {
			t.Fatalf("window %d", got)
		}
		names := []string{"a", "b", "c", "d"}
		for _, name := range names {
			j := mustCreate(t, s, Spec{Command: name})
			j.Start(time.Now())
			j.Append(Stdout, pattern(1, 300<<10))
			j.Finish(exited)
			settle() // one at a time: they begin to wait in this order
		}
		c.take()
		c.ack(sbA, "big", MaxWindow, 0)
		var order []string
		for _, ev := range c.take() {
			if ev.GetChunk() != nil && ev.GetCommandId() != "big" {
				order = append(order, ev.GetCommandId())
			}
		}
		if len(order) < 4 || !slices.Equal(order[:4], names) {
			t.Fatalf("chunks in the order %v, want %v first", order, names)
		}
	})
}

// Like TestCollectChunkAcksShareWindow, but the command with the backlog has
// one on both streams: it must not keep the head of the queue by turns of its
// own two streams.
func TestCollectBothStreamsShareWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		big := mustCreate(t, s, Spec{Command: "big"})
		big.Start(time.Now())
		for i := range 7 {
			big.Append(Stdout, pattern(uint64(i), 1<<20))
			big.Append(Stderr, pattern(uint64(i+100), 1<<20))
		}
		settle()
		c := env.open(true)
		type piece struct {
			stream nodev1.OutputStream
			end    int64
		}
		var unacked []piece
		note := func(evs []*nodev1.OutputEvent) (small bool) {
			for _, ev := range evs {
				if ch := ev.GetChunk(); ch != nil && ev.GetCommandId() == "big" {
					unacked = append(unacked, piece{ch.GetStream(), ch.GetOffset() + int64(len(ch.GetData()))})
				}
				small = small || ev.GetCommandId() == "small" && ev.GetFinished() != nil
			}
			return small
		}
		first := c.take()
		if got := collTotal(first); got != MaxWindow {
			t.Fatalf("window %d", got)
		}
		note(first)
		small := mustCreate(t, s, Spec{Command: "small"})
		small.Start(time.Now())
		small.Append(Stdout, []byte("x"))
		small.Finish(exited)
		settle()
		note(c.take())
		var acked [2]int64
		for k := 0; len(unacked) > 0; k++ {
			p := unacked[0]
			unacked = unacked[1:]
			if p.stream == nodev1.OutputStream_OUTPUT_STREAM_STDOUT {
				acked[0] = p.end
			} else {
				acked[1] = p.end
			}
			c.ack(sbA, "big", acked[0], acked[1])
			settle()
			if note(c.take()) {
				if k > 6 {
					t.Errorf("that is too late")
				}
				return
			}
		}
		t.Error("small got no window before big was through")
	})
}

// TestCollectForgetWaitingCommand: a command that waits for window and is not
// the one that was woken is dropped (by an ack with discard, or by Erase of
// its sandbox). The queue must go on: the other waiting command and the busy
// one get all their output and their end.
func TestCollectForgetWaitingCommand(t *testing.T) {
	drops := map[string]func(t *testing.T, s *Store, c *collClient){
		"discard": func(t *testing.T, s *Store, c *collClient) {
			c.send(&nodev1.OutputAck{SandboxId: sbB, CommandId: "gone", Discard: true})
		},
		"erase": func(t *testing.T, s *Store, c *collClient) {
			if _, err := s.Erase(t.Context(), sbB); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, drop := range drops {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := collStore(t)
				env := newCollEnv(t, s)
				big := mustCreate(t, s, Spec{Command: "big"})
				big.Start(time.Now())
				const total = 9 << 20
				for i := range 9 {
					big.Append(Stdout, pattern(uint64(i), 1<<20))
				}
				big.Finish(exited)
				settle()
				c := env.open(true)
				var got = map[string]int64{}
				finished := map[string]bool{}
				take := func() {
					for _, ev := range c.take() {
						got[ev.GetCommandId()] += int64(len(ev.GetChunk().GetData()))
						if ev.GetFinished() != nil {
							finished[ev.GetCommandId()] = true
						}
					}
				}
				take()
				if got["big"] != MaxWindow {
					t.Fatalf("window %d", got["big"])
				}
				// Two commands wait for window; "gone" is first in the queue.
				for _, w := range []struct{ sandbox, command string }{{sbB, "gone"}, {sbA, "waits"}} {
					j := mustCreate(t, s, Spec{Sandbox: w.sandbox, Command: w.command})
					j.Start(time.Now())
					j.Append(Stdout, pattern(7, 100<<10))
					j.Finish(exited)
					settle()
				}
				take()
				if finished["gone"] || finished["waits"] {
					t.Fatalf("they finished without window: %v", finished)
				}
				drop(t, s, c)
				synctest.Wait()
				for range 60 {
					c.ack(sbA, "big", got["big"], 0)
					synctest.Wait()
					take()
				}
				if !finished["big"] || !finished["waits"] || got["big"] != total || got["waits"] != 100<<10 {
					t.Fatalf("big: %d bytes, finished %v; waits: %d bytes, finished %v",
						got["big"], finished["big"], got["waits"], finished["waits"])
				}
			})
		})
	}
}
