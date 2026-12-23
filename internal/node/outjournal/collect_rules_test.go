package outjournal

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// collHeld is the window in use of the current stream.
func collHeld(s *Store) int64 {
	s.collect.mu.Lock()
	defer s.collect.mu.Unlock()
	if s.collect.cur == nil {
		return -1
	}
	return s.collect.cur.held.Load()
}

// collLive is how many streams have a handler that did not return.
func collLive(s *Store) int {
	s.collect.mu.Lock()
	defer s.collect.mu.Unlock()
	return len(s.collect.live)
}

func collTotal(evs []*nodev1.OutputEvent) (n int64) {
	for _, ev := range evs {
		n += int64(len(ev.GetChunk().GetData()))
	}
	return n
}

// TestCollectRule4Window: 8 MiB of unacknowledged chunk data at most; an ack
// in the middle of a chunk frees its part at once.
func TestCollectRule4Window(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		for i := range 10 {
			j.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		j.Finish(exited)
		settle()
		c := env.open(true)
		evs := c.take()
		if got := collTotal(evs); got != MaxWindow {
			t.Fatalf("%d bytes without an ack, want %d", got, MaxWindow)
		}
		if got := collHeld(s); got != MaxWindow {
			t.Fatalf("held %d", got)
		}
		c.ack(sbA, "c1", 100, 0) // inside the first chunk
		evs = c.take()
		if len(evs) != 1 || collTotal(evs) != 100 {
			t.Fatalf("after a mid-chunk ack: %v with %d bytes", kinds(evs), collTotal(evs))
		}
		if got := collHeld(s); got != MaxWindow {
			t.Fatalf("held %d", got)
		}
		// An ack above what was sent skips ahead and frees all.
		c.ack(sbA, "c1", 9<<20, 0)
		evs = c.take()
		k := kinds(evs)
		if n := len(k); n < 2 || k[n-1] != "finished" || collTotal(evs) != 1<<20 {
			t.Fatalf("after the skip: %v with %d bytes", k, collTotal(evs))
		}
		c.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: "c1", StdoutOffset: 10 << 20, Finished: true})
		synctest.Wait()
		if got := collHeld(s); got != 0 {
			t.Fatalf("held %d at the end", got)
		}
	})
}

// TestCollectRule4WindowRandom: random acks, skips, discards and erases end
// with the window empty, and at every step the window is what was sent and
// not acknowledged or dropped.
func TestCollectRule4WindowRandom(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Logf("seed %d", seed)
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 7))
				opts := testOptions(t.TempDir())
				opts.MaxBytes = 1 << 30
				s := mustOpen(t, opts)
				t.Cleanup(func() { mustClose(t, s) })
				env := newCollEnv(t, s)
				c := env.open(true)
				type ck struct {
					cmd    string
					stream nodev1.OutputStream
				}
				type sentOf struct {
					j    *Journal
					sent []bool
				}
				sentBytes := map[ck]*sentOf{} // chunk bytes sent, by offset
				expected := func() (n int64) {
					for k, so := range sentBytes {
						j, ok := s.Get(sbA, k.cmd)
						if !ok || j != so.j {
							continue
						}
						acked := j.Status().Acked[k.stream-1]
						for off := acked; off < int64(len(so.sent)); off++ {
							if so.sent[off] {
								n++
							}
						}
					}
					return n
				}
				pump := func() {
					for _, ev := range c.take() {
						if ch := ev.GetChunk(); ch != nil {
							k := ck{ev.GetCommandId(), ch.GetStream()}
							j, _ := s.Get(sbA, k.cmd)
							if sentBytes[k] == nil || sentBytes[k].j != j {
								sentBytes[k] = &sentOf{j: j}
							}
							so := sentBytes[k]
							for int64(len(so.sent)) < ch.GetOffset()+int64(len(ch.GetData())) {
								so.sent = append(so.sent, false)
							}
							for i := range ch.GetData() {
								so.sent[ch.GetOffset()+int64(i)] = true
							}
						}
					}
				}
				cmds := []string{"c1", "c2", "c3", "c4"}
				for _, name := range cmds {
					j := mustCreate(t, s, Spec{Command: name})
					j.Start(time.Now())
				}
				for step := range 1000 {
					name := cmds[rng.IntN(len(cmds))]
					j, ok := s.Get(sbA, name)
					switch op := rng.IntN(10); {
					case op < 4 && ok:
						j.Append(Stream(rng.IntN(2)), pattern(rng.Uint64(), 1+rng.IntN(900<<10)))
						settle()
					case op < 6 && ok:
						st := j.Status()
						c.ack(sbA, name, rng.Int64N(st.Synced[0]+2), rng.Int64N(st.Synced[1]+2))
					case op == 6 && ok:
						c.ack(sbA, name, 1<<40, 0) // skip ahead
					case op == 7 && ok && rng.IntN(4) == 0:
						c.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: name, Discard: true})
					case op == 8 && ok && rng.IntN(8) == 0:
						if _, err := s.Erase(t.Context(), sbA); err != nil {
							t.Fatal(err)
						}
					case op == 9:
						if !ok {
							if nj, err := s.Create(Spec{Sandbox: sbA, Command: name}); err == nil {
								nj.Start(time.Now())
							}
						} else {
							j.Finish(exited)
						}
					}
					synctest.Wait()
					collWait(t, time.Duration(rng.IntN(40))*time.Second)
					pump()
					if got, want := collHeld(s), expected(); got != want {
						t.Fatalf("step %d: window %d, sent and not acked %d", step, got, want)
					}
				}
				for _, name := range cmds {
					if j, ok := s.Get(sbA, name); ok {
						c.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: name, Discard: true})
						_ = j
					}
				}
				collWait(t, time.Minute)
				pump()
				if got := collHeld(s); got != 0 {
					t.Fatalf("window %d at the end", got)
				}
			})
		})
	}
}

// TestCollectRule5Turns: a command that writes without end delays another's
// finished by one turn only, and a full window does not stop started, gap and
// finished.
func TestCollectRule5Turns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		a := mustCreate(t, s, Spec{Command: "busy"})
		a.Start(time.Now())
		for i := range 4 {
			a.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		b := mustCreate(t, s, Spec{Command: "short"})
		b.Start(time.Now())
		b.Append(Stdout, []byte("hi"))
		b.Finish(exited)
		settle()
		c := env.open(true)
		evs := c.take()
		at := slices.IndexFunc(evs, func(ev *nodev1.OutputEvent) bool {
			return ev.GetCommandId() == "short" && ev.GetFinished() != nil
		})
		if at < 0 || at > 6 {
			t.Fatalf("short finished at event %d of %d", at, len(evs))
		}

		// The window is full now: the busy command has 8 MiB out and more
		// waiting.
		a.Append(Stdout, pattern(9, 4<<20))
		settle()
		c.take()
		if got := collHeld(s); got != MaxWindow-0 && got != MaxWindow {
			t.Fatalf("window %d", got)
		}
		g := mustCreate(t, s, Spec{Command: "gappy"})
		g.Start(time.Now())
		g.Gap(Stdout, 1000)
		g.Finish(exited)
		settle()
		if got := kinds(c.take()); !eq(got, []string{"started", "gap", "finished"}) {
			t.Fatalf("with a full window: %v", got)
		}
	})
}

// TestCollectRule6Replacement: the newer stream cuts the older, which ends
// with ABORTED although its client never reads; late acks of the older
// change nothing; nothing is left running.
func TestCollectRule6Replacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		for i := range 6 {
			j.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		j.Finish(exited)
		settle()
		old := env.open(false)
		synctest.Wait() // its sender blocks in Send: nobody reads
		if collLive(s) != 1 {
			t.Fatalf("live %d", collLive(s))
		}
		fresh := env.open(true)
		evs := fresh.take()
		if len(evs) == 0 || evs[0].GetStarted() == nil {
			t.Fatalf("the newer stream sent %v", kinds(evs))
		}
		if collLive(s) != 1 {
			t.Fatalf("older handler still live: %d", collLive(s))
		}
		// A late ack of the older stream.
		_ = old.st.Send(&nodev1.OutputAck{SandboxId: sbA, CommandId: "c1", StdoutOffset: 1 << 20})
		synctest.Wait()
		if got := j.Status().Acked; got != [2]int64{} {
			t.Fatalf("late ack applied: %v", got)
		}
		// The older client reads at last: data, then ABORTED.
		var err error
		for err == nil {
			_, err = old.st.Recv()
		}
		if status.Code(err) != codes.Aborted {
			t.Fatalf("older stream ended with %v", err)
		}
		fresh.ack(sbA, "c1", 1<<20, 0)
		synctest.Wait()
		if got := j.Status().Acked[0]; got != 1<<20 {
			t.Fatalf("current stream's ack: %d", got)
		}
	})
}

// TestCollectRule6Simultaneous: streams that arrive at once leave exactly one
// current; the others end with ABORTED.
func TestCollectRule6Simultaneous(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("x"))
		settle()
		const n = 8
		clients := make([]*collClient, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() { clients[i] = env.open(true) })
		}
		wg.Wait()
		synctest.Wait()
		if collLive(s) != 1 {
			t.Fatalf("live %d", collLive(s))
		}
		aborted, running := 0, 0
		for _, c := range clients {
			if err, done := c.finished(); !done {
				running++
			} else if status.Code(err) == codes.Aborted {
				aborted++
			} else {
				t.Fatalf("stream ended with %v", err)
			}
		}
		if aborted != n-1 || running != 1 {
			t.Fatalf("%d aborted, %d running", aborted, running)
		}
	})
}

// TestCollectStuckClient: 200 replacements of a client that never reads
// leave nothing behind (the bubble ends only when every goroutine did).
func TestCollectStuckClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := collStore(t)
		env := newCollEnv(t, s)
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		for i := range 3 {
			j.Append(Stdout, pattern(uint64(i), 1<<20))
		}
		j.Finish(exited)
		settle()
		for range 200 {
			env.open(false)
		}
		synctest.Wait()
		if collLive(s) != 1 {
			t.Fatalf("live %d", collLive(s))
		}
		last := env.open(true)
		if evs := last.take(); len(evs) == 0 {
			t.Fatal("the last stream got nothing")
		}
		last.cancel()
		synctest.Wait()
		if collLive(s) != 0 || collHeld(s) != -1 {
			t.Fatalf("live %d, held %d", collLive(s), collHeld(s))
		}
	})
}

// TestCollectRule8NoLocks: nothing of the write path, the syncer or a Watch
// takes the hub's lock: with it held, writing, syncing, acking and closing
// go on.
func TestCollectRule8NoLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := mustOpen(t, testOptions(t.TempDir()))
		w := s.Watch()
		s.collect.mu.Lock()
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("abc"))
		settle()
		if got := len(w.Take()); got != 1 {
			t.Fatalf("Take returned %d", got)
		}
		j.Ack(1, 0, false)
		j.Finish(exited)
		j.Discard()
		w.Close()
		mustClose(t, s)
		s.collect.mu.Unlock()
	})
}

// TestCollectRule9ReadError: a journal that can't be read is tried again
// later without stopping the others.
func TestCollectRule9ReadError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFaultFS(t, t.TempDir())
		s, err := open(testOptions(t.TempDir()), f)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { mustClose(t, s) })
		env := newCollEnv(t, s)
		for _, name := range []string{"bad", "good"} {
			j := mustCreate(t, s, Spec{Command: name})
			j.Start(time.Now())
			j.Append(Stdout, []byte("data of "+name))
			j.Finish(exited)
		}
		settle()
		var mu sync.Mutex
		failing := true
		f.setFault(func(op, name string) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			if failing && op == "open" && strings.Contains(name, "/bad/") {
				return 0, errInjected
			}
			return 0, nil
		})
		c := env.open(true)
		evs := c.take()
		got := map[string][]string{}
		for _, ev := range evs {
			got[ev.GetCommandId()] = append(got[ev.GetCommandId()], kinds([]*nodev1.OutputEvent{ev})...)
		}
		if !eq(got["good"], []string{"started", "out", "finished"}) || !eq(got["bad"], []string{"started"}) {
			t.Fatalf("events %v", got)
		}
		collWait(t, 5*time.Second) // a few retries, no tight loop
		mu.Lock()
		failing = false
		mu.Unlock()
		collWait(t, 2*time.Second)
		if got := kinds(c.take()); !eq(got, []string{"out", "finished"}) {
			t.Fatalf("after the fault: %v", got)
		}
	})
}
