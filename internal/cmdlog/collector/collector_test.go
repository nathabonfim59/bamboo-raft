package collector

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func everyByte() []byte {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

// TestCollectByteExact: what is stored is what the commands wrote, for outputs
// of every kind, over both connections and with and without an object store.
func TestCollectByteExact(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		for _, tc := range []struct {
			name        string
			link, store bool
		}{
			{"direct", false, true},
			{"link", true, true},
			{"no object store", false, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				e := newEnv(t, ix)
				if tc.link {
					e.overLink()
				}
				e.process(func(o *Options) {
					if !tc.store {
						o.Objects = nil
					}
				}).start()
				own := ix.account()
				sb := e.vm(own)

				big := noise(1, 5<<20)
				want := map[string][]byte{}
				for _, data := range [][]byte{{}, {0}, everyByte(), big, bytes.Repeat([]byte("no newline"), 5000)} {
					want[e.output(own, sb, data)] = data
				}
				both := ix.command(own, sb, true)
				e.exec(sb, both, `for i in $(seq 1 3000); do echo "out $i"; echo "err $i" >&2; done; exit 3`)
				var stdout, stderr bytes.Buffer
				for i := range 3000 {
					fmt.Fprintf(&stdout, "out %d\n", i+1)
					fmt.Fprintf(&stderr, "err %d\n", i+1)
				}

				for id, data := range want {
					rec := e.complete(id)
					if rec.Status != db.CommandExited || rec.NodeStatus != "exited" || rec.ExitCode == nil || *rec.ExitCode != 0 ||
						rec.OutputTruncated || rec.StdoutBytes != int64(len(data)) || rec.StderrBytes != 0 {
						t.Errorf("record of %d bytes: %+v", len(data), rec)
					}
					e.wantStream(id, db.StreamStdout, data)
				}
				rec := e.complete(both)
				if rec.ExitCode == nil || *rec.ExitCode != 3 {
					t.Errorf("exit of the interleaved command: %+v", rec)
				}
				e.wantStream(both, db.StreamStdout, stdout.Bytes())
				e.wantStream(both, db.StreamStderr, stderr.Bytes())

				e.drained()
				for id := range want {
					waitUntil(t, "the node to forget "+id, func() bool { return !e.holds(sb, id) })
				}
				if got := len(e.objects()); (got > 0) != tc.store {
					t.Errorf("%d objects, with a store: %t", got, tc.store)
				}
			})
		}
	})
}

// TestCollectLostAcks: acks that never reach the node make it deliver again,
// with other chunk borders, and nothing is stored twice.
func TestCollectLostAcks(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(nil)
		var lost atomic.Bool
		lost.Store(true)
		p.beforeAck = func(*nodev1.OutputAck) bool { return !lost.Load() }
		p.start()

		// A process that goes on over the restarts: each stream starts at the
		// same offsets and finds more waiting, so chunks begin elsewhere.
		id := ix.command(own, sb, true)
		e.file(sb, "data", noise(2, 700_000))
		e.detach(sb, 1, id, `for i in 1 2 3 4 5 6 7; do tail -c +$(( (i-1)*100000 + 1 )) data | head -c 100000; sleep 0.1; done`)
		for i := range 3 {
			waitUntil(t, "some output", func() bool { return ix.record(id).StoredStdout > int64(100_000*(i+1)) })
			e.fake.RestartNode()
		}
		lost.Store(false)
		e.fake.RestartNode()
		e.complete(id)
		e.wantStream(id, db.StreamStdout, noise(2, 700_000))
		e.drained()
	})
}

// TestCollectNodeRestartAndCrash: a node process that restarts loses nothing;
// after a host crash the command is lost, with a correct prefix.
func TestCollectNodeRestartAndCrash(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		e.process(nil).start()

		id := ix.command(own, sb, true)
		e.detach(sb, 1, id, `for i in $(seq 1 60); do echo "line $i"; sleep 0.01; done`)
		for range 3 {
			time.Sleep(100 * time.Millisecond)
			e.fake.RestartNode()
		}
		if rec := e.complete(id); rec.Status != db.CommandExited || rec.OutputTruncated {
			t.Errorf("record after restarts: %+v", rec)
		}
		var all bytes.Buffer
		for i := range 60 {
			fmt.Fprintf(&all, "line %d\n", i+1)
		}
		e.wantStream(id, db.StreamStdout, all.Bytes())

		id = ix.command(own, sb, true)
		e.detach(sb, 2, id, `i=0; while true; do i=$((i+1)); echo "line $i"; sleep 0.01; done`)
		waitUntil(t, "some output", func() bool { return ix.record(id).StoredStdout > 100 })
		e.fake.CrashNode()
		rec := e.complete(id)
		if rec.Status != db.CommandLost || rec.NodeStatus != "lost" || !rec.OutputTruncated {
			t.Errorf("record after a crash: %+v", rec)
		}
		checkLines(t, e, id)
	})
}

// checkLines checks that a stored stdout is a prefix of "line 1\nline 2\n...".
func checkLines(t *testing.T, e *env, id string) {
	t.Helper()
	got, gaps := e.read(id, db.StreamStdout)
	if len(gaps) != 0 || len(got) == 0 {
		t.Fatalf("%d bytes, %d gaps", len(got), len(gaps))
	}
	var want bytes.Buffer
	for i := 1; want.Len() < len(got); i++ {
		fmt.Fprintf(&want, "line %d\n", i)
	}
	if !bytes.HasPrefix(want.Bytes(), got) {
		t.Error("the stored output is not a prefix of what was written")
	}
}

// TestCollectVMDies: the captured command of a VM that dies ends lost and
// truncated, with the output it had.
func TestCollectVMDies(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		e.process(nil).start()
		id := ix.command(own, sb, true)
		e.detach(sb, 1, id, `i=0; while true; do i=$((i+1)); echo "line $i"; sleep 0.01; done`)
		waitUntil(t, "some output", func() bool { return ix.record(id).StoredStdout > 100 })
		if !e.fake.Fail(sb, "qemu died") {
			t.Fatal("no VM to fail")
		}
		if rec := e.complete(id); rec.Status != db.CommandLost || !rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		checkLines(t, e, id)
	})
}

// TestCollectorCrashPoints kills the collector at each point where what is
// stored, indexed and acknowledged differ. The next one must end with the same
// bytes, without a gap or a repeat.
func TestCollectorCrashPoints(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		for _, point := range []string{"after the PUT", "after the commit", "after the ack"} {
			t.Run(point, func(t *testing.T) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				mod := func(o *Options) {
					o.LeaseTTL, o.LeaseRenew, o.PutTimeout = 300*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond
					o.SegmentMax = 256 << 10
				}
				p := e.process(mod)
				var n atomic.Int32
				at := func(here string) {
					if here == point && n.Add(1) == 2 { // in the middle
						p.kill()
					}
				}
				p.afterPut = func(string) { at("after the PUT") }
				p.afterAppend = func(db.AppendSegmentParams) error { at("after the commit"); return nil }
				p.afterAck = func(*nodev1.OutputAck) { at("after the ack") }
				p.start()

				data := noise(3, 2<<20)
				id := e.output(own, sb, data)
				waitOn(t, "the crash", p.done)
				if ix.record(id).OutputCompleteAt != nil {
					t.Fatal("the crash came after the end")
				}
				e.process(mod).start()
				if rec := e.complete(id); rec.OutputTruncated {
					t.Errorf("record: %+v", rec)
				}
				e.wantStream(id, db.StreamStdout, data)
				e.drained()
			})
		}
	})
}

// TestAckOnlyAfterCommit: no ack names an offset the index does not hold yet.
func TestAckOnlyAfterCommit(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(func(o *Options) { o.SegmentMax = 64 << 10 })
		var early atomic.Int32
		p.beforeAck = func(a *nodev1.OutputAck) bool {
			if st, err := ix.OutputCommand(context.Background(), a.SandboxId, a.CommandId); err == nil &&
				(a.StdoutOffset > st.StoredStdout || a.StderrOffset > st.StoredStderr || a.Finished && !st.Complete) {
				early.Add(1)
			}
			return true
		}
		p.beforeAppend = func(context.Context, db.AppendSegmentParams) error {
			time.Sleep(5 * time.Millisecond)
			return nil
		}
		p.start()
		id := e.output(own, sb, noise(4, 1<<20))
		e.complete(id)
		e.drained()
		if n := early.Load(); n > 0 {
			t.Errorf("%d acks before their commit", n)
		}
	})
}

// TestCollectorTwoOnOneNode: the second collector waits for the lease and takes
// over when the first one dies.
func TestCollectorTwoOnOneNode(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		mod := func(o *Options) {
			o.LeaseTTL, o.LeaseRenew, o.PutTimeout = 400*time.Millisecond, 50*time.Millisecond, 200*time.Millisecond
		}
		a := e.process(mod).start()
		first := e.output(own, sb, []byte("first"))
		e.complete(first)
		b := e.process(mod).start()
		second := e.output(own, sb, []byte("second"))
		e.complete(second)
		if n := b.lookups.Load(); n != 0 {
			t.Errorf("the second collector handled %d commands while the first held the lease", n)
		}
		a.kill()
		<-a.done
		third := e.output(own, sb, noise(5, 1<<20))
		e.complete(third)
		if b.lookups.Load() == 0 {
			t.Error("nobody took over")
		}
		e.wantStream(third, db.StreamStdout, noise(5, 1<<20))
	})
}

// TestCollectorsOverlap: two collectors that both believe they hold the lease
// take the stream from each other all the time, and the store still ends with
// every byte once.
func TestCollectorsOverlap(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		mod := func(o *Options) {
			o.SegmentMax = 32 << 10
			o.Store.(*procStore).Store = everLeased{ix}
			o.AbortedDelay = 10 * time.Millisecond
		}
		e.process(mod).start()
		e.process(mod).start()
		id := ix.command(own, sb, true)
		data := noise(6, 1_000_000)
		e.file(sb, "data", data)
		e.detach(sb, 1, id, `for i in 1 2 3 4 5 6 7 8 9 10; do tail -c +$(( (i-1)*100000 + 1 )) data | head -c 100000; sleep 0.05; done`)
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
		e.drained()
		e.noStrays(id)
	})
}

// everLeased grants every lease, as two servers with a broken clock would see.
type everLeased struct{ index }

func (everLeased) AcquireCollector(_ context.Context, node, holder string, ttl time.Duration) (db.CollectorLease, error) {
	return db.CollectorLease{NodeID: node, Holder: holder, ExpiresAt: time.Now().Add(ttl)}, nil
}

func (everLeased) RenewCollector(_ context.Context, _ string, _ uuid.UUID, ttl time.Duration) (time.Time, error) {
	return time.Now().Add(ttl), nil
}

func (everLeased) ReleaseCollector(context.Context, string, uuid.UUID) error { return nil }

// TestLeaseExpiresDuringPut: a collector that can't renew stops its PUT and
// neither begins nor commits an append once the lease is over; the next one
// stores everything.
func TestLeaseExpiresDuringPut(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		mod := func(o *Options) {
			o.LeaseTTL, o.LeaseRenew, o.PutTimeout = 500*time.Millisecond, 50*time.Millisecond, 450*time.Millisecond
			o.PutTries = 10
		}
		a := e.process(mod)
		var cut atomic.Bool // the first collector can't reach the lease table
		a.beforeLease = func() error {
			if cut.Load() {
				return errInjected
			}
			return nil
		}
		started, ended := make(chan struct{}), make(chan time.Time, 1)
		var once sync.Once
		a.beforePut = func(ctx context.Context, _ string) error {
			once.Do(func() { cut.Store(true); close(started) })
			<-ctx.Done()
			select {
			case ended <- time.Now():
			default:
				<-ended
				ended <- time.Now()
			}
			return ctx.Err()
		}
		// Every append A begins counts, also one the store would refuse.
		var late, committed atomic.Int32
		a.beforeAppend = func(context.Context, db.AppendSegmentParams) error { late.Add(1); return nil }
		a.afterAppend = func(db.AppendSegmentParams) error { committed.Add(1); return nil }
		a.start()
		data := noise(7, 300_000)
		id := e.output(own, sb, data)
		waitOn(t, "the slow PUT", started)

		e.process(mod).start()
		e.complete(id)
		e.wantStream(id, db.StreamStdout, data)
		if n := late.Load(); n != 0 {
			t.Errorf("the collector without a lease began %d appends", n)
		}
		if n := committed.Load(); n != 0 {
			t.Errorf("the collector without a lease committed %d appends", n)
		}
		e.drained()
		e.noStrays(id)
	})
}

// TestLeaseEndsLocally: without renewals the lease is over here before it is
// over in the store, so nobody else can hold it at the same time.
func TestLeaseEndsLocally(t *testing.T) {
	e := newEnv(t, newMemIndex())
	p := e.process(func(o *Options) {
		o.LeaseTTL, o.LeaseRenew = 2*time.Second, 50*time.Millisecond // a margin of 200 ms
	})
	var cut atomic.Bool
	p.beforeLease = func() error {
		if cut.Load() {
			return errInjected
		}
		return nil
	}
	l, err := p.c.acquire(t.Context(), testNode)
	if err != nil {
		t.Fatal(err)
	}
	defer l.release()
	time.Sleep(2500 * time.Millisecond)
	if l.ctx.Err() != nil {
		t.Fatal("a renewed lease ended")
	}
	cut.Store(true)
	waitOn(t, "the lease to end", l.ctx.Done())
	if _, err := e.ix.RenewCollector(t.Context(), testNode, l.token, time.Second); err != nil {
		t.Errorf("the store ended it first: %v", err)
	}
}

// TestInterruptedPut: an upload that the end of the process cut off may have
// reached the store. Its object goes away, since nothing will name it.
func TestInterruptedPut(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	p := e.process(func(o *Options) { o.DrainTimeout = 50 * time.Millisecond })
	started := make(chan struct{})
	p.beforePut = func(ctx context.Context, key string) error {
		if err := e.mem.PutIfAbsent(context.Background(), key, strings.NewReader("x"), 1); err != nil {
			t.Error(err)
		}
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	p.start()
	e.output(own, sb, noise(15, 100_000))
	waitOn(t, "the PUT", started)
	p.end()
	if got := e.objects(); len(got) != 0 {
		t.Errorf("left %v", got)
	}
}

// TestOtherWriterFirst: somebody else stores the range while this collector
// uploads it. The store's answer moves this one on, and its object goes away.
func TestOtherWriterFirst(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		data := noise(16, 300_000)
		p := e.process(func(o *Options) { o.SegmentMax = 100_000 })
		id := ix.command(own, sb, true)
		var once sync.Once
		p.afterPut = func(string) {
			once.Do(func() { // ends in the middle of this collector's second segment
				spoolSegment(t, ix, sb, id, 0, data[:150_000])
			})
		}
		p.start()
		e.file(sb, "data", data)
		e.exec(sb, id, "cat data")
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
		e.drained()
		e.noStrays(id)
	})
}

// TestShutdown: Run lets a PUT under way finish, stores and acknowledges it,
// releases the lease and returns.
func TestShutdown(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		// One segment, cut at the command's end: with the harness's 5 ms
		// FlushDelay a slow machine cut it early, and the rest, received
		// after the stop, was rightly left on the node.
		p := e.process(func(o *Options) { o.FlushDelay = time.Minute })
		started, release := make(chan struct{}), make(chan struct{})
		p.beforePut = func(context.Context, string) error {
			close(started)
			<-release
			return nil
		}
		p.start()
		data := noise(8, 300_000)
		id := e.output(own, sb, data)
		waitOn(t, "the PUT", started)
		p.stop()
		time.Sleep(50 * time.Millisecond)
		close(release)
		waitOn(t, "Run to return", p.done)
		e.wantStream(id, db.StreamStdout, data)
		e.drained() // the ack got through
		if _, err := ix.AcquireCollector(t.Context(), testNode, "next", time.Second); err != nil {
			t.Errorf("the lease was not released: %v", err)
		}
	})
}

// TestShutdownLeavesTheRestOnTheNode: output that spans several segments,
// stopped while the first PUT is held. Run stores and acknowledges that
// segment and starts nothing new; what it did not store is not acknowledged,
// so it stays in the node's journal, and the next collector stores the rest:
// no byte is lost at a shutdown, whatever was received before it.
func TestShutdownLeavesTheRestOnTheNode(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		data := noise(9, 300_000)
		p := e.process(func(o *Options) { o.SegmentMax = 100_000 })
		started, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		p.beforePut = func(context.Context, string) error {
			first := false
			once.Do(func() { first = true })
			if first {
				close(started)
				<-release
			}
			return nil
		}
		p.start()
		id := e.output(own, sb, data)
		waitOn(t, "the first PUT", started)
		p.stop()
		time.Sleep(50 * time.Millisecond)
		close(release)
		waitOn(t, "Run to return", p.done)
		got, gaps := e.read(id, db.StreamStdout)
		if len(gaps) > 0 {
			t.Fatalf("%d gaps after the stop", len(gaps))
		}
		if len(got) == 0 || len(got) > len(data) || !bytes.Equal(got, data[:len(got)]) {
			t.Fatalf("after the stop: %d bytes stored, want the held segment, a prefix of the %d", len(got), len(data))
		}
		if len(got) < len(data) && e.journal() == 0 {
			t.Fatalf("after the stop: %d of %d bytes stored and the node's journal is empty: the rest is lost", len(got), len(data))
		}
		e.process(nil).start()
		e.complete(id)
		e.wantStream(id, db.StreamStdout, data)
		e.drained()
		e.noStrays(id)
	})
}

// TestShutdownIsBounded: a PUT that never ends does not keep Run.
func TestShutdownIsBounded(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	p := e.process(func(o *Options) {
		o.DrainTimeout = 100 * time.Millisecond
		o.LeaseTTL, o.PutTimeout = time.Minute, 50*time.Second
	})
	started := make(chan struct{})
	p.beforePut = func(ctx context.Context, _ string) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	}
	p.start()
	e.output(own, sb, noise(9, 300_000))
	waitOn(t, "the PUT", started)
	begin := time.Now()
	p.end()
	if d := time.Since(begin); d > 4*time.Second {
		t.Errorf("Run took %s to return", d)
	}
}

// TestDiscard: the node forgets commands the store does not want, also while
// every transfer hangs.
func TestDiscard(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb, gone := e.vm(own), e.vm(own)
		p := e.process(func(o *Options) { o.LeaseTTL, o.PutTimeout = time.Minute, 50*time.Second })
		p.beforePut = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
		p.start()
		for i := range 6 { // more than there are transfers at once
			e.output(own, sb, noise(byte(i), 100_000))
		}

		deleted, foreign := ix.command(own, gone, true), ix.command(own, gone, true)
		ix.erase(gone)
		plain := ix.command(own, sb, false)
		for _, c := range []struct{ name, sandbox, id string }{
			{"unknown", sb, "cmd_unknown"},
			{"deleted", gone, deleted},
			{"of another sandbox", sb, foreign},
			{"not captured", sb, plain},
		} {
			e.exec(c.sandbox, c.id, "echo unwanted")
			waitUntil(t, "a discard of a command that is "+c.name, func() bool { return !e.holds(c.sandbox, c.id) })
		}
	})
}

// TestDeletionDuringPut: the sandbox is deleted while its output is being
// uploaded. No row and no object stay.
func TestDeletionDuringPut(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(nil)
		p.afterPut = func(string) { ix.erase(sb) }
		p.start()
		id := e.output(own, sb, noise(10, 300_000))
		waitUntil(t, "the discard", func() bool { return !e.holds(sb, id) })
		waitUntil(t, "the object to go", func() bool { return len(e.objects()) == 0 })
		if segs := ix.segments(id); len(segs) != 0 {
			t.Errorf("segments:%s", describe(segs))
		}
	})
}

// TestBudget: output over the hourly budget is a gap and acknowledged; what
// still fits is kept, and the object of a refused segment goes away.
func TestBudget(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own, other := ix.account(), ix.account()
		sb, sb2 := e.vm(own), e.vm(other)
		p := e.process(func(o *Options) {
			o.HourlyBudget, o.SegmentMax = 250_000, 100_000
			// The counts below are of full segments: on a busy machine the
			// harness's short delay cuts smaller ones, and more of them.
			o.FlushDelay = time.Minute
		})
		p.start()
		data := noise(11, 1_000_000)
		id := e.output(own, sb, data)
		rec := e.complete(id)
		if !rec.OutputTruncated || rec.StdoutBytes != int64(len(data)) {
			t.Errorf("record: %+v", rec)
		}
		got, gaps := e.read(id, db.StreamStdout)
		if len(gaps) == 0 || gaps[0].Start != 200_000 || !bytes.Equal(got[:200_000], data[:200_000]) {
			t.Errorf("segments:%s", describe(ix.segments(id)))
		}
		for _, g := range gaps {
			if g.GapReason != db.GapBudget {
				t.Errorf("gap for %s", g.GapReason)
			}
		}
		if n := p.puts.Load(); n > 4 {
			t.Errorf("%d PUTs for an account over its budget, want about 3", n)
		}
		small := e.output(own, sb, []byte("small"))
		e.complete(small)
		e.wantStream(small, db.StreamStdout, []byte("small"))
		others := e.output(other, sb2, data[:150_000])
		e.complete(others)
		e.wantStream(others, db.StreamStdout, data[:150_000])
		e.drained()
		e.noStrays(id, small, others)
	})
}

// TestRestoredDatabase: the store lost what it had acknowledged.
func TestRestoredDatabase(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		for _, held := range []bool{false, true} {
			t.Run(fmt.Sprintf("node still holds it %t", held), func(t *testing.T) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				a := e.process(nil).start()
				id := ix.command(own, sb, true)
				data := noise(12, 2_500_000)
				e.file(sb, "data", data)
				e.file(sb, "go", nil)
				e.detach(sb, 1, id, `head -c 2000000 data; while [ -e go ]; do sleep 0.02; done; tail -c +2000001 data`)
				waitUntil(t, "the first part", func() bool { return ix.record(id).StoredStdout == 2_000_000 })
				e.drained()
				a.end()
				ix.restore(id)

				b := e.process(nil)
				if held {
					b.read = func(req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
						end := min(req.Offset+int64(req.Limit), 2_000_000)
						return &nodev1.ReadCommandOutputResponse{Offset: req.Offset, Size: 2_000_000, Data: data[req.Offset:end]}, nil
					}
				}
				b.start()
				e.exec(sb, ix.command(own, sb, true), "rm go")
				rec := e.complete(id)
				if held {
					if rec.OutputTruncated {
						t.Errorf("record: %+v", rec)
					}
					e.wantStream(id, db.StreamStdout, data)
					return
				}
				got, gaps := e.read(id, db.StreamStdout)
				if !rec.OutputTruncated || len(gaps) != 1 || gaps[0].GapReason != db.GapLost || gaps[0].End != 2_000_000 ||
					!bytes.Equal(got[2_000_000:], data[2_000_000:]) {
					t.Errorf("truncated %t, segments:%s", rec.OutputTruncated, describe(ix.segments(id)))
				}
			})
		}
	})
}

// TestRecoverMany: more restored commands than may read their journals at once,
// some of whose reads fail, all come back.
func TestRecoverMany(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	a := e.process(nil).start()
	e.file(sb, "go", nil)
	data := map[string][]byte{}
	for i := range uint32(3 * DefaultTransfers) {
		id := e.ix.command(own, sb, true)
		data[id] = noise(byte(i), 60_000)
		e.file(sb, id, data[id])
		e.detach(sb, i+1, id, "cat "+id+"; while [ -e go ]; do sleep 0.02; done; echo end")
	}
	for id := range data {
		waitUntil(t, "the first part", func() bool { return e.ix.record(id).StoredStdout == 60_000 })
	}
	e.drained()
	a.end()
	for id := range data {
		e.ix.restore(id)
	}

	b := e.process(nil)
	var reads atomic.Int32
	b.read = func(req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
		switch reads.Add(1) % 4 {
		case 1:
			return nil, status.Error(codes.Internal, "injected")
		case 2:
			return nil, status.Error(codes.Unavailable, "injected")
		}
		end := min(req.Offset+20_000, 60_000)
		return &nodev1.ReadCommandOutputResponse{Offset: req.Offset, Size: 60_000, Data: data[req.CommandId][req.Offset:end]}, nil
	}
	b.start()
	e.exec(sb, e.ix.command(own, sb, true), "rm go")
	for id, d := range data {
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, append(slices.Clone(d), "end\n"...))
	}
}

// TestEnds: how a command ended reaches its record, and a status this server
// does not know is neither guessed nor acknowledged, and stops nobody else.
func TestEnds(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(nil)
		strange := ix.command(own, sb, true)
		p.event = func(ev *nodev1.OutputEvent) {
			if fin := ev.GetFinished(); fin != nil && ev.GetCommandId() == strange {
				fin.Status = 99
			}
		}
		p.start()
		e.exec(sb, strange, "echo strange")
		waitUntil(t, "its output", func() bool { return ix.record(strange).StoredStdout == 8 })

		signalled := ix.command(own, sb, true)
		e.exec(sb, signalled, "echo hi; kill -9 $$")
		rec := e.complete(signalled)
		if rec.Status != db.CommandKilled || rec.NodeStatus != "exited" || rec.Signal == nil || *rec.Signal != "SIGKILL" || rec.ExitCode != nil {
			t.Errorf("record of a signalled command: %+v", rec)
		}
		if ix.record(strange).OutputCompleteAt != nil || !e.holds(sb, strange) {
			t.Error("the command with the unknown status was closed")
		}
		if n := strings.Count(e.logs.String(), "unknown command status"); n != 1 {
			t.Errorf("%d log lines, want 1", n)
		}
	})
}

// TestHostileEnds: the guest decides the exit signal and partly the times.
// Values no row can hold must not keep the end from being recorded: the
// collector would try again for ever, in lanes all accounts of the node share.
func TestHostileEnds(t *testing.T) {
	for name, change := range map[string]func(ev *nodev1.OutputEvent){
		"signal with NUL": func(ev *nodev1.OutputEvent) {
			if fin := ev.GetFinished(); fin != nil {
				fin.Exit = &nodev1.ExecEvent_Exit{Signal: "SIG\x00KILL"}
			}
		},
		"finished out of range": func(ev *nodev1.OutputEvent) {
			if fin := ev.GetFinished(); fin != nil {
				fin.FinishedAtUnixMs = 1e16
			}
		},
		"started out of range": func(ev *nodev1.OutputEvent) {
			if started := ev.GetStarted(); started != nil {
				started.StartedAtUnixMs = 1e16
			}
		},
		"largest finish": func(ev *nodev1.OutputEvent) {
			if fin := ev.GetFinished(); fin != nil {
				fin.FinishedAtUnixMs = math.MaxInt64
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				p := e.process(nil)
				p.event = change
				p.start()
				id := ix.command(own, sb, true)
				e.exec(sb, id, "echo hi")
				rec := e.complete(id)
				want := db.CommandExited
				if name == "signal with NUL" {
					want = db.CommandKilled
				}
				if rec.Status != want || rec.Signal != nil {
					t.Errorf("status %s, want %s; has a signal: %t", rec.Status, want, rec.Signal != nil)
				}
				if rec.FinishedAt == nil || time.Since(*rec.FinishedAt).Abs() > time.Hour || time.Since(rec.StartedAt).Abs() > time.Hour {
					t.Errorf("started %v, finished %v; want about now", rec.StartedAt, rec.FinishedAt)
				}
				e.wantStream(id, db.StreamStdout, []byte("hi\n"))
				waitUntil(t, "the node to forget the journal", func() bool { return !e.holds(sb, id) })
			})
		})
	}
}

// TestNodeGap: what the node did not keep is a gap with reason node.
func TestNodeGap(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		e.fake.JournalMax = 100_000
		own := ix.account()
		sb := e.vm(own)
		data := noise(13, 300_000)
		id := e.output(own, sb, data) // before anyone collects
		e.process(nil).start()
		rec := e.complete(id)
		got, gaps := e.read(id, db.StreamStdout)
		if !rec.OutputTruncated || len(gaps) != 1 || gaps[0].GapReason != db.GapNode || gaps[0].Start != 100_000 ||
			!bytes.Equal(got[:100_000], data[:100_000]) {
			t.Errorf("truncated %t, segments:%s", rec.OutputTruncated, describe(ix.segments(id)))
		}
	})
}

// TestAppendAnswers: a lock timeout and a commit whose answer was lost both
// lead to the same segment again: no gap, no repeat, no ack in between, and the
// object of the commit stays.
func TestAppendAnswers(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(func(o *Options) { o.SegmentMax = 100_000 })
		var before, after atomic.Int32
		p.beforeAppend = func(context.Context, db.AppendSegmentParams) error {
			if before.Add(1)%3 == 1 {
				return fmt.Errorf("db: lock: %w", &pgconn.PgError{Code: "55P03"})
			}
			return nil
		}
		p.afterAppend = func(db.AppendSegmentParams) error {
			if after.Add(1)%2 == 1 {
				return errInjected // committed, but nobody knows
			}
			return nil
		}
		p.start()
		data := noise(14, 1_000_000)
		id := e.output(own, sb, data)
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
		e.drained()
		e.noStrays(id)
	})
}

// TestLockedSandbox: appends of one sandbox that all wait for its row leave
// room for another sandbox's.
func TestLockedSandbox(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	locked, free := e.vm(own), e.vm(own)
	p := e.process(nil)
	open := make(chan struct{})
	p.beforeAppend = func(ctx context.Context, a db.AppendSegmentParams) error {
		if a.SandboxID == locked {
			select {
			case <-open:
			case <-ctx.Done():
			}
		}
		return nil
	}
	p.start()
	var waiting []string
	for range 3 * DefaultAppends {
		waiting = append(waiting, e.output(own, locked, []byte("waits")))
	}
	id := e.output(own, free, []byte("passes"))
	e.complete(id)
	for _, w := range waiting {
		if e.ix.record(w).OutputCompleteAt != nil {
			t.Error("the lock did not hold")
		}
	}
	close(open)
	for _, w := range waiting {
		e.complete(w)
	}
}

// TestLogsHoldNoOutput: neither output nor command text reaches the log, also
// when everything that can fail does.
func TestLogsHoldNoOutput(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	p := e.process(func(o *Options) { o.HourlyBudget = 60_000 })
	p.beforePut = func(context.Context, string) error { return errInjected }
	p.start()
	const planted = "planted-secret-value"
	id := e.ix.command(own, sb, true)
	e.exec(sb, id, "for i in $(seq 1 20000); do echo "+planted+"; done; head -c 200000 /dev/urandom")
	e.complete(id)
	e.fake.RestartNode()
	p.end()
	if logs := e.logs.String(); strings.Contains(logs, planted) || logs == "" {
		t.Errorf("log:\n%s", logs)
	}
}

// TestNodeWithoutOutput: a node that does not know CollectOutput is left alone
// and its lease released.
func TestNodeWithoutOutput(t *testing.T) {
	e := newEnv(t, newMemIndex())
	e.fake.DisablePhase4 = true
	e.process(func(o *Options) { o.UnimplementedRetry = time.Hour }).start()
	waitUntil(t, "the log line", func() bool { return strings.Contains(e.logs.String(), "does not deliver output") })
	waitUntil(t, "the lease to be free", func() bool {
		_, err := e.ix.AcquireCollector(t.Context(), testNode, "other", time.Second)
		return err == nil
	})
}

// TestRunFollowsTheList: a node that leaves the list is dropped and its lease
// released, and one that comes back is followed again.
func TestRunFollowsTheList(t *testing.T) {
	e := newEnv(t, newMemIndex())
	own := e.ix.account()
	sb := e.vm(own)
	var listed atomic.Bool
	listed.Store(true)
	e.process(func(o *Options) {
		o.Nodes = func(context.Context) ([]string, error) {
			if listed.Load() {
				return []string{testNode}, nil
			}
			return nil, nil
		}
	}).start()
	e.complete(e.output(own, sb, []byte("one")))
	listed.Store(false)
	waitUntil(t, "the lease to be free", func() bool {
		l, err := e.ix.AcquireCollector(t.Context(), testNode, "other", time.Second)
		if err == nil {
			e.ix.ReleaseCollector(t.Context(), testNode, l.Token)
		}
		return err == nil
	})
	id := e.output(own, sb, []byte("two"))
	listed.Store(true)
	e.complete(id)
}

func TestNewRefusesOptions(t *testing.T) {
	e := newEnv(t, newMemIndex())
	good := e.process(nil).c.o
	for name, mod := range map[string]func(*Options){
		"no store":            func(o *Options) { o.Store = nil },
		"no nodes":            func(o *Options) { o.Nodes = nil },
		"no dial":             func(o *Options) { o.Dial = nil },
		"PUT beyond lease":    func(o *Options) { o.PutTimeout = o.LeaseTTL },
		"renew beyond lease":  func(o *Options) { o.LeaseRenew = o.LeaseTTL },
		"segment too large":   func(o *Options) { o.SegmentMax = DefaultSegmentMax + 1 },
		"spool below segment": func(o *Options) { o.SpoolInstallCap = int64(o.SegmentMax) },
		"negative limit":      func(o *Options) { o.Appends = -1 },
		"negative time":       func(o *Options) { o.FlushDelay = -1 },
	} {
		o := good
		mod(&o)
		if _, err := New(o); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for _, withStore := range []bool{true, false} {
		o := Options{Nodes: good.Nodes, Dial: good.Dial, Store: good.Store}
		budget, segment := int64(DefaultHourlyBudgetNoStore), DefaultSegmentMaxNoStore
		if withStore {
			o.Objects, budget, segment = good.Objects, DefaultHourlyBudget, DefaultSegmentMax
		}
		c, err := New(o)
		if err != nil {
			t.Fatal(err)
		}
		if c.o.HourlyBudget != budget || c.o.SegmentMax != segment || c.o.PutTimeout != DefaultPutTimeout {
			t.Errorf("defaults with a store %t: budget %d, segment %d", withStore, c.o.HourlyBudget, c.o.SegmentMax)
		}
	}
}

func TestNodesWithOutput(t *testing.T) {
	now := time.Now()
	nodes := []db.Node{
		{ID: "fresh", Features: []string{db.FeatureCommandOutput}, LastSeenAt: now.Add(-time.Minute)},
		{ID: "old", Features: []string{db.FeatureCommandOutput}, LastSeenAt: now.Add(-2 * time.Minute)},
		{ID: "without", Features: []string{db.FeatureHealth}, LastSeenAt: now},
	}
	if got := NodesWithOutput(nodes, now, 90*time.Second); !slices.Equal(got, []string{"fresh"}) {
		t.Errorf("got %v", got)
	}
}
