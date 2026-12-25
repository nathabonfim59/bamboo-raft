package collector

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The deletion fence (fence.go): a PUT try is made only after the store said
// the sandbox is not deleted, so a deletion's output step meets no object that
// began after the fence. Mutation control: remove the check in put() and
// TestFenceNoPutAfterDeletion turns red (a second try is made); remove it in
// the mover's move() and TestFenceMoverSkipsDeleted does.
//
// After every try the fence is read again, and a writer that finds it closed
// deletes its object. Mutation controls: remove dropIfFenced from put() and
// TestFenceLatePut turns red, from move() and TestFenceLateMove does; remove
// the delete in dropIfFenced and both do; let it take a failed read for a
// closed fence and TestFenceRereadFails does.

// TestFenceNoPutAfterDeletion: the first PUT try fails, and the sandbox is
// deleted before the next one. No further try is made, the segment is dropped
// and no row, no object stays.
func TestFenceNoPutAfterDeletion(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(func(o *Options) { o.PutTries = 3 })
		var tries atomic.Int64
		p.beforePut = func(ctx context.Context, key string) error {
			if !forSandbox(key, sb) {
				return nil
			}
			if tries.Add(1) == 1 {
				ix.erase(sb) // the fence, between the first try and the next
				return errors.New("the store failed this try")
			}
			return nil
		}
		p.start()
		id := e.output(own, sb, noise(21, 300_000))
		waitUntil(t, "the discard", func() bool { return !e.holds(sb, id) })
		if n := tries.Load(); n != 1 {
			t.Fatalf("%d PUT tries for a deleted sandbox's segment, want 1 (none after the fence)", n)
		}
		waitUntil(t, "no object", func() bool { return len(e.objects()) == 0 })
		if segs := ix.segments(id); len(segs) != 0 {
			t.Fatalf("segments of a deleted sandbox:%s", describe(segs))
		}
	})
}

// TestFencePutBegunBeforeLands: a PUT try that began before the fence may
// still land after it, within PutTimeout; that is the window the deletion's
// output step waits for (db.DeletionQuiet). Its segment is refused and the
// object dropped.
func TestFencePutBegunBeforeLands(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		const putTimeout = time.Second
		p := e.process(func(o *Options) { o.PutTimeout = putTimeout })
		var (
			mu            sync.Mutex
			fence, landed time.Time
			began         int
		)
		p.beforePut = func(ctx context.Context, key string) error {
			if !forSandbox(key, sb) {
				return nil
			}
			mu.Lock()
			began++
			mu.Unlock()
			ix.erase(sb) // the fence falls while this PUT is under way
			mu.Lock()
			fence = time.Now()
			mu.Unlock()
			time.Sleep(putTimeout / 4)
			return nil
		}
		p.afterPut = func(key string) {
			if forSandbox(key, sb) {
				mu.Lock()
				landed = time.Now()
				mu.Unlock()
			}
		}
		p.start()
		id := e.output(own, sb, noise(22, 300_000))
		waitUntil(t, "the discard", func() bool { return !e.holds(sb, id) })
		mu.Lock()
		defer mu.Unlock()
		if began != 1 {
			t.Fatalf("%d PUTs began, want the one before the fence", began)
		}
		if landed.IsZero() || !landed.After(fence) || landed.Sub(fence) > putTimeout {
			t.Fatalf("the PUT landed at %v, the fence was at %v: want after it and within %v", landed, fence, putTimeout)
		}
		waitUntil(t, "the late object to be dropped", func() bool { return len(e.objects()) == 0 })
		if segs := ix.segments(id); len(segs) != 0 {
			t.Fatalf("segments of a deleted sandbox:%s", describe(segs))
		}
	})
}

// TestEraseThenDeliver (point h): the sandbox is erased before the node
// delivers its output. The collector stores nothing and puts no object, also
// in a second process that starts after the first: the marker is the stored
// deletion (deleted_at), never memory.
func TestEraseThenDeliver(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		big := ix.command(own, sb, true)
		e.file(sb, big, noise(23, 300_000))
		e.exec(sb, big, "cat "+big) // journaled, a large segment and its end
		small := ix.command(own, sb, true)
		e.file(sb, small, []byte("small"))
		e.exec(sb, small, "cat "+small) // an inline segment and its end
		ix.erase(sb)

		first := e.process(nil)
		first.start()
		waitUntil(t, "the discards", func() bool { return !e.holds(sb, big) && !e.holds(sb, small) })
		first.end()
		// A second process after a restart has nothing in memory of the first.
		second := e.process(nil)
		second.start()
		time.Sleep(100 * time.Millisecond)
		second.end()
		if n := first.puts.Load() + second.puts.Load(); n != 0 {
			t.Fatalf("%d PUTs for an erased sandbox", n)
		}
		for _, id := range []string{big, small} {
			if segs := ix.segments(id); len(segs) != 0 {
				t.Fatalf("segments stored after the erase:%s", describe(segs))
			}
			if rec := ix.record(id); rec.StoredStdout != 0 || rec.StoredStderr != 0 || rec.OutputCompleteAt != nil {
				t.Fatalf("the record changed after the erase: %+v", rec)
			}
		}
		if keys := e.objects(); len(keys) != 0 {
			t.Fatalf("objects after the erase: %v", keys)
		}
	})
}

// TestFenceMoverSkipsDeleted: a segment went to the spool while the object
// store failed; its sandbox is deleted, then the store works again. A mover
// does not upload it.
//
// A mover that runs while the sandbox is erased may have read the fence just
// before and put just after, which the fence allows (TestFenceLateMove). So
// the process that spooled the output ends before the erase, and only a second
// one, whose every read of the fence comes after it, meets the spool.
func TestFenceMoverSkipsDeleted(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		first := e.process(nil)
		first.beforePut = func(context.Context, string) error { return errors.New("the store is down") }
		first.start()
		id := e.output(own, sb, noise(24, 300_000))
		e.complete(id)
		e.drained() // the node holds nothing that a second process would collect
		first.end()
		var spooled int64
		for _, s := range ix.segments(id) {
			if s.Spooled {
				spooled++
			}
		}
		if spooled == 0 {
			t.Fatalf("no segment went to the spool:%s", describe(ix.segments(id)))
		}
		ix.erase(sb)

		// The store works again.
		second := e.process(nil)
		var fenceReads, spoolReads atomic.Int64
		second.beforeLookup = func(sandbox string) error {
			if sandbox == sb {
				fenceReads.Add(1)
			}
			return nil
		}
		second.onSpooled = func() { spoolReads.Add(1) }
		second.start()
		// A round reads the spool for whether it holds anything, then page by
		// page to an empty one: the fourth read is past the first round.
		waitUntil(t, "a mover round", func() bool { return spoolReads.Load() >= 4 })
		waitUntil(t, "a fence read for every spooled segment", func() bool { return fenceReads.Load() >= spooled })
		second.end() // the mover is done with what it read
		if n := second.puts.Load(); n != 0 {
			t.Fatalf("the mover made %d PUTs for a deleted sandbox", n)
		}
		if keys := e.objects(); len(keys) != 0 {
			t.Fatalf("objects of a deleted sandbox: %v", keys)
		}
	})
}

// fenceLateOptions leaves the hold inside a PUT all the time it needs, and
// joins a command that has ended to one segment.
func fenceLateOptions(o *Options) {
	o.LeaseTTL, o.PutTimeout = 30*time.Second, 20*time.Second
	o.FlushDelay = time.Minute
}

// fenceOutputStep deletes the sandbox and does what the deletion's output step
// does after its quiet window: every object under the sandbox's prefix goes,
// and the proving listing finds none. Hooks call it.
func fenceOutputStep(e *env, owner uuid.UUID, sandbox string) {
	e.t.Helper()
	e.ix.erase(sandbox)
	prefix := SandboxPrefix(owner, sandbox)
	for _, key := range e.under(prefix) {
		if err := e.mem.Delete(context.Background(), key); err != nil {
			e.t.Error(err)
		}
	}
	if left := e.under(prefix); len(left) != 0 {
		e.t.Errorf("the output step left %v", left)
	}
}

// fenceStoreDown has the object store count as failing, as after PUTs of two
// other segments that failed: the janitor's queue takes no key then.
func fenceStoreDown(p *process) {
	for _, command := range []string{"cmd_down1", "cmd_down2"} {
		p.c.health.refused(segmentID{command: command, stream: db.StreamStdout})
	}
}

// TestFenceLatePut: the sandbox is deleted, and its output step is done,
// between the collector's fence read and its PUT, as when the process stands
// still there. The object lands after the proving listing and does not stay,
// also when what would have removed it later goes wrong.
func TestFenceLatePut(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arm sets what goes wrong once the PUT has landed.
		arm func(p *process, sandbox string, landed *atomic.Bool)
	}{
		{name: "plain", arm: func(*process, string, *atomic.Bool) {}},
		{name: "unknown append", arm: func(p *process, sandbox string, landed *atomic.Bool) {
			var failed atomic.Bool
			p.beforeAppend = func(_ context.Context, a db.AppendSegmentParams) error {
				if a.SandboxID == sandbox && landed.Load() && failed.CompareAndSwap(false, true) {
					return errInjected // it may have been committed, for all the collector knows
				}
				return nil
			}
		}},
		{name: "store failing", arm: func(p *process, sandbox string, landed *atomic.Bool) {
			p.beforeAppend = func(_ context.Context, a db.AppendSegmentParams) error {
				if a.SandboxID == sandbox && landed.Load() {
					fenceStoreDown(p)
				}
				return nil
			}
		}},
		{name: "answer lost", arm: func(p *process, _ string, _ *atomic.Bool) {
			p.lostPut = func(string) error {
				fenceStoreDown(p)
				return errInjected
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				id := e.output(own, sb, noise(25, 300_000))
				p := e.process(fenceLateOptions)
				var held, landed atomic.Bool
				p.beforePut = func(_ context.Context, key string) error {
					if forSandbox(key, sb) && held.CompareAndSwap(false, true) {
						fenceOutputStep(e, own, sb)
					}
					return nil
				}
				p.afterPut = func(key string) {
					if forSandbox(key, sb) {
						landed.Store(true)
					}
				}
				tc.arm(p, sb, &landed)
				p.start()
				waitUntil(t, "the discard", func() bool { return !e.holds(sb, id) })
				p.end() // the janitor has done what was queued
				if !landed.Load() {
					t.Fatal("no PUT landed after the output step")
				}
				if left := e.under(SandboxPrefix(own, sb)); len(left) != 0 {
					t.Errorf("objects that outlived the deletion: %v", left)
				}
				if segs := ix.segments(id); len(segs) != 0 {
					t.Errorf("segments of a deleted sandbox:%s", describe(segs))
				}
			})
		})
	}
}

// TestFenceLateMove: the same interleaving between the mover's fence read and
// its PUT of a spooled segment.
func TestFenceLateMove(t *testing.T) {
	for _, tc := range []struct {
		name string
		arm  func(p *process)
	}{
		{name: "plain", arm: func(*process) {}},
		{name: "unknown unspool", arm: func(p *process) {
			p.beforeUnspool = func() error { return errInjected }
		}},
		{name: "store failing", arm: func(p *process) {
			p.beforeUnspool = func() error {
				fenceStoreDown(p)
				return nil
			}
		}},
		{name: "answer lost", arm: func(p *process) {
			p.lostPut = func(string) error {
				fenceStoreDown(p)
				return errInjected
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := ix.sandbox(own)
				id := ix.command(own, sb, true)
				spoolSegment(t, ix, sb, id, 0, noise(26, 100_000))
				p := e.process(fenceLateOptions)
				var held, landed atomic.Bool
				p.beforePut = func(_ context.Context, key string) error {
					if forSandbox(key, sb) && held.CompareAndSwap(false, true) {
						fenceOutputStep(e, own, sb)
					}
					return nil
				}
				p.afterPut = func(key string) {
					if forSandbox(key, sb) {
						landed.Store(true)
					}
				}
				// The mover is one goroutine: when it reads the spool again, it
				// is done with the segment it had put.
				done := make(chan struct{})
				var once sync.Once
				p.onSpooled = func() {
					if landed.Load() {
						once.Do(func() { close(done) })
					}
				}
				tc.arm(p)
				p.start()
				waitOn(t, "the mover to be done with the segment", done)
				p.end() // the janitor has done what was queued
				if left := e.under(SandboxPrefix(own, sb)); len(left) != 0 {
					t.Errorf("objects that outlived the deletion: %v", left)
				}
			})
		})
	}
}

// TestFenceRereadFails: the read after a PUT fails while the sandbox lives.
// That says nothing about the fence: the object stays and its row names it.
func TestFenceRereadFails(t *testing.T) {
	// failOnce has the first state read after the first PUT fail.
	failOnce := func(p *process, sandbox string) (put *atomic.Pointer[string], failed *atomic.Bool) {
		put, failed = &atomic.Pointer[string]{}, &atomic.Bool{}
		p.afterPut = func(key string) { put.CompareAndSwap(nil, &key) }
		p.beforeLookup = func(sb string) error {
			if sb == sandbox && put.Load() != nil && failed.CompareAndSwap(false, true) {
				return errInjected
			}
			return nil
		}
		return put, failed
	}
	// check wants the one row to name the object of that PUT.
	check := func(t *testing.T, e *env, command string, put *atomic.Pointer[string], failed *atomic.Bool, data []byte) {
		t.Helper()
		if !failed.Load() {
			t.Fatal("no state was read after the PUT")
		}
		segs := e.ix.segments(command)
		if len(segs) != 1 || segs[0].ObjectKey != *put.Load() {
			t.Fatalf("the row does not name the object %s, put before the read that failed:%s", *put.Load(), describe(segs))
		}
		e.wantStream(command, db.StreamStdout, data)
	}
	t.Run("collector", func(t *testing.T) {
		eachIndex(t, func(t *testing.T, ix index) {
			e := newEnv(t, ix)
			own := ix.account()
			sb := e.vm(own)
			data := noise(27, 300_000)
			id := e.output(own, sb, data)
			p := e.process(fenceLateOptions)
			put, failed := failOnce(p, sb)
			p.start()
			e.complete(id)
			p.end()
			check(t, e, id, put, failed, data)
		})
	})
	t.Run("mover", func(t *testing.T) {
		eachIndex(t, func(t *testing.T, ix index) {
			e := newEnv(t, ix)
			own := ix.account()
			sb := ix.sandbox(own)
			id := ix.command(own, sb, true)
			data := noise(28, 100_000)
			spoolSegment(t, ix, sb, id, 0, data)
			p := e.process(fenceLateOptions)
			put, failed := failOnce(p, sb)
			done := make(chan struct{})
			var once sync.Once
			p.onSpooled = func() {
				if put.Load() != nil {
					once.Do(func() { close(done) })
				}
			}
			p.start()
			waitOn(t, "the mover to be done with the segment", done)
			p.end()
			check(t, e, id, put, failed, data)
		})
	})
}

// forSandbox reports whether an output object key belongs to the sandbox.
func forSandbox(key, sandbox string) bool { return strings.Contains(key, "/"+sandbox+"/") }
