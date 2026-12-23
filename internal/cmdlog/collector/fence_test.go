package collector

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The deletion fence (fence.go): a PUT try is made only after the store said
// the sandbox is not deleted, so a deletion's output step meets no object that
// began after the fence. Mutation control: remove the check in put() and
// TestFenceNoPutAfterDeletion turns red (a second try is made); remove it in
// the mover's move() and TestFenceMoverSkipsDeleted does.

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
// store failed; its sandbox is deleted, then the store works again. The mover
// does not upload it.
func TestFenceMoverSkipsDeleted(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		var failing atomic.Bool
		failing.Store(true)
		var afterFence atomic.Int64
		var fenced atomic.Bool
		p := e.process(nil)
		p.beforePut = func(ctx context.Context, key string) error {
			if fenced.Load() && forSandbox(key, sb) {
				afterFence.Add(1)
			}
			if failing.Load() {
				return errors.New("the store is down")
			}
			return nil
		}
		p.start()
		id := e.output(own, sb, noise(24, 300_000))
		waitUntil(t, "the spooled segment", func() bool {
			segs := ix.segments(id)
			return len(segs) > 0 && segs[0].Spooled
		})
		ix.erase(sb)
		fenced.Store(true)
		failing.Store(false)
		// Several mover rounds (MoveInterval 20 ms, MoveSkip 100 ms).
		time.Sleep(500 * time.Millisecond)
		if n := afterFence.Load(); n != 0 {
			t.Fatalf("the mover made %d PUTs for a deleted sandbox", n)
		}
		if keys := e.objects(); len(keys) != 0 {
			t.Fatalf("objects of a deleted sandbox: %v", keys)
		}
	})
}

// forSandbox reports whether an output object key belongs to the sandbox.
func forSandbox(key, sandbox string) bool { return strings.Contains(key, "/"+sandbox+"/") }
