package node

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// workLeft is how many ids the registry knows.
func workLeft(w *sandboxWork) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.ids)
}

func workEnter(t *testing.T, w *sandboxWork, id string, cancel context.CancelCauseFunc) func() {
	t.Helper()
	leave, err := w.enter(id, "test", cancel)
	if err != nil {
		t.Fatalf("enter: %v", err)
	}
	return leave
}

func workFence(t *testing.T, w *sandboxWork, id string) func() {
	t.Helper()
	lift, err := w.fence(t.Context(), id)
	if err != nil {
		t.Fatalf("fence: %v", err)
	}
	return lift
}

// TestWorkDrain: the fence refuses new work for its id only, drain cancels what
// is there with the erase as the cause and returns once all of it has left.
func TestWorkDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w sandboxWork
		const id, other = "bx_22222222", "bx_22222223"
		ctx, cancel := context.WithCancelCause(t.Context())
		first, second := workEnter(t, &w, id, cancel), workEnter(t, &w, id, nil)
		otherCtx, otherCancel := context.WithCancelCause(t.Context())
		defer otherCancel(nil)
		leaveOther := workEnter(t, &w, other, otherCancel)
		lift := workFence(t, &w, id)
		_, err := w.enter(id, "late", nil)
		sessionWantCode(t, err, codes.NotFound)
		workEnter(t, &w, other, nil)()

		drained := make(chan error, 1)
		go func() { drained <- w.drain(t.Context(), id) }()
		synctest.Wait()
		if !errors.Is(context.Cause(ctx), errSandboxErased) {
			t.Errorf("cause of the cancelled work = %v", context.Cause(ctx))
		}
		if otherCtx.Err() != nil {
			t.Error("another sandbox's work was cancelled")
		}
		first()
		first() // repeated: must not count for the second
		synctest.Wait()
		select {
		case err := <-drained:
			t.Fatalf("drain returned (%v) with work left", err)
		default:
		}
		second()
		if err := <-drained; err != nil {
			t.Fatalf("drain: %v", err)
		}
		lift()
		lift()
		workEnter(t, &w, id, nil)()
		leaveOther()
		if n := workLeft(&w); n != 0 {
			t.Errorf("%d ids left in the registry", n)
		}
	})
}

// TestWorkDrainBound: the caller's context ends the wait, and the error names
// what is still there.
func TestWorkDrainBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w sandboxWork
		id := ids.Sandbox()
		leave, err := w.enter(id, "StuckCall", nil)
		if err != nil {
			t.Fatal(err)
		}
		lift := workFence(t, &w, id)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := w.drain(ctx, id); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "StuckCall") {
			t.Errorf("drain = %v", err)
		}
		lift()
		leave()
		if n := workLeft(&w); n != 0 {
			t.Errorf("%d ids left in the registry", n)
		}
	})
}

// TestWorkFenceExclusive: a second erase of the id waits for the first, with
// its own context, and so does work that must happen even so.
func TestWorkFenceExclusive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w sandboxWork
		id := ids.Sandbox()
		lift := workFence(t, &w, id)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := w.fence(ctx, id); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("second fence = %v", err)
		}
		if _, err := w.enterLater(ctx, id, "late"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("enterLater = %v", err)
		}
		entered := make(chan func(), 1)
		go func() {
			leave, err := w.enterLater(t.Context(), id, "late")
			if err != nil {
				t.Errorf("enterLater: %v", err)
			}
			entered <- leave
		}()
		synctest.Wait()
		if len(entered) != 0 {
			t.Fatal("work entered a fenced id")
		}
		lift()
		(<-entered)()
		workFence(t, &w, id)()
		if n := workLeft(&w); n != 0 {
			t.Errorf("%d ids left in the registry", n)
		}
	})
}

// TestWorkUnansweredPut: an erase waits until the production bound has passed
// since the last Put without an answer; the note outlives every call and goes
// away by itself.
func TestWorkUnansweredPut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w sandboxWork
		const id, other = "bx_22222222", "bx_22222223"
		begin := time.Now()
		w.putUnanswered(id)
		time.Sleep(20 * time.Second)
		w.putUnanswered(id) // the last one counts
		if err := w.putsSettled(t.Context(), other); err != nil || time.Since(begin) != 20*time.Second {
			t.Errorf("another sandbox waited: %v", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := w.putsSettled(ctx, id); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("bounded wait = %v", err)
		}
		if err := w.putsSettled(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(begin); d != 50*time.Second {
			t.Errorf("waited until %s after the first Put, want 50s", d)
		}
		synctest.Wait()
		if n := workLeft(&w); n != 0 {
			t.Errorf("%d ids left in the registry", n)
		}
	})
}

// BenchmarkWork is what the registry adds to an Exec.
func BenchmarkWork(b *testing.B) {
	var w sandboxWork
	id := ids.Sandbox()
	b.ReportAllocs()
	for b.Loop() {
		leave, err := w.enter(id, "Exec", nil)
		if err != nil {
			b.Fatal(err)
		}
		leave()
	}
}
