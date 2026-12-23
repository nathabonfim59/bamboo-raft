package lifecycle_test

// The sink step's runner (deletion_sink.go) against PostgreSQL. It needs
// BBRAFT_TEST_DATABASE_URL.

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
)

// sinkStepClock is the fake time the sink step compares with.
type sinkStepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *sinkStepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *sinkStepClock) set(t time.Time) {
	c.mu.Lock()
	c.now = t
	c.mu.Unlock()
}

// sinkStepDue makes the sink step of an operation due in database time (the
// fake clock is the runner's).
func sinkStepDue(t *testing.T, e *lifecycleEnv, opID string) {
	t.Helper()
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE deletion_steps SET next_attempt_at = now(), not_before = now() - interval '1 second'
		WHERE operation_id = $1 AND step = 'sink' AND status = 'pending'`, opID); err != nil {
		t.Fatal(err)
	}
}

// TestSinkStepWaitsForTheCopyToAge: a deletion of a sandbox whose output was
// shipped completes its sink step only once the time is past the bound plus
// the retention plus the margin; a bound that moved after the acceptance (a
// delivery was pending) moves the end; the evidence holds times, never names.
func TestSinkStepWaitsForTheCopyToAge(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.store.SetSinkRetention(time.Hour)
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE sandboxes SET sink_output_until = now(), sink_retention_us = 0 WHERE id = $1`, res.Sandbox.ID); err != nil {
		t.Fatal(err)
	}
	bound, err := e.store.SinkOutput(t.Context(), own, res.Sandbox.ID)
	if err != nil || bound.Until == nil {
		t.Fatalf("bound %+v %v", bound, err)
	}
	until := *bound.Until
	op, _, err := e.store.AcceptSandboxDeletion(t.Context(), own, res.Sandbox.ID, db.DeletionExplicit)
	if err != nil {
		t.Fatal(err)
	}
	st := delrunStep(t, e, own, op.ID, db.StepSink)
	agedAt := until.Add(time.Hour + db.SinkAgeMargin)
	if st.NotBefore == nil || !st.NotBefore.Equal(agedAt) {
		t.Fatalf("sink step not before %v, want %s", st.NotBefore, agedAt)
	}

	clock := &sinkStepClock{now: agedAt.Add(-time.Second)}
	w := e.worker(t, lifecycle.Options{SinkClock: clock.Now})
	sinkStepDue(t, e, op.ID)
	delrunRun(t, w)
	if st := delrunStep(t, e, own, op.ID, db.StepSink); st.Done || st.Wait != db.WaitTime || st.NotBefore == nil || !st.NotBefore.Equal(agedAt) {
		t.Fatalf("a second before it aged: %+v", st)
	}

	// The tracker moved the bound: output was still waiting to be delivered.
	later := until.Add(3 * time.Hour)
	if err := e.store.ExtendSinkOutput(t.Context(), []string{res.Sandbox.ID}, later); err != nil {
		t.Fatal(err)
	}
	clock.set(agedAt.Add(time.Minute))
	sinkStepDue(t, e, op.ID)
	delrunRun(t, w)
	newAged := later.Add(time.Hour + db.SinkAgeMargin)
	if st := delrunStep(t, e, own, op.ID, db.StepSink); st.Done || st.NotBefore == nil || !st.NotBefore.Equal(newAged) {
		t.Fatalf("after the bound moved: %+v, want not before %s", st, newAged)
	}

	clock.set(newAged)
	sinkStepDue(t, e, op.ID)
	delrunRun(t, w)
	ev := delrunEvidence(t, delrunStep(t, e, own, op.ID, db.StepSink))
	keys := make([]string, 0, len(ev))
	for k := range ev {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"agedAt", "at", "kind", "retentionSeconds", "shippedUntil"}) ||
		ev["kind"] != "aged" || ev["retentionSeconds"] != float64(3600) {
		t.Fatalf("evidence %v", ev)
	}
	for _, v := range ev {
		if s, ok := v.(string); ok && (s == res.Sandbox.ID || s == own.String() || s == "node-a") {
			t.Fatalf("evidence names something: %v", ev)
		}
	}
}

// TestSinkStepAbsentWithoutShippedOutput: a sandbox whose output was never
// shipped gets no sink step.
func TestSinkStepAbsentWithoutShippedOutput(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	e.store.SetSinkRetention(time.Hour)
	own, _, op := delrunAccept(t, e)
	steps, err := e.store.DeletionSteps(t.Context(), own, op.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range steps {
		if st.Kind == db.StepSink {
			t.Fatalf("a sink step without shipped output: %+v", st)
		}
	}
}
