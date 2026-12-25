package server

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// fakeUpkeepStore is the logs role's store without a database.
type fakeUpkeepStore struct {
	mu sync.Mutex

	open      []db.SweepCommand
	lost      []string
	sweepErr  error
	lockHeld  bool
	lockErr   error
	locks     int
	released  int
	retention []db.RetentionParams
	result    db.RetentionResult
	deleteErr error
	prunes    []time.Time
	pruneErr  error
	// periods are the cutoffs PruneUsagePeriods was called with.
	periods   []time.Time
	periodErr error

	agentLocks, agentErases int
	agentSweeps             []db.AgentSweepParams
}

func (f *fakeUpkeepStore) OpenCommandsForSweep(_ context.Context, _ time.Time, after string, _ int) ([]db.SweepCommand, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sweepErr != nil {
		return nil, f.sweepErr
	}
	var out []db.SweepCommand
	for _, c := range f.open {
		if c.CommandID > after {
			out = append(out, c)
		}
	}
	return out, nil
}

func (f *fakeUpkeepStore) LoseCommand(_ context.Context, _, commandID string, _ bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lost = append(f.lost, commandID)
	return true, nil
}

func (f *fakeUpkeepStore) TryLockOutputJob(_ context.Context, job db.OutputJob) (func(), bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if job == db.OutputAgentRetention {
		f.agentLocks++
		return func() {}, true, nil
	}
	if job != db.OutputRetention {
		return nil, false, errors.New("wrong job " + string(job))
	}
	f.locks++
	if f.lockErr != nil || f.lockHeld {
		return nil, false, f.lockErr
	}
	return func() { f.mu.Lock(); f.released++; f.mu.Unlock() }, true, nil
}

func (f *fakeUpkeepStore) DeleteExpiredCommands(_ context.Context, p db.RetentionParams) (db.RetentionResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retention = append(f.retention, p)
	return f.result, f.deleteErr
}

func (f *fakeUpkeepStore) SweepAgentToolResults(_ context.Context, p db.AgentSweepParams) (db.AgentSweepResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agentSweeps = append(f.agentSweeps, p)
	return db.AgentSweepResult{Events: 2, Sandboxes: 1}, nil
}

func (f *fakeUpkeepStore) EraseExpiredAgentData(context.Context, int, int) (db.AgentEraseResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.agentErases++
	return db.AgentEraseResult{Rows: 3, Sandboxes: 1}, nil
}

// TestLogsAgentRetention: the job takes its own lock, sweeps with the
// configured age and the clock, erases, and logs counts only.
func TestLogsAgentRetention(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	f := &fakeUpkeepStore{}
	var logs lockedBuffer
	u := newUpkeep(f, &logs, now)
	u.agentAge = 5 * 24 * time.Hour
	u.agentRetention(t.Context())
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.agentLocks != 1 || f.agentErases != 1 || len(f.agentSweeps) != 1 {
		t.Fatalf("locks %d erases %d sweeps %d, want 1 each", f.agentLocks, f.agentErases, len(f.agentSweeps))
	}
	if p := f.agentSweeps[0]; !p.Now.Equal(now) || p.Age != 5*24*time.Hour {
		t.Errorf("sweep params = %+v", p)
	}
	if out := logs.String(); !strings.Contains(out, "events=2") || !strings.Contains(out, "rows=3") {
		t.Errorf("log lacks the counts: %s", out)
	}
}

func (f *fakeUpkeepStore) PruneOutputUsage(_ context.Context, cutoff time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prunes = append(f.prunes, cutoff)
	return 0, f.pruneErr
}

func (f *fakeUpkeepStore) PruneUsagePeriods(_ context.Context, cutoff time.Time, _ int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.periods = append(f.periods, cutoff)
	return 4, f.periodErr
}

func newUpkeep(f *fakeUpkeepStore, logs *lockedBuffer, now time.Time) logsUpkeep {
	return logsUpkeep{
		store:      f,
		giveUp:     &fakeGiveUp{},
		log:        slog.New(slog.NewTextHandler(logs, nil)),
		now:        func() time.Time { return now },
		maxTimeout: 10 * time.Minute,
		commandAge: 90 * 24 * time.Hour,
		processAge: 72 * time.Hour,
		usageAge:   365 * 24 * time.Hour,
	}
}

// TestLogsSweepRecords: the sweep judges by -commands.stream-max-seconds, not
// by the 7200 s default (the same row is lost with a 10 minute cap and kept
// with a two hour cap); one line carries the count and nothing else.
func TestLogsSweepRecords(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	secretCommand := "echo planted-command-text"
	f := &fakeUpkeepStore{open: []db.SweepCommand{{
		CommandID: "cmd_aaaaaaaaaaaa", OwnerID: uuid.NewV7(), SandboxID: "bx_aaaaaaaa",
		Mode: db.CommandModeSync, Status: db.CommandRunning,
		CreatedAt: now.Add(-30 * time.Minute), SandboxState: db.StateReady,
	}}}
	var logs lockedBuffer
	u := newUpkeep(f, &logs, now)

	u.sweepRecords(t.Context())
	if len(f.lost) != 1 {
		t.Fatalf("with a 10 minute cap the 30 minute old row was not lost: %v", f.lost)
	}
	if got := strings.Count(logs.String(), "given up as lost"); got != 1 || !strings.Contains(logs.String(), "count=1") {
		t.Fatalf("want one line with the count:\n%s", logs.String())
	}
	for _, leak := range []string{"cmd_aaaaaaaaaaaa", "bx_aaaaaaaa", secretCommand} {
		if strings.Contains(logs.String(), leak) {
			t.Errorf("the line names %q:\n%s", leak, logs.String())
		}
	}

	// The same row under the default cap (7200 s plus the margin) is still
	// open: the configured value is what made the difference.
	f.lost = nil
	u.maxTimeout = 2 * time.Hour
	u.sweepRecords(t.Context())
	if len(f.lost) != 0 {
		t.Fatalf("with a two hour cap the row was lost: %v", f.lost)
	}

	// No line without rows lost, one without the store's text on failure.
	logs.mu.Lock()
	logs.buf.Reset()
	logs.mu.Unlock()
	f.sweepErr = errors.New("token=PLANTED-LEAK-MARKER refused")
	u.sweepRecords(t.Context())
	if !strings.Contains(logs.String(), "record sweep failed") || strings.Contains(logs.String(), "PLANTED-LEAK-MARKER") {
		t.Fatalf("failure line:\n%s", logs.String())
	}
}

// TestLogsUsagePeriodRetention: the retention job prunes the usage periods past
// their age under its lock, logs a count, goes on when the prune fails, and
// prunes nothing without an age.
func TestLogsUsagePeriodRetention(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	f := &fakeUpkeepStore{}
	var logs lockedBuffer
	newUpkeep(f, &logs, now).retention(t.Context())
	if len(f.periods) != 1 || !f.periods[0].Equal(now.Add(-365*24*time.Hour)) {
		t.Fatalf("usage period prune = %v, want %v", f.periods, now.Add(-365*24*time.Hour))
	}
	if !strings.Contains(logs.String(), "periods=4") {
		t.Errorf("count missing:\n%s", logs.String())
	}

	held := &fakeUpkeepStore{lockHeld: true}
	newUpkeep(held, &lockedBuffer{}, now).retention(t.Context())
	if len(held.periods) != 0 {
		t.Errorf("pruned without the lock: %v", held.periods)
	}

	failing := &fakeUpkeepStore{periodErr: errors.New("token=PLANTED-LEAK-MARKER refused")}
	var failed lockedBuffer
	newUpkeep(failing, &failed, now).retention(t.Context())
	if strings.Contains(failed.String(), "PLANTED-LEAK-MARKER") || !strings.Contains(failed.String(), "usage period prune failed") {
		t.Errorf("failure line:\n%s", failed.String())
	}
	if len(failing.retention) != 1 || failing.released != 1 {
		t.Errorf("after a failed prune: %d deletes, released %d", len(failing.retention), failing.released)
	}

	none := &fakeUpkeepStore{}
	u := newUpkeep(none, &lockedBuffer{}, now)
	u.usageAge = 0
	u.retention(t.Context())
	if len(none.periods) != 0 {
		t.Errorf("pruned without an age: %v", none.periods)
	}
}

// TestLogsRetentionSweep: the ages go to the store, the usage prune follows,
// the lock is taken and given back, and a server that does not get the lock
// does nothing.
func TestLogsRetentionSweep(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	f := &fakeUpkeepStore{result: db.RetentionResult{Commands: 3, Segments: 5}}
	var logs lockedBuffer
	u := newUpkeep(f, &logs, now)

	u.retention(t.Context())
	if len(f.retention) != 1 {
		t.Fatalf("DeleteExpiredCommands calls = %d", len(f.retention))
	}
	p := f.retention[0]
	if !p.Now.Equal(now) || p.CommandAge != 90*24*time.Hour || p.ProcessAge != 72*time.Hour {
		t.Errorf("params = %+v", p)
	}
	if len(f.prunes) != 1 || !f.prunes[0].Equal(now.Add(-db.OutputUsageKeep)) {
		t.Errorf("usage prune = %v, want %v", f.prunes, now.Add(-db.OutputUsageKeep))
	}
	if f.released != 1 {
		t.Errorf("lock released %d times, want 1", f.released)
	}
	if !strings.Contains(logs.String(), "commands=3") || !strings.Contains(logs.String(), "segments=5") {
		t.Errorf("counts missing:\n%s", logs.String())
	}

	// Another server holds the lock: nothing runs.
	f2 := &fakeUpkeepStore{lockHeld: true}
	newUpkeep(f2, &lockedBuffer{}, now).retention(t.Context())
	if f2.locks != 1 || len(f2.retention) != 0 || len(f2.prunes) != 0 {
		t.Errorf("without the lock: locks %d, deletes %d, prunes %d", f2.locks, len(f2.retention), len(f2.prunes))
	}

	// A failing delete is logged by kind, stops before the prune and still
	// releases the lock.
	f3 := &fakeUpkeepStore{deleteErr: errors.New("token=PLANTED-LEAK-MARKER refused")}
	var logs3 lockedBuffer
	newUpkeep(f3, &logs3, now).retention(t.Context())
	if strings.Contains(logs3.String(), "PLANTED-LEAK-MARKER") || !strings.Contains(logs3.String(), "retention sweep failed") {
		t.Errorf("failure line:\n%s", logs3.String())
	}
	if f3.released != 1 || len(f3.prunes) != 0 {
		t.Errorf("released %d, prunes %d", f3.released, len(f3.prunes))
	}
}

// fakeGiveUp is the sweep of undelivered output without nodes.
type fakeGiveUp struct {
	mu     sync.Mutex
	rounds []cmdlog.SweepParams
	result cmdlog.GiveUpResult
	err    error
}

func (f *fakeGiveUp) Round(_ context.Context, p cmdlog.SweepParams) (cmdlog.GiveUpResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rounds = append(f.rounds, p)
	return f.result, f.err
}

// TestLogsSweepOutput: a round judges by the configured stream cap, and its lines
// hold counts only.
func TestLogsSweepOutput(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		name   string
		result cmdlog.GiveUpResult
		err    error
		want   []string // of the lines, in order
	}{
		{"nothing", cmdlog.GiveUpResult{}, nil, nil},
		{"ended", cmdlog.GiveUpResult{Ended: 3}, nil, []string{"level=INFO msg=\"logs: output given up as lost\" commands=3"}},
		{"unanswered", cmdlog.GiveUpResult{Unanswered: 5, Nodes: 2}, nil, []string{
			"level=WARN msg=\"logs: nodes did not say whether they hold output\" nodes=2 commands=5"}},
		{"locked", cmdlog.GiveUpResult{Locked: 1}, nil, []string{"level=WARN msg=\"logs: output sweep left locked commands\" commands=1"}},
		{"failed", cmdlog.GiveUpResult{Ended: 1}, errors.New("token=PLANTED-LEAK-MARKER refused"), []string{"commands=1", "level=WARN msg=\"logs: output sweep failed\""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs lockedBuffer
			u := newUpkeep(&fakeUpkeepStore{}, &logs, now)
			g := &fakeGiveUp{result: tc.result, err: tc.err}
			u.giveUp = g
			u.sweepOutput(t.Context())
			if len(g.rounds) != 1 || !g.rounds[0].Now.Equal(now) || g.rounds[0].MaxTimeout != 10*time.Minute {
				t.Errorf("rounds: %+v", g.rounds)
			}
			lines := strings.Split(strings.TrimSuffix(logs.String(), "\n"), "\n")
			if logs.String() == "" {
				lines = nil
			}
			if len(lines) != len(tc.want) {
				t.Fatalf("%d lines, want %d:\n%s", len(lines), len(tc.want), logs.String())
			}
			for i, want := range tc.want {
				if !strings.Contains(lines[i], want) {
					t.Errorf("line %q, want %q", lines[i], want)
				}
			}
			if strings.Contains(logs.String(), "PLANTED-LEAK-MARKER") {
				t.Errorf("the store's text is in the log:\n%s", logs.String())
			}
		})
	}
}

// TestLogsUpkeepRunsBothSweepsAndStops: the loops run on their intervals and
// run returns once ctx ends.
func TestLogsUpkeepRunsBothSweepsAndStops(t *testing.T) {
	f := &fakeUpkeepStore{}
	var logs lockedBuffer
	u := newUpkeep(f, &logs, time.Unix(1_800_000_000, 0))
	u.firstAfter, u.sweepEvery, u.retentionEvery = time.Millisecond, 5*time.Millisecond, 5*time.Millisecond
	g := &fakeGiveUp{}
	u.giveUp = g

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { u.run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.mu.Lock()
		n := len(f.retention)
		f.mu.Unlock()
		g.mu.Lock()
		n = min(n, len(g.rounds))
		g.mu.Unlock()
		if n >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the retention or the output sweep did not repeat")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after ctx ended")
	}
}
