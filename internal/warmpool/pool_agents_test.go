package warmpool

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// poolAgentsRig is a one-node pool of one default VM that installs agents.
func poolAgentsRig(t *testing.T, agents []string, mod func(*Options)) *poolRig {
	t.Helper()
	return newPoolRigOpts(t, map[string]int{"default": 1}, func(o *Options) {
		o.Agents = agents
		o.AgentsDeny = "claude"
		if mod != nil {
			mod(o)
		}
	}, "n1")
}

// settle does one round and waits for the installs it started.
func settle(r *poolRig, ctx context.Context) {
	r.pool.RunOnce(ctx)
	r.pool.Wait()
}

// waitDone fails the test unless fn returns within d.
func waitDone(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not end within %v", what, d)
	}
}

// poolOnlyRow returns the one row of the store.
func poolOnlyRow(t *testing.T, r *poolRig) db.PoolVM {
	t.Helper()
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if len(r.store.rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(r.store.rows))
	}
	for _, row := range r.store.rows {
		return *row
	}
	panic("unreachable")
}

// TestPoolAgentsInstallBeforeReady: the installs run in order (sorted
// canonical names; prime-agent installs as "prime", the name of its script),
// each while the row is still creating, with the server's deny list and nothing
// else in their environment; the VM is ready only after the last one.
func TestPoolAgentsInstallBeforeReady(t *testing.T) {
	r := poolAgentsRig(t, []string{"prime", "Pi", "opencode", "pi"}, nil)
	var mu sync.Mutex
	var states []string
	r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		for _, st := range r.store.states() {
			states = append(states, st)
		}
		return 0, false, nil
	}
	settle(r, t.Context())

	want := []string{"bbraft-agents install opencode", "bbraft-agents install pi", "bbraft-agents install prime"}
	if got := r.nodes["n1"].execCommands(); !slices.Equal(got, want) {
		t.Fatalf("commands = %q, want %q", got, want)
	}
	if want := []string{db.PoolCreating, db.PoolCreating, db.PoolCreating}; !slices.Equal(states, want) {
		t.Fatalf("row states while installing = %v, want %v", states, want)
	}
	for _, e := range r.nodes["n1"].execs {
		if len(e.GetEnv()) != 1 || e.GetEnv()["BBRAFT_AGENTS_DENY"] != "claude" {
			t.Fatalf("install env = %v, want only the deny list", e.GetEnv())
		}
		if e.GetTimeoutSeconds() == 0 {
			t.Fatal("an install has no timeout")
		}
	}
	row := poolOnlyRow(t, r)
	if row.State != db.PoolReady || row.Agents != "opencode,pi,prime-agent" {
		t.Fatalf("row = %s with set %q, want ready with the canonical set", row.State, row.Agents)
	}
}

// TestPoolAgentsNoneNoExec: with no agents nothing is executed.
func TestPoolAgentsNoneNoExec(t *testing.T) {
	r := poolAgentsRig(t, nil, nil)
	settle(r, t.Context())
	if got := r.nodes["n1"].execCommands(); len(got) != 0 {
		t.Fatalf("commands = %q, want none", got)
	}
	if row := poolOnlyRow(t, r); row.State != db.PoolReady || row.Agents != "" {
		t.Fatalf("row = %s with set %q, want ready with none", row.State, row.Agents)
	}
}

// TestPoolAgentsFailedInstallRetires: any failure (an exit code, a lost
// stream, a stream that ends without an exit, a timeout) stops the installs,
// deletes the VM, drops its row and releases the reservation; the VM is never
// ready.
func TestPoolAgentsFailedInstallRetires(t *testing.T) {
	for _, tt := range []struct {
		name    string
		script  func(*nodev1.ExecRequest) (int32, bool, error)
		eof     bool
		timeout time.Duration
	}{
		{"exit 1", func(*nodev1.ExecRequest) (int32, bool, error) { return 1, false, nil }, false, 0},
		{"denied (3)", func(*nodev1.ExecRequest) (int32, bool, error) { return 3, false, nil }, false, 0},
		{"stream error", func(*nodev1.ExecRequest) (int32, bool, error) { return 0, false, errors.New("lost") }, false, 0},
		{"ends after it started, no exit", nil, true, 0},
		{"timeout", func(*nodev1.ExecRequest) (int32, bool, error) { return 0, true, nil }, false, 100 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := poolAgentsRig(t, []string{"opencode", "pi"}, func(o *Options) { o.AgentsTimeout = tt.timeout })
			r.nodes["n1"].exec = tt.script
			r.nodes["n1"].execEOF = tt.eof
			settle(r, t.Context())
			if st := r.store.states(); len(st) != 0 {
				t.Fatalf("rows = %v, want the VM retired", st)
			}
			if got := r.nodes["n1"].execCommands(); len(got) != 1 {
				t.Fatalf("commands = %q, want the first install only", got)
			}
			if len(r.nodes["n1"].deletes) != 1 {
				t.Fatalf("DeleteVM calls = %v, want one", r.nodes["n1"].deletes)
			}
			if _, err := r.nodes["n1"].GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: r.nodes["n1"].deletes[0]}); err == nil {
				t.Fatal("the retired VM still exists on the node")
			}
			if got := r.store.reserved["n1"].VCPUs; got != 0 {
				t.Fatalf("reserved vCPUs = %d, want 0", got)
			}
		})
	}
}

// TestPoolAgentsSecondInstallFailsAfterFirst: a VM whose first install worked
// and second failed is retired too.
func TestPoolAgentsSecondInstallFailsAfterFirst(t *testing.T) {
	r := poolAgentsRig(t, []string{"opencode", "pi"}, nil)
	r.nodes["n1"].exec = func(e *nodev1.ExecRequest) (int32, bool, error) {
		if e.GetCommand() == "bbraft-agents install pi" {
			return 7, false, nil
		}
		return 0, false, nil
	}
	settle(r, t.Context())
	if st := r.store.states(); len(st) != 0 {
		t.Fatalf("rows = %v, want the VM retired", st)
	}
	if got := len(r.nodes["n1"].execCommands()); got != 2 {
		t.Fatalf("commands = %d, want both", got)
	}
}

// TestPoolAgentsRecoveringARow: a creating row whose filler died after the
// boot runs its installs again before it is ready; one whose installs fail, or
// that was made for another set, is retired.
func TestPoolAgentsRecoveringARow(t *testing.T) {
	for _, tt := range []struct {
		name      string
		rowAgents string
		exit      int32
		wantReady bool
		wantExecs int
	}{
		{"same set", "opencode,pi", 0, true, 2},
		{"installs fail", "opencode,pi", 1, false, 1},
		{"another set", "pi", 0, false, 0},
		{"no set", "", 0, false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := poolAgentsRig(t, []string{"opencode", "pi"}, nil)
			row, err := r.store.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
				ID: "bx_crashed00", NodeID: "n1", MachineType: "default", Target: 1, Agents: tt.rowAgents,
				Token: uuid.NewV7(), Lease: time.Hour, Reserve: db.Resources{VCPUs: 4},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.nodes["n1"].CreateVM(t.Context(), &nodev1.CreateVMRequest{
				SandboxId: row.ID, Resources: &nodev1.Resources{Vcpus: 4, MemoryMib: 1024, DiskGib: 10}, Pool: true, HoldIngress: true,
			}); err != nil {
				t.Fatal(err)
			}
			r.store.rows[row.ID].LeaseUntil = new(time.Now().Add(-time.Second))
			r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) { return tt.exit, false, nil }
			settle(r, t.Context())
			if got := len(r.nodes["n1"].execs); tt.wantReady && got != tt.wantExecs || !tt.wantReady && got < tt.wantExecs {
				t.Fatalf("execs = %d, want %d", got, tt.wantExecs)
			}
			st, there := r.store.states()[row.ID]
			if tt.wantReady && st != db.PoolReady {
				t.Fatalf("row is %q (there %v), want ready", st, there)
			}
			if !tt.wantReady && there {
				t.Fatalf("row is %q, want it retired", st)
			}
			if tt.rowAgents != "opencode,pi" && len(r.nodes["n1"].deletes) == 0 {
				t.Fatal("the row of another set was not deleted on the node")
			}
		})
	}
}

// TestPoolAgentsChangedSetReplacesVMs: a VM installed with another set is
// replaced, and its replacement has the new set.
func TestPoolAgentsChangedSetReplacesVMs(t *testing.T) {
	r := poolAgentsRig(t, []string{"pi"}, nil)
	settle(r, t.Context())
	old := poolOnlyRow(t, r)
	if old.Agents != "pi" {
		t.Fatalf("set = %q, want pi", old.Agents)
	}
	opts := r.opts
	opts.Agents = []string{"opencode"}
	p2, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	p2.RunOnce(t.Context()) // retires the old VM and fills the gap
	p2.Wait()
	if _, there := r.store.states()[old.ID]; there {
		t.Fatalf("the VM with the old set is still there")
	}
	row := poolOnlyRow(t, r)
	if row.State != db.PoolReady || row.Agents != "opencode" {
		t.Fatalf("row = %s with set %q, want ready with opencode", row.State, row.Agents)
	}
}

// TestPoolAgentsBadProviders: New refuses a name that is no provider and one
// that has no installer (antigravity), and accepts aliases.
func TestPoolAgentsBadProviders(t *testing.T) {
	base := newPoolRig(t, nil, "n1").opts
	for _, bad := range []string{"nope", "antigravity", "agy"} {
		base.Agents = []string{"pi", bad}
		if _, err := New(base); err == nil {
			t.Fatalf("New accepted %q", bad)
		}
	}
	base.Agents = []string{"claude-code", "PRIME"}
	p, err := New(base)
	if err != nil {
		t.Fatal(err)
	}
	if p.agentsKey != "claude,prime-agent" {
		t.Fatalf("set = %q, want claude,prime-agent", p.agentsKey)
	}
}

// TestPoolAgentsRoundDoesNotWaitForAnInstall: a round ends while an install is
// still running, the next round leaves that row (creating, leased) alone and
// runs nothing twice, and the VM is ready once the install ends.
func TestPoolAgentsRoundDoesNotWaitForAnInstall(t *testing.T) {
	r := poolAgentsRig(t, []string{"pi"}, nil)
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) {
		<-release
		return 0, false, nil
	}
	waitDone(t, 5*time.Second, "a round with a blocked install", func() { r.pool.RunOnce(t.Context()) })
	waitDone(t, 5*time.Second, "a second round with a blocked install", func() { r.pool.RunOnce(t.Context()) })
	if row := poolOnlyRow(t, r); row.State != db.PoolCreating {
		t.Fatalf("row = %s while its install runs, want creating", row.State)
	}
	once.Do(func() { close(release) })
	waitDone(t, 5*time.Second, "the install", r.pool.Wait)
	if row := poolOnlyRow(t, r); row.State != db.PoolReady {
		t.Fatalf("row = %s after its install, want ready", row.State)
	}
	if got := len(r.nodes["n1"].execCommands()); got != 1 {
		t.Fatalf("installs = %d, want one: a second round must not rerun it", got)
	}
}

// TestPoolAgentsLostLeaseStopsTheInstall: when the renewal says another worker
// owns the row, or cannot reach the database for longer than the lease, the
// holder stops its install before anyone else can claim the row: the VM is
// neither marked ready nor deleted (its new holder decides).
func TestPoolAgentsLostLeaseStopsTheInstall(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"another worker claimed it", db.ErrConflict},
		{"the database is out for longer than the lease", errors.New("connection refused")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := poolAgentsRig(t, []string{"pi"}, func(o *Options) { o.Lease = 90 * time.Millisecond })
			r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) { return 0, true, nil } // blocks until stopped
			r.store.mu.Lock()
			r.store.renewErr = tt.err
			r.store.mu.Unlock()
			r.pool.RunOnce(t.Context())
			waitDone(t, 10*time.Second, "the install after its lease was lost", r.pool.Wait)
			if row := poolOnlyRow(t, r); row.State != db.PoolCreating {
				t.Fatalf("row = %s, want it left creating", row.State)
			}
			if len(r.nodes["n1"].deletes) != 0 {
				t.Fatalf("DeleteVM calls = %v, want none", r.nodes["n1"].deletes)
			}
		})
	}
}

// TestPoolAgentsShutdownDuringAnInstall: a shutdown leaves the row creating and
// deletes nothing; lease expiry and the next start recover it.
func TestPoolAgentsShutdownDuringAnInstall(t *testing.T) {
	r := poolAgentsRig(t, []string{"pi"}, nil)
	r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) { return 0, true, nil }
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.pool.RunOnce(ctx)
	deadline := time.Now().Add(5 * time.Second)
	for len(r.nodes["n1"].execCommands()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the install never started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	waitDone(t, 5*time.Second, "the install after the shutdown", r.pool.Wait)
	if row := poolOnlyRow(t, r); row.State != db.PoolCreating {
		t.Fatalf("row = %s, want creating", row.State)
	}
	if len(r.nodes["n1"].deletes) != 0 {
		t.Fatalf("DeleteVM calls = %v, want none", r.nodes["n1"].deletes)
	}
}

// poolBackoffClock is a clock the test moves.
type poolBackoffClock struct{ off atomic.Int64 }

var poolBackoffStart = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

func (c *poolBackoffClock) now() time.Time          { return poolBackoffStart.Add(time.Duration(c.off.Load())) }
func (c *poolBackoffClock) advance(d time.Duration) { c.off.Add(int64(d)) }

// TestPoolAgentsBackoffAfterFailedInstalls: a failed install puts its node under
// a pause (1m, doubling, at most 30m) in which no VM is placed on it; a success
// ends it; two VMs failing in one round make one step, logged once.
func TestPoolAgentsBackoffAfterFailedInstalls(t *testing.T) {
	var logs bytes.Buffer
	var logMu sync.Mutex
	clock := &poolBackoffClock{}
	r := newPoolRigOpts(t, map[string]int{"default": 2}, func(o *Options) {
		o.Agents = []string{"pi"}
		o.Now = clock.now
		o.Logger = slog.New(slog.NewTextHandler(&lockedWriter{mu: &logMu, w: &logs}, nil))
	}, "n1")
	fail := atomic.Bool{}
	fail.Store(true)
	r.nodes["n1"].exec = func(*nodev1.ExecRequest) (int32, bool, error) {
		if fail.Load() {
			return 1, false, nil
		}
		return 0, false, nil
	}
	steps := func() int {
		logMu.Lock()
		defer logMu.Unlock()
		return strings.Count(logs.String(), "installs fail on this node")
	}
	creates := func() int { return r.totalCreates() }

	settle(r, t.Context()) // two VMs boot, both fail: one step of 1m
	if creates() != 2 || steps() != 1 {
		t.Fatalf("after the first round: %d creates, %d logged steps; want 2 and 1", creates(), steps())
	}
	clock.advance(30 * time.Second)
	settle(r, t.Context())
	if creates() != 2 {
		t.Fatalf("a VM was placed %d times in total during the pause, want 2", creates())
	}
	for i, wait := range []time.Duration{31 * time.Second, 121 * time.Second, 241 * time.Second} {
		clock.advance(wait) // past the pause: one more attempt (two VMs), a longer pause
		settle(r, t.Context())
		if got, want := creates(), 4+2*i; got != want || steps() != 2+i {
			t.Fatalf("step %d: %d creates and %d logged steps, want %d and %d", i+2, got, steps(), want, 2+i)
		}
	}
	// A success ends the backoff.
	fail.Store(false)
	clock.advance(31 * time.Minute)
	settle(r, t.Context())
	if r.pool.backingOff("n1") || r.store.count(db.PoolReady) != 2 {
		t.Fatalf("after a success: backing off %v, ready %d; want false and 2", r.pool.backingOff("n1"), r.store.count(db.PoolReady))
	}
	if len(r.pool.backoff) != 0 {
		t.Fatalf("backoff state = %v, want none after a success", r.pool.backoff)
	}
}

// TestPoolAgentsBackoffIsBounded: the pause doubles up to 30 minutes and no
// further.
func TestPoolAgentsBackoffIsBounded(t *testing.T) {
	clock := &poolBackoffClock{}
	r := poolAgentsRig(t, []string{"pi"}, func(o *Options) { o.Now = clock.now })
	var last time.Duration
	for range 12 {
		r.pool.installFailed("n1")
		last = r.pool.backoff["n1"].delay
		clock.advance(last + time.Second)
	}
	if last != 30*time.Minute {
		t.Fatalf("pause after many failures = %v, want 30m", last)
	}
}

// lockedWriter serializes writes to a buffer shared by the pool's goroutines.
type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(b)
}
