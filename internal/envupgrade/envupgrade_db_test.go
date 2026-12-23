package envupgrade_test

// The runner over PostgreSQL with no lifecycle worker alive, and with many
// sandboxes. They skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"fmt"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// dbRig is an account with n running sandboxes and stopped ones on base's version 1,
// and version 2 made.
type dbRig struct {
	s       *db.Store
	own     uuid.UUID
	env     db.Environment
	running []string
	stopped []string
}

func newDBRig(t *testing.T, running, stopped int) *dbRig {
	t.Helper()
	s := dbtest.Open(t)
	err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: "node-a", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 4000, MemoryMiB: 4 << 20}, DiskFreeGiB: 100000, SeenAt: time.Now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	acct, err := s.EnsureAccount(t.Context(), "acct-"+uuid.NewV7().String())
	if err != nil {
		t.Fatal(err)
	}
	r := &dbRig{s: s, own: acct.ID}
	envs, err := s.ListEnvironments(t.Context(), r.own)
	if err != nil || len(envs) == 0 {
		t.Fatalf("environments: %v %v", envs, err)
	}
	r.env = envs[0]
	r.edit(t, "1")
	for i := range running + stopped {
		res, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: fmt.Sprintf("s%d", i), NodeID: "node-a",
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 64, DiskGiB: 1}, MaxAttempts: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		state, list := "ready", &r.running
		if i >= running {
			state, list = "archived", &r.stopped
		}
		if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = $2 WHERE id = $1`, res.Sandbox.ID, state); err != nil {
			t.Fatal(err)
		}
		*list = append(*list, res.Sandbox.ID)
	}
	r.edit(t, "2")
	return r
}

func (r *dbRig) edit(t *testing.T, value string) {
	t.Helper()
	if _, err := r.s.ChangeEnvironment(t.Context(), r.own, r.env.ID, func(c *environments.Config) error {
		c.EnvContents = "A=" + value + "\n"
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func (r *dbRig) runner(t *testing.T) *envupgrade.Runner {
	t.Helper()
	run, err := envupgrade.New(envupgrade.Options{
		Store: r.s, StartWithin: 300 * time.Millisecond, Budget: 100 * time.Millisecond,
		Slack: 50 * time.Millisecond, Poll: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return run
}

// TestRunWithNoWorker: nothing claims a job, as when no lifecycle process is alive.
// The request answers at its start deadline, the stopped sandboxes are upgraded
// (the accept did it), every running one counts as failed, no job is left to run
// later, and a worker that comes up finds nothing to do.
func TestRunWithNoWorker(t *testing.T) {
	r := newDBRig(t, 3, 2)
	start := time.Now()
	res, err := r.runner(t).Run(t.Context(), db.UpgradeRequest{Owner: r.own, Environment: r.env.ID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Stopped != 2 || res.Live != 0 || res.Failed != 3 || res.Upgraded() != 2 {
		t.Fatalf("%+v", res)
	}
	if took := time.Since(start); took < 250*time.Millisecond || took > 2*time.Second {
		t.Fatalf("answered after %v", took)
	}
	var queued int
	if err := r.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE kind = $1 AND state NOT IN ('cancelled', 'done')`, db.JobEnvironment).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 0 {
		t.Fatalf("%d jobs left that a late worker would run", queued)
	}
	if _, err := r.s.ClaimJobFiltered(t.Context(), "late", time.Minute, db.ClaimFilter{Only: []db.JobKind{db.JobEnvironment}}); err == nil {
		t.Fatal("a late worker found a job")
	}
}

// TestRunManySandboxes: 500 running sandboxes and 100 stopped ones are accepted,
// waited for and counted well inside ten seconds with no node call at all, the jobs
// being withdrawn at the start deadline.
// It has no worker, so it cannot see how fast the pool works the jobs off: that is
// lifecycle's TestUpgradePoolDrainsOneAccount.
func TestRunManySandboxes(t *testing.T) {
	r := newDBRig(t, 500, 100)
	start := time.Now()
	res, err := r.runner(t).Run(t.Context(), db.UpgradeRequest{Owner: r.own, Environment: r.env.ID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Stopped != 100 || res.Failed != 500 {
		t.Fatalf("%+v", res)
	}
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("took %v", took)
	}
	var jobs int
	if err := r.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE kind = $1`, db.JobEnvironment).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs != 500 {
		t.Fatalf("%d jobs for 500 sandboxes", jobs)
	}
}
