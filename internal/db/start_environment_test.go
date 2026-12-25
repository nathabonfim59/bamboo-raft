package db_test

// The environment of a sandbox (migration 00026): pins, revisions, the disk
// record and the setup row. These tests need BBRAFT_TEST_DATABASE_URL and skip
// without it.

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// startFixture is an account with a default environment, a node with room, and
// two more environments: "dev" and the safe "open".
type startFixture struct {
	s               *db.Store
	own             uuid.UUID
	base, dev, open db.EnvironmentVersion
}

// startEnv gives an environment a variable and a secret file named after it.
func startEnv(t *testing.T, s *db.Store, own, env uuid.UUID, name string, safe bool) db.EnvironmentVersion {
	t.Helper()
	v, err := s.ChangeEnvironment(t.Context(), own, env, func(c *environments.Config) error {
		// The comment makes every call a new version, also with the same contents.
		c.EnvContents = "# " + ids.Sandbox() + "\nFROM=" + name + "\n"
		c.SecretFiles = []environments.SecretFile{{Path: "." + name + "/key", Contents: "contents of " + name}}
		c.SafeForThirdParties = safe
		return nil
	})
	if err != nil {
		t.Fatalf("change environment %s: %v", name, err)
	}
	return v
}

func startSetup(t *testing.T) startFixture {
	t.Helper()
	s, own := genStore(t)
	node(t, s, "node-b", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	f := startFixture{s: s, own: own}
	f.base = startEnv(t, s, own, envsBase(t, s, own).ID, "base", false)
	for name, out := range map[string]*db.EnvironmentVersion{"dev": &f.dev, "open": &f.open} {
		env, err := s.CreateEnvironment(t.Context(), own, name)
		if err != nil {
			t.Fatalf("create environment %s: %v", name, err)
		}
		*out = startEnv(t, s, own, env.ID, name, name == "open")
	}
	return f
}

const startWorker = "start-worker"

func startClaim(job db.Job) db.JobClaim {
	return db.JobClaim{JobID: job.ID, Worker: startWorker, Token: job.LeaseToken}
}

// provisioning creates a sandbox and claims its provision job. The queue is oldest
// first, so what sandboxes before it left there is claimed and finished on the way.
func (f startFixture) provisioning(t *testing.T, p db.CreateSandboxParams) (db.Sandbox, db.JobClaim) {
	t.Helper()
	if p.Owner == uuid.Nil() {
		p.Owner = f.own
	}
	sbx := create(t, f.s, p).Sandbox
	for {
		job := phase1ClaimKind(t, f.s, startWorker, db.JobProvision) // fails when none is left
		if job.SandboxID != nil && *job.SandboxID == sbx.ID {
			return sbx, startClaim(job)
		}
		if err := f.s.CompleteJob(t.Context(), job.ID, startWorker, job.LeaseToken); err != nil {
			t.Fatalf("finish another sandbox's job: %v", err)
		}
	}
}

func (f startFixture) reload(t *testing.T, sbx db.Sandbox) db.Sandbox {
	t.Helper()
	out, err := f.s.Sandbox(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatalf("reload sandbox: %v", err)
	}
	return out
}

// apply runs one start of an environment to ready: begin, record and the move,
// with the scrub the plan asks for.
func (f startFixture) apply(t *testing.T, sbx db.Sandbox, claim db.JobClaim) (db.EnvironmentPlan, db.Sandbox) {
	t.Helper()
	plan, err := f.s.BeginEnvironment(t.Context(), claim, sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration)
	if err != nil {
		t.Fatalf("begin environment: %v", err)
	}
	out, err := f.s.RecordEnvironment(t.Context(), claim, sbx.OwnerID, sbx.ID, db.EnvironmentRecord{
		LifecycleGeneration: sbx.LifecycleGeneration, Revision: plan.Revision,
		Delivery: db.EnvDeliveryApplied, Scrubbed: plan.Scrub,
	})
	if err != nil {
		t.Fatalf("record environment: %v", err)
	}
	out, err = f.s.TransitionSandboxJob(t.Context(), claim.JobID, claim.Worker, claim.Token, db.TransitionParams{
		SandboxID: sbx.ID, Owner: sbx.OwnerID, ExpectedVersion: out.Version,
		FromStates: []db.SandboxState{db.StateProvisioned, db.StateReady},
		To:         db.StateReady, DiskScrubbed: plan.Scrub,
	})
	if err != nil {
		t.Fatalf("move to ready: %v", err)
	}
	return plan, out
}

// startPinned fails unless the sandbox has this pin.
func startPinned(t *testing.T, sbx db.Sandbox, version uuid.UUID, noEnv bool) {
	t.Helper()
	var got uuid.UUID
	if sbx.EnvironmentVersionID != nil {
		got = *sbx.EnvironmentVersionID
	}
	if got != version || sbx.NoEnv != noEnv {
		t.Fatalf("pinned to %s noEnv=%v, want %s noEnv=%v", got, sbx.NoEnv, version, noEnv)
	}
}

func TestStartPinOnCreate(t *testing.T) {
	f := startSetup(t)
	cases := []struct {
		name   string
		choice db.EnvironmentChoice
		want   uuid.UUID
		noEnv  bool
		err    error
	}{
		{"default", db.EnvironmentChoice{}, f.base.ID, false, nil},
		{"named", db.EnvironmentChoice{Name: "dev"}, f.dev.ID, false, nil},
		{"noEnv", db.EnvironmentChoice{NoEnv: true}, uuid.Nil(), true, nil},
		{"named and noEnv: noEnv wins", db.EnvironmentChoice{Name: "dev", NoEnv: true}, uuid.Nil(), true, nil},
		{"unknown", db.EnvironmentChoice{Name: "nope"}, uuid.Nil(), false, db.ErrUnknownEnvironment},
		{"unknown and noEnv", db.EnvironmentChoice{Name: "nope", NoEnv: true}, uuid.Nil(), false, db.ErrUnknownEnvironment},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := nodeReserved(t, f.s, "node-a")
			res, err := f.s.CreateSandbox(t.Context(), db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: f.own, NodeID: "node-a", Environment: tc.choice,
				Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("create: %v, want %v", err, tc.err)
			}
			if tc.err != nil {
				if after := nodeReserved(t, f.s, "node-a"); after != before {
					t.Fatalf("a refused create reserved %v", after)
				}
				return
			}
			startPinned(t, res.Sandbox, tc.want, tc.noEnv)
			if d := res.Sandbox.Disk; d.Versions == nil || len(d.Versions) != 0 || d.Foreign {
				t.Fatalf("the record of a new disk: %+v, want recorded and empty", d)
			}
			if res.Sandbox.EnvironmentRevision != 0 || res.Sandbox.EnvDelivery != db.EnvDeliveryVM {
				t.Fatalf("revision %d delivery %s", res.Sandbox.EnvironmentRevision, res.Sandbox.EnvDelivery)
			}
		})
	}
	t.Run("the first create of an account makes base", func(t *testing.T) {
		own := owner(t, f.s)
		sbx := create(t, f.s, db.CreateSandboxParams{Owner: own}).Sandbox
		startPinned(t, sbx, envsBase(t, f.s, own).LatestVersionID, false)
	})
	t.Run("so does the first batch", func(t *testing.T) {
		own := owner(t, f.s)
		ps := make([]db.CreateSandboxParams, 2)
		for i := range ps {
			ps[i] = db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: own, NodeID: "node-a", Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
			}
		}
		res, err := f.s.CreateSandboxes(t.Context(), ps)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range res {
			startPinned(t, r.Sandbox, envsBase(t, f.s, own).LatestVersionID, false)
		}
	})
	t.Run("a deleted environment's name is unknown, and free again", func(t *testing.T) {
		gone, err := f.s.CreateEnvironment(t.Context(), f.own, "gone")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.s.DeleteEnvironment(t.Context(), f.own, gone.ID); err != nil {
			t.Fatal(err)
		}
		p := db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: f.own, NodeID: "node-a", Environment: db.EnvironmentChoice{Name: "gone"},
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		}
		if _, err := f.s.CreateSandbox(t.Context(), p); !errors.Is(err, db.ErrUnknownEnvironment) {
			t.Fatalf("got %v, want ErrUnknownEnvironment", err)
		}
		again, err := f.s.CreateEnvironment(t.Context(), f.own, "gone")
		if err != nil {
			t.Fatal(err)
		}
		startPinned(t, create(t, f.s, p).Sandbox, again.LatestVersionID, false)
	})
	t.Run("another account's name is unknown", func(t *testing.T) {
		_, err := f.s.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: owner(t, f.s), NodeID: "node-a", Environment: db.EnvironmentChoice{Name: "dev"},
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
		})
		if !errors.Is(err, db.ErrUnknownEnvironment) {
			t.Fatalf("got %v, want ErrUnknownEnvironment", err)
		}
	})
}

// stopped stops a ready sandbox.
func (f startFixture) stopped(t *testing.T, sbx db.Sandbox) db.Sandbox {
	t.Helper()
	genExec(t, f.s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sbx.ID)
	out, _ := phase1Stopped(t, f.s, sbx.OwnerID, f.reload(t, sbx))
	return out
}

func TestStartPinOnResume(t *testing.T) {
	f := startSetup(t)
	cases := []struct {
		name   string
		from   db.EnvironmentChoice
		choice db.EnvironmentChoice
		want   func() uuid.UUID
		noEnv  bool
		err    error
	}{
		{"keeps its version", db.EnvironmentChoice{Name: "dev"}, db.EnvironmentChoice{}, func() uuid.UUID { return f.dev.ID }, false, nil},
		{"named", db.EnvironmentChoice{}, db.EnvironmentChoice{Name: "dev"}, func() uuid.UUID { return startLatest(t, f, "dev") }, false, nil},
		{"into noEnv", db.EnvironmentChoice{}, db.EnvironmentChoice{NoEnv: true}, uuid.Nil, true, nil},
		{"noEnv stays", db.EnvironmentChoice{NoEnv: true}, db.EnvironmentChoice{}, uuid.Nil, true, nil},
		{"noEnv cannot be left by a name", db.EnvironmentChoice{NoEnv: true}, db.EnvironmentChoice{Name: "dev"}, uuid.Nil, true, nil},
		{"unknown", db.EnvironmentChoice{}, db.EnvironmentChoice{Name: "nope"}, uuid.Nil, false, db.ErrUnknownEnvironment},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sbx := create(t, f.s, db.CreateSandboxParams{
				Owner: f.own, Environment: tc.from, Env: map[string]string{"OWN": "1"},
			}).Sandbox
			sbx = f.stopped(t, sbx)
			// A newer version of dev: a kept pin does not move, a named one does.
			startEnv(t, f.s, f.own, f.dev.EnvironmentID, "dev", false)
			got, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: f.own, SandboxID: sbx.ID, Environment: tc.choice})
			if !errors.Is(err, tc.err) {
				t.Fatalf("resume: %v, want %v", err, tc.err)
			}
			if tc.err != nil {
				if after := f.reload(t, sbx); after.State != db.StateArchived || after.Version != sbx.Version {
					t.Fatalf("a refused resume wrote: %v", after)
				}
				return
			}
			startPinned(t, got.Sandbox, tc.want(), tc.noEnv)
			env, err := f.s.DecryptSandboxEnvForNode(t.Context(), f.own, sbx.ID)
			if err != nil {
				t.Fatal(err)
			}
			entered := tc.noEnv && !tc.from.NoEnv
			if kept := env["OWN"] == "1"; kept == entered {
				t.Fatalf("per-sandbox env kept=%v after entering noEnv=%v", kept, entered)
			}
		})
	}
}

// startLatest is the latest version of a named environment.
func startLatest(t *testing.T, f startFixture, name string) uuid.UUID {
	t.Helper()
	env, err := f.s.EnvironmentByName(t.Context(), f.own, name)
	if err != nil {
		t.Fatal(err)
	}
	return env.LatestVersionID
}

// TestStartPinUnpinned: a sandbox from before the migration has no pin, and a
// resume gives it none unless it names one.
func TestStartPinUnpinned(t *testing.T) {
	f := startSetup(t)
	for name, want := range map[string]uuid.UUID{"": uuid.Nil(), "dev": f.dev.ID} {
		t.Run("named "+name, func(t *testing.T) {
			sbx := create(t, f.s, db.CreateSandboxParams{Owner: f.own}).Sandbox
			genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = NULL, disk_env_versions = NULL WHERE id = $1`, sbx.ID)
			f.stopped(t, sbx)
			got, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{
				Owner: f.own, SandboxID: sbx.ID, Environment: db.EnvironmentChoice{Name: name},
			})
			if err != nil {
				t.Fatal(err)
			}
			startPinned(t, got.Sandbox, want, false)
			claim := startClaim(phase1ClaimKind(t, f.s, startWorker, db.JobResume))
			plan, _ := f.apply(t, got.Sandbox, claim)
			if plan.Scrub {
				t.Fatal("a disk of the same account without a record was scrubbed")
			}
		})
	}
}

func TestStartPinOnFork(t *testing.T) {
	f := startSetup(t)
	cases := []struct {
		name   string
		source db.EnvironmentChoice
		choice db.EnvironmentChoice
		want   uuid.UUID
		noEnv  bool
		env    bool // the source's per-sandbox env is inherited
		err    error
	}{
		{"inherits", db.EnvironmentChoice{Name: "dev"}, db.EnvironmentChoice{}, f.dev.ID, false, true, nil},
		{"named", db.EnvironmentChoice{}, db.EnvironmentChoice{Name: "dev"}, f.dev.ID, false, true, nil},
		{"into noEnv", db.EnvironmentChoice{}, db.EnvironmentChoice{NoEnv: true}, uuid.Nil(), true, false, nil},
		{"of a noEnv source", db.EnvironmentChoice{NoEnv: true}, db.EnvironmentChoice{}, uuid.Nil(), true, true, nil},
		{"of a noEnv source, named", db.EnvironmentChoice{NoEnv: true}, db.EnvironmentChoice{Name: "dev"}, uuid.Nil(), true, true, nil},
		{"unknown", db.EnvironmentChoice{}, db.EnvironmentChoice{Name: "nope"}, uuid.Nil(), false, false, db.ErrUnknownEnvironment},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := create(t, f.s, db.CreateSandboxParams{
				Owner: f.own, Environment: tc.source, Env: map[string]string{"OWN": "1"},
			}).Sandbox
			genExec(t, f.s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, source.ID)
			p := forkAdmitParams(f.own, source.ID)
			p.IdempotencyKey, p.RequestSHA256, p.Environment = "", nil, tc.choice
			res, err := f.s.AdmitFork(t.Context(), p)
			if !errors.Is(err, tc.err) {
				t.Fatalf("fork: %v, want %v", err, tc.err)
			}
			if tc.err != nil {
				return
			}
			startPinned(t, res.Sandbox, tc.want, tc.noEnv)
			env, err := f.s.DecryptSandboxEnvForNode(t.Context(), f.own, res.Sandbox.ID)
			if err != nil || (env["OWN"] == "1") != tc.env {
				t.Fatalf("inherited env %v (%v), want %v", env["OWN"] == "1", err, tc.env)
			}
		})
	}
}

// TestStartNoEnvIsOneWay: the database itself refuses to leave noEnv, to lower a
// revision, and to pin a noEnv sandbox or another account's version.
func TestStartNoEnvIsOneWay(t *testing.T) {
	f := startSetup(t)
	noEnv := create(t, f.s, db.CreateSandboxParams{Owner: f.own, Environment: db.EnvironmentChoice{NoEnv: true}}).Sandbox
	plain := create(t, f.s, db.CreateSandboxParams{Owner: f.own}).Sandbox
	foreign := create(t, f.s, db.CreateSandboxParams{Owner: owner(t, f.s)}).Sandbox
	genExec(t, f.s, `UPDATE sandboxes SET environment_revision = 5 WHERE id = $1`, plain.ID)
	for name, stmt := range map[string]struct {
		sql string
		arg any
		id  string
	}{
		"leave noEnv":               {`UPDATE sandboxes SET no_env = $2 WHERE id = $1`, false, noEnv.ID},
		"pin a noEnv sandbox":       {`UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, f.dev.ID, noEnv.ID},
		"lower a revision":          {`UPDATE sandboxes SET environment_revision = $2 WHERE id = $1`, 4, plain.ID},
		"another account's version": {`UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`, f.dev.ID, foreign.ID},
		"unknown delivery":          {`UPDATE sandboxes SET env_delivery = $2 WHERE id = $1`, "other", plain.ID},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := f.s.Pool().Exec(t.Context(), stmt.sql, stmt.id, stmt.arg); err == nil {
				t.Fatal("the database accepted it")
			}
		})
	}
}

// TestStartBeginEnvironment: the contents of a plan, its order, and what it
// writes before the call.
func TestStartBeginEnvironment(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{
		Environment: db.EnvironmentChoice{Name: "dev"}, Env: map[string]string{"OWN": "1", "FROM": "sandbox"},
	})
	plan, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Revision != 1 || plan.Scrub || len(plan.ScrubPaths) != 0 || !plan.GitCredentials {
		t.Fatalf("plan %v", plan)
	}
	if want := map[string]string{"OWN": "1", "FROM": "sandbox"}; !maps.Equal(plan.Env, want) {
		t.Fatalf("the per-sandbox env is not over the environment's: %d variables", len(plan.Env))
	}
	if len(plan.Files) != 1 || plan.Files[0].Path != ".dev/key" {
		t.Fatalf("plan files %v", plan)
	}
	after := f.reload(t, sbx)
	if after.EnvironmentRevision != 1 || !slices.Equal(after.Disk.Versions, []uuid.UUID{f.dev.ID}) {
		t.Fatalf("revision %d, record %v", after.EnvironmentRevision, after.Disk)
	}
	if after.Version != sbx.Version || after.State != db.StateProvisioning {
		t.Fatalf("a begin changed version %d to %d or the state to %s", sbx.Version, after.Version, after.State)
	}
	setup, err := f.s.SandboxSetup(t.Context(), f.own, sbx.ID)
	if err != nil || setup.Step != db.SetupApplying || setup.EnvironmentInForce(0) {
		t.Fatalf("setup %+v, %v", setup, err)
	}
	// A repeat never uses a number twice.
	again, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
	if err != nil || again.Revision != 2 {
		t.Fatalf("second begin: %v %v", again, err)
	}
}

// TestStartEnvironmentFences: neither transaction writes for a worker that lost
// its claim, another boot, a stop, a deleted or another account's sandbox.
func TestStartEnvironmentFences(t *testing.T) {
	cases := []struct {
		name   string
		change func(t *testing.T, f startFixture, sbx db.Sandbox, claim *db.JobClaim, own *uuid.UUID)
		want   error
	}{
		{"claim expired", func(t *testing.T, f startFixture, _ db.Sandbox, c *db.JobClaim, _ *uuid.UUID) {
			genExec(t, f.s, `UPDATE jobs SET leased_until = now() - interval '1 second' WHERE id = $1`, c.JobID)
		}, db.ErrJobNotLeased},
		{"claim taken over", func(_ *testing.T, _ startFixture, _ db.Sandbox, c *db.JobClaim, _ *uuid.UUID) {
			c.Token = uuid.NewV7()
		}, db.ErrJobNotLeased},
		{"another account", func(t *testing.T, f startFixture, _ db.Sandbox, _ *db.JobClaim, own *uuid.UUID) {
			*own = owner(t, f.s)
		}, db.ErrJobNotLeased},
		{"a newer boot", func(t *testing.T, f startFixture, sbx db.Sandbox, _ *db.JobClaim, _ *uuid.UUID) {
			genExec(t, f.s, `UPDATE sandboxes SET lifecycle_generation = 1 WHERE id = $1`, sbx.ID)
		}, db.ErrConflict},
		{"a stop", func(t *testing.T, f startFixture, sbx db.Sandbox, _ *db.JobClaim, _ *uuid.UUID) {
			genExec(t, f.s, `UPDATE sandboxes SET state = 'archiving' WHERE id = $1`, sbx.ID)
		}, db.ErrConflict},
		{"deleted", func(t *testing.T, f startFixture, sbx db.Sandbox, _ *db.JobClaim, _ *uuid.UUID) {
			genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sbx.ID)
		}, db.ErrNotFound},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := startSetup(t)
			sbx, claim := f.provisioning(t, db.CreateSandboxParams{})
			plan, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
			if err != nil {
				t.Fatal(err)
			}
			own := f.own
			tc.change(t, f, sbx, &claim, &own)
			if _, err := f.s.BeginEnvironment(t.Context(), claim, own, sbx.ID, 0); !errors.Is(err, tc.want) {
				t.Errorf("begin: %v, want %v", err, tc.want)
			}
			if _, err := f.s.RecordEnvironment(t.Context(), claim, own, sbx.ID, db.EnvironmentRecord{
				Revision: plan.Revision, Delivery: db.EnvDeliveryApplied, Scrubbed: true,
			}); !errors.Is(err, tc.want) {
				t.Errorf("record: %v, want %v", err, tc.want)
			}
			if err := f.s.CheckOpenIngress(t.Context(), claim, f.own, sbx.ID, 0, plan.Revision); !errors.Is(err, tc.want) && own == f.own {
				t.Errorf("check open: %v, want %v", err, tc.want)
			}
			if n := count(t, f.s, `SELECT environment_revision FROM sandboxes WHERE id = $1`, sbx.ID); n != 1 {
				t.Errorf("a refused begin left revision %d", n)
			}
			if n := count(t, f.s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND env_delivery = 'applied'`, sbx.ID); n != 0 {
				t.Error("a refused record was stored")
			}
		})
	}
}

// TestStartRecordEnvironment: the start moves to provisioned once, with its
// event, and an answer of an older revision is not recorded.
func TestStartRecordEnvironment(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{})
	first, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	second, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	record := db.EnvironmentRecord{
		Revision: first.Revision, Delivery: db.EnvDeliveryApplied,
		Results: []db.SetupResult{{Path: ".base/key", Reason: "exists"}},
	}
	if _, err := f.s.RecordEnvironment(t.Context(), claim, f.own, sbx.ID, record); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("an older revision: %v, want ErrConflict", err)
	}
	record.Revision = second.Revision
	for i := range 2 { // the second as after a crash between the commit and the answer
		out, err := f.s.RecordEnvironment(t.Context(), claim, f.own, sbx.ID, record)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if out.State != db.StateProvisioned || out.EnvDelivery != db.EnvDeliveryApplied || out.Version != sbx.Version+1 {
			t.Fatalf("record %d: state %s delivery %s version %d", i, out.State, out.EnvDelivery, out.Version)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'state.provisioned'
		AND data->>'previousState' = 'provisioning'`, sbx.ID); n != 1 {
		t.Fatalf("%d provisioned events, want 1", n)
	}
	setup, err := f.s.SandboxSetup(t.Context(), f.own, sbx.ID)
	if err != nil || !setup.EnvironmentInForce(0) || !slices.Equal(setup.Results, record.Results) {
		t.Fatalf("setup %+v, %v", setup, err)
	}
	if err := f.s.CheckOpenIngress(t.Context(), claim, f.own, sbx.ID, 0, second.Revision); err != nil {
		t.Fatalf("check open: %v", err)
	}
	if err := f.s.CheckOpenIngress(t.Context(), claim, f.own, sbx.ID, 0, first.Revision); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("check open at an older revision: %v, want ErrConflict", err)
	}
}

// TestStartScrubRule: a disk is scrubbed exactly when something of another
// environment or account may be on it, and the record afterwards says what is.
func TestStartScrubRule(t *testing.T) {
	f := startSetup(t)
	gone := uuid.NewV7()
	newerDev := startEnv(t, f.s, f.own, f.dev.EnvironmentID, "dev", false)
	safeDev := startEnv(t, f.s, f.own, f.dev.EnvironmentID, "dev", true)
	var zero uuid.UUID
	cases := []struct {
		name     string
		pin      uuid.UUID // zero: none
		noEnv    bool
		versions []uuid.UUID
		foreign  bool
		scrub    bool
		paths    []string
		missing  int
		after    []uuid.UUID
	}{
		{name: "fresh disk", pin: f.dev.ID, versions: []uuid.UUID{}, after: []uuid.UUID{f.dev.ID}},
		{name: "same version", pin: f.dev.ID, versions: []uuid.UUID{f.dev.ID}, after: []uuid.UUID{f.dev.ID}},
		{name: "newer version of the same", pin: newerDev.ID, versions: []uuid.UUID{f.dev.ID}, after: []uuid.UUID{f.dev.ID, newerDev.ID}},
		{name: "same account, not recorded", pin: f.dev.ID, after: []uuid.UUID{f.dev.ID}},
		{name: "another environment", pin: f.dev.ID, versions: []uuid.UUID{f.base.ID}, scrub: true, paths: []string{".base/key"}, after: []uuid.UUID{f.dev.ID}},
		{name: "one of several is another", pin: f.dev.ID, versions: []uuid.UUID{f.dev.ID, f.base.ID}, scrub: true, paths: []string{".base/key", ".dev/key"}, after: []uuid.UUID{f.dev.ID}},
		{name: "safe now, secrets before", pin: safeDev.ID, versions: []uuid.UUID{f.dev.ID}, scrub: true, paths: []string{".dev/key"}, after: []uuid.UUID{safeDev.ID}},
		{name: "secrets now, safe before", pin: f.dev.ID, versions: []uuid.UUID{safeDev.ID}, after: []uuid.UUID{safeDev.ID, f.dev.ID}},
		{name: "a version that is gone", pin: f.dev.ID, versions: []uuid.UUID{gone, f.dev.ID}, scrub: true, paths: []string{".dev/key"}, missing: 1, after: []uuid.UUID{f.dev.ID}},
		{name: "foreign, not recorded", pin: f.dev.ID, foreign: true, scrub: true, after: []uuid.UUID{f.dev.ID}},
		{name: "foreign, its versions gone", pin: f.dev.ID, versions: []uuid.UUID{gone}, foreign: true, scrub: true, missing: 1, after: []uuid.UUID{f.dev.ID}},
		{name: "foreign, same version", pin: f.dev.ID, versions: []uuid.UUID{f.dev.ID}, foreign: true, scrub: true, paths: []string{".dev/key"}, after: []uuid.UUID{f.dev.ID}},
		{name: "noEnv, fresh disk", noEnv: true, versions: []uuid.UUID{}, after: []uuid.UUID{}},
		{name: "noEnv, not recorded", noEnv: true, scrub: true, after: []uuid.UUID{}},
		{name: "noEnv after an environment", noEnv: true, versions: []uuid.UUID{f.base.ID}, scrub: true, paths: []string{".base/key"}, after: []uuid.UUID{}},
		{name: "unpinned", versions: nil, after: nil},
		{name: "unpinned and foreign", foreign: true, scrub: true, after: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sbx, claim := f.provisioning(t, db.CreateSandboxParams{Environment: db.EnvironmentChoice{NoEnv: tc.noEnv}})
			var pin any
			if tc.pin != zero {
				pin = tc.pin
			}
			var versions []string
			if tc.versions != nil {
				versions = make([]string, 0, len(tc.versions))
				for _, v := range tc.versions {
					versions = append(versions, v.String())
				}
			}
			genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = $2, disk_env_versions = $3::text[]::uuid[], disk_foreign = $4
				WHERE id = $1`, sbx.ID, pin, versions, tc.foreign)
			plan, out := f.apply(t, f.reload(t, sbx), claim)
			if plan.Scrub != tc.scrub || !slices.Equal(plan.ScrubPaths, tc.paths) || plan.MissingVersions != tc.missing {
				t.Fatalf("plan %v, want scrub=%v %d paths %d missing", plan, tc.scrub, len(tc.paths), tc.missing)
			}
			if out.Disk.Foreign || !slices.Equal(out.Disk.Versions, tc.after) || (out.Disk.Versions == nil) != (tc.after == nil) {
				t.Fatalf("record after: %+v, want %v", out.Disk, tc.after)
			}
			// The next start of the same has nothing left to remove.
			if again, _ := f.apply(t, out, claim); again.Scrub {
				t.Fatal("scrubbed again without a reason")
			}
		})
	}
}

// TestStartNeedsEnvironment: only what an environment really passes, or a scrub,
// ties a sandbox to nodes with the feature.
func TestStartNeedsEnvironment(t *testing.T) {
	f := startSetup(t)
	version := func(change func(*environments.Config)) uuid.UUID {
		env, err := f.s.CreateEnvironment(t.Context(), f.own, "e-"+uuid.NewV7().String())
		if err != nil {
			t.Fatal(err)
		}
		v, err := f.s.ChangeEnvironment(t.Context(), f.own, env.ID, func(c *environments.Config) error {
			change(c)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return v.ID
	}
	vars := func(c *environments.Config) { c.EnvContents = "A=1\n" }
	cases := []struct {
		name       string
		version    uuid.UUID
		foreign    bool
		want       bool
		credential bool // the answer once the account has a git credential
	}{
		{"nothing in it", version(func(c *environments.Config) { c.PassSecrets = true }), false, false, true},
		{"variables", version(vars), false, true, true},
		{"a secret file", version(func(c *environments.Config) {
			c.SecretFiles = []environments.SecretFile{{Path: "k", Contents: "v"}}
		}), false, true, true},
		{"secrets not passed, no git", version(func(c *environments.Config) {
			vars(c)
			c.PassSecrets, c.PassGithub = false, false
		}), false, false, false},
		{"safe for third parties", version(func(c *environments.Config) {
			vars(c)
			c.SafeForThirdParties = true
		}), false, false, false},
		{"no environment", uuid.Nil(), false, false, false},
		{"no environment, but a scrub", uuid.Nil(), true, true, true},
	}
	check := func(credential bool) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				sbx := create(t, f.s, db.CreateSandboxParams{Owner: f.own}).Sandbox
				var pin any
				if tc.version != uuid.Nil() {
					pin = tc.version
				}
				genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = $2, disk_foreign = $3 WHERE id = $1`, sbx.ID, pin, tc.foreign)
				want := tc.want
				if credential {
					want = tc.credential
				}
				if got, err := f.s.SandboxNeedsEnvironment(t.Context(), f.own, sbx.ID); err != nil || got != want {
					t.Fatalf("needs the feature: %v (%v), want %v with credential=%v", got, err, want, credential)
				}
			})
		}
	}
	check(false)
	genExec(t, f.s, `INSERT INTO git_credentials (id, owner_id, host, username, token_sealed)
		VALUES ($1, $2, 'git.example.com', 'user', decode(repeat('00', 28), 'hex'))`, uuid.NewV7(), f.own)
	check(true)
}

// TestStartFailedScrubStays: until the sandbox is ready, every later attempt asks
// for the scrub again, with the paths of both environments. Also after one that
// was recorded: the VM can have been made again from its source since.
func TestStartFailedScrubStays(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "dev"}})
	genExec(t, f.s, `UPDATE sandboxes SET disk_env_versions = ARRAY[$2::uuid], disk_foreign = true WHERE id = $1`, sbx.ID, f.base.ID)
	for i := range 3 {
		plan, err := f.s.BeginEnvironment(t.Context(), claim, f.own, sbx.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		if !plan.Scrub || !slices.Contains(plan.ScrubPaths, ".base/key") {
			t.Fatalf("attempt %d: %v", i, plan)
		}
		if _, err := f.s.RecordEnvironment(t.Context(), claim, f.own, sbx.ID, db.EnvironmentRecord{
			Revision: plan.Revision, Delivery: db.EnvDeliveryApplied, Scrubbed: i > 0,
		}); err != nil {
			t.Fatal(err)
		}
		if d := f.reload(t, sbx).Disk; !d.Foreign || !slices.Equal(d.Versions, []uuid.UUID{f.base.ID, f.dev.ID}) {
			t.Fatalf("attempt %d: record %+v", i, d)
		}
	}
}

// TestStartRestoresCarryTheRecord: what a generation was cut under comes back
// with it on every path that restores one, also when the sandbox has moved on.
func TestStartRestoresCarryTheRecord(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{}) // base
	_, sbx = f.apply(t, sbx, claim)
	genExec(t, f.s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sbx.ID)
	gen := genComplete(t, f.s, f.own, sbx.ID, time.Now())
	if n := count(t, f.s, `SELECT count(*) FROM snapshots WHERE id = $1 AND environment_version_id = $2 AND NOT no_env
		AND disk_env_versions = ARRAY[$2::uuid] AND NOT disk_foreign`, gen.ID, f.base.ID); n != 1 {
		t.Fatal("the generation does not carry the disk record")
	}

	t.Run("create from it", func(t *testing.T) {
		got := create(t, f.s, db.CreateSandboxParams{
			Owner: f.own, FromManifest: gen.ManifestKey, SourceGenerationID: &gen.ID,
			Environment: db.EnvironmentChoice{Name: "dev"},
		}).Sandbox
		startPinned(t, got, f.dev.ID, false)
		if got.Disk.Foreign || !slices.Equal(got.Disk.Versions, []uuid.UUID{f.base.ID}) {
			t.Fatalf("record %+v", got.Disk)
		}
	})
	t.Run("fork", func(t *testing.T) {
		p := forkAdmitParams(f.own, sbx.ID)
		p.Environment = db.EnvironmentChoice{Name: "dev"}
		res, err := f.s.AdmitFork(t.Context(), p)
		if err != nil {
			t.Fatal(err)
		}
		job := phase1ClaimKind(t, f.s, "fork-worker", db.JobFork)
		if _, err := f.s.StartFork(t.Context(), job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
			ForkID: res.Sandbox.ID, Owner: f.own, SourceID: sbx.ID, NodeID: "node-a", GenerationID: gen.ID,
		}); err != nil {
			t.Fatal(err)
		}
		got := f.reload(t, res.Sandbox)
		startPinned(t, got, f.dev.ID, false)
		if got.Disk.Foreign || !slices.Equal(got.Disk.Versions, []uuid.UUID{f.base.ID}) {
			t.Fatalf("record %+v", got.Disk)
		}
	})
	t.Run("fork of a source that became noEnv meanwhile", func(t *testing.T) {
		p := forkAdmitParams(f.own, sbx.ID)
		p.IdempotencyKey, p.RequestSHA256 = "", nil
		res, err := f.s.AdmitFork(t.Context(), p)
		if err != nil {
			t.Fatal(err)
		}
		noEnvGen := genComplete(t, f.s, f.own, sbx.ID, time.Now())
		genExec(t, f.s, `UPDATE snapshots SET no_env = true, environment_version_id = NULL WHERE id = $1`, noEnvGen.ID)
		job := phase1ClaimKind(t, f.s, "fork-worker", db.JobFork)
		if _, err := f.s.StartFork(t.Context(), job.ID, "fork-worker", job.LeaseToken, db.StartForkParams{
			ForkID: res.Sandbox.ID, Owner: f.own, SourceID: sbx.ID, NodeID: "node-a", GenerationID: noEnvGen.ID,
		}); err != nil {
			t.Fatal(err)
		}
		startPinned(t, f.reload(t, res.Sandbox), uuid.Nil(), true)
	})
	t.Run("resume elsewhere", func(t *testing.T) {
		// The kept disk was used under dev since; the restored one was not.
		genExec(t, f.s, `UPDATE sandboxes SET disk_env_versions = ARRAY[$2::uuid, $3::uuid] WHERE id = $1`, sbx.ID, f.base.ID, f.dev.ID)
		f.stopped(t, sbx)
		got, err := f.s.AcceptSandboxResumeElsewhere(t.Context(), db.ResumeElsewhereParams{
			ResumeParams: db.ResumeParams{Owner: f.own, SandboxID: sbx.ID, Environment: db.EnvironmentChoice{Name: "dev"}},
			ToNode:       "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
		})
		if err != nil {
			t.Fatal(err)
		}
		startPinned(t, got.Sandbox, f.dev.ID, false)
		if d := got.Sandbox.Disk; d.Foreign || !slices.Equal(d.Versions, []uuid.UUID{f.base.ID}) {
			t.Fatalf("record %+v, want the generation's", d)
		}
		if !got.Sandbox.HydrationPending || got.Sandbox.DiskNodeID != nil {
			t.Fatal("the restore state was lost")
		}
	})
}

// TestStartMovesWithTheGenerationsRecord: the sandbox was scrubbed after its last
// generation, so its record is smaller than that of the disk it gets when its node
// is lost. The moved one has the secrets again and its start removes them again.
func TestStartMovesWithTheGenerationsRecord(t *testing.T) {
	f := startSetup(t)
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{}) // base passes secrets
	_, sbx = f.apply(t, sbx, claim)
	gen := genComplete(t, f.s, f.own, sbx.ID, time.Now())

	f.stopped(t, sbx)
	acc, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{
		Owner: f.own, SandboxID: sbx.ID, Environment: db.EnvironmentChoice{Name: "open"},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, sbx := f.apply(t, acc.Sandbox, startClaim(phase1ClaimKind(t, f.s, startWorker, db.JobResume)))
	if !plan.Scrub || !slices.Equal(sbx.Disk.Versions, []uuid.UUID{f.open.ID}) {
		t.Fatalf("before the loss: plan %v, record %+v, want a scrub and only open", plan, sbx.Disk)
	}
	if needs, err := f.s.SandboxNeedsEnvironment(t.Context(), f.own, sbx.ID); err != nil || needs {
		t.Fatalf("the scrubbed sandbox needs the feature: %v, %v", needs, err)
	}

	nlDownFor(t, f.s, "node-a", time.Hour)
	moved, _, err := f.s.MoveLostSandbox(t.Context(), db.NodeLossParams{
		Owner: f.own, SandboxID: sbx.ID, LostNode: "node-a", LostBefore: time.Now().Add(-time.Minute), Version: sbx.Version,
	}, db.NodeLossMove{ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey})
	if err != nil {
		t.Fatal(err)
	}
	startPinned(t, moved, f.open.ID, false)
	if d := moved.Disk; d.Foreign || !slices.Equal(d.Versions, []uuid.UUID{f.base.ID}) {
		t.Fatalf("record %+v, want the generation's", d)
	}
	if needs, err := f.s.SandboxNeedsEnvironment(t.Context(), f.own, sbx.ID); err != nil || !needs {
		t.Fatalf("the moved sandbox needs the feature: %v, %v, want a scrub", needs, err)
	}
	plan, moved = f.apply(t, moved, startClaim(phase1ClaimKind(t, f.s, startWorker, db.JobResume)))
	if !plan.Scrub || !slices.Equal(plan.ScrubPaths, []string{".base/key"}) {
		t.Fatalf("plan %v, want a scrub of base's file", plan)
	}
	if !slices.Equal(moved.Disk.Versions, []uuid.UUID{f.open.ID}) {
		t.Fatalf("record after the scrub %+v", moved.Disk)
	}
}

// TestStartSavedCopyJoinsTheRecord: a node-local save records the disk when it
// is accepted and when it completes.
func TestStartSavedCopyJoinsTheRecord(t *testing.T) {
	f := startSetup(t)
	sbx := snapshotReadySource(t, f.s, f.own, "node-a")
	genExec(t, f.s, `UPDATE sandboxes SET disk_env_versions = ARRAY[$2::uuid] WHERE id = $1`, sbx.ID, f.base.ID)
	snap := snapshotAcceptSave(t, f.s, f.own, sbx.ID, "web")
	genExec(t, f.s, `UPDATE sandboxes SET disk_env_versions = ARRAY[$2::uuid] WHERE id = $1`, sbx.ID, f.dev.ID)
	snap = snapshotCompleteSave(t, f.s, snap, 4096)
	if n := count(t, f.s, `SELECT count(*) FROM saved_snapshots WHERE id = $1 AND no_env = false
		AND disk_env_versions = ARRAY[$2::uuid, $3::uuid]`, snap.ID, f.base.ID, f.dev.ID); n != 1 {
		t.Fatal("the saved copy does not carry both versions")
	}
	source, err := f.s.SnapshotRestoreSource(t.Context(), f.own, "web")
	if err != nil {
		t.Fatal(err)
	}
	got := create(t, f.s, db.CreateSandboxParams{
		Owner: f.own, Restore: &source, Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 100},
	}).Sandbox
	if got.Disk.Foreign || !slices.Equal(got.Disk.Versions, []uuid.UUID{f.base.ID, f.dev.ID}) {
		t.Fatalf("record %+v", got.Disk)
	}
}

// TestStartShareCode: a copy of another account gets the new owner's default
// environment, none of the source's env, and a scrub of the source's paths; a
// copy of a noEnv sandbox is noEnv.
func TestStartShareCode(t *testing.T) {
	for _, noEnv := range []bool{false, true} {
		t.Run(map[bool]string{false: "with an environment", true: "noEnv"}[noEnv], func(t *testing.T) {
			f := startSetup(t)
			sbx, snap, gen := shareGenerationSnapshot(t, f.s, f.own)
			genExec(t, f.s, `UPDATE snapshots SET disk_env_versions = ARRAY[$2::uuid],
				no_env = $3, environment_version_id = CASE WHEN $3 THEN NULL ELSE $2::uuid END WHERE id = $1`, gen.ID, f.dev.ID, noEnv)
			_, code, err := f.s.CreateSnapshotShare(t.Context(), f.own, snap.Name)
			if err != nil {
				t.Fatal(err)
			}
			source, err := f.s.SnapshotShareSource(t.Context(), code)
			if err != nil {
				t.Fatal(err)
			}
			other := owner(t, f.s)
			got, claim := f.provisioning(t, db.CreateSandboxParams{
				Owner: other, FromManifest: source.ManifestKey, SourceGenerationID: source.GenerationID,
				ShareID: source.ShareID, Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 100},
			})
			if !got.Disk.Foreign || !slices.Equal(got.Disk.Versions, []uuid.UUID{f.dev.ID}) {
				t.Fatalf("record %+v", got.Disk)
			}
			want := uuid.Nil()
			if !noEnv {
				want = envsBase(t, f.s, other).LatestVersionID
			}
			startPinned(t, got, want, noEnv)
			plan, out := f.apply(t, got, claim)
			if !plan.Scrub || !slices.Equal(plan.ScrubPaths, []string{".dev/key"}) {
				t.Fatalf("plan %v", plan)
			}
			if len(plan.Env) != 0 || len(plan.Files) != 0 {
				t.Fatalf("the copy gets something of the source: %v", plan)
			}
			if out.Disk.Foreign || slices.Contains(out.Disk.Versions, f.dev.ID) {
				t.Fatalf("record after the scrub %+v", out.Disk)
			}
			if sbx.OwnerID == other {
				t.Fatal("the fixture did not cross accounts")
			}
		})
	}
}

// TestStartMergedLimits: the environment's variables and the per-sandbox ones
// are each valid, but together exactly at a limit is accepted and one over is
// refused at every admission, with nothing written. One variable alone cannot
// pass its limit by the merge.
func TestStartMergedLimits(t *testing.T) {
	var many, large strings.Builder
	for i := range environments.MaxVariables - 1 {
		many.WriteString("V" + strings.Repeat("x", i%7) + "_" + uuidName(i) + "=1\n")
	}
	const variables = environments.MaxVariablesBytes / environments.MaxVariableBytes
	for i := range variables {
		name := "V" + uuidName(i)
		large.WriteString(name + "=" + strings.Repeat("x", environments.MaxVariableBytes-len(name)) + "\n")
	}
	rest := environments.MaxVariablesBytes - variables*environments.MaxVariableBytes
	for _, tc := range []struct {
		name, contents string
		at, over       map[string]string
	}{
		{"number of variables", many.String(), map[string]string{"OWN": "1"}, map[string]string{"OWN": "1", "OWN2": "1"}},
		{"bytes of all variables", large.String(),
			map[string]string{"R": strings.Repeat("r", rest-1)}, map[string]string{"R": strings.Repeat("r", rest)}},
	} {
		t.Run(tc.name, func(t *testing.T) { startMergedLimit(t, tc.contents, tc.at, tc.over) })
	}
}

// startMergedLimit admits a create, a resume and a fork into an environment with
// these contents, with the per-sandbox env that just fits and the one that does
// not.
func startMergedLimit(t *testing.T, contents string, at, over map[string]string) {
	t.Helper()
	f := startSetup(t)
	ctx := t.Context()
	if _, err := f.s.ChangeEnvironment(ctx, f.own, f.dev.EnvironmentID, func(c *environments.Config) error {
		c.EnvContents = contents
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	dev := db.EnvironmentChoice{Name: "dev"}
	reserve := db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10}
	refused := func(t *testing.T, err error) {
		t.Helper()
		ve, ok := errors.AsType[*environments.ValidationError](err)
		if !ok || ve.Field != "env" {
			t.Fatalf("got %v, want a ValidationError on env", err)
		}
	}
	t.Run("create", func(t *testing.T) {
		create(t, f.s, db.CreateSandboxParams{Owner: f.own, Environment: dev, Env: at})
		before := count(t, f.s, `SELECT count(*) FROM sandboxes`)
		_, err := f.s.CreateSandbox(ctx, db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: f.own, NodeID: "node-a", Reserve: reserve, Environment: dev, Env: over,
		})
		refused(t, err)
		if n := count(t, f.s, `SELECT count(*) FROM sandboxes`); n != before {
			t.Fatal("a refused create left a row")
		}
	})
	t.Run("resume", func(t *testing.T) {
		for name, env := range map[string]map[string]string{"at": at, "over": over} {
			sbx := f.stopped(t, create(t, f.s, db.CreateSandboxParams{Owner: f.own, Env: env}).Sandbox)
			// Under base the env fits; the named environment is what breaks it.
			_, err := f.s.AcceptSandboxResume(ctx, db.ResumeParams{Owner: f.own, SandboxID: sbx.ID, Environment: dev})
			if name == "at" {
				if err != nil {
					t.Fatalf("at the limit: %v", err)
				}
				continue
			}
			refused(t, err)
			if got := f.reload(t, sbx); got.State != db.StateArchived {
				t.Fatalf("a refused resume left %s", got.State)
			}
		}
	})
	t.Run("fork", func(t *testing.T) {
		for name, env := range map[string]map[string]string{"at": at, "over": over} {
			source := create(t, f.s, db.CreateSandboxParams{Owner: f.own, Env: env}).Sandbox
			genExec(t, f.s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, source.ID)
			p := forkAdmitParams(f.own, source.ID)
			p.IdempotencyKey, p.RequestSHA256, p.Environment = "", nil, dev
			_, err := f.s.AdmitFork(ctx, p)
			if name == "at" {
				if err != nil {
					t.Fatalf("at the limit: %v", err)
				}
				continue
			}
			refused(t, err)
		}
	})
}

// uuidName is a distinct variable-name suffix for i.
func uuidName(i int) string {
	const digits = "ABCDEFGHIJ"
	out := []byte{}
	for {
		out = append(out, digits[i%10])
		if i /= 10; i == 0 {
			return string(out)
		}
	}
}

// TestStartReads: what the API, the old-guest path and the git route read.
func TestStartReads(t *testing.T) {
	f := startSetup(t)
	ctx := t.Context()
	dev, claim := f.provisioning(t, db.CreateSandboxParams{
		Environment: db.EnvironmentChoice{Name: "dev"}, Env: map[string]string{"OWN": "1"},
	})
	if env, err := f.s.SandboxCallEnv(ctx, f.own, dev.ID); err != nil || env != nil {
		t.Fatalf("call env of a sandbox that does not need it: %d variables, %v", len(env), err)
	}
	if _, err := f.s.RecordEnvironment(ctx, claim, f.own, dev.ID, db.EnvironmentRecord{Delivery: db.EnvDeliveryCall}); err != nil {
		t.Fatal(err)
	}
	if env, err := f.s.SandboxCallEnv(ctx, f.own, dev.ID); err != nil || !maps.Equal(env, map[string]string{"OWN": "1", "FROM": "dev"}) {
		t.Fatalf("call env: %d variables, %v", len(env), err)
	}
	if _, err := f.s.SandboxCallEnv(ctx, owner(t, f.s), dev.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("another account's call env: %v", err)
	}
	labels, err := f.s.EnvironmentLabels(ctx, f.own, []uuid.UUID{f.dev.ID, f.base.ID})
	if err != nil || labels[f.dev.ID] != (db.EnvironmentLabel{EnvironmentID: f.dev.EnvironmentID, Name: "dev", Number: f.dev.Number}) || len(labels) != 2 {
		t.Fatalf("labels %v, %v", labels, err)
	}
	// The environment goes; the sandbox keeps its version, without a name.
	if _, err := f.s.DeleteEnvironment(ctx, f.own, f.dev.EnvironmentID); err != nil {
		t.Fatal(err)
	}
	if labels, err := f.s.EnvironmentLabels(ctx, f.own, []uuid.UUID{f.dev.ID}); err != nil || len(labels) != 0 {
		t.Fatalf("labels of a deleted environment: %v, %v", labels, err)
	}
	plan, err := f.s.BeginEnvironment(ctx, claim, f.own, dev.ID, 0)
	if err != nil || len(plan.Files) != 1 {
		t.Fatalf("a start pinned to a deleted environment: %v, %v", plan, err)
	}
}

// TestStartSecretsAreSealed: no value, name or path a create or a start handles
// is in any column, and the sealed setup opens again.
func TestStartSecretsAreSealed(t *testing.T) {
	f := startSetup(t)
	ctx := t.Context()
	const planted = "PLANTED-SETUP-40ce"
	in := db.SetupInput{
		// Not UTF-8: a file can be anything.
		Files:  []db.SetupFile{{Path: "/tmp/" + planted, Content: []byte(planted + "\xff\x00")}},
		Script: "echo " + planted,
	}
	if _, err := f.s.ChangeEnvironment(ctx, f.own, f.dev.EnvironmentID, func(c *environments.Config) error {
		c.EnvContents = "PLANTED=" + planted + "\n"
		c.SecretFiles = []environments.SecretFile{{Path: planted + "/key", Contents: planted}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{
		Environment: db.EnvironmentChoice{Name: "dev"}, Env: map[string]string{"OWN": planted}, Setup: in,
	})
	plan, err := f.s.BeginEnvironment(ctx, claim, f.own, sbx.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Env["PLANTED"] != planted { // the positive control: the value is really in play
		t.Fatal("the planted variable is not in the plan")
	}
	if _, err := f.s.RecordEnvironment(ctx, claim, f.own, sbx.ID, db.EnvironmentRecord{
		Revision: plan.Revision, Delivery: db.EnvDeliveryApplied,
		Results: []db.SetupResult{{Path: planted + "/key", Reason: "exists"}},
	}); err != nil {
		t.Fatal(err)
	}
	if hits := environmentsScanTables(t, f.s, planted); len(hits) != 0 {
		t.Fatalf("a planted value is in %v", hits)
	}
	got, err := f.s.SandboxSetupInput(ctx, f.own, sbx.ID)
	if err != nil || got.Script != in.Script || !slices.EqualFunc(got.Files, in.Files, func(a, b db.SetupFile) bool {
		return a.Path == b.Path && bytes.Equal(a.Content, b.Content)
	}) {
		t.Fatalf("setup input %v, %v", got, err)
	}
	if _, err := f.s.SandboxSetupInput(ctx, owner(t, f.s), sbx.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("another account's setup input: %v", err)
	}
	// Sealed for this sandbox: the same bytes on another row do not open.
	second := create(t, f.s, db.CreateSandboxParams{Owner: f.own}).Sandbox
	genExec(t, f.s, `UPDATE sandbox_setup SET files_sealed = (SELECT files_sealed FROM sandbox_setup WHERE sandbox_id = $1)
		WHERE sandbox_id = $2`, sbx.ID, second.ID)
	if _, err := f.s.SandboxSetupInput(ctx, f.own, second.ID); err == nil {
		t.Fatal("files sealed for another sandbox were opened")
	}
}

// TestStartStatesTakeNoCommand: before ready nothing starts a command. A caller
// that names the node saw the sandbox ready, so it is told to look again. A
// command from before counts as gone with its VM.
func TestStartStatesTakeNoCommand(t *testing.T) {
	s, own := genStore(t)
	for _, tc := range []struct {
		state       db.SandboxState
		named, bare error
	}{
		{db.StateProvisioning, db.ErrSandboxMoved, db.ErrInvalidState},
		{db.StateProvisioned, db.ErrSandboxMoved, db.ErrInvalidState},
		{db.StateCloning, db.ErrSandboxMoved, db.ErrInvalidState},
		{db.StateArchiving, db.ErrInvalidState, db.ErrInvalidState},
		{db.StateArchived, db.ErrInvalidState, db.ErrInvalidState},
		{db.StateError, db.ErrInvalidState, db.ErrInvalidState},
	} {
		t.Run(string(tc.state), func(t *testing.T) {
			id := commandSandboxFor(t, s, own)
			before := sweepCommand(t, s, own, id, db.CommandModeSync, true, time.Hour)
			if g := sweepOpen(t, s)[before]; g.CommandID != before || g.GoneSince != nil {
				t.Fatalf("while ready: %+v, want it listed with its VM there", g)
			}
			genExec(t, s, `UPDATE sandboxes SET state = $2 WHERE id = $1`, id, string(tc.state))
			// The state decides before the node does.
			for node, want := range map[string]error{"node-a": tc.named, "node-x": tc.named, "": tc.bare} {
				if _, err := s.StartCommand(t.Context(), own, db.StartCommandParams{
					SandboxID: id, Mode: db.CommandModeSync, Command: "true", NodeID: node,
				}); !errors.Is(err, want) {
					t.Errorf("start on %q: %v, want %v", node, err, want)
				}
				if _, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{
					SandboxID: id, Command: "true", NodeID: node,
				}); !errors.Is(err, want) {
					t.Errorf("detached start on %q: %v, want %v", node, err, want)
				}
			}
			if sweepOpen(t, s)[before].GoneSince == nil {
				t.Error("the command from before still counts as running")
			}
		})
	}
}

// TestStartGitPin: the route gets the pinned version and the latest one of the
// same environment, whatever the environment is called now, and nothing for a
// sandbox without a pin, with noEnv, with a deleted environment, of another
// account or deleted.
func TestStartGitPin(t *testing.T) {
	f := startSetup(t)
	ctx := t.Context()
	in := func(choice db.EnvironmentChoice) db.Sandbox {
		return create(t, f.s, db.CreateSandboxParams{Owner: f.own, Environment: choice}).Sandbox
	}
	dev := in(db.EnvironmentChoice{Name: "dev"})
	check := func(when string, latest db.EnvironmentVersion) {
		t.Helper()
		pin, err := f.s.SandboxGitPin(ctx, f.own, dev.ID)
		if err != nil || pin.Pinned.ID != f.dev.ID || pin.Latest.ID != latest.ID ||
			!pin.Pinned.PassGithub || pin.Pinned.SafeForThirdParties || pin.Latest.SafeForThirdParties != latest.SafeForThirdParties {
			t.Fatalf("%s: pinned %d, latest %d, %v, want %d and %d", when, pin.Pinned.Number, pin.Latest.Number, err, f.dev.Number, latest.Number)
		}
	}
	none := func(when string, own uuid.UUID, id string) {
		t.Helper()
		if pin, err := f.s.SandboxGitPin(ctx, own, id); !errors.Is(err, db.ErrNotFound) || pin != (db.GitPin{}) {
			t.Errorf("%s: %+v, %v, want ErrNotFound", when, pin, err)
		}
	}
	check("the only version", f.dev)
	startEnv(t, f.s, f.own, f.open.EnvironmentID, "open", false)
	check("another environment changed", f.dev)
	latest := startEnv(t, f.s, f.own, f.dev.EnvironmentID, "dev", true)
	check("changed", latest)
	if _, err := f.s.EditEnvironment(ctx, f.own, f.dev.EnvironmentID, db.EnvironmentEdit{Name: new("renamed")}); err != nil {
		t.Fatal(err)
	}
	check("renamed", latest)

	none("another account", owner(t, f.s), dev.ID)
	none("noEnv", f.own, in(db.EnvironmentChoice{NoEnv: true}).ID)
	old := in(db.EnvironmentChoice{})
	genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = NULL WHERE id = $1`, old.ID)
	none("not pinned", f.own, old.ID)
	gone := in(db.EnvironmentChoice{})
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, gone.ID)
	none("a deleted sandbox", f.own, gone.ID)
	if _, err := f.s.DeleteEnvironment(ctx, f.own, f.dev.EnvironmentID); err != nil {
		t.Fatal(err)
	}
	none("a deleted environment", f.own, dev.ID)
}
