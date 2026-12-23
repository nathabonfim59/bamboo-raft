package lifecycle_test

// The repair of a running sandbox whose VM lost its environment
// (environment_repair.go). PostgreSQL plus nodefakes; the tests skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// pathRepair is a guest that rebooted itself: the same VM, READY, with nothing of
// its environment. The round of VM reconciliation finds it.
var pathRepair = startPath{
	node: "node-a", env: "base", planted: true, openBoot: true,
	steps: []string{stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepDone},
	prepare: func(t *testing.T, r *startRig) db.Sandbox {
		t.Helper()
		sbx := r.booted(t)
		r.rebootGuest(t, sbx)
		r.w.ReapOnce(t.Context())
		if n := r.repairJobs(t, sbx, db.JobQueued); n != 1 {
			t.Fatalf("%d repair jobs queued, want 1", n)
		}
		return sbx
	},
}

// rebootGuest empties the guest's RAM without the server. Its ingress stays open.
func (r *startRig) rebootGuest(t *testing.T, sbx db.Sandbox) {
	t.Helper()
	n := r.nodes["node-a"]
	if _, err := n.Node.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: sbx.ID}); err != nil {
		t.Fatal(err)
	}
	if env, _ := n.Node.Environment(sbx.ID); env.Revision != 0 {
		t.Fatalf("revision %d after the guest rebooted, want 0", env.Revision)
	}
}

func (r *startRig) repairJobs(t *testing.T, sbx db.Sandbox, state db.JobState) int64 {
	t.Helper()
	return r.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2 AND state = $3`,
		sbx.ID, db.JobEnvironment, state)
}

func TestStartTableRepair(t *testing.T) { startTable(t, pathRepair) }

// TestRepairOnlyWhenNeeded: a healthy sandbox is never queued, and a job that comes
// late finds nothing to do.
func TestRepairOnlyWhenNeeded(t *testing.T) {
	r := newStartRig(t)
	healthy := r.booted(t)
	r.w.ReapOnce(t.Context())
	if n := r.repairJobs(t, healthy, db.JobQueued); n != 0 {
		t.Fatalf("%d repair jobs for a healthy sandbox", n)
	}
	r.clear(t)

	sbx := pathRepair.prepare(t, r)
	r.w.ReapOnce(t.Context())
	if n := r.repairJobs(t, sbx, db.JobQueued); n != 1 {
		t.Fatalf("%d repair jobs after a second round, want 1", n)
	}
	// A second server was faster.
	job, err := r.store.LatestSandboxJob(t.Context(), r.own, sbx.ID, db.JobEnvironment)
	if err != nil {
		t.Fatal(err)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("repair job not claimed")
	}
	r.started(t, sbx, pathRepair)
	if _, err := r.store.EnqueueJob(t.Context(), db.JobInput{
		Kind: db.JobEnvironment, OwnerID: r.own, SandboxID: &sbx.ID, Payload: job.Payload,
	}); err != nil {
		t.Fatal(err)
	}
	probe := &startProbe{at: -1}
	r.attempt(t, sbx, pathRepair, probe)
	if len(probe.steps) != 1 || probe.steps[0] != stepDone {
		t.Fatalf("a late job did %q", probe.steps)
	}
}

// TestRepairNodeGone: the node cannot be reached for longer than every attempt of
// every job there is. The sandbox is never stopped, and gets its environment when
// the node is back.
func TestRepairNodeGone(t *testing.T) {
	paths := map[string]startPath{"unfence": pathUnfence, "reset": pathReset, "repair": pathRepair}
	cut := map[string]func(r *startRig) func(string, func() error) error{
		"calls fail": func(*startRig) func(string, func() error) error {
			return unreachable(stepApply, stepOpen)
		},
		"guest does not answer": func(*startRig) func(string, func() error) error {
			return func(step string, call func() error) error {
				if step == stepApply {
					return status.Error(codes.DeadlineExceeded, "the guest does not answer")
				}
				return call()
			}
		},
	}
	for name, p := range paths {
		for how, answer := range cut {
			t.Run(name+"/"+how, func(t *testing.T) {
				r := newStartRig(t)
				sbx := p.prepare(t, r)
				failed := 0
				for range 60 {
					rsmExec(t, r.rsmEnv, `UPDATE jobs SET run_after = now() WHERE state = 'queued'`)
					if r.count(t, `SELECT count(*) FROM jobs WHERE state = 'queued'`) == 0 {
						r.w.ReapOnce(t.Context()) // the node lists its VMs, or this finds nothing
						continue
					}
					r.attempt(t, sbx, p, &startProbe{at: -1, answer: answer(r)})
					failed++
					if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.StopOperationID != nil {
						t.Fatalf("after %d attempts: %s (%q), stop %v", failed, got.State, got.ErrorReason, got.StopOperationID)
					}
				}
				if failed <= db.DefaultMaxAttempts+1 {
					t.Fatalf("only %d attempts: the test shows nothing", failed)
				}
				r.settle(t)
				r.started(t, sbx, p)
			})
		}
	}
	t.Run("repair/link gone", func(t *testing.T) {
		r := newStartRig(t)
		n := r.nodes["node-a"]
		sbx := pathRepair.prepare(t, r)
		n.disconnect(t)
		r.settle(t) // with the node away, nothing is left to do
		if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.StopOperationID != nil {
			t.Fatalf("with the node away: %s (%q)", got.State, got.ErrorReason)
		}
		n.connect(t)
		r.settle(t)
		r.started(t, sbx, pathRepair)
	})
}

// TestRepairOldServer: during an upgrade a server that does not know the job may
// claim it, and fails it for good. The next round queues another one.
func TestRepairOldServer(t *testing.T) {
	r := newStartRig(t)
	sbx := pathRepair.prepare(t, r)
	r.attempt(t, sbx, pathRepair, &startProbe{at: -1, handlers: map[db.JobKind]lifecycle.Handler{db.JobEnvironment: nil}})
	if n := r.repairJobs(t, sbx, db.JobFailed); n != 1 {
		t.Fatalf("%d failed repair jobs, want the old server's one", n)
	}
	r.settle(t)
	r.started(t, sbx, pathRepair)
}

// TestRepairAfterRefusalResumes: a sandbox that was archived because its
// environment could not be applied starts again in another one.
func TestRepairAfterRefusalResumes(t *testing.T) {
	r := newStartRig(t)
	sbx := pathRepair.prepare(t, r)
	r.attempt(t, sbx, pathRepair, &startProbe{at: -1, answer: func(step string, call func() error) error {
		if step == stepApply {
			return status.Error(codes.Internal, "no space left on device")
		}
		return call()
	}})
	r.settle(t)
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateArchived || got.ErrorReason != "environment_failed" {
		t.Fatalf("%s (%q), want archived with environment_failed", got.State, got.ErrorReason)
	}
	if _, err := r.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
		Owner: r.own, SandboxID: sbx.ID, Environment: db.EnvironmentChoice{Name: "dev"},
	}); err != nil {
		t.Fatal(err)
	}
	r.settle(t)
	r.started(t, sbx, pathResume)
}

// environmentFeature sets what node-a last reported, and makes the fake agree.
func (r *startRig) environmentFeature(t *testing.T, on bool) {
	t.Helper()
	features := []string{}
	if on {
		features = append(features, db.FeatureEnvironment)
	}
	rsmExec(t, r.rsmEnv, `UPDATE nodes SET features = $1 WHERE id = 'node-a'`, features)
	r.nodes["node-a"].Node.DisablePhase4 = !on
}

// TestRepairWaitsForTheFeature: on a node that lost the feature no round queues a
// repair, and the first round after it is back does.
func TestRepairWaitsForTheFeature(t *testing.T) {
	r := newStartRig(t)
	sbx := r.booted(t)
	r.rebootGuest(t, sbx)
	r.environmentFeature(t, false)
	for range 3 {
		r.w.ReapOnce(t.Context())
	}
	if n := r.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2`, sbx.ID, db.JobEnvironment); n != 0 {
		t.Fatalf("%d repair jobs on a node that cannot do one", n)
	}
	r.environmentFeature(t, true)
	r.w.ReapOnce(t.Context())
	if n := r.repairJobs(t, sbx, db.JobQueued); n != 1 {
		t.Fatalf("%d repair jobs after the feature came back, want 1", n)
	}
	r.settle(t)
	r.started(t, sbx, pathRepair)
}

// TestUnfenceWithoutTheFeature: the fenced VM starts again on a node that lost the
// feature meanwhile, with its variables as its own env, and the row says so. A
// worker that died right after the boot leaves that to the next attempt.
func TestUnfenceWithoutTheFeature(t *testing.T) {
	for _, died := range []bool{false, true} {
		t.Run(fmt.Sprintf("worker died after the boot=%v", died), func(t *testing.T) {
			r := &startRig{rsmEnv: newRsmEnv(t, "node-a")}
			n := r.nodes["node-a"]
			res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "start", NodeID: "node-a",
				Env: map[string]string{"MINE": "yes"}, Reserve: startSize, MaxAttempts: startAttempts,
			})
			if err != nil {
				t.Fatal(err)
			}
			r.settle(t)
			sbx := r.sandbox(t, r.own, res.Sandbox.ID)
			if sbx.State != db.StateReady || sbx.EnvDelivery != db.EnvDeliveryApplied {
				t.Fatalf("%s, delivery %s", sbx.State, sbx.EnvDelivery)
			}

			fenceFenced(t, n, sbx.ID)
			r.environmentFeature(t, false)
			r.w.ReapOnce(t.Context())
			if died {
				probe := &startProbe{at: 1, after: true, oldNode: true}
				r.attempt(t, sbx, pathUnfence, probe)
				if !slices.Equal(probe.steps, []string{stepRecord, stepStart}) {
					t.Fatalf("the worker did %q", probe.steps)
				}
			}
			r.settle(t)
			got := r.sandbox(t, r.own, sbx.ID)
			if got.State != db.StateReady || got.EnvDelivery != db.EnvDeliveryVM {
				t.Fatalf("%s (%q), delivery %s, want ready with vm", got.State, got.ErrorReason, got.EnvDelivery)
			}
			if vm := fenceVM(t, n, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_READY {
				t.Fatalf("the VM is %s", vm.GetState())
			}
			n.mu.Lock()
			env := n.startReq.GetEnv()
			n.mu.Unlock()
			if env["MINE"] != "yes" {
				t.Errorf("the VM started with %d variables and not the sandbox's", len(env))
			}
			if c := r.count(t, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND type = 'sandbox.fence_resumed'`, sbx.ID); c != 1 {
				t.Errorf("%d sandbox.fence_resumed events, want 1", c)
			}
			// Nothing is missing when the feature is back.
			r.environmentFeature(t, true)
			r.w.ReapOnce(t.Context())
			if n := r.repairJobs(t, sbx, db.JobQueued); n != 0 {
				t.Errorf("%d repair jobs for a VM that has its variables", n)
			}
		})
	}
}

// TestUnfenceLosesTheFeature: the worker died right after it booted the fenced VM,
// held and without variables, and the node came back as an older build, which opens
// it. The sandbox runs without its environment until the feature is back; the next
// round then repairs it.
func TestUnfenceLosesTheFeature(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	sbx := pathUnfence.prepare(t, r)
	r.attempt(t, sbx, pathUnfence, &startProbe{at: 0, after: true})
	if _, err := n.Node.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: sbx.ID, OpenIngress: true}); err != nil {
		t.Fatal(err)
	}
	r.environmentFeature(t, false)
	r.settle(t)
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.EnvDelivery != db.EnvDeliveryApplied {
		t.Fatalf("%s (%q), delivery %s: the VM never got its variables", got.State, got.ErrorReason, got.EnvDelivery)
	}
	r.environmentFeature(t, true)
	r.settle(t)
	r.started(t, sbx, pathUnfence)
}

// TestUnfenceRefusedWithoutTheFeature: a fenced VM whose environment passes
// something does not start on a node that lost the feature. The user sees a ready
// sandbox whose VM is off and one sandbox.fence_resume_failed. The feature alone
// does not bring it back; a stop and a resume do, with the environment.
func TestUnfenceRefusedWithoutTheFeature(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	sbx := r.booted(t)
	fencedAt := fenceFenced(t, n, sbx.ID)
	r.environmentFeature(t, false)
	_, before, _ := n.counts()
	off := func(when string) {
		t.Helper()
		r.w.ReapOnce(t.Context())
		r.settle(t)
		if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.EnvDelivery != db.EnvDeliveryApplied {
			t.Fatalf("%s: %s (%q), delivery %s", when, got.State, got.ErrorReason, got.EnvDelivery)
		}
		if vm := fenceVM(t, n, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() != fencedAt {
			t.Fatalf("%s: the VM is %s, fenced at %d", when, vm.GetState(), vm.GetFencedAtUnixMs())
		}
		if _, starts, _ := n.counts(); starts != before {
			t.Fatalf("%s: %d StartVM calls", when, starts-before)
		}
		if ev := r.events(t, sbx.ID); ev["sandbox.fence_resume_failed"] != 1 || ev["sandbox.fence_resumed"] != 0 {
			t.Fatalf("%s: events %v", when, ev)
		}
	}
	off("without the feature")
	r.environmentFeature(t, true)
	off("with the feature again")

	r.stop(t, sbx.ID)
	r.resume(t, sbx.ID)
	r.settle(t)
	r.started(t, sbx, pathUnfence)
}

// TestStartLeftByAnOldServer: a worker died when the environment was in force, and
// a server of the build before took the redelivered job. It knows provisioned as
// "already booted" and completes the job. The next round queues the start again.
func TestStartLeftByAnOldServer(t *testing.T) {
	for name, p := range map[string]startPath{
		"provision": pathProvision, "fork": pathFork, "resume": pathResume, "elsewhere": pathElsewhere,
	} {
		t.Run(name, func(t *testing.T) {
			r := newStartRig(t)
			sbx := p.prepare(t, r)
			stranded := func() []string {
				t.Helper()
				ids, err := r.store.RequeueStrandedStarts(t.Context(), 10)
				if err != nil {
					t.Fatal(err)
				}
				return ids
			}
			if ids := stranded(); len(ids) != 0 {
				t.Fatalf("a queued start is taken as stranded: %v", ids)
			}
			r.attempt(t, sbx, p, &startProbe{at: slices.Index(p.steps, stepRecord), after: true})
			if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateProvisioned {
				t.Fatalf("after the attempt: %s", got.State)
			}
			if ids := stranded(); len(ids) != 0 {
				t.Fatalf("a claimed start is taken as stranded: %v", ids)
			}
			oldServer := func() {
				t.Helper()
				rsmExec(t, r.rsmEnv, `UPDATE jobs SET state = 'done', leased_by = '', leased_until = NULL, lease_token = NULL
					WHERE state IN ('queued', 'running')`)
			}
			oldServer()
			if ids := stranded(); !slices.Equal(ids, []string{sbx.ID}) {
				t.Fatalf("queued again: %v, want %s", ids, sbx.ID)
			}
			if ids := stranded(); len(ids) != 0 {
				t.Fatalf("queued twice: %v", ids)
			}
			oldServer() // it is faster once more
			r.w.ReapOnce(t.Context())
			r.settle(t)
			r.started(t, sbx, p)
		})
	}
	t.Run("stopped", func(t *testing.T) {
		r := newStartRig(t)
		sbx := pathResume.prepare(t, r)
		r.attempt(t, sbx, pathResume, &startProbe{at: slices.Index(pathResume.steps, stepRecord), after: true})
		rsmExec(t, r.rsmEnv, `UPDATE jobs SET state = 'done', leased_by = '', leased_until = NULL, lease_token = NULL WHERE state = 'running'`)
		r.acceptStop(t, r.own, sbx.ID, false)
		if ids, err := r.store.RequeueStrandedStarts(t.Context(), 10); err != nil || len(ids) != 0 {
			t.Fatalf("a stopping sandbox was queued: %v, %v", ids, err)
		}
		r.settle(t)
		r.off(t, sbx, false)
	})
	// The worker of the last attempt died. A failed job is the failed-job round's: it
	// ends a first boot and queues a resume again itself.
	for name, p := range map[string]startPath{"failed provision": pathProvision, "failed resume": pathResume} {
		t.Run(name, func(t *testing.T) {
			r := newStartRig(t)
			sbx := p.prepare(t, r)
			r.attempt(t, sbx, p, &startProbe{at: slices.Index(p.steps, stepRecord), after: true})
			rsmExec(t, r.rsmEnv, `UPDATE jobs SET attempts = max_attempts, leased_until = now() - interval '1 second' WHERE state = 'running'`)
			if n, err := r.store.FailStaleJobs(t.Context()); err != nil || n != 1 {
				t.Fatalf("%d jobs failed (%v), want 1", n, err)
			}
			if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateProvisioned {
				t.Fatalf("after the last attempt: %s", got.State)
			}
			if ids, err := r.store.RequeueStrandedStarts(t.Context(), 10); err != nil || len(ids) != 0 {
				t.Fatalf("a failed start was queued: %v, %v", ids, err)
			}
			r.settle(t)
			if sbx.LifecycleGeneration > 0 {
				r.started(t, sbx, p)
				return
			}
			if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateError || r.nodes[p.node].hasVM(t, sbx.ID) {
				t.Fatalf("%s (%q), VM there: %v", got.State, got.ErrorReason, r.nodes[p.node].hasVM(t, sbx.ID))
			}
		})
	}
	// The job of the resume before was running when the sandbox was stopped, which
	// cancels only queued ones, and went back to the queue after the next resume.
	t.Run("an earlier resume's job waits", func(t *testing.T) {
		r := newStartRig(t)
		sbx := pathResume.prepare(t, r)
		earlier, err := r.store.ClaimJob(t.Context(), "slow", time.Minute)
		if err != nil || earlier.Kind != db.JobResume {
			t.Fatalf("claimed %s, %v", earlier.Kind, err)
		}
		stop := r.acceptStop(t, r.own, sbx.ID, false)
		acc, err := r.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
			Owner: r.own, SandboxID: sbx.ID, SupersedeStopID: stop.ID, MaxAttempts: startAttempts,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := r.store.RetryJob(t.Context(), earlier.ID, "slow", earlier.LeaseToken, time.Hour, "sandbox guard unavailable"); err != nil {
			t.Fatal(err)
		}
		r.attempt(t, acc.Sandbox, pathResume, &startProbe{at: slices.Index(pathResume.steps, stepRecord), after: true})
		rsmExec(t, r.rsmEnv, `UPDATE jobs SET state = 'done', leased_by = '', leased_until = NULL, lease_token = NULL WHERE id = $1`, acc.Job.ID)
		if n := r.count(t, `SELECT count(*) FROM jobs WHERE id = $1 AND state = 'queued'`, earlier.ID); n != 1 {
			t.Fatal("the earlier resume's job is not waiting")
		}

		if ids, err := r.store.RequeueStrandedStarts(t.Context(), 10); err != nil || !slices.Equal(ids, []string{sbx.ID}) {
			t.Fatalf("queued again: %v, %v, want %s", ids, err, sbx.ID)
		}
		last, err := r.store.LatestSandboxJob(t.Context(), r.own, sbx.ID, db.JobResume)
		if err != nil || last.ID == acc.Job.ID || r.payload(t, last).Generation != acc.Sandbox.LifecycleGeneration {
			t.Fatalf("not the start of the last resume: %s, %v", last.Payload, err)
		}
		rsmExec(t, r.rsmEnv, `UPDATE jobs SET run_after = now() WHERE state = 'queued'`)
		r.settle(t)
		r.started(t, acc.Sandbox, pathResume)
	})
}

// TestStartFinishedByAnOldServer: a server of the build before booted the VM and
// made the sandbox ready, without its environment and without the scrub. The next
// round finds it.
func TestStartFinishedByAnOldServer(t *testing.T) {
	for name, p := range map[string]startPath{"provision": pathProvision, "fork": pathFork} {
		t.Run(name, func(t *testing.T) {
			r := newStartRig(t)
			id := p.prepare(t, r).ID
			sbx := r.sandbox(t, r.own, id)
			job, err := r.store.ClaimJob(t.Context(), "old", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.nodes[p.node].Node.CreateVM(t.Context(), &nodev1.CreateVMRequest{
				SandboxId: id, FromManifest: sbx.FromManifestKey,
				Resources: &nodev1.Resources{Vcpus: startSize.VCPUs, MemoryMib: startSize.MemoryMiB, DiskGib: startSize.DiskGiB},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := r.store.TransitionSandboxJob(t.Context(), job.ID, "old", job.LeaseToken, db.TransitionParams{
				SandboxID: id, Owner: r.own, FromStates: []db.SandboxState{sbx.State}, ExpectedVersion: sbx.Version,
				To: db.StateReady, Restored: sbx.FromManifestKey != "", Hydrated: sbx.FromManifestKey != "",
			}); err != nil {
				t.Fatal(err)
			}
			if err := r.store.CompleteJob(t.Context(), job.ID, "old", job.LeaseToken); err != nil {
				t.Fatal(err)
			}
			r.settle(t)
			r.started(t, sbx, p)
		})
	}
}
