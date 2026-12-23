package lifecycle_test

// The good generation and the unsaved kept disk through the worker, the
// scheduler and the reaper. Gated by BBRAFT_TEST_DATABASE_URL (dbtest.Open).

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// keptGood reads good_generation_id, "" for none.
func keptGood(t *testing.T, e *lifecycleEnv, sandboxID string) string {
	t.Helper()
	var id string
	if err := e.store.Pool().QueryRow(t.Context(),
		`SELECT COALESCE(good_generation_id::text, '') FROM sandboxes WHERE id = $1`, sandboxID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// TestRequestedStopOfFailedVM: a TTL stop or a user's stop that meets the
// failed VM before the reaper does stays a requested stop, but the generation
// from before the crash is kept until the sandbox is ready again. So it is
// when the node cannot say how the VM is; a healthy VM records nothing.
func TestRequestedStopOfFailedVM(t *testing.T) {
	for _, tc := range []struct {
		name         string
		ttl, healthy bool
		getErr       error
		want         bool
	}{
		{name: "user stop", want: true},
		{name: "TTL stop", ttl: true, want: true},
		{name: "node cannot say", healthy: true, getErr: status.Error(codes.Internal, "busy"), want: true},
		{name: "healthy VM (control)", healthy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRsmEnv(t, "node-a")
			a := r.nodes["node-a"]
			sbx := r.bootWithNote(t, "node-a", "before the crash")
			good := nlGeneration(t, r, sbx)
			if !tc.healthy {
				keptFail(t, a.Node, sbx.ID, "qemu exited")
			}
			if tc.ttl {
				if _, err := r.store.Pool().Exec(t.Context(),
					`UPDATE sandboxes SET expires_at = now() - interval '1 second' WHERE id = $1`, sbx.ID); err != nil {
					t.Fatal(err)
				}
				r.w.ReapOnce(t.Context())
			} else {
				r.acceptStop(t, r.own, sbx.ID, false)
			}
			a.setGetErr(tc.getErr)
			if !mustProcess(t, r.w) {
				t.Fatal("stop job not claimed")
			}
			a.setGetErr(nil)
			got := r.sandbox(t, r.own, sbx.ID)
			if got.State != db.StateArchived || got.ErrorReason != "" || got.KeptDiskUnsaved {
				t.Fatalf("sandbox = %s %q unsaved %v, want a plain requested stop", got.State, got.ErrorReason, got.KeptDiskUnsaved)
			}
			final, _, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
			if err != nil || final.ID == good.ID {
				t.Fatalf("final generation = %s, %v; want a newer one", final.ID, err)
			}
			if live := hydrLive(t, r, good.ManifestKey); live != tc.want || (keptGood(t, r.lifecycleEnv, sbx.ID) == good.ID.String()) != tc.want {
				t.Fatalf("good generation live = %v, recorded %q; want kept = %v", live, keptGood(t, r.lifecycleEnv, sbx.ID), tc.want)
			}
			r.resume(t, sbx.ID)
			mustProcess(t, r.w)
			if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
				t.Fatalf("state after the resume = %s", got.State)
			}
			if hydrLive(t, r, good.ManifestKey) {
				t.Fatal("the good generation is still live after READY")
			}
		})
	}
}

// TestForkOfCrashedSandboxKeepsGoodGeneration: a fork of the archived sandbox
// restores the crash generation; reaching READY on it neither replaces nor
// releases the source's good generation.
func TestForkOfCrashedSandboxKeepsGoodGeneration(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	sbx := r.bootWithNote(t, "node-a", "from before")
	good := nlGeneration(t, r, sbx)
	keptFail(t, r.nodes["node-a"].Node, sbx.ID, "qemu exited")
	stopped := keptArchive(t, r, sbx.ID, "vm_failed")
	crash, _, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || crash.ID == good.ID {
		t.Fatalf("crash generation = %s, %v", crash.ID, err)
	}
	ttl := 3600
	fork, err := r.store.AdmitFork(t.Context(), db.ForkAdmitParams{
		ID: ids.Sandbox(), Owner: r.own, SourceID: sbx.ID, MachineType: stopped.MachineType, Name: "fork",
		InheritEnv: true, TTLSeconds: &ttl, NodeID: "node-a", Reserve: stopped.Desired, SourceGenerationID: &crash.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	mustProcess(t, r.w) // hand-off
	mustProcess(t, r.w) // boot
	if got := r.sandbox(t, r.own, fork.Sandbox.ID); got.State != db.StateReady {
		t.Fatalf("fork = %s %q, want ready", got.State, got.ErrorReason)
	}
	if got := keptGood(t, r.lifecycleEnv, sbx.ID); got != good.ID.String() {
		t.Fatalf("good generation = %q, want %s", got, good.ID)
	}
	for name, key := range map[string]string{"good": good.ManifestKey, "crash": crash.ManifestKey} {
		if !hydrLive(t, r, key) {
			t.Errorf("the %s generation is not live after the fork reached READY", name)
		}
	}
}

// keptUnsaved archives a sandbox on node-b whose lazy restore never finished:
// its older generation is in the store, its last write only on node-b.
func keptUnsaved(t *testing.T) (*rsmEnv, db.Sandbox) {
	t.Helper()
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	sbx := r.bootWithNote(t, "node-a", "in the store")
	r.stop(t, sbx.ID)
	r.fill(t, "node-a")
	r.resume(t, sbx.ID)
	mustProcess(t, r.w)
	r.writeNote(t, r.nodes["node-b"], sbx.ID, "only on node-b")
	keptFail(t, r.nodes["node-b"].Node, sbx.ID, "hydration: object store unreachable")
	got := keptArchive(t, r, sbx.ID, "hydration_failed")
	if !got.KeptDiskUnsaved || derefString(got.DiskNodeID) != "node-b" {
		t.Fatalf("fixture: unsaved = %v on %v", got.KeptDiskUnsaved, got.DiskNodeID)
	}
	keptRoom(t, r, "node-a", 0)
	return r, got
}

// keptRoom sets how many vCPUs of a node are taken.
func keptRoom(t *testing.T, r *rsmEnv, nodeID string, reserved int) {
	t.Helper()
	if _, err := r.store.Pool().Exec(t.Context(),
		`UPDATE nodes SET reserved_vcpus = $2 WHERE id = $1`, nodeID, reserved); err != nil {
		t.Fatal(err)
	}
}

// TestUnsavedDiskWaitsForItsNode: with room on another node and a generation
// to restore there, the resume still answers that the disk's node cannot take
// it, gives nothing up, and works once that node can.
func TestUnsavedDiskWaitsForItsNode(t *testing.T) {
	for _, tc := range []struct {
		name         string
		block, allow func(*testing.T, *rsmEnv)
		cause        error
	}{
		{"node full", func(t *testing.T, r *rsmEnv) { r.fill(t, "node-b") },
			func(t *testing.T, r *rsmEnv) { keptRoom(t, r, "node-b", 0) }, db.ErrNoCapacity},
		{"node away", func(t *testing.T, r *rsmEnv) { r.nodes["node-b"].disconnect(t) },
			func(t *testing.T, r *rsmEnv) { r.nodes["node-b"].connect(t) }, scheduler.ErrNoNode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, sbx := keptUnsaved(t)
			tc.block(t, r)
			_, err := r.sched.Resume(t.Context(), scheduler.ResumeRequest{Owner: r.own, SandboxID: sbx.ID})
			if !errors.Is(err, db.ErrKeptDiskUnsaved) || !errors.Is(err, tc.cause) {
				t.Fatalf("resume = %v, want ErrKeptDiskUnsaved with its cause", err)
			}
			if got := r.sandbox(t, r.own, sbx.ID); got.Version != sbx.Version {
				t.Fatalf("the refusal changed the row: %s v%d", got.State, got.Version)
			}
			if ev := r.evictions(t, sbx.ID); len(ev) != 1 || ev[0].node != "node-a" {
				t.Fatalf("evictions = %+v, want only the first move's", ev)
			}
			tc.allow(t, r)
			r.resume(t, sbx.ID)
			mustProcess(t, r.w)
			got := r.sandbox(t, r.own, sbx.ID)
			if got.State != db.StateReady || got.KeptDiskUnsaved || derefString(got.NodeID) != "node-b" {
				t.Fatalf("after the resume: %s unsaved %v on %v", got.State, got.KeptDiskUnsaved, got.NodeID)
			}
			keptNote(t, r.nodes["node-b"], sbx.ID, "only on node-b")
		})
	}
}

// TestUnsavedDiskSavedByLaterStop: the user stops the resume of an unsaved
// disk before READY; that stop's own final generation saves the disk.
func TestUnsavedDiskSavedByLaterStop(t *testing.T) {
	r, sbx := keptUnsaved(t)
	r.resume(t, sbx.ID)
	r.acceptStop(t, r.own, sbx.ID, false)
	if !mustProcess(t, r.w) {
		t.Fatal("stop job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateArchived || got.KeptDiskUnsaved {
		t.Fatalf("sandbox = %s unsaved %v, want archived and saved", got.State, got.KeptDiskUnsaved)
	}
}

// TestUnsavedDiskOnLostNode: node loss gives up no unsaved disk, although
// the chain has an older generation.
func TestUnsavedDiskOnLostNode(t *testing.T) {
	r, sbx := keptUnsaved(t)
	w := nlWorker(t, r, nlGrace, nil)
	r.nodes["node-b"].disconnect(t)
	nlDown(t, r, "node-b", time.Hour)
	nlUp(t, r, "node-a")
	w.ReapOnce(t.Context())
	if got := r.sandbox(t, r.own, sbx.ID); got.Version != sbx.Version || derefString(got.DiskNodeID) != "node-b" {
		t.Fatalf("row changed: %s v%d disk %v", got.State, got.Version, got.DiskNodeID)
	}
}

// TestUnsavedDiskDeletedAndExpired: retention and the user's delete still
// remove an unsaved disk.
func TestUnsavedDiskDeletedAndExpired(t *testing.T) {
	for _, how := range []string{"delete", "data expiry"} {
		t.Run(how, func(t *testing.T) {
			r, sbx := keptUnsaved(t)
			if how == "delete" {
				if _, _, err := r.store.AcceptSandboxDeletion(t.Context(), r.own, sbx.ID, db.DeletionExplicit); err != nil {
					t.Fatal(err)
				}
			} else if _, ok, err := r.store.AcceptDataExpiry(t.Context(), r.own, sbx.ID, time.Now().Add(time.Minute)); err != nil || !ok {
				t.Fatalf("expiry: %v, %v", ok, err)
			}
			waitFor(t, "the disk gone and nothing reserved", func() bool {
				mustProcess(t, r.w)
				r.w.ReapOnce(t.Context())
				return !r.nodes["node-b"].hasVM(t, sbx.ID) && r.nodeReserved(t, "node-b") == (db.Resources{})
			})
		})
	}
}

// TestDiskPressureKeepsUnsavedDisk: a low node evicts the saved disk and
// keeps the unsaved one, which it logs once however many rounds pass.
func TestDiskPressureKeepsUnsavedDisk(t *testing.T) {
	r := newDPEnv(t, 20, "node-a")
	logs := &captureHandler{}
	w := genWorker(t, r.lifecycleEnv, r.store, r.mem, lifecycle.Options{
		Placer: r.sched, DiskLowPercent: 20, Logger: slog.New(logs),
	})
	unsaved, saved := r.boot(t, "node-a", "unsaved"), r.boot(t, "node-a", "saved")
	r.stop(t, unsaved.ID)
	r.stop(t, saved.ID)
	if _, err := r.store.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET kept_disk_unsaved = true WHERE id = $1`, unsaved.ID); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		r.lowDisk(t, "node-a", 95)
		w.ReapOnce(t.Context())
	}
	if dpHasVM(t, r.nodes["node-a"], saved.ID) {
		t.Error("the saved disk was not evicted")
	}
	if !dpHasVM(t, r.nodes["node-a"], unsaved.ID) {
		t.Fatal("the unsaved disk was evicted")
	}
	if b, err := os.ReadFile(dpNotePath(r.roots["node-a"], unsaved.ID)); err != nil || string(b) != "unsaved" {
		t.Fatalf("note = %q, %v", b, err)
	}
	if n := logs.count("node low on disk; keeping a stopped disk that is in no snapshot"); n != 1 {
		t.Fatalf("log lines about the kept disk = %d, want 1", n)
	}
}

// keptRecordStore fails RecordGoodGeneration while fail is set.
type keptRecordStore struct {
	*db.Store
	fail bool
}

func (s *keptRecordStore) RecordGoodGeneration(ctx context.Context, owner uuid.UUID, id string) error {
	if s.fail {
		return errors.New("write refused by the test")
	}
	return s.Store.RecordGoodGeneration(ctx, owner, id)
}

// TestStopWaitsForGoodGeneration: while the good generation cannot be
// recorded, the stop of a failed VM cuts no generation; it retries.
func TestStopWaitsForGoodGeneration(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	store := &keptRecordStore{Store: r.store, fail: true}
	w := genWorker(t, r.lifecycleEnv, store, r.mem, lifecycle.Options{})
	sbx := r.bootWithNote(t, "node-a", "good")
	good := nlGeneration(t, r, sbx)
	keptFail(t, a.Node, sbx.ID, "qemu exited")
	_, _, cuts := a.counts()
	r.acceptStop(t, r.own, sbx.ID, false)
	mustProcess(t, w)
	if _, _, after := a.counts(); after != cuts || r.sandbox(t, r.own, sbx.ID).State != db.StateArchiving {
		t.Fatalf("the stop went on without the record: %d cuts, was %d", after, cuts)
	}
	store.fail = false
	waitFor(t, "archived", func() bool {
		mustProcess(t, w)
		return r.sandbox(t, r.own, sbx.ID).State == db.StateArchived
	})
	if got := keptGood(t, r.lifecycleEnv, sbx.ID); got != good.ID.String() {
		t.Fatalf("good generation = %q, want %s", got, good.ID)
	}
}

// keptTakeOver stops sbx on node-a, internally after a failure or as the user,
// and lets a resume take that stop over before its job ran.
func keptTakeOver(t *testing.T, r *rsmEnv, sbx db.Sandbox, internal bool) {
	t.Helper()
	if internal {
		keptFail(t, r.nodes["node-a"].Node, sbx.ID, "qemu exited")
		r.w.ReapOnce(t.Context())
	} else {
		r.acceptStop(t, r.own, sbx.ID, false)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateArchiving {
		t.Fatalf("state = %s, want archiving", got.State)
	}
	if _, err := r.sched.Resume(t.Context(), scheduler.ResumeRequest{
		Owner: r.own, SandboxID: sbx.ID, SupersedeStopID: *got.StopOperationID,
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
}

// TestTakenOverStopKeepsLastWrites: a resume takes a stop over before its
// final generation and its boot fails for good. The last writes are only on
// node-a: while that node is full, and after it is lost, the older generation
// is not restored on node-b and the disk is not given up.
func TestTakenOverStopKeepsLastWrites(t *testing.T) {
	for _, internal := range []bool{true, false} {
		t.Run(map[bool]string{true: "internal stop", false: "requested stop"}[internal], func(t *testing.T) {
			r := newRsmEnv(t, "node-a", "node-b")
			a := r.nodes["node-a"]
			sbx := r.bootWithNote(t, "node-a", "in the store")
			nlGeneration(t, r, sbx)
			r.writeNote(t, a, sbx.ID, "only on node-a")
			a.setStartErr(status.Error(codes.InvalidArgument, "this disk does not boot"))
			keptTakeOver(t, r, sbx, internal)
			if !mustProcess(t, r.w) {
				t.Fatal("resume job not claimed")
			}
			down := r.sandbox(t, r.own, sbx.ID)
			if down.State != db.StateArchived || down.ErrorReason != "boot_failed" {
				t.Fatalf("after the failed boot: %s %q", down.State, down.ErrorReason)
			}
			unchanged := func(when string) {
				t.Helper()
				got := r.sandbox(t, r.own, sbx.ID)
				if got.Version != down.Version || derefString(got.DiskNodeID) != "node-a" || !a.hasVM(t, sbx.ID) {
					t.Fatalf("%s: %s v%d (was v%d) disk on %v, want the disk kept on node-a",
						when, got.State, got.Version, down.Version, got.DiskNodeID)
				}
				if ev := r.evictions(t, sbx.ID); len(ev) != 0 {
					t.Fatalf("%s: evictions = %+v", when, ev)
				}
			}

			r.fill(t, "node-a")
			_, err := r.sched.Resume(t.Context(), scheduler.ResumeRequest{Owner: r.own, SandboxID: sbx.ID})
			if !errors.Is(err, db.ErrKeptDiskUnsaved) || !errors.Is(err, db.ErrNoCapacity) {
				t.Errorf("resume with node-a full = %v, want ErrKeptDiskUnsaved with ErrNoCapacity", err)
			}
			unchanged("node-a full")

			w := nlWorker(t, r, nlGrace, nil)
			nlLoseA(t, r)
			w.ReapOnce(t.Context())
			unchanged("node-a lost")

			nlReturnA(t, r, w)
			keptRoom(t, r, "node-a", 0)
			a.setStartErr(nil)
			r.resume(t, sbx.ID)
			mustProcess(t, r.w)
			if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.KeptDiskUnsaved {
				t.Fatalf("once the disk boots: %s unsaved %v", got.State, got.KeptDiskUnsaved)
			}
			keptNote(t, a, sbx.ID, "only on node-a")
			if got := r.stop(t, sbx.ID); got.KeptDiskUnsaved {
				t.Fatal("a normal stop after READY left the disk unsaved")
			}
		})
	}
}

// keptFinalizeStore runs before in front of every stop finalization.
type keptFinalizeStore struct {
	*db.Store
	before func()
}

func (s *keptFinalizeStore) FinalizeSandboxStop(ctx context.Context, jobID uuid.UUID, worker string, token uuid.UUID, p db.FinalizeStopParams) (db.Sandbox, db.StopOperation, error) {
	s.before()
	return s.Store.FinalizeSandboxStop(ctx, jobID, worker, token, p)
}

// TestTakenOverStopAlreadySaved (control): the worker completed the stop's
// final generation before the resume took the stop over, so a failed boot
// leaves the disk unmarked and another node may restore it. The same holds when
// the stop's first job failed and the job the reaper queued cut the generation.
func TestTakenOverStopAlreadySaved(t *testing.T) {
	for _, requeued := range []bool{false, true} {
		t.Run(map[bool]string{false: "first job", true: "job queued again by the reaper"}[requeued], func(t *testing.T) {
			takenOverSavedStop(t, requeued)
		})
	}
}

func takenOverSavedStop(t *testing.T, requeued bool) {
	t.Helper()
	r := newRsmEnv(t, "node-a", "node-b")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "in the final generation")
	a.setStartErr(status.Error(codes.InvalidArgument, "this disk does not boot"))
	store := &keptFinalizeStore{Store: r.store, before: func() {
		op := r.sandbox(t, r.own, sbx.ID).StopOperationID
		if _, err := r.sched.Resume(t.Context(), scheduler.ResumeRequest{
			Owner: r.own, SandboxID: sbx.ID, SupersedeStopID: *op,
		}); err != nil {
			t.Errorf("resume: %v", err)
		}
	}}
	w := genWorker(t, r.lifecycleEnv, store, r.mem, lifecycle.Options{})
	r.acceptStop(t, r.own, sbx.ID, false)
	if requeued {
		if _, err := r.store.Pool().Exec(t.Context(), `
			UPDATE jobs SET state = 'failed', attempts = max_attempts
			WHERE sandbox_id = $1 AND kind = 'sandbox.stop'`, sbx.ID); err != nil {
			t.Fatal(err)
		}
		w.ReapOnce(t.Context())
		if n := r.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.stop' AND state = 'queued'`, sbx.ID); n != 1 {
			t.Fatalf("stop jobs queued by the reaper = %d, want 1", n)
		}
	}
	mustProcess(t, w) // the stop, taken over right before its end
	if !mustProcess(t, w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateArchived || got.ErrorReason != "boot_failed" || got.KeptDiskUnsaved {
		t.Fatalf("sandbox = %s %q unsaved %v, want archived boot_failed and saved", got.State, got.ErrorReason, got.KeptDiskUnsaved)
	}
	r.fill(t, "node-a")
	r.resume(t, sbx.ID)
	mustProcess(t, r.w)
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || derefString(got.NodeID) != "node-b" {
		t.Fatalf("after the resume: %s on %v, want ready on node-b", got.State, got.NodeID)
	}
	keptNote(t, r.nodes["node-b"], sbx.ID, "in the final generation")
}
