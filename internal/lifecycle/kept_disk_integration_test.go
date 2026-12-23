package lifecycle_test

// A failed VM keeps its disk. The server archives a sandbox whose VM failed or
// is off instead of deleting the VM, and a resume boots the kept disk. These
// tests use only what the first server of this kind already had (plus the
// fake's Fail), so they also run against the older code, where the ones about
// a kept disk fail; kept_disk_guard_integration_test.go holds the ones that
// need the new store methods. PostgreSQL plus nodefakes through the gateway; they skip
// unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// keptFail fails sandboxID's VM on the fake.
func keptFail(t *testing.T, n *nodefake.Node, sandboxID, msg string) {
	t.Helper()
	if !n.Fail(sandboxID, msg) {
		t.Fatalf("%s has no READY VM to fail", sandboxID)
	}
}

// keptArchive runs one reaper round and the stop job it accepted.
func keptArchive(t *testing.T, r *rsmEnv, sandboxID, reason string) db.Sandbox {
	t.Helper()
	r.w.ReapOnce(t.Context())
	if got := r.sandbox(t, r.own, sandboxID); got.State != db.StateArchiving || got.ErrorReason != reason {
		t.Fatalf("after the reaper: %s %q, want archiving %q", got.State, got.ErrorReason, reason)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("stop job not claimed")
	}
	got := r.sandbox(t, r.own, sandboxID)
	if got.State != db.StateArchived || got.ErrorReason != reason || got.StoppedAt == nil {
		t.Fatalf("after the stop: %s %q stopped %v, want archived %q", got.State, got.ErrorReason, got.StoppedAt, reason)
	}
	return got
}

// keptAccepted fails the test unless the reaper's last round accepted the
// internal stop of sandboxID's broken VM and deleted nothing.
func keptAccepted(t *testing.T, e *lifecycleEnv, own uuid.UUID, sandboxID, reason string, deletes []string) {
	t.Helper()
	got := e.sandbox(t, own, sandboxID)
	if got.State != db.StateArchiving || got.ErrorReason != reason || len(deletes) != 0 {
		t.Fatalf("after the reaper: %s %q, DeleteVM calls %v; want archiving %q and no DeleteVM",
			got.State, got.ErrorReason, deletes, reason)
	}
}

// keptNote fails the test unless note.txt on the node holds want.
func keptNote(t *testing.T, n *rsmNode, sandboxID, want string) {
	t.Helper()
	b, err := os.ReadFile(rsmNotePath(n, sandboxID))
	if err != nil || string(b) != want {
		t.Fatalf("note on %s = %q, %v; want %q", n.id, b, err, want)
	}
}

// keptEventReasons counts the events of one type that carry reason.
func keptEventReasons(t *testing.T, e *lifecycleEnv, sandboxID, eventType, reason string) int64 {
	t.Helper()
	return e.count(t, `SELECT count(*) FROM sandbox_events
		WHERE sandbox_id = $1 AND type = $2 AND data->>'reason' = $3`, sandboxID, eventType, reason)
}

// TestFailedVMIsArchivedAndResumes: the VM fails, the sandbox is archived with
// the reason on its row and events, is not started again by itself, and a
// resume boots the same disk.
func TestFailedVMIsArchivedAndResumes(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "written before the crash")
	keptFail(t, a.Node, sbx.ID, "qemu exited")

	got := keptArchive(t, r, sbx.ID, "vm_failed")
	if derefString(got.DiskNodeID) != "node-a" {
		t.Fatalf("disk node = %v, want node-a", got.DiskNodeID)
	}
	if res := r.nodeReserved(t, "node-a"); res.VCPUs != 0 || res.MemoryMiB != 0 || res.DiskGiB != sbx.Desired.DiskGiB {
		t.Fatalf("node reservation = %+v, want only the disk", res)
	}
	for _, typ := range []string{"stop.requested", "stop.completed", "state.archived"} {
		if n := keptEventReasons(t, r.lifecycleEnv, sbx.ID, typ, "vm_failed"); n != 1 {
			t.Errorf("%s events with the reason = %d, want 1", typ, n)
		}
	}
	for range 3 {
		r.w.ReapOnce(t.Context())
		mustProcess(t, r.w)
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateArchived {
		t.Fatalf("state = %s after more reaper rounds, want archived: nothing resumes it by itself", got.State)
	}
	if _, starts, _ := a.counts(); starts != 0 {
		t.Fatalf("StartVM calls = %d without a resume", starts)
	}

	r.resume(t, sbx.ID)
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || got.ErrorReason != "" {
		t.Fatalf("after the resume: %s %q", got.State, got.ErrorReason)
	}
	keptNote(t, a, sbx.ID, "written before the crash")
	if res := r.nodeReserved(t, "node-a"); res != sbx.Desired {
		t.Fatalf("node reservation after the resume = %+v, want %+v", res, sbx.Desired)
	}
}

// TestStoppedVMIsArchived: a VM that is off while its sandbox is ready (a
// guest poweroff, a restarted host) is archived as vm_stopped.
func TestStoppedVMIsArchived(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "powered off")
	if _, err := a.Node.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: sbx.ID}); err != nil {
		t.Fatal(err)
	}
	keptArchive(t, r, sbx.ID, "vm_stopped")
	keptNote(t, a, sbx.ID, "powered off")
}

// TestFencedVMIsNotArchived (control): a VM the node's self-fence stopped is
// started again, not archived.
func TestFencedVMIsNotArchived(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	sbx := r.bootWithNote(t, "node-a", "fenced")
	r.nodes["node-a"].Node.Fence()
	r.w.ReapOnce(t.Context())
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
		t.Fatalf("state = %s, want ready", got.State)
	}
}

// keptPhase1Node answers like the node of the first release: the messages hold
// only the fields that release had, and there is no SnapshotVM.
type keptPhase1Node struct{ *genNode }

func keptPhase1VM(vm *nodev1.VM, err error) (*nodev1.VM, error) {
	if err != nil {
		return nil, err
	}
	return &nodev1.VM{
		SandboxId: vm.GetSandboxId(), State: vm.GetState(), Image: vm.GetImage(),
		FromSnapshot: vm.GetFromSnapshot(), Resources: vm.GetResources(),
		CreatedAtUnixMs: vm.GetCreatedAtUnixMs(), Error: vm.GetError(),
		StartedAtUnixMs: vm.GetStartedAtUnixMs(),
	}, nil
}

func (n *keptPhase1Node) Info(ctx context.Context, req *nodev1.InfoRequest) (*nodev1.InfoResponse, error) {
	in, err := n.genNode.Info(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nodev1.InfoResponse{
		NodeId: in.GetNodeId(), Vcpus: in.GetVcpus(), MemoryMib: in.GetMemoryMib(),
		DiskFreeMib: in.GetDiskFreeMib(), CpuModel: in.GetCpuModel(), QemuVersion: in.GetQemuVersion(),
		Images: in.GetImages(), Snapshots: in.GetSnapshots(), DefaultImage: in.GetDefaultImage(),
	}, nil
}

func (n *keptPhase1Node) GetVM(ctx context.Context, req *nodev1.GetVMRequest) (*nodev1.VM, error) {
	return keptPhase1VM(n.genNode.GetVM(ctx, req))
}

func (n *keptPhase1Node) CreateVM(ctx context.Context, req *nodev1.CreateVMRequest) (*nodev1.VM, error) {
	return keptPhase1VM(n.genNode.CreateVM(ctx, req))
}

func (n *keptPhase1Node) StartVM(ctx context.Context, req *nodev1.StartVMRequest) (*nodev1.VM, error) {
	return keptPhase1VM(n.genNode.StartVM(ctx, req))
}

func (n *keptPhase1Node) StopVM(ctx context.Context, req *nodev1.StopVMRequest) (*nodev1.VM, error) {
	return keptPhase1VM(n.genNode.StopVM(ctx, req))
}

func (n *keptPhase1Node) ListVMs(ctx context.Context, req *nodev1.ListVMsRequest) (*nodev1.ListVMsResponse, error) {
	list, err := n.genNode.ListVMs(ctx, req)
	if err != nil {
		return nil, err
	}
	out := &nodev1.ListVMsResponse{}
	for _, vm := range list.GetVms() {
		old, _ := keptPhase1VM(vm, nil)
		out.Vms = append(out.Vms, old)
	}
	return out, nil
}

func (n *keptPhase1Node) SnapshotVM(context.Context, *nodev1.SnapshotVMRequest) (*nodev1.Generation, error) {
	return nil, status.Error(codes.Unimplemented, "method SnapshotVM not implemented")
}

// TestFailedVMOnPhase1Node: a node of the first release has no SnapshotVM and
// reports neither hydration nor features. The sandbox is archived all the
// same and resumes, with and without an object store on the server.
func TestFailedVMOnPhase1Node(t *testing.T) {
	for _, withStore := range []bool{false, true} {
		t.Run(map[bool]string{false: "no object store", true: "object store"}[withStore], func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			fake := nodefake.New("node-a", t.TempDir())
			fake.VCPUs, fake.MemoryMiB = 64, 256<<10
			e.watch("node-a", fake)
			n := &keptPhase1Node{&genNode{Node: fake}}
			genServe(t, e, "node-a", n)
			own := e.owner(t)
			w := e.worker(t, lifecycle.Options{})
			if withStore {
				w = genWorker(t, e, e.store, memstore.New(), lifecycle.Options{})
			}
			sbx := genCreate(t, e, w, own, nil)
			keptFail(t, fake, sbx.ID, "qemu exited")
			w.ReapOnce(t.Context())
			keptAccepted(t, e, own, sbx.ID, "vm_failed", n.deleteCalls())
			if !mustProcess(t, w) {
				t.Fatal("stop job not claimed")
			}
			if got := e.sandbox(t, own, sbx.ID); got.State != db.StateArchived || got.ErrorReason != "vm_failed" ||
				derefString(got.DiskNodeID) != "node-a" {
				t.Fatalf("sandbox = %s %q disk %v", got.State, got.ErrorReason, got.DiskNodeID)
			}
			if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID}); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !mustProcess(t, w) {
				t.Fatal("resume job not claimed")
			}
			if got := e.sandbox(t, own, sbx.ID); got.State != db.StateReady || got.ErrorReason != "" {
				t.Fatalf("after the resume: %s %q, want ready", got.State, got.ErrorReason)
			}
			if d := n.deleteCalls(); len(d) != 0 {
				t.Fatalf("DeleteVM calls: %v", d)
			}
		})
	}
}

// TestFailedVMSnapshotsOff: the disk of a sandbox with snapshots off outlives
// the server's own stop and resumes; the user's next stop erases it as always.
func TestFailedVMSnapshotsOff(t *testing.T) {
	for _, tc := range []struct {
		name          string
		joined, force bool
	}{
		{name: "internal stop alone"},
		{name: "user stop joins it", joined: true},
		{name: "forced user stop joins it", joined: true, force: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, n, mem := genSetup(t, true)
			own := e.owner(t)
			w := genWorker(t, e, e.store, mem, lifecycle.Options{})
			sbx := genCreate(t, e, w, own, new(false))
			keptFail(t, n.Node, sbx.ID, "qemu exited")
			w.ReapOnce(t.Context())
			keptAccepted(t, e, own, sbx.ID, "vm_failed", n.deleteCalls())
			if tc.joined {
				internal := e.sandbox(t, own, sbx.ID)
				if op := e.acceptStop(t, own, sbx.ID, tc.force); op.ID != derefString(internal.StopOperationID) {
					t.Fatalf("user stop got operation %s, want the internal stop's %v", op.ID, internal.StopOperationID)
				}
			}
			if !mustProcess(t, w) {
				t.Fatal("stop job not claimed")
			}
			got := e.sandbox(t, own, sbx.ID)
			if got.State != db.StateArchived || got.ErrorReason != "vm_failed" || derefString(got.DiskNodeID) != "node-a" {
				t.Fatalf("sandbox = %s %q disk %v, want archived with its disk", got.State, got.ErrorReason, got.DiskNodeID)
			}
			if _, err := n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID}); err != nil {
				t.Fatalf("VM after the stop: %v", err)
			}

			if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID}); err != nil {
				t.Fatalf("resume: %v", err)
			}
			if !mustProcess(t, w) {
				t.Fatal("resume job not claimed")
			}
			if got := e.sandbox(t, own, sbx.ID); got.State != db.StateReady {
				t.Fatalf("state after the resume = %s", got.State)
			}
			e.acceptStop(t, own, sbx.ID, false)
			if !mustProcess(t, w) {
				t.Fatal("user stop job not claimed")
			}
			if got := e.sandbox(t, own, sbx.ID); got.State != db.StateArchived || got.DiskNodeID != nil {
				t.Fatalf("after the user's stop: %s disk %v, want erased", got.State, got.DiskNodeID)
			}
			if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID}); !errors.Is(err, db.ErrSnapshotsDisabled) {
				t.Fatalf("resume of an erased disk: %v, want ErrSnapshotsDisabled", err)
			}
		})
	}
}

// TestOldReasonDoesNotMakeAStopInternal: a reason left on a ready row must not
// turn the user's stop of a sandbox with snapshots off into one that keeps
// the disk.
func TestOldReasonDoesNotMakeAStopInternal(t *testing.T) {
	e, n, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, new(false))
	if _, err := e.store.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET error_reason = 'vm_failed' WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	e.acceptStop(t, own, sbx.ID, false)
	if got := e.sandbox(t, own, sbx.ID); got.ErrorReason != "" {
		t.Fatalf("reason = %q on a requested stop, want none", got.ErrorReason)
	}
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	if _, err := n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("VM after the user's stop: %v, want NOT_FOUND", err)
	}
}

// TestFailedVMStopFailureNeverDeletes: while the node cannot prove QEMU dead,
// StopVM fails; the stop keeps failing past its job's attempts, nothing is
// deleted or archived, and it finishes once the node can.
func TestFailedVMStopFailureNeverDeletes(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	w := provisionReady(t, e, own, res)
	id := res.Sandbox.ID
	keptFail(t, n.Node, id, "qemu may still run")
	n.setStopHook(func(context.Context, *nodev1.StopVMRequest) (*nodev1.VM, error) {
		return nil, status.Error(codes.Internal, "qemu not proven dead")
	})
	w.ReapOnce(t.Context())
	keptAccepted(t, e, own, id, "vm_failed", n.deleteCalls())
	deadline := time.Now().Add(30 * time.Second)
	for e.count(t, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.stop' AND state = 'failed'`, id) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the stop job never exhausted its attempts")
		}
		w.ReapOnce(t.Context())
		mustProcess(t, w)
		if _, err := e.store.Pool().Exec(t.Context(),
			`UPDATE jobs SET run_after = now() WHERE sandbox_id = $1 AND state = 'queued'`, id); err != nil {
			t.Fatal(err)
		}
	}
	op, err := e.store.LatestSandboxStop(t.Context(), own, id)
	if err != nil || op.Status != db.StopFailing {
		t.Fatalf("stop = %+v, %v; want failing", op, err)
	}
	if got := e.sandbox(t, own, id); got.State != db.StateArchiving {
		t.Fatalf("state = %s, want archiving", got.State)
	}
	if d := n.deleteCalls(); len(d) != 0 {
		t.Fatalf("DeleteVM calls: %v", d)
	}
	n.setStopHook(nil)
	waitFor(t, "archived once StopVM works", func() bool {
		w.ReapOnce(t.Context())
		mustProcess(t, w)
		return e.sandbox(t, own, id).State == db.StateArchived
	})
	if d := n.deleteCalls(); len(d) != 0 {
		t.Fatalf("DeleteVM calls: %v", d)
	}
}

// TestResumeTakesOverInternalStop: a resume accepted before the stop job ran
// finds the VM still FAILED, stops it and boots the disk.
func TestResumeTakesOverInternalStop(t *testing.T) {
	r := newRsmEnv(t, "node-a")
	a := r.nodes["node-a"]
	sbx := r.bootWithNote(t, "node-a", "resumed at once")
	keptFail(t, a.Node, sbx.ID, "qemu exited")
	r.w.ReapOnce(t.Context())
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateArchiving {
		t.Fatalf("state after the reaper = %s", got.State)
	}
	if _, err := r.sched.Resume(t.Context(), scheduler.ResumeRequest{
		Owner: r.own, SandboxID: sbx.ID, SupersedeStopID: *got.StopOperationID,
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if !mustProcess(t, r.w) {
		t.Fatal("resume job not claimed")
	}
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
		t.Fatalf("state after the resume = %s %q", got.State, got.ErrorReason)
	}
	keptNote(t, a, sbx.ID, "resumed at once")
	if res := r.nodeReserved(t, "node-a"); res != sbx.Desired {
		t.Fatalf("node reservation = %+v, want %+v", res, sbx.Desired)
	}
}

// TestKeptDiskThatDoesNotBoot: the disk stays through two resumes whose boot
// fails for good.
func TestKeptDiskThatDoesNotBoot(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	w := provisionReady(t, e, own, res)
	id := res.Sandbox.ID
	keptFail(t, n.Node, id, "qemu exited")
	w.ReapOnce(t.Context())
	keptAccepted(t, e, own, id, "vm_failed", n.deleteCalls())
	mustProcess(t, w)
	n.setStartHook(func(context.Context, *nodev1.StartVMRequest) (*nodev1.VM, error) {
		return nil, status.Error(codes.InvalidArgument, "this disk does not boot")
	})
	for i := range 2 {
		if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: id}); err != nil {
			t.Fatalf("resume %d: %v", i+1, err)
		}
		if !mustProcess(t, w) {
			t.Fatal("resume job not claimed")
		}
		w.ReapOnce(t.Context())
		if got := e.sandbox(t, own, id); got.State != db.StateArchived || got.ErrorReason != "boot_failed" {
			t.Fatalf("after failed resume %d: %s %q", i+1, got.State, got.ErrorReason)
		}
		if c := keptEventReasons(t, e, id, "state.archived", "boot_failed"); c != int64(i+1) {
			t.Fatalf("state.archived events with boot_failed = %d, want %d", c, i+1)
		}
	}
	if d := n.deleteCalls(); len(d) != 0 {
		t.Fatalf("DeleteVM calls: %v", d)
	}
	n.setStartHook(nil)
	if _, err := e.store.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: id}); err != nil {
		t.Fatal(err)
	}
	mustProcess(t, w)
	if got := e.sandbox(t, own, id); got.State != db.StateReady {
		t.Fatalf("state once the disk boots = %s", got.State)
	}
}

// keptErrorRow puts a ready sandbox into the state the older server left when
// its DeleteVM did not go through: error, nothing reserved.
func keptErrorRow(t *testing.T, e *lifecycleEnv, own uuid.UUID, id, reason string) db.Sandbox {
	t.Helper()
	cur := e.sandbox(t, own, id)
	out, err := e.store.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: id, Owner: own, FromStates: []db.SandboxState{cur.State},
		ExpectedVersion: cur.Version, To: db.StateError, ErrorReason: reason,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.store.ReleaseSandboxReservation(t.Context(), own, id); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestOldErrorRowIsArchived: an error row of the older server whose VM still
// exists is archived with its disk. The disk is reserved again exactly once,
// the room the node reports stays what it was, and the counters end at zero
// after the delete.
func TestOldErrorRowIsArchived(t *testing.T) {
	for _, early := range []bool{false, true} {
		t.Run(map[bool]string{false: "stopped then resumed", true: "resume takes the stop over"}[early], func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			n := e.startNode(t, "node-a")
			own := e.owner(t)
			res := e.createSandbox(t, own, "node-a", 2)
			w := provisionReady(t, e, own, res)
			id := res.Sandbox.ID
			disk := res.Sandbox.Desired.DiskGiB
			keptFail(t, n.Node, id, "qemu exited")
			keptErrorRow(t, e, own, id, "vm_failed")
			room := func() int64 {
				return e.count(t, `SELECT total_disk_gib - reserved_disk_gib FROM nodes WHERE id = 'node-a'`)
			}
			before := room()

			w.ReapOnce(t.Context())
			got := e.sandbox(t, own, id)
			if got.State != db.StateArchiving || got.ErrorReason != "vm_failed" {
				t.Fatalf("after the reaper: %s %q, want archiving vm_failed", got.State, got.ErrorReason)
			}
			if r := e.nodeReserved(t, "node-a"); r != (db.Resources{DiskGiB: disk}) {
				t.Fatalf("node after the acceptance = %+v, want the disk only", r)
			}
			if after := room(); after != before {
				t.Fatalf("disk room = %d after the acceptance, was %d: the kept disk counts twice", after, before)
			}
			params := db.ResumeParams{Owner: own, SandboxID: id}
			if early {
				params.SupersedeStopID = *got.StopOperationID
			} else {
				mustProcess(t, w)
				if got := e.sandbox(t, own, id); got.State != db.StateArchived {
					t.Fatalf("after the stop: %s", got.State)
				}
				if r := e.nodeReserved(t, "node-a"); r != (db.Resources{DiskGiB: disk}) {
					t.Fatalf("node after the stop = %+v", r)
				}
			}
			if _, err := e.store.AcceptSandboxResume(t.Context(), params); err != nil {
				t.Fatalf("resume: %v", err)
			}
			mustProcess(t, w)
			if got := e.sandbox(t, own, id); got.State != db.StateReady || got.Reserved != got.Desired {
				t.Fatalf("after the resume: %s reserved %+v want %+v", got.State, got.Reserved, got.Desired)
			}
			if r := e.nodeReserved(t, "node-a"); r != res.Sandbox.Desired {
				t.Fatalf("node after the resume = %+v, want %+v", r, res.Sandbox.Desired)
			}
			if d := n.deleteCalls(); len(d) != 0 {
				t.Fatalf("DeleteVM calls: %v", d)
			}
			if _, _, err := e.store.AcceptSandboxDeletion(t.Context(), own, id, db.DeletionExplicit); err != nil {
				t.Fatal(err)
			}
			mustProcess(t, w)
			if r := e.nodeReserved(t, "node-a"); r != (db.Resources{}) {
				t.Fatalf("node after the delete = %+v", r)
			}
		})
	}
}

// TestMissingDiskErrorRowWhoseVMReturns: a stop that found no VM left its
// operation failing. When the VM shows up after all, its sandbox is archived
// in spite of that open operation.
func TestMissingDiskErrorRowWhoseVMReturns(t *testing.T) {
	e := newLifecycleEnv(t)
	e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
	n := e.startNode(t, "node-a")
	own := e.owner(t)
	res := e.createSandbox(t, own, "node-a", 2)
	w := provisionReady(t, e, own, res)
	id := res.Sandbox.ID
	if _, err := n.Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	old := e.acceptStop(t, own, id, false)
	mustProcess(t, w)
	if got := e.sandbox(t, own, id); got.State != db.StateError || got.ErrorReason != "vm_missing" {
		t.Fatalf("fixture: %s %q, want error vm_missing", got.State, got.ErrorReason)
	}
	if _, err := n.Node.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Node.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatal(err)
	}
	w.ReapOnce(t.Context())
	mustProcess(t, w)
	if got := e.sandbox(t, own, id); got.State != db.StateArchived || got.ErrorReason != "vm_missing" {
		t.Fatalf("sandbox = %s %q, want archived with the row's vm_missing", got.State, got.ErrorReason)
	}
	if op, err := e.store.StopOperation(t.Context(), own, id, old.ID); err != nil || op.Status != db.StopSuperseded {
		t.Fatalf("old stop = %+v, %v; want superseded", op, err)
	}
}

// TestFailedVMMidHydration: a sandbox whose disk is still being restored
// fails. It is archived without a final generation, keeps its restore source
// alive for the collector and continues from its node's state after a resume,
// with what it wrote since.
func TestFailedVMMidHydration(t *testing.T) {
	r := newHydrEnv(t, map[string]time.Duration{"node-b": time.Hour}, "node-a", "node-b")
	b := r.nodes["node-b"]
	sbx := r.bootWithNote(t, "node-a", "from the source")
	r.stop(t, sbx.ID)
	source, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("final generation: %v, %v", ok, err)
	}
	r.fill(t, "node-a")
	r.resume(t, sbx.ID)
	mustProcess(t, r.w)
	r.writeNote(t, b, sbx.ID, "written after the restore")
	_, _, snapshots := b.counts()
	keptFail(t, b.Node, sbx.ID, "hydration: object store unreachable")

	got := keptArchive(t, r, sbx.ID, "hydration_failed")
	if _, _, after := b.counts(); after != snapshots {
		t.Errorf("SnapshotVM calls = %d, was %d: a lazy disk must not be snapshotted", after, snapshots)
	}
	if latest, _, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID); err != nil || latest.ID != source.ID {
		t.Errorf("latest generation = %v, %v; want the source only", latest.ID, err)
	}
	if !got.HydrationPending {
		t.Error("hydration_pending was cleared by the stop")
	}
	if !hydrLive(t, r, source.ManifestKey) {
		t.Error("the restore source of an archived, unhydrated sandbox is not live")
	}
	r.resume(t, sbx.ID)
	mustProcess(t, r.w)
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady || !got.HydrationPending || derefString(got.NodeID) != "node-b" {
		t.Fatalf("after the resume: %s pending=%v on %v", got.State, got.HydrationPending, got.NodeID)
	}
	keptNote(t, b, sbx.ID, "written after the restore")
	if !hydrLive(t, r, source.ManifestKey) {
		t.Error("the restore source is not live after the resume")
	}
}

// TestDeleteAroundInternalStop: a user's delete takes the VM and every
// reservation with it, whether it comes before the internal stop is accepted,
// while it waits for its job, or after it archived the sandbox.
func TestDeleteAroundInternalStop(t *testing.T) {
	for _, step := range []string{"before", "during", "after"} {
		t.Run(step, func(t *testing.T) {
			r := newRsmEnv(t, "node-a")
			a := r.nodes["node-a"]
			sbx := r.bootWithNote(t, "node-a", "to delete")
			keptFail(t, a.Node, sbx.ID, "qemu exited")
			switch step {
			case "during":
				r.w.ReapOnce(t.Context())
				if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateArchiving {
					t.Fatalf("state = %s, want archiving", got.State)
				}
			case "after":
				keptArchive(t, r, sbx.ID, "vm_failed")
			}
			if _, _, err := r.store.AcceptSandboxDeletion(t.Context(), r.own, sbx.ID, db.DeletionExplicit); err != nil {
				t.Fatal(err)
			}
			waitFor(t, "VM deleted and nothing reserved", func() bool {
				mustProcess(t, r.w)
				r.w.ReapOnce(t.Context())
				return !a.hasVM(t, sbx.ID) && r.nodeReserved(t, "node-a") == (db.Resources{})
			})
		})
	}
}

// TestFailedUnfenceIsArchived: a fenced VM whose restart fails after the node
// cleared the fence mark is archived, not restarted again.
func TestFailedUnfenceIsArchived(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		after        func(*testing.T, *lifecycleNode, string)
	}{
		{"left failed", "vm_failed", func(t *testing.T, n *lifecycleNode, id string) { keptFail(t, n.Node, id, "qemu exited") }},
		{"left stopped", "vm_stopped", func(t *testing.T, n *lifecycleNode, id string) {
			if _, err := n.Node.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id}); err != nil {
				t.Error(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newLifecycleEnv(t)
			e.registerNode(t, "node-a", db.Resources{VCPUs: 4, MemoryMiB: 4096, DiskGiB: 20})
			n := e.startNode(t, "node-a")
			own := e.owner(t)
			res := e.createSandbox(t, own, "node-a", 2)
			w := provisionReady(t, e, own, res)
			id := res.Sandbox.ID
			n.Node.Fence()
			n.setStartHook(func(ctx context.Context, req *nodev1.StartVMRequest) (*nodev1.VM, error) {
				if _, err := n.Node.StartVM(ctx, req); err != nil {
					return nil, err
				}
				tc.after(t, n, id)
				return nil, status.Error(codes.Internal, "boot failed")
			})
			// The first round starts the fenced VM again, which fails; the
			// second finds what that start left.
			w.ReapOnce(t.Context())
			if !mustProcess(t, w) {
				t.Fatal("unfence job not claimed")
			}
			w.ReapOnce(t.Context())
			keptAccepted(t, e, own, id, tc.reason, n.deleteCalls())
			waitFor(t, "archived", func() bool {
				w.ReapOnce(t.Context())
				mustProcess(t, w)
				return e.sandbox(t, own, id).State == db.StateArchived
			})
			if got := e.sandbox(t, own, id); got.ErrorReason != tc.reason {
				t.Fatalf("reason = %q, want %q", got.ErrorReason, tc.reason)
			}
			if c := len(n.startCalls()); c != 1 {
				t.Fatalf("StartVM calls = %d, want 1", c)
			}
			if d := n.deleteCalls(); len(d) != 0 {
				t.Fatalf("DeleteVM calls: %v", d)
			}
		})
	}
}
