package lifecycle_test

// A create that takes a warm pool VM, end to end (Phase 5, B3): the scheduler's
// take, the provision job's AssignVM and start, its fallback to an ordinary
// CreateVM (decision Q5), a retried job, and pool VMs that give up their room
// deleted before the CreateVM that needed it. PostgreSQL plus nodefakes
// reached through nodelink; skipped unless BBRAFT_TEST_DATABASE_URL is set
// (dbtest.Open). The worker's node calls go through a recording wrapper
// (poolTakeClient); nodefake itself is unchanged. Helpers carry the poolTake
// prefix.

import (
	"context"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// poolTakeSize is the size of the "small" pool VMs these tests make.
var poolTakeSize = db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}

// poolTakeLog records the worker's CreateVM, DeleteVM and AssignVM calls in
// order ("create bx_...", "delete bx_...", "assign bx_... bx-...") and can make
// AssignVM fail.
type poolTakeLog struct {
	mu        sync.Mutex
	calls     []string
	assignErr func(call int) error // nil error: forward; called with the 1-based AssignVM count
	assigns   int
}

func (l *poolTakeLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *poolTakeLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// with reports the calls that start with prefix.
func (l *poolTakeLog) with(prefix string) []string {
	var out []string
	for _, c := range l.all() {
		if strings.HasPrefix(c, prefix) {
			out = append(out, c)
		}
	}
	return out
}

// poolTakeClient is the worker's node client with its calls recorded.
type poolTakeClient struct {
	lifecycle.NodeClient
	log *poolTakeLog
}

func (c poolTakeClient) CreateVM(ctx context.Context, in *nodev1.CreateVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c.log.add("create " + in.GetSandboxId())
	return c.NodeClient.CreateVM(ctx, in, opts...)
}

func (c poolTakeClient) DeleteVM(ctx context.Context, in *nodev1.DeleteVMRequest, opts ...grpc.CallOption) (*nodev1.DeleteVMResponse, error) {
	c.log.add("delete " + in.GetSandboxId())
	return c.NodeClient.DeleteVM(ctx, in, opts...)
}

func (c poolTakeClient) AssignVM(ctx context.Context, in *nodev1.AssignVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	c.log.add("assign " + in.GetSandboxId() + " " + in.GetHostname())
	c.log.mu.Lock()
	c.log.assigns++
	n, hook := c.log.assigns, c.log.assignErr
	c.log.mu.Unlock()
	if hook != nil {
		if err := hook(n); err != nil {
			return nil, err
		}
	}
	return c.NodeClient.AssignVM(ctx, in, opts...)
}

// poolTakeEnv is one node with the assign feature, a scheduler with the pool
// on and a worker whose node calls are recorded.
type poolTakeEnv struct {
	*rsmEnv
	log   *poolTakeLog
	w     *lifecycle.Worker
	sched *scheduler.Scheduler
}

func newPoolTakeEnv(t *testing.T) *poolTakeEnv {
	t.Helper()
	r := newRsmEnv(t, "node-a")
	rsmExec(t, r, `UPDATE nodes SET features = ARRAY['assign', 'environment', 'erase']`)
	p := &poolTakeEnv{rsmEnv: r, log: &poolTakeLog{}}
	p.w = genWorker(t, r.lifecycleEnv, r.store, r.mem, lifecycle.Options{
		Dial: func(nodeID string) (lifecycle.NodeClient, io.Closer, error) {
			c, closer, err := r.dial(nodeID)
			if err != nil {
				return nil, nil, err
			}
			return poolTakeClient{NodeClient: c, log: p.log}, closer, nil
		},
	})
	var err error
	p.sched, err = scheduler.New(scheduler.Options{
		Store: r.store, Log: quiet(), Pool: r.store, PoolMaxAge: time.Hour,
		Dial: func(nodeID string) (scheduler.NodeClient, io.Closer, error) {
			c, err := r.factory.Dial(nodeID)
			if err != nil {
				return nil, nil, err
			}
			return c, c, nil
		},
		FreshWithin: time.Minute, ProbeTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// readyVM boots a pool VM on node-a as the pool's filler does and records its
// row ready.
func (p *poolTakeEnv) readyVM(t *testing.T) db.PoolVM {
	t.Helper()
	token := uuid.NewV7()
	row, err := p.store.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
		ID: ids.Sandbox(), NodeID: "node-a", MachineType: "small", Reserve: poolTakeSize,
		Target: 100, Fresh: time.Minute, Lease: time.Minute, Token: token,
	})
	if err != nil {
		t.Fatal(err)
	}
	vm, err := p.nodes["node-a"].Node.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: row.ID, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
		Pool: true, HoldIngress: true, MachineId: row.MachineID,
	})
	if err != nil || !vm.GetPool() || vm.GetImage() != nodefake.Image {
		t.Fatalf("pool VM: %v, pool %v image %q", err, vm.GetPool(), vm.GetImage())
	}
	if err := p.store.MarkPoolVMReady(t.Context(), row.ID, token, vm.GetImage()); err != nil {
		t.Fatal(err)
	}
	row.State = db.PoolReady
	return row
}

// admit is an eligible create of a small sandbox through the scheduler.
func (p *poolTakeEnv) admit(t *testing.T, reserve db.Resources) db.CreateSandboxResult {
	t.Helper()
	res, err := p.sched.Admit(t.Context(), scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: p.own, MachineType: "small", Name: "take", Reserve: reserve, MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	return res
}

// ready runs jobs until the sandbox is ready.
func (p *poolTakeEnv) ready(t *testing.T, id string) db.Sandbox {
	t.Helper()
	waitFor(t, "sandbox "+id+" ready", func() bool {
		if _, err := p.w.ProcessNext(t.Context()); err != nil {
			t.Fatal(err)
		}
		return p.sandbox(t, p.own, id).State == db.StateReady
	})
	return p.sandbox(t, p.own, id)
}

// poolTakeRowGone fails unless the pool row is gone.
func poolTakeRowGone(t *testing.T, p *poolTakeEnv, id string) {
	t.Helper()
	if _, err := p.store.PoolVM(t.Context(), id); err == nil {
		t.Fatalf("pool row %s is still there", id)
	}
}

// poolTakeHostname is the hostname the sandbox gets: its id with "-".
func poolTakeHostname(id string) string { return strings.ReplaceAll(id, "_", "-") }

// TestPoolTakeCreateAssignsThePoolVM: a create takes the ready pool VM: the
// sandbox has its id and machine id, the job assigns it the bx- hostname and
// starts it without any CreateVM, and the pool row is gone.
func TestPoolTakeCreateAssignsThePoolVM(t *testing.T) {
	p := newPoolTakeEnv(t)
	row := p.readyVM(t)
	res := p.admit(t, poolTakeSize)
	if res.Sandbox.ID != row.ID || res.Sandbox.MachineID != row.MachineID {
		t.Fatalf("admitted %s (machine id %q), want the pool VM %s (%q)", res.Sandbox.ID, res.Sandbox.MachineID, row.ID, row.MachineID)
	}
	sbx := p.ready(t, row.ID)
	if calls := p.log.with("create "); len(calls) != 0 {
		t.Fatalf("CreateVM calls on the take path: %v", calls)
	}
	if got, want := p.log.with("assign "), []string{"assign " + row.ID + " " + poolTakeHostname(row.ID)}; !slices.Equal(got, want) {
		t.Fatalf("AssignVM calls %v, want %v", got, want)
	}
	if calls := p.log.with("delete "); len(calls) != 0 {
		t.Fatalf("DeleteVM calls: %v", calls)
	}
	if h := p.nodes["node-a"].Node.Hostname(row.ID); h != poolTakeHostname(row.ID) {
		t.Fatalf("the VM's hostname is %q", h)
	}
	vm, err := p.nodes["node-a"].Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: row.ID})
	if err != nil || vm.GetPool() || vm.GetIngressHeld() {
		t.Fatalf("VM after the start: %v, pool %v ingress held %v", err, vm.GetPool(), vm.GetIngressHeld())
	}
	if sbx.MachineID != row.MachineID {
		t.Fatalf("machine id %q", sbx.MachineID)
	}
	poolTakeRowGone(t, p, row.ID)
}

// TestPoolTakeFallsBack: when the pool VM can't be assigned (an old guest
// agent, a VM that is no pool VM, or one that is gone), the job deletes it,
// drops the row and creates the sandbox's VM as for any create, with the same
// id on the same node: the create is ready all the same.
func TestPoolTakeFallsBack(t *testing.T) {
	cases := []struct {
		name    string
		assign  error
		missing bool
		deletes int
	}{
		{"assign unimplemented", status.Error(codes.Unimplemented, "old guest agent"), false, 1},
		{"assign failed precondition", status.Error(codes.FailedPrecondition, "not a pool VM"), false, 1},
		{"vm gone", nil, true, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPoolTakeEnv(t)
			row := p.readyVM(t)
			if tc.assign != nil {
				p.log.assignErr = func(int) error { return tc.assign }
			}
			if tc.missing {
				if _, err := p.nodes["node-a"].Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: row.ID}); err != nil {
					t.Fatal(err)
				}
			}
			res := p.admit(t, poolTakeSize)
			if res.Sandbox.ID != row.ID {
				t.Fatalf("admitted %s, want %s", res.Sandbox.ID, row.ID)
			}
			p.ready(t, row.ID)
			calls := p.log.all()
			del := slices.Index(calls, "delete "+row.ID)
			create := slices.Index(calls, "create "+row.ID)
			if del < 0 || create < 0 || del > create {
				t.Fatalf("calls %v: want the delete before the create", calls)
			}
			if n := len(p.log.with("delete ")); n != tc.deletes {
				t.Fatalf("DeleteVM calls %d, want %d (%v)", n, tc.deletes, calls)
			}
			if n := len(p.log.with("create ")); n != 1 {
				t.Fatalf("CreateVM calls %d, want 1 (%v)", n, calls)
			}
			vm, err := p.nodes["node-a"].Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: row.ID})
			if err != nil || vm.GetPool() || vm.GetState() != nodev1.VMState_VM_STATE_READY {
				t.Fatalf("VM after the fallback: %v, pool %v state %s", err, vm.GetPool(), vm.GetState())
			}
			poolTakeRowGone(t, p, row.ID)
		})
	}
}

// TestPoolTakeRetriedJob: a job that dies around AssignVM is retried and ends
// ready with the one assignment: before the call reached the node, and after
// the node assigned but the answer was lost. No CreateVM, no DeleteVM.
func TestPoolTakeRetriedJob(t *testing.T) {
	cases := []struct {
		name      string
		afterNode bool
	}{
		{"before AssignVM", false},
		{"answer lost after AssignVM", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newPoolTakeEnv(t)
			row := p.readyVM(t)
			node := p.nodes["node-a"].Node
			p.log.assignErr = func(n int) error {
				if n != 1 {
					return nil
				}
				if tc.afterNode {
					if _, err := node.AssignVM(context.Background(), &nodev1.AssignVMRequest{
						SandboxId: row.ID, Hostname: poolTakeHostname(row.ID),
					}); err != nil {
						return err
					}
				}
				return status.Error(codes.Unavailable, "link lost")
			}
			res := p.admit(t, poolTakeSize)
			if !mustProcess(t, p.w) {
				t.Fatal("provision job not claimed")
			}
			if got := p.sandbox(t, p.own, res.Sandbox.ID); got.State == db.StateReady {
				t.Fatal("ready after a failed AssignVM")
			}
			if _, err := p.store.PoolVM(t.Context(), row.ID); err != nil {
				t.Fatalf("the taken row is gone before the VM was assigned: %v", err)
			}
			p.ready(t, row.ID)
			if n := len(p.log.with("assign ")); n != 2 {
				t.Fatalf("AssignVM calls %d, want 2", n)
			}
			if calls := append(p.log.with("create "), p.log.with("delete ")...); len(calls) != 0 {
				t.Fatalf("calls %v, want none", calls)
			}
			if h := node.Hostname(row.ID); h != poolTakeHostname(row.ID) {
				t.Fatalf("hostname %q", h)
			}
			poolTakeRowGone(t, p, row.ID)
		})
	}
}

// TestPoolTakeYieldDeletesBeforeCreate: on a full node, a create that takes
// no pool VM makes the oldest ready one give up its room; the job deletes it
// before its own CreateVM and drops its row; the other stays ready.
func TestPoolTakeYieldDeletesBeforeCreate(t *testing.T) {
	p := newPoolTakeEnv(t)
	older := p.readyVM(t)
	newer := p.readyVM(t)
	rsmExec(t, p.rsmEnv, `UPDATE nodes SET total_vcpus = reserved_vcpus,
		total_memory_mib = reserved_memory_mib, total_disk_gib = reserved_disk_gib`)
	// One pool VM's room, but another type: not a take, a yield of one.
	res, err := p.sched.Admit(t.Context(), scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: p.own, MachineType: "default", Name: "yield",
		Reserve: poolTakeSize, MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if res.Sandbox.ID == older.ID || res.Sandbox.ID == newer.ID {
		t.Fatal("a create of another type took a pool VM")
	}
	p.ready(t, res.Sandbox.ID)
	calls := p.log.all()
	del := slices.Index(calls, "delete "+older.ID)
	create := slices.Index(calls, "create "+res.Sandbox.ID)
	if del < 0 || create < 0 || del > create {
		t.Fatalf("calls %v: want the yielded VM deleted before the create", calls)
	}
	if slices.Contains(calls, "delete "+newer.ID) {
		t.Fatalf("calls %v: the newer pool VM was deleted too", calls)
	}
	poolTakeRowGone(t, p, older.ID)
	if row, err := p.store.PoolVM(t.Context(), newer.ID); err != nil || row.State != db.PoolReady {
		t.Fatalf("newer row: %+v, %v", row, err)
	}
	if p.nodes["node-a"].hasVM(t, older.ID) {
		t.Fatal("the yielded VM is still on the node")
	}
}

// TestPoolTakeYieldNotEnoughRoom: when the ready pool VMs can't make room,
// the create is refused as before and none of them is touched.
func TestPoolTakeYieldNotEnoughRoom(t *testing.T) {
	p := newPoolTakeEnv(t)
	row := p.readyVM(t)
	rsmExec(t, p.rsmEnv, `UPDATE nodes SET total_vcpus = reserved_vcpus,
		total_memory_mib = reserved_memory_mib, total_disk_gib = reserved_disk_gib`)
	_, err := p.sched.Admit(t.Context(), scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: p.own, MachineType: "default", Name: "big",
		Reserve: db.Resources{VCPUs: 2, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 5,
	})
	if err == nil {
		t.Fatal("a create with too little pool room was admitted")
	}
	if got, err := p.store.PoolVM(t.Context(), row.ID); err != nil || got.State != db.PoolReady {
		t.Fatalf("row: %+v, %v", got, err)
	}
	if calls := p.log.all(); len(calls) != 0 {
		t.Fatalf("node calls %v", calls)
	}
}

// TestM1fixYieldedRowDroppedMeanwhile: a create's yield commits, then disk
// pressure drops the node's pool rows (the yield's deleting row with them)
// before the job runs. The job still deletes the yielded VM before its
// CreateVM, and the create is ready.
func TestM1fixYieldedRowDroppedMeanwhile(t *testing.T) {
	p := newPoolTakeEnv(t)
	row := p.readyVM(t)
	rsmExec(t, p.rsmEnv, `UPDATE nodes SET total_vcpus = reserved_vcpus,
		total_memory_mib = reserved_memory_mib, total_disk_gib = reserved_disk_gib`)
	res, err := p.sched.Admit(t.Context(), scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: p.own, MachineType: "default", Name: "yield",
		Reserve: poolTakeSize, MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if got, err := p.store.PoolVM(t.Context(), row.ID); err != nil || got.State != db.PoolDeleting {
		t.Fatalf("yielded row: %+v, %v", got, err)
	}
	if n, err := p.store.DropNodePoolVMs(t.Context(), "node-a"); err != nil || n != 1 {
		t.Fatalf("DropNodePoolVMs = %d, %v; want 1", n, err)
	}
	p.ready(t, res.Sandbox.ID)
	calls := p.log.all()
	del := slices.Index(calls, "delete "+row.ID)
	create := slices.Index(calls, "create "+res.Sandbox.ID)
	if del < 0 || create < 0 || del > create {
		t.Fatalf("calls %v: want the yielded VM deleted before the create", calls)
	}
	if p.nodes["node-a"].hasVM(t, row.ID) {
		t.Fatal("the yielded VM is still on the node")
	}
}

// TestM1fixTakeSkipsATooOldVM: a ready pool VM older than -pool.max-age is
// not taken (the replacer deletes it); the create boots a VM of its own.
func TestM1fixTakeSkipsATooOldVM(t *testing.T) {
	p := newPoolTakeEnv(t)
	row := p.readyVM(t)
	rsmExec(t, p.rsmEnv, `UPDATE pool_vms SET ready_at = now() - interval '2 hours'`)
	res := p.admit(t, poolTakeSize)
	if res.Sandbox.ID == row.ID {
		t.Fatal("the too old pool VM was taken")
	}
	p.ready(t, res.Sandbox.ID)
	if calls := p.log.with("create "); !slices.Equal(calls, []string{"create " + res.Sandbox.ID}) {
		t.Fatalf("CreateVM calls %v, want one for the sandbox", calls)
	}
	if calls := p.log.with("assign "); len(calls) != 0 {
		t.Fatalf("AssignVM calls %v", calls)
	}
	if got, err := p.store.PoolVM(t.Context(), row.ID); err != nil || got.State != db.PoolReady {
		t.Fatalf("the too old row: %+v, %v", got, err)
	}
}
