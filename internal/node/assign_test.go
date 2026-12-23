package node

// Warm-pool VMs, AssignVM and the machine id in the node: the create rules,
// the records in vm.json, what each boot passes to QEMU, and AssignVM's rule
// table with a scripted guest. The real guest's SetHostname is the guest
// package's business; here it is a stand-in that records its calls.

import (
	"context"
	"strings"
	"sync"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const assignTestMachineID = "0123456789abcdef0123456789abcdef"

// assignTestGuest answers SetHostname from a script and records the names it
// was given.
type assignTestGuest struct {
	mu    sync.Mutex
	err   error // fails SetHostname with it when not nil
	names []string
}

// assignTestBoot is the guest of one boot: the real one, with SetHostname
// answered by the shared script.
type assignTestBoot struct {
	guestv1.GuestServer
	script *assignTestGuest
}

func (g *assignTestGuest) wrap(real guestv1.GuestServer) guestv1.GuestServer {
	return &assignTestBoot{GuestServer: real, script: g}
}

func (b *assignTestBoot) SetHostname(ctx context.Context, req *guestv1.SetHostnameRequest) (*guestv1.SetHostnameResponse, error) {
	return b.script.setHostname(ctx, req)
}

func (g *assignTestGuest) setHostname(_ context.Context, req *guestv1.SetHostnameRequest) (*guestv1.SetHostnameResponse, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err != nil {
		return nil, g.err
	}
	g.names = append(g.names, req.GetHostname())
	return &guestv1.SetHostnameResponse{}, nil
}

func (g *assignTestGuest) setErr(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

func (g *assignTestGuest) given() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.names...)
}

// assignTestEnv is a node with one scripted guest and a record of every QEMU
// configuration it was launched with.
type assignTestEnv struct {
	*resetvmEnv
	guest *assignTestGuest
	mu    sync.Mutex
	cfgs  []qemu.Config
}

func assignTestSetup(t *testing.T) *assignTestEnv {
	t.Helper()
	a := &assignTestEnv{guest: &assignTestGuest{}}
	a.resetvmEnv = resetvmSetup(t, resetvmOptions{wrapGuest: a.guest.wrap})
	prev := a.h.launcher.onStart
	a.h.launcher.onStart = func(cfg qemu.Config) {
		a.mu.Lock()
		a.cfgs = append(a.cfgs, cfg)
		a.mu.Unlock()
		prev(cfg)
	}
	a.srv.mu.Lock()
	a.srv.onPowerdown = func() { a.h.launcher.lastProcess().exit(nil) }
	a.srv.mu.Unlock()
	return a
}

// lastConfig is the configuration of the latest launch.
func (a *assignTestEnv) lastConfig(t *testing.T) qemu.Config {
	t.Helper()
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.cfgs) == 0 {
		t.Fatal("no QEMU launch recorded")
	}
	return a.cfgs[len(a.cfgs)-1]
}

func (a *assignTestEnv) request(id string) *nodev1.CreateVMRequest {
	return &nodev1.CreateVMRequest{SandboxId: id, HoldIngress: true,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}}
}

// createPool boots the fixture's VM as a pool VM with a machine id.
func (a *assignTestEnv) createPool(t *testing.T) *nodev1.VM {
	t.Helper()
	req := a.request(a.id)
	// No hold_ingress: a pool VM holds its ingress by itself.
	req.Pool, req.HoldIngress, req.MachineId = true, false, assignTestMachineID
	vm, err := a.h.mg.CreateVM(t.Context(), req)
	if err != nil {
		t.Fatalf("CreateVM(pool): %v", err)
	}
	a.proc = a.h.launcher.lastProcess()
	return vm
}

func (a *assignTestEnv) assign(id, hostname string) (*nodev1.VM, error) {
	return a.h.mg.AssignVM(a.ctx(), &nodev1.AssignVMRequest{SandboxId: id, Hostname: hostname})
}

func (a *assignTestEnv) ctx() context.Context { return a.h.t.Context() }

func (a *assignTestEnv) stop(t *testing.T) {
	t.Helper()
	if _, err := a.h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: a.id, GraceSeconds: 1}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
}

func (a *assignTestEnv) start(t *testing.T) *nodev1.VM {
	t.Helper()
	vm, err := a.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: a.id, HoldIngress: true})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	return vm
}

// wantRecord checks the VM's vm.json.
func (a *assignTestEnv) wantRecord(t *testing.T, id string, pool, assigned bool, hostname string) {
	t.Helper()
	meta, err := a.h.mg.store.ReadVM(id)
	if err != nil {
		t.Fatalf("ReadVM(%s): %v", id, err)
	}
	if meta.Pool != pool || meta.Assigned != assigned || meta.Hostname != hostname {
		t.Errorf("vm.json: pool=%v assigned=%v hostname=%q; want %v %v %q",
			meta.Pool, meta.Assigned, meta.Hostname, pool, assigned, hostname)
	}
}

func assignTestMeta(pool, assigned bool, hostname string) storage.VMMeta {
	return storage.VMMeta{SandboxID: "bx_66666666", Pool: pool, Assigned: assigned, Hostname: hostname}
}

func TestAssignDecide(t *testing.T) {
	tests := []struct {
		name     string
		pool     bool
		assigned bool
		hostname string
		ask      string
		want     assignAction
		code     codes.Code
	}{
		{"pool VM", true, false, "", "a", assignNow, codes.OK},
		{"assigned, same name", false, true, "a", "a", assignDone, codes.OK},
		{"assigned, other name", false, true, "a", "b", assignRefused, codes.FailedPrecondition},
		{"never pool, no hostname", false, false, "", "a", assignRefused, codes.FailedPrecondition},
		{"never pool, same hostname", false, false, "a", "a", assignRefused, codes.FailedPrecondition},
		{"never pool, other hostname", false, false, "b", "a", assignRefused, codes.FailedPrecondition},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta := assignTestMeta(tt.pool, tt.assigned, tt.hostname)
			got, err := assignDecide(meta, tt.ask)
			if got != tt.want || status.Code(err) != tt.code {
				t.Errorf("assignDecide = %v, %v; want %v, code %v", got, err, tt.want, tt.code)
			}
		})
	}
}

// TestAssignVMRules runs the rule table against the node: the argument checks,
// the first assignment with its effects on the guest and on vm.json, a repeat
// and another hostname, and a VM that never was a pool VM.
func TestAssignVMRules(t *testing.T) {
	a := assignTestSetup(t)
	pool := a.createPool(t)
	if !pool.GetPool() || !pool.GetIngressHeld() {
		t.Fatalf("pool VM: pool=%v ingress_held=%v", pool.GetPool(), pool.GetIngressHeld())
	}
	if cfg := a.lastConfig(t); cfg.Hostname != "" || cfg.MachineID != assignTestMachineID {
		t.Errorf("pool boot: hostname=%q machine id set=%v", cfg.Hostname, cfg.MachineID != "")
	}
	a.wantRecord(t, a.id, true, false, "")

	for _, h := range []string{"", "bad host", "-x", strings.Repeat("a", 64) + ".b"} {
		_, err := a.assign(a.id, h)
		wantCode(t, err, codes.InvalidArgument)
	}
	_, err := a.assign(ids.Sandbox(), "pool-a")
	wantCode(t, err, codes.NotFound)
	if got := a.guest.given(); len(got) != 0 {
		t.Fatalf("refused calls reached the guest: %q", got)
	}

	got, err := a.assign(a.id, "pool-a")
	if err != nil {
		t.Fatalf("AssignVM: %v", err)
	}
	if got.GetPool() || got.GetState() != nodev1.VMState_VM_STATE_READY || !got.GetIngressHeld() {
		t.Errorf("assigned VM: pool=%v state=%s ingress_held=%v; want false, READY, true", got.GetPool(), got.GetState(), got.GetIngressHeld())
	}
	if names := a.guest.given(); len(names) != 1 || names[0] != "pool-a" {
		t.Errorf("the guest was given %q, want [pool-a]", names)
	}
	a.wantRecord(t, a.id, false, true, "pool-a")
	if view := resetvmState(t, a.h.mg, a.id); view.GetPool() {
		t.Error("GetVM still reports pool after AssignVM")
	}

	if _, err := a.assign(a.id, "pool-a"); err != nil {
		t.Errorf("a repeated AssignVM: %v", err)
	}
	if names := a.guest.given(); len(names) != 1 {
		t.Errorf("a repeated AssignVM called the guest again: %q", names)
	}
	_, err = a.assign(a.id, "pool-b")
	wantCode(t, err, codes.FailedPrecondition)
	a.wantRecord(t, a.id, false, true, "pool-a")

	// A VM created with that very hostname, not for the pool, is not assigned.
	plainID := ids.Sandbox()
	req := a.request(plainID)
	req.Hostname = "pool-a"
	if _, err := a.h.mg.CreateVM(a.ctx(), req); err != nil {
		t.Fatalf("CreateVM(plain): %v", err)
	}
	_, err = a.assign(plainID, "pool-a")
	wantCode(t, err, codes.FailedPrecondition)
	a.wantRecord(t, plainID, false, false, "pool-a")
}

// TestAssignVMStoppedAndBoots: a STOPPED pool VM is refused and stays one; the
// pool state survives StopVM, StartVM and a node restart; after the assignment
// every boot carries the hostname.
func TestAssignVMStoppedAndBoots(t *testing.T) {
	a := assignTestSetup(t)
	a.createPool(t)
	a.stop(t)
	_, err := a.assign(a.id, "pool-a")
	wantCode(t, err, codes.FailedPrecondition)
	if vm := resetvmState(t, a.h.mg, a.id); !vm.GetPool() {
		t.Error("a refused AssignVM ended the pool state")
	}

	// A node restart over the stopped pool VM.
	h := stopStartReopen(t, a.h, "/nonexistent/qemu-system-x86_64", nil, nil)
	if vm := resetvmState(t, h.mg, a.id); !vm.GetPool() {
		t.Fatal("a node restart lost VM.pool")
	}
	meta, err := h.mg.store.ReadVM(a.id)
	if err != nil || !meta.Pool || meta.MachineID != assignTestMachineID {
		t.Fatalf("vm.json after the restart: %+v, %v", meta, err)
	}
	// The reopened node has its own launcher: go on with the first one.
	a.h = h
	prev := h.launcher.onStart
	h.launcher.onStart = func(cfg qemu.Config) {
		a.mu.Lock()
		a.cfgs = append(a.cfgs, cfg)
		a.mu.Unlock()
		prev(cfg)
	}
	a.start(t)
	if cfg := a.lastConfig(t); cfg.Hostname != "" || cfg.MachineID != assignTestMachineID {
		t.Errorf("pool restart: hostname=%q, machine id kept=%v", cfg.Hostname, cfg.MachineID == assignTestMachineID)
	}
}

// TestAssignVMHostnameOnLaterBoots: after AssignVM a stop and start boots with
// the assigned hostname and the same machine id.
func TestAssignVMHostnameOnLaterBoots(t *testing.T) {
	a := assignTestSetup(t)
	a.createPool(t)
	if _, err := a.assign(a.id, "pool-a"); err != nil {
		t.Fatal(err)
	}
	a.stop(t)
	vm := a.start(t)
	if vm.GetPool() {
		t.Error("a start brought the pool state back")
	}
	if cfg := a.lastConfig(t); cfg.Hostname != "pool-a" || cfg.MachineID != assignTestMachineID {
		t.Errorf("boot after AssignVM: hostname=%q, machine id kept=%v", cfg.Hostname, cfg.MachineID == assignTestMachineID)
	}
}

// TestAssignVMGuestFailures: a guest that predates SetHostname leaves a pool
// VM, any other guest failure persists nothing, and the call can be repeated.
func TestAssignVMGuestFailures(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"agent predates the call", status.Error(codes.Unimplemented, "unknown method"), codes.Unimplemented},
		{"guest refuses", status.Error(codes.InvalidArgument, "no"), codes.InvalidArgument},
		{"guest fails", status.Error(codes.Internal, "boom"), codes.Internal},
		{"guest unknown error", status.Error(codes.Unknown, "boom"), codes.Unavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := assignTestSetup(t)
			a.createPool(t)
			a.guest.setErr(tt.err)
			_, err := a.assign(a.id, "pool-a")
			wantCode(t, err, tt.want)
			a.wantRecord(t, a.id, true, false, "")
			if vm := resetvmState(t, a.h.mg, a.id); !vm.GetPool() {
				t.Error("a failed AssignVM ended the pool state")
			}
			a.guest.setErr(nil)
			if _, err := a.assign(a.id, "pool-a"); err != nil {
				t.Fatalf("AssignVM after the failure: %v", err)
			}
			a.wantRecord(t, a.id, false, true, "pool-a")
		})
	}
}

// TestAssignVMConcurrent: of several AssignVMs with different hostnames one
// wins and the others are FAILED_PRECONDITION; the guest hears one name, the
// same that vm.json holds.
func TestAssignVMConcurrent(t *testing.T) {
	a := assignTestSetup(t)
	a.createPool(t)
	const n = 8
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, n)
	names := make([]string, n)
	for i := range n {
		names[i] = "pool-" + string(rune('a'+i))
		wg.Go(func() {
			<-start
			_, errs[i] = a.assign(a.id, names[i])
		})
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range errs {
		switch status.Code(err) {
		case codes.OK:
			if winner >= 0 {
				t.Fatalf("two AssignVMs won: %q and %q", names[winner], names[i])
			}
			winner = i
		case codes.FailedPrecondition:
		default:
			t.Errorf("AssignVM(%q): %v", names[i], err)
		}
	}
	if winner < 0 {
		t.Fatal("no AssignVM won")
	}
	if got := a.guest.given(); len(got) != 1 || got[0] != names[winner] {
		t.Errorf("the guest was given %q, want [%s]", got, names[winner])
	}
	a.wantRecord(t, a.id, false, true, names[winner])
}

// TestCreateVMPoolAndMachineID: the create rules of pool and machine_id, the
// record, and that an existing VM ignores both.
func TestCreateVMPoolAndMachineID(t *testing.T) {
	a := assignTestSetup(t)
	m := a.h.mg
	req := a.request(a.id)
	req.Pool, req.Hostname = true, "pool-host"
	_, err := m.CreateVM(a.ctx(), req)
	wantCode(t, err, codes.InvalidArgument)
	for _, mid := range []string{"0123", strings.Repeat("0", 32), strings.Repeat("A", 32), strings.Repeat("g", 32), strings.Repeat("a", 33), strings.Repeat("a", 31)} {
		req := a.request(a.id)
		req.MachineId = mid
		_, err := m.CreateVM(a.ctx(), req)
		wantCode(t, err, codes.InvalidArgument)
		if strings.Contains(err.Error(), mid) {
			t.Errorf("the error quotes the machine id: %v", err)
		}
	}
	if _, err := m.GetVM(a.ctx(), &nodev1.GetVMRequest{SandboxId: a.id}); status.Code(err) != codes.NotFound {
		t.Fatalf("a refused CreateVM left a VM: %v", err)
	}

	a.createPool(t)
	meta, err := m.store.ReadVM(a.id)
	if err != nil {
		t.Fatal(err)
	}
	if !meta.Pool || meta.MachineID != assignTestMachineID {
		t.Fatalf("vm.json: pool=%v machine id kept=%v", meta.Pool, meta.MachineID == assignTestMachineID)
	}

	// An existing VM: whatever the repeated request says, nothing changes.
	again := a.request(a.id)
	again.MachineId = strings.Repeat("b", 32)
	again.Hostname = "other"
	vm, err := m.CreateVM(a.ctx(), again)
	if err != nil {
		t.Fatalf("CreateVM of an existing VM: %v", err)
	}
	if !vm.GetPool() {
		t.Error("a repeated CreateVM changed the pool state")
	}
	again.MachineId = "bad"
	if _, err := m.CreateVM(a.ctx(), again); err != nil {
		t.Errorf("a repeated CreateVM with a bad machine id: %v", err)
	}
	if meta, _ = m.store.ReadVM(a.id); meta.MachineID != assignTestMachineID || meta.Hostname != "" {
		t.Errorf("a repeated CreateVM changed vm.json: %+v", meta)
	}

	// Without a machine id nothing is passed.
	plain := ids.Sandbox()
	if _, err := m.CreateVM(a.ctx(), a.request(plain)); err != nil {
		t.Fatal(err)
	}
	if cfg := a.lastConfig(t); cfg.MachineID != "" {
		t.Error("a VM without a machine id was launched with one")
	}
	if meta, _ = m.store.ReadVM(plain); meta.Pool || meta.MachineID != "" {
		t.Errorf("a plain VM's record: %+v", meta)
	}
}

func TestInfoAssign(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !info.GetAssign() {
		t.Error("Info.assign is false")
	}
	if info.GetMemorySnapshots() {
		t.Error("Info.memory_snapshots is true: memory snapshots are not built yet")
	}
}

// TestAssignVMPoolStartHolds: a pool VM started again with hold_ingress false
// still holds its ingress, and is still a pool VM; once assigned, a start
// decides the hold by its request as for any VM.
func TestAssignVMPoolStartHolds(t *testing.T) {
	a := assignTestSetup(t)
	a.createPool(t)
	a.stop(t)
	vm, err := a.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: a.id, HoldIngress: false})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if !vm.GetPool() || !vm.GetIngressHeld() {
		t.Fatalf("pool VM started without hold_ingress: pool=%v ingress_held=%v; want true, true", vm.GetPool(), vm.GetIngressHeld())
	}

	if _, err := a.assign(a.id, "pool-a"); err != nil {
		t.Fatal(err)
	}
	a.stop(t)
	vm, err = a.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: a.id, HoldIngress: false})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if vm.GetPool() || vm.GetIngressHeld() {
		t.Errorf("assigned VM started without hold_ingress: pool=%v ingress_held=%v; want false, false", vm.GetPool(), vm.GetIngressHeld())
	}
}

// TestAssignVMPoolStartRefusesHostname: StartVM of a STOPPED pool VM with a
// hostname is INVALID_ARGUMENT and starts nothing; the VM stays a stopped
// pool VM that a start without hostname boots.
func TestAssignVMPoolStartRefusesHostname(t *testing.T) {
	a := assignTestSetup(t)
	a.createPool(t)
	a.stop(t)
	starts := len(a.cfgs)
	_, err := a.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: a.id, Hostname: "pool-a", HoldIngress: true})
	wantCode(t, err, codes.InvalidArgument)
	vm := resetvmState(t, a.h.mg, a.id)
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || !vm.GetPool() {
		t.Errorf("after the refused start: state %s, pool %v; want STOPPED, true", vm.GetState(), vm.GetPool())
	}
	a.mu.Lock()
	launched := len(a.cfgs) - starts
	a.mu.Unlock()
	if launched != 0 {
		t.Errorf("the refused start launched %d VMs", launched)
	}
	a.wantRecord(t, a.id, true, false, "")
	if started := a.start(t); !started.GetPool() {
		t.Error("the VM is no pool VM after a start without hostname")
	}
	if cfg := a.lastConfig(t); cfg.Hostname != "" {
		t.Errorf("hostname %q on a pool boot", cfg.Hostname)
	}
}
