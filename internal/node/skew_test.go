package node

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The version skew between this node and an older one (before the versioned
// machine type): see storage's manifestSchemaLive and docs/node.md, "Rolling
// back".

const skewMachine = "pc-q35-8.2"

// skewManifestSchema reads the schemaVersion of a VM's vm.json as written.
func skewManifestSchema(t *testing.T, dataDir, id string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dataDir, "vms", id, "vm.json"))
	if err != nil {
		t.Errorf("read manifest: %v", err)
		return -1
	}
	var v struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Errorf("decode manifest: %v", err)
		return -1
	}
	return v.SchemaVersion
}

// skewStopProbe runs before and after the Stop of a fake QEMU: the moments
// just before the process ends and just after, before the stop's commit.
type skewStopProbe struct {
	*fakeProcess
	probe func(when string)
}

func (p skewStopProbe) Stop(ctx context.Context) error {
	p.probe("before the QEMU ends")
	err := p.fakeProcess.Stop(ctx)
	p.probe("after the QEMU ended, before the stop's commit")
	return err
}

// TestSkewManifestLiveWhileQEMUExists: a boot of a versioned machine has
// vm.json at version 2 (unreadable to an older node) before its QEMU starts,
// while it runs, and from its end until the stop's commit, which writes
// version 1 only after the process is proven gone. Never does a QEMU of a
// versioned machine run under a version 1 record.
func TestSkewManifestLiveWhileQEMUExists(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	note := func(when string, got int) {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, when)
		if got != 2 {
			t.Errorf("%s: vm.json schemaVersion %d, want 2", when, got)
		}
	}
	h := newHarness(t, harnessOptions{configure: func(c *Config) { c.Machine = skewMachine }})
	id := ids.Sandbox()
	boot := h.launcher.onStart
	h.launcher.onStart = func(cfg qemu.Config) {
		// Start is called with the launch intent written and no process yet.
		note("at the launch, before the QEMU exists", skewManifestSchema(t, h.dataDir, cfg.SandboxID))
		boot(cfg)
	}
	h.launcher.wrapProcess = func(p VMProcess) VMProcess {
		fp, ok := p.(*fakeProcess)
		if !ok {
			t.Errorf("launcher process %T", p)
			return p
		}
		return skewStopProbe{fakeProcess: fp, probe: func(when string) {
			note(when, skewManifestSchema(t, h.dataDir, id))
		}}
	}
	h.create(id, nil)
	note("running", skewManifestSchema(t, h.dataDir, id))
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	if got := skewManifestSchema(t, h.dataDir, id); got != 1 {
		t.Fatalf("stopped: vm.json schemaVersion %d, want 1 (an older node may read a stopped VM)", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) < 4 {
		t.Fatalf("probed %v: the launch, the running VM and both sides of the QEMU's end must be seen", seen)
	}
}

// skewOlderNodeRewrite rewrites vm.json as an older node's SetVMError (or any
// of its manifest writes) does: through its shorter record, without the
// fields it does not know, at version 1.
func skewOlderNodeRewrite(t *testing.T, dataDir, id string) {
	t.Helper()
	path := filepath.Join(dataDir, "vms", id, "vm.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"machine", "diskEpoch", "restoredFrom", "memory", "memoryRefused", "loading", "saving", "ingressHeld", "pool", "assigned", "machineId"} {
		delete(m, k)
	}
	m["schemaVersion"] = 1
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestSkewStoppedRecordRewrittenByOlderNode: a stopped VM whose record an
// older node rewrote (machine, diskEpoch, restoredFrom and the memory record
// gone) boots on this node with the node's pinned machine, a raised disk epoch
// and a disk boot. The memory snapshot file the dropped record named is erased
// at the restart (no record, so no file may load), so no RAM can be loaded over
// a disk whose epoch count was lost.
func TestSkewStoppedRecordRewrittenByOlderNode(t *testing.T) {
	h := newHarness(t, harnessOptions{configure: func(c *Config) { c.Machine = skewMachine }})
	id := ids.Sandbox()
	h.create(id, nil)
	if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		t.Fatal(err)
	}
	before := stopStartManifest(t, h.dataDir, id)
	if before.Machine != skewMachine || before.DiskEpoch == 0 {
		t.Fatalf("before: machine %q epoch %d", before.Machine, before.DiskEpoch)
	}
	// A memory snapshot file whose record the older node drops.
	memDir := filepath.Join(h.dataDir, "vms", id, "memory")
	if err := os.MkdirAll(memDir, 0o700); err != nil {
		t.Fatal(err)
	}
	memFile := filepath.Join(memDir, "mem-old.bbmem")
	if err := os.WriteFile(memFile, []byte("sealed ram"), 0o600); err != nil {
		t.Fatal(err)
	}
	skewOlderNodeRewrite(t, h.dataDir, id)

	var mu sync.Mutex
	var launched []string
	h2 := stopStartReopen(t, h, "", func(c *Config) { c.Machine = skewMachine }, nil)
	boot := h2.launcher.onStart
	h2.launcher.onStart = func(cfg qemu.Config) {
		boot(cfg)
		mu.Lock()
		defer mu.Unlock()
		launched = append(launched, cfg.EffectiveMachine())
	}
	if _, err := os.Stat(memFile); !os.IsNotExist(err) {
		t.Fatalf("the memory file of the dropped record is still there after the restart (stat: %v)", err)
	}
	vm, err := h2.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("state %s", vm.GetState())
	}
	after := stopStartManifest(t, h.dataDir, id)
	mu.Lock()
	defer mu.Unlock()
	if len(launched) != 1 || launched[0] != skewMachine {
		t.Fatalf("launched with %v, want one boot of %q", launched, skewMachine)
	}
	if after.Machine != skewMachine || after.DiskEpoch == 0 || after.RestoredFrom != "disk" || after.Memory != nil {
		t.Fatalf("after the boot: machine %q epoch %d restored %q memory %v", after.Machine, after.DiskEpoch, after.RestoredFrom, after.Memory)
	}
	if got := skewManifestSchema(t, h.dataDir, id); got != 2 {
		t.Fatalf("running again: vm.json schemaVersion %d, want 2", got)
	}
}

// TestSkewRecoveredMachine: the versioned machine of a launched argv, and
// nothing for the alias or a malformed value.
func TestSkewRecoveredMachine(t *testing.T) {
	for _, tt := range []struct {
		argv []string
		want string
	}{
		{[]string{"/q", "-machine", "pc-q35-8.2,accel=kvm"}, "pc-q35-8.2"},
		{[]string{"/q", "-machine", "pc-q35-10.0,accel=kvm", "-S"}, "pc-q35-10.0"},
		{[]string{"/q", "-machine", "q35,accel=kvm"}, ""},
		{[]string{"/q", "-machine", "pc-q35-8.2"}, ""},
		{[]string{"/q", "-machine", "pc-i440fx-8.2,accel=kvm"}, ""},
		{[]string{"/q", "-machine"}, ""},
		{[]string{"/q"}, ""},
	} {
		if got := recoveredMachine(tt.argv); got != tt.want {
			t.Errorf("recoveredMachine(%q) = %q, want %q", tt.argv, got, tt.want)
		}
	}
}
