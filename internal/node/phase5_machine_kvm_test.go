package node

import (
	"context"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestKVMMachineVersioned boots a real VM with the machine type the node's own
// CPU probe resolved from the q35 alias and proves the running QEMU carries
// exactly that versioned type (its /proc cmdline) and that vm.json records it,
// after the first boot and after a stop and start. It needs
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run TestKVMMachineVersioned -timeout 20m
//
// It uses the unjailed launcher; the jailed argv is built by the same
// qemu.Config.machineArg, covered by the qemu and jailer unit tests.
func TestKVMMachineVersioned(t *testing.T) {
	imageDir := requireKVM(t)
	cpuModel, _ := kvmCPUOverride()
	if cpuModel == "" {
		cpuModel = "host"
	}
	ev, err := qemu.ProbeCPU(t.Context(), qemu.CPUOption{Model: cpuModel}, qemu.CPUProbeOptions{})
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if !qemu.ValidMachineName(ev.Machine) {
		t.Fatalf("the probe resolved machine %q, want a versioned pc-q35-X.Y", ev.Machine)
	}
	t.Logf("QEMU %s: q35 is %s", ev.QEMUVersion, ev.Machine)
	m := newKVMManagerWith(t, imageDir, func(c *Config) { c.Machine = ev.Machine })

	id := ids.Sandbox()
	if _, err := m.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}}); err != nil {
		t.Fatal(err)
	}
	// Not t.Context(): it is canceled before the cleanups run, and a delete
	// that fails on it leaves QEMU running, holding its vsock CID for the
	// next test.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("cleanup DeleteVM: %v", err)
		}
	})

	check := func(when string) {
		t.Helper()
		meta, err := m.store.ReadVM(id)
		if err != nil || meta.QEMU == nil || meta.QEMU.PID == 0 {
			t.Fatalf("%s: manifest %+v, %v", when, meta, err)
		}
		if meta.Machine != ev.Machine {
			t.Fatalf("%s: vm.json machine %q, want %q", when, meta.Machine, ev.Machine)
		}
		raw, err := os.ReadFile("/proc/" + strconv.Itoa(meta.QEMU.PID) + "/cmdline")
		if err != nil {
			t.Fatalf("%s: %v", when, err)
		}
		args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
		i := slices.Index(args, "-machine")
		if i < 0 || i+1 >= len(args) || args[i+1] != ev.Machine+",accel=kvm" {
			t.Fatalf("%s: running QEMU -machine %v, want %s,accel=kvm", when, args[i:min(i+2, len(args))], ev.Machine)
		}
	}
	check("first boot")
	if _, err := m.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 30}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	check("after stop and start")
}
