package node

import (
	"net/netip"
	"os"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestBootsUseAndRecordTheMachine: every guest boot (CreateVM and the
// StartVM after a stop) launches with Config.Machine and records the same
// value in vm.json; a node without a resolved machine boots and records the
// q35 alias.
func TestBootsUseAndRecordTheMachine(t *testing.T) {
	for _, tt := range []struct{ name, machine, want string }{
		{"versioned", "pc-q35-10.0", "pc-q35-10.0"},
		{"dev fallback", "", "q35"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var mu sync.Mutex
			var launched []string
			h := newHarness(t, harnessOptions{configure: func(c *Config) { c.Machine = tt.machine }})
			boot := h.launcher.onStart
			h.launcher.onStart = func(cfg qemu.Config) {
				boot(cfg)
				mu.Lock()
				defer mu.Unlock()
				launched = append(launched, cfg.EffectiveMachine())
			}
			id := ids.Sandbox()
			h.create(id, nil)
			if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
				t.Fatal(err)
			}
			if got := stopStartManifest(t, h.dataDir, id).Machine; got != tt.want {
				t.Fatalf("recorded machine %q after the first boot, want %q", got, tt.want)
			}
			if _, err := h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id}); err != nil {
				t.Fatalf("StartVM: %v", err)
			}
			if got := stopStartManifest(t, h.dataDir, id).Machine; got != tt.want {
				t.Fatalf("recorded machine %q after the second boot, want %q", got, tt.want)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(launched) != 2 || launched[0] != tt.want || launched[1] != tt.want {
				t.Fatalf("launched with %v, want two boots of %q", launched, tt.want)
			}
		})
	}
}

// TestJailedArgvIdentityMachine: a recovered jailed argv must carry the machine
// the manifest recorded with the launch intent; a manifest without one (a VM
// that booted before the machine was recorded) means the q35 alias, as does the
// bare alias a node without a resolved type records. A manifest with neither
// a machine nor a boot history (restoredFrom) may also be one an older node
// rewrote, dropping both: the versioned machine of the argv, whose digest was
// proven before, is accepted then. A record with a boot history and no machine
// is not such a rewrite and still means the alias.
func TestJailedArgvIdentityMachine(t *testing.T) {
	tapFile, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	vhostFile, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tapFile.Close(); vhostFile.Close() })
	cfg := qemu.Config{
		SandboxID: "bx_aaaaaaaa", WorkDir: "/w", ImageDir: "/i", DiskPath: "/d",
		VCPUs: 1, MemoryMiB: 512, VsockCID: 5, Nested: qemu.NestedAuto,
		HostCPU: &qemu.HostCPU{Vendor: "GenuineIntel", Vmx: true, CPUs: 8},
		Network: &qemu.Network{
			GuestIP: netip.MustParseAddr("10.42.0.2"), PrefixLen: 16, Gateway: netip.MustParseAddr("10.42.0.1"),
			MAC: "52:54:00:aa:bb:cc", Resolvers: []netip.Addr{netip.MustParseAddr("1.1.1.1")},
			Tap: tapFile, Vhost: vhostFile,
		},
	}
	argvFor := func(machine string) []string {
		c := cfg
		c.Machine = machine
		args, err := c.JailedArgs()
		if err != nil {
			t.Fatal(err)
		}
		return append([]string{"/usr/bin/qemu"}, args...)
	}
	const bin = "/usr/bin/qemu"
	for _, tt := range []struct {
		name      string
		bootedAs  string // the Machine of the argv
		recorded  string // VMMeta.Machine
		restored  storage.RestoredFrom
		wantMatch bool
	}{
		{"versioned, recorded", "pc-q35-10.0", "pc-q35-10.0", storage.RestoredDisk, true},
		{"alias, no record (before this field)", "", "", "", true},
		{"alias, recorded as alias", "", "q35", storage.RestoredDisk, true},
		{"versioned argv, record rewritten by an older node", "pc-q35-8.2", "", "", true},
		{"versioned argv, no machine but a boot history", "pc-q35-10.0", "", storage.RestoredDisk, false},
		{"alias argv, versioned record", "", "pc-q35-10.0", storage.RestoredDisk, false},
		{"other version", "pc-q35-9.2", "pc-q35-10.0", storage.RestoredDisk, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			meta := storage.VMMeta{SandboxID: cfg.SandboxID, Machine: tt.recorded, RestoredFrom: tt.restored}
			err := jailedArgvIdentity(argvFor(tt.bootedAs), meta, bin, false)
			if (err == nil) != tt.wantMatch {
				t.Fatalf("jailedArgvIdentity = %v, want match=%t", err, tt.wantMatch)
			}
		})
	}
}
