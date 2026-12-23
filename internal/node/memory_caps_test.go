package node

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memcapsStatus is a /proc/<pid>/status with the given effective uid and
// ambient and bounding sets (hex, as the kernel writes them).
func memcapsStatus(euid, amb, bnd string) string {
	return "Name:\tbbraft-node\nUid:\t1000\t" + euid + "\t" + euid + "\t" + euid + "\n" +
		"CapInh:\t0000000000000000\nCapPrm:\t0000000000000000\nCapEff:\t0000000000000000\n" +
		"CapBnd:\t" + bnd + "\nCapAmb:\t" + amb + "\n"
}

// TestMemoryNeedsIPCLock: memory snapshots require that the helper hold
// CAP_IPC_LOCK after its exec (ambient for a normal user, the bounding set
// for root); without it the node's memory snapshots stay off from the start,
// the helper's keygen never runs, and the log says why. 0x4000 is bit 14,
// CAP_IPC_LOCK.
func TestMemoryNeedsIPCLock(t *testing.T) {
	const (
		ipcLock = "0000000000004000"
		allCaps = "000001ffffffffff"
		noCaps  = "0000000000000000"
		allBut  = "000001ffffffbfff" // every capability but CAP_IPC_LOCK
	)
	for _, tc := range []struct {
		name   string
		status string
		err    error
		on     bool
	}{
		{"UserAmbient", memcapsStatus("1000", ipcLock, allCaps), nil, true},
		{"UserNoAmbient", memcapsStatus("1000", noCaps, allCaps), nil, false},
		{"UserOtherAmbient", memcapsStatus("1000", "0000000000000001", allCaps), nil, false},
		{"RootBounding", memcapsStatus("0", noCaps, allCaps), nil, true},
		{"RootBoundingWithout", memcapsStatus("0", ipcLock, allBut), nil, false},
		{"NoUidLine", "CapAmb:\t" + ipcLock + "\nCapBnd:\t" + allCaps + "\n", nil, false},
		{"Unreadable", "", errors.New("no /proc"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &memEnv{t: t, helper: newMemTestHelper(t), q: &memTestQMP{}, guest: &memGuestState{}, faults: &memTestFaults{}}
			logs := &lazyKVMLog{}
			keygens := 0
			h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
				e.memConfigure(cfg)
				run := cfg.memoryRun
				cfg.memoryRun = func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
					if spec.Mode == memhelper.ModeKeygen {
						keygens++
					}
					return run(ctx, spec)
				}
				cfg.memoryCaps = func() (string, error) { return tc.status, tc.err }
				cfg.Log = slog.New(slog.NewTextHandler(logs, nil))
			}})
			info, err := h.mg.Info(t.Context(), &nodev1.InfoRequest{})
			if err != nil {
				t.Fatal(err)
			}
			said := strings.Contains(logs.tail(1<<20), "memory snapshots need CAP_IPC_LOCK")
			if tc.on {
				if !info.MemorySnapshots || keygens != 1 || said {
					t.Fatalf("with CAP_IPC_LOCK: memory_snapshots %v, %d keygens, log names the cap: %v; want on, 1, false", info.MemorySnapshots, keygens, said)
				}
				return
			}
			if info.MemorySnapshots || info.MemoryKeyId != "" || keygens != 0 || !said {
				t.Fatalf("without CAP_IPC_LOCK: memory_snapshots %v, key id %q, %d keygens, log names the cap: %v; want off, none, 0, true\nlog:\n%s",
					info.MemorySnapshots, info.MemoryKeyId, keygens, said, logs.tail(4<<10))
			}
		})
	}
}

// TestMemoryCapsSeam: a node with the real helper checks its own
// /proc/self/status; one with a fake helper checks nothing unless a test
// sets the status.
func TestMemoryCapsSeam(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	if h.mg.memCaps == nil {
		t.Fatal("the real helper without a CAP_IPC_LOCK check")
	}
	raw, err := h.mg.memCaps()
	if err != nil || !strings.Contains(raw, "\nCapAmb:") {
		t.Fatalf("memCaps does not read /proc/self/status: %q, %v", raw[:min(len(raw), 80)], err)
	}
	fake := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.memoryRun = func(context.Context, memhelper.Spec) (memhelper.Result, error) { return memhelper.Result{}, nil }
	}})
	if fake.mg.memCaps != nil {
		t.Fatal("a fake helper is checked for CAP_IPC_LOCK")
	}
}
