package node

import (
	"slices"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// probeTestRecorder records the memory probe's calls.
type probeTestRecorder struct {
	mu  sync.Mutex
	got map[string][]memoryPoint
}

func (r *probeTestRecorder) probe(id string, p memoryPoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.got == nil {
		r.got = map[string][]memoryPoint{}
	}
	r.got[id] = append(r.got[id], p)
}

// take returns and forgets what id passed.
func (r *probeTestRecorder) take(id string) []memoryPoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.got[id]
	delete(r.got, id)
	return out
}

// TestMemoryProbeOffInProduction: no configuration a production node can
// have sets the memory probe, so every probe call is a no-op.
func TestMemoryProbeOffInProduction(t *testing.T) {
	for name, configure := range map[string]func(*Config){
		"Plain":            nil,
		"MemorySnapshotOn": func(cfg *Config) { cfg.MemorySnapshotsMax = 1 << 40; cfg.memoryRun = newMemTestHelper(t).run },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{configure: configure})
			if h.mg.memProbe != nil {
				t.Fatal("the memory probe is set in a production config")
			}
			h.mg.probeMemory("bx_none", pointSuspendMarked) // must not panic
		})
	}
}

// TestMemoryProbePoints: the point lists are what the crash sweep relies
// on: every name once, the default subset drawn from them in their order.
func TestMemoryProbePoints(t *testing.T) {
	all := slices.Concat(memorySuspendPoints, memoryResumePoints)
	seen := map[memoryPoint]bool{}
	for _, p := range all {
		if p == "" || seen[p] {
			t.Fatalf("point %q is empty or listed twice", p)
		}
		seen[p] = true
	}
	last := -1
	for _, p := range memoryCrashDefault {
		i := slices.Index(all, p)
		if i < 0 {
			t.Fatalf("default point %q is not a probe point", p)
		}
		if i <= last {
			t.Fatalf("default point %q is out of order", p)
		}
		last = i
	}
}

// TestMemoryProbeOrder: a suspend that keeps the RAM passes every suspend
// point once, in order, and a memory resume every resume point: the probe
// reaches each gap the crash sweep kills the node at, and no other.
func TestMemoryProbeOrder(t *testing.T) {
	rec := &probeTestRecorder{}
	r := resumeSetup(t, func(cfg *Config) { cfg.memoryProbe = rec.probe })
	if got := rec.take(r.id); len(got) != 0 {
		t.Fatalf("a create passed memory points %q", got)
	}
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	if got := rec.take(r.id); !slices.Equal(got, memorySuspendPoints) {
		t.Fatalf("the suspend passed\n%q\nwant\n%q", got, memorySuspendPoints)
	}
	r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	if got := rec.take(r.id); !slices.Equal(got, memoryResumePoints) {
		t.Fatalf("the resume passed\n%q\nwant\n%q", got, memoryResumePoints)
	}
	// A plain stop and a disk boot pass none.
	r.stop(r.id)
	r.start(&nodev1.StartVMRequest{SandboxId: r.id}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if got := rec.take(r.id); len(got) != 0 {
		t.Fatalf("a stop and a disk boot passed memory points %q", got)
	}
}
