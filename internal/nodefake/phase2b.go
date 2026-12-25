package nodefake

// Phase 2b: lazy restore, hydration progress, read order, prefetch,
// recent manifests and the self-fence.
//
// The fake restores the files of a manifest before READY either way (its
// "disk" is a tar of the VM directory), so every read is correct at once.
// With LazyRestore set, a restore that is not eager is reported as lazy:
// READY with hydrated=false, and chunks_done grows with the time the VM has
// been running until HydrateDuration has passed, then it is hydrated. A
// STOPPED VM's hydration pauses. The read order the fake reports is the
// prefetch list followed by the remaining data entries in index order (it
// cannot observe guest reads), cut at the limit, and becomes final when the
// VM is hydrated.

import (
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Limits of the Phase 2b contract (node.proto).
const (
	// MaxPrefetchChunks bounds CreateVMRequest.prefetch_chunks.
	MaxPrefetchChunks = 65536
	// MaxReadOrder bounds Hydration.read_order.
	MaxReadOrder = 4096
	// MaxRecentManifests bounds InfoResponse.recent_manifests.
	MaxRecentManifests = 64
)

// phase2b is the fake's Phase 2b state, embedded in Node.
type phase2b struct {
	// LazyRestore makes CreateVM from_manifest (without eager) report a lazy
	// restore, and Info report lazy_restore. Set before use.
	LazyRestore bool
	// HydrateDuration is how long a lazily restored VM runs before it is
	// hydrated. Zero means hydrated on the first look after READY. Set
	// before use.
	HydrateDuration time.Duration
	// SelfFenceSeconds is what Info reports; the fake fences only when Fence
	// is called. Set before use.
	SelfFenceSeconds uint32

	lazy   map[string]*lazyState // sandbox id → lazy restore in progress; guarded by Node.mu
	recent []string              // recent manifest keys, most recent first; guarded by Node.mu
}

// lazyState is one lazily restored VM's hydration clock.
type lazyState struct {
	ran   time.Duration // running time before since
	since time.Time     // zero while not running
	order []uint32      // the read order to report
}

// checkPhase2bLocked validates the Phase 2b fields of a CreateVM before the
// VM record exists. m is the loaded manifest (nil without from_manifest).
func checkPhase2b(req *nodev1.CreateVMRequest, m *snapformat.Manifest) error {
	if m == nil {
		if len(req.GetPrefetchChunks()) > 0 {
			return status.Error(codes.InvalidArgument, "prefetch_chunks needs from_manifest")
		}
		if req.GetEager() {
			return status.Error(codes.InvalidArgument, "eager needs from_manifest")
		}
		return nil
	}
	pf := req.GetPrefetchChunks()
	if len(pf) > MaxPrefetchChunks {
		return status.Errorf(codes.InvalidArgument, "prefetch_chunks has %d entries, at most %d", len(pf), MaxPrefetchChunks)
	}
	entries := make(map[uint64]bool, len(m.Chunks))
	for _, e := range m.Chunks {
		entries[e.Index] = true
	}
	seen := make(map[uint32]bool, len(pf))
	for _, i := range pf {
		if !entries[uint64(i)] {
			return status.Errorf(codes.InvalidArgument, "prefetch_chunks: %d is not an entry of the manifest", i)
		}
		if seen[i] {
			return status.Errorf(codes.InvalidArgument, "prefetch_chunks: %d repeats", i)
		}
		seen[i] = true
	}
	return nil
}

// dataEntries counts the manifest's non-zero entries (Hydration.chunks_total).
func dataEntries(m *snapformat.Manifest) uint64 {
	var n uint64
	for _, e := range m.Chunks {
		if !e.Zero {
			n++
		}
	}
	return n
}

// lazyOrder is the read order the fake reports for a lazy restore.
func lazyOrder(m *snapformat.Manifest, prefetch []uint32) []uint32 {
	order := slices.Clone(prefetch)
	seen := make(map[uint32]bool, len(order))
	for _, i := range order {
		seen[i] = true
	}
	for _, e := range m.Chunks {
		if len(order) >= MaxReadOrder {
			break
		}
		if i := uint32(e.Index); !e.Zero && !seen[i] {
			order = append(order, i)
		}
	}
	return order[:min(len(order), MaxReadOrder)]
}

// noteManifestLocked puts key first in the recent manifests. Callers hold
// n.mu.
func (n *Node) noteManifestLocked(key string) {
	n.recent = slices.DeleteFunc(n.recent, func(k string) bool { return k == key })
	n.recent = slices.Insert(n.recent, 0, key)
	n.recent = n.recent[:min(len(n.recent), MaxRecentManifests)]
}

// startLazyLocked records that vm became READY: a lazy restore's clock
// runs. Callers hold n.mu.
func (n *Node) startLazyLocked(id string, now time.Time) {
	if l := n.lazy[id]; l != nil && l.since.IsZero() {
		l.since = now
	}
}

// pauseLazyLocked stops a lazy restore's clock (the VM stopped). Callers
// hold n.mu.
func (n *Node) pauseLazyLocked(id string, now time.Time) {
	if l := n.lazy[id]; l != nil && !l.since.IsZero() {
		l.ran += now.Sub(l.since)
		l.since = time.Time{}
	}
}

// refreshLocked brings vm's hydration up to now. Callers hold n.mu.
func (n *Node) refreshLocked(vm *nodev1.VM) {
	l := n.lazy[vm.SandboxId]
	h := vm.GetHydration()
	if l == nil || h == nil || h.Hydrated {
		return
	}
	now := time.Now()
	ran := l.ran
	if !l.since.IsZero() {
		ran += now.Sub(l.since)
	}
	if ran >= n.HydrateDuration && (vm.StartedAtUnixMs != 0) {
		h.Hydrated, h.HydratedAtUnixMs, h.ChunksDone = true, now.UnixMilli(), h.ChunksTotal
		h.ReadOrder, h.ReadOrderFinal = l.order, true
		delete(n.lazy, vm.SandboxId)
		return
	}
	if n.HydrateDuration > 0 {
		h.ChunksDone = min(h.ChunksTotal, uint64(float64(h.ChunksTotal)*float64(ran)/float64(n.HydrateDuration)))
	}
	// The order seen so far: a share of the final list, in order.
	if h.ChunksTotal > 0 {
		k := int(uint64(len(l.order)) * h.ChunksDone / h.ChunksTotal)
		h.ReadOrder = l.order[:k]
	}
}

// view refreshes and copies vm. Callers hold n.mu.
func (n *Node) viewLocked(vm *nodev1.VM) *nodev1.VM {
	n.refreshLocked(vm)
	out := cloneVM(vm)
	n.phase3ViewLocked(out)
	n.phase4ViewLocked(out)
	n.phase5ViewLocked(out)
	n.phase7ViewLocked(out)
	return out
}

// Fence simulates the self-fence: every READY or BOOTING VM stops at once
// (boots are cancelled, detached processes are LOST), is marked with
// fenced_at_unix_ms and keeps its disk. Control-plane tests call it to
// model a node cut off from the server.
func (n *Node) Fence() {
	n.mu.Lock()
	var boots []*booting
	var ids []string
	for id, vm := range n.vms {
		if vm.State == nodev1.VMState_VM_STATE_READY || vm.State == nodev1.VMState_VM_STATE_BOOTING {
			ids = append(ids, id)
			if bt := n.boots[id]; bt != nil {
				boots = append(boots, bt)
			}
		}
	}
	n.mu.Unlock()
	for _, bt := range boots {
		bt.cancel()
		<-bt.done
	}
	for _, id := range ids {
		n.mu.Lock()
		n.endCommandsLocked(id, nodev1.CommandStatus_COMMAND_STATUS_STOPPED, false)
		n.mu.Unlock()
		n.endPhase3(id, true)
		n.killProcs(id, true)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	now := time.Now()
	for _, id := range ids {
		vm := n.vms[id]
		if vm == nil {
			continue
		}
		n.refreshLocked(vm)
		n.pauseLazyLocked(id, now)
		vm.State = nodev1.VMState_VM_STATE_STOPPED
		vm.Error = ""
		vm.FencedAtUnixMs = now.UnixMilli()
		n.endRAMLocked(id)
		delete(n.held, id)
	}
}
