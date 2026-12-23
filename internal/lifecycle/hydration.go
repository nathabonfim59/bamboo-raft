package lifecycle

// The hydration watcher. A lazy restore reaches READY before its disk is
// fully local: the boot leaves the sandbox hydration_pending, and this loop
// finishes it. Each round lists the pending ready-ish rows, asks every node
// that has some for its inventory once (one bounded ListVMs per node, never
// one call per sandbox), and records each VM that reports itself hydrated
// with db.Store.MarkHydrated, which rechecks the row and never bumps its
// version. It has no node side effect, so it takes no guard. A FAILED VM is
// left to VM reconciliation.

import (
	"context"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// DefaultHydrationPoll is the hydration watcher's period
// (-lifecycle.hydration-poll-seconds, default 5).
const DefaultHydrationPoll = 5 * time.Second

// vmHydrated reports whether vm's disk is fully local and when the node says
// it became so (zero when the node did not say). A VM without hydration
// state is not hydrated: the contract always sets it, and assuming hydration
// would let the chunk collector drop a source the disk may still read.
func vmHydrated(vm *nodev1.VM) (bool, time.Time) {
	h := vm.GetHydration()
	if !h.GetHydrated() {
		return false, time.Time{}
	}
	if ms := h.GetHydratedAtUnixMs(); ms != 0 {
		return true, time.UnixMilli(ms)
	}
	return true, time.Time{}
}

// hydrationLoop runs a round at once and then every hydration poll until ctx
// ends.
func (w *Worker) hydrationLoop(ctx context.Context) {
	tick := func() {
		if _, err := w.WatchHydrationOnce(ctx); err != nil && ctx.Err() == nil {
			w.log.Warn("hydration watch failed", "reason", classify(err))
		}
	}
	tick()
	ticker := time.NewTicker(w.hydrationPoll)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tick()
		}
	}
}

// WatchHydrationOnce runs one hydration round and reports how many restores
// it recorded as hydrated. A node that does not answer is skipped until the
// next round. Run calls it on the hydration tick; tests call it directly.
func (w *Worker) WatchHydrationOnce(ctx context.Context) (int, error) {
	cands, err := w.store.HydrationCandidates(ctx)
	if err != nil {
		return 0, err
	}
	marked := 0
	// Candidates come ordered by node: one ListVMs per run of a node.
	for start := 0; start < len(cands); {
		end := start + 1
		for end < len(cands) && cands[end].NodeID == cands[start].NodeID {
			end++
		}
		if ctx.Err() != nil {
			return marked, nil
		}
		marked += w.watchNodeHydration(ctx, cands[start].NodeID, cands[start:end])
		start = end
	}
	return marked, nil
}

// watchNodeHydration checks one node's pending restores against one ListVMs
// answer and reports how many it marked.
func (w *Worker) watchNodeHydration(ctx context.Context, nodeID string, cands []db.HydrationCandidate) int {
	vms, err := w.listVMs(ctx, nodeID)
	if err != nil {
		w.log.Debug("hydration watch: node inventory unavailable", "node", nodeID, "reason", classify(err))
		return 0
	}
	byID := make(map[string]*nodev1.VM, len(vms))
	for _, vm := range vms {
		byID[vm.GetSandboxId()] = vm
	}
	marked := 0
	for _, c := range cands {
		vm := byID[c.SandboxID]
		// Only the VM of this restore counts: same sandbox and the
		// restore source's manifest.
		if vm == nil || c.ManifestKey == "" || vm.GetFromManifest() != c.ManifestKey {
			continue
		}
		w.learnReadOrder(ctx, c, vm)
		hydrated, at := vmHydrated(vm)
		if !hydrated {
			continue
		}
		if at.IsZero() {
			if w.hydrationWarned.mark(c.SandboxID, nodeID) {
				w.log.Warn("node reports a hydrated VM without hydrated_at; not recorded",
					"node", nodeID, "sandbox", c.SandboxID)
			}
			continue
		}
		ok, err := w.store.MarkHydrated(ctx, db.MarkHydratedParams{
			Owner:               c.Owner,
			SandboxID:           c.SandboxID,
			NodeID:              nodeID,
			LifecycleGeneration: c.LifecycleGeneration,
			SourceGenerationID:  c.SourceGenerationID,
			HydratedAt:          at,
		})
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("hydration record failed", "node", nodeID, "sandbox", c.SandboxID, "reason", classify(err))
			}
			continue
		}
		if ok {
			marked++
			w.hydrationWarned.forget(c.SandboxID)
			w.log.Info("sandbox hydrated", "node", nodeID, "sandbox", c.SandboxID)
		}
	}
	return marked
}
