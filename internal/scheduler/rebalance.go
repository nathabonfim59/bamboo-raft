package scheduler

// Rebalancing (-lifecycle.rebalance, off by default). A VM must fit one node,
// so a create answers out_of_capacity when no node has vCPUs, memory AND disk
// for it, even when a node would fit it after giving up stopped sandboxes'
// disks. With rebalancing on, a single create, fork or resume that Place
// refused with [ErrNoCapacity] makes room first: on the node that needs the
// fewest evicted GiB, among nodes whose vCPUs and memory already fit, it
// gives up the retained disks of stopped sandboxes that the object store
// reproduces exactly (the rule disk pressure uses,
// [db.Store.DiskPressureCandidates]), least recently stopped first, and
// deletes the node's copies. A moved sandbox later resumes from the object
// store, lazy where the node supports it, instead of booting its kept disk.
//
// vCPU and memory shortfalls never rebalance (stopped sandboxes hold
// neither), and neither does failFast or a count batch: only Place requests
// that set [PlaceRequest.Rebalance] do.

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// evictDeleteTimeout bounds each DeleteVM of an evicted copy.
const evictDeleteTimeout = 30 * time.Second

// rebalanceGuardWait bounds the wait for one candidate's sandbox guard: a
// busy sandbox is skipped, never waited on.
const rebalanceGuardWait = 2 * time.Second

// rebalanceCandidatePage bounds one candidate listing of a node (the store
// clamps it to 500).
const rebalanceCandidatePage = 500

// RebalanceStore is the database surface rebalancing needs. *db.Store
// implements it.
type RebalanceStore interface {
	// NodesWithComputeRoom lists fresh nodes whose vCPUs and memory fit need,
	// whatever their disk.
	NodesWithComputeRoom(ctx context.Context, need db.Resources, freshWithin time.Duration) ([]db.Node, error)
	// DiskPressureCandidates lists the safe stopped disks kept on a node,
	// least recently stopped first.
	DiskPressureCandidates(ctx context.Context, nodeID string, limit int) ([]db.Sandbox, error)
	// AcquireEvictionGuard waits for the sandbox's per-sandbox guard (the one
	// lifecycle jobs hold while they work on its disk) until ctx ends and
	// returns its release.
	AcquireEvictionGuard(ctx context.Context, owner uuid.UUID, sandboxID string) (release func(), err error)
	// SandboxAny re-reads the candidate's row under the guard.
	SandboxAny(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// EvictSandboxDisk gives up one candidate's disk after rechecking its row.
	EvictSandboxDisk(ctx context.Context, p db.DiskPressureParams) (db.Sandbox, error)
	// MarkEvictionDone closes the vm_evictions row once the copy is deleted.
	MarkEvictionDone(ctx context.Context, nodeID, sandboxID string) error
}

// Evictor deletes the copy of an evicted sandbox on its node. The server
// implements it with the gateway client. DeleteVM is idempotent, as the
// node contract says; a failure leaves the eviction row open and VM
// reconciliation removes the copy.
type Evictor interface {
	DeleteVM(ctx context.Context, nodeID, sandboxID string) error
}

// rebalancePlan is the eviction one node would take to fit a request.
type rebalancePlan struct {
	node       string
	lackGiB    uint64
	candidates []db.Sandbox // least recently stopped first
	planGiB    uint64       // GiB the shortest prefix of candidates frees
	planCount  int          // sandboxes in that prefix
}

// placeOrMakeRoom is [Scheduler.Place]: it places req with [Scheduler.place];
// when that answers [ErrNoCapacity], req allows rebalancing and the scheduler
// has it enabled, it makes room once and places again.
func (s *Scheduler) placeOrMakeRoom(ctx context.Context, req PlaceRequest) ([]Candidate, error) {
	cands, err := s.place(ctx, req)
	if err == nil || !errors.Is(err, ErrNoCapacity) {
		return cands, err
	}
	// Giving up ready pool VMs costs nobody anything: it goes before
	// evicting anyone's stopped disk.
	if req.PoolRoom && s.pool != nil {
		if yc, yerr := s.placeFrom(ctx, req, true); yerr == nil {
			return yc, nil
		}
	}
	if !req.Rebalance || s.rebalanceStore == nil {
		return cands, err
	}
	ok, rerr := s.makeRoom(ctx, req)
	if rerr != nil {
		s.log.Warn("rebalance failed", "reason", probeReason(rerr))
		return nil, err
	}
	if !ok {
		return nil, err
	}
	return s.place(ctx, req)
}

// makeRoom evicts safe stopped disks on the node that needs the fewest
// evicted GiB until req fits there, and reports whether it evicted anything.
// It is called only after Place answered [ErrNoCapacity] for a single
// create, fork or resume with rebalancing on; the caller places again once.
// A node qualifies when it is fresh, not excluded, has req.Image (when set),
// a usable object store (with NeedObjectStore) and the environment feature
// (with NeedEnvironment), has vCPUs and memory
// free for req and is short on disk only. Among those the winner needs the
// fewest GiB, then the fewest sandboxes, then the lowest id. Each eviction is
// committed first ([db.Store.EvictSandboxDisk] rechecks its row, so a
// candidate another request took or a resume claimed answers
// [db.ErrConflict] and is skipped), then the node's copy is deleted
// synchronously, bounded by evictDeleteTimeout; a failed delete leaves the
// eviction row open for VM reconciliation.
func (s *Scheduler) makeRoom(ctx context.Context, req PlaceRequest) (bool, error) {
	nodes, err := s.rebalanceStore.NodesWithComputeRoom(ctx, req.Reserve, s.freshWithin)
	if err != nil {
		return false, err
	}
	nodes = slices.DeleteFunc(nodes, func(n db.Node) bool {
		return slices.Contains(req.Exclude, n.ID) || (req.NeedObjectStore && !n.ObjectStoreOK)
	})
	if len(nodes) == 0 {
		return false, nil
	}
	infos := s.probeAll(ctx, nodes, req.NeedObjectStore, nil, func(_ int, info *nodev1.InfoResponse) bool {
		return diskOnlyShortfall(info, req)
	})
	var plans []rebalancePlan
	for i, info := range infos {
		if info == nil || !diskOnlyShortfall(info, req) {
			continue
		}
		lack := diskLackGiB(nodes[i], info, req.Reserve)
		if lack == 0 {
			continue
		}
		cands, err := s.rebalanceStore.DiskPressureCandidates(ctx, nodes[i].ID, rebalanceCandidatePage)
		if err != nil {
			return false, err
		}
		cands = slices.DeleteFunc(cands, func(c db.Sandbox) bool { return c.Reserved.DiskGiB == 0 })
		if plan, ok := planEviction(nodes[i].ID, lack, cands); ok {
			plans = append(plans, plan)
		}
	}
	if len(plans) == 0 {
		return false, nil
	}
	best := slices.MinFunc(plans, func(a, b rebalancePlan) int {
		return cmp.Or(
			cmp.Compare(a.planGiB, b.planGiB),
			cmp.Compare(a.planCount, b.planCount),
			cmp.Compare(a.node, b.node),
		)
	})
	evicted, freed := s.evictOnNode(ctx, best)
	if evicted == 0 {
		return false, ctx.Err()
	}
	s.log.Info("rebalanced node for placement", "node", best.node, "evicted", evicted, "freed_gib", freed)
	return true, nil
}

// diskOnlyShortfall reports whether info lacks nothing but disk for req: its
// vCPUs and memory fit, it lists the request's image, and it has the environment
// feature when the request needs it.
func diskOnlyShortfall(info *nodev1.InfoResponse, req PlaceRequest) bool {
	if !takesEnvironment(info, req.NeedEnvironment) {
		return false
	}
	if req.Image != "" && !hasImage(info, req.Image) {
		return false
	}
	for _, short := range capacityShortfalls(info, req.Reserve) {
		if short.Resource != "disk" {
			return false
		}
	}
	return true
}

// diskLackGiB is the GiB node still lacks for need: the larger of the
// inventory row's shortfall and the live inventory's, rounded up.
func diskLackGiB(node db.Node, info *nodev1.InfoResponse, need db.Resources) uint64 {
	lack := need.DiskGiB - min(need.DiskGiB, node.Free().DiskGiB)
	if needMiB := need.DiskGiB * 1024; info.GetDiskFreeMib() < needMiB {
		lack = max(lack, (needMiB-info.GetDiskFreeMib()+1023)/1024)
	}
	return lack
}

// planEviction takes candidates (least recently stopped first) until they
// free lack GiB. ok is false when all of them together cannot.
func planEviction(node string, lack uint64, candidates []db.Sandbox) (rebalancePlan, bool) {
	plan := rebalancePlan{node: node, lackGiB: lack, candidates: candidates}
	for _, c := range candidates {
		plan.planGiB += c.Reserved.DiskGiB
		plan.planCount++
		if plan.planGiB >= lack {
			return plan, true
		}
	}
	return plan, false
}

// evictOnNode evicts plan's candidates in order until plan.lackGiB is freed
// or they run out, one at a time under each sandbox's guard (evictCandidate).
// A candidate that is busy or whose row changed meanwhile (resumed, deleted,
// taken by a concurrent rebalance) is skipped and the next one taken. It
// returns how many evictions committed and the GiB they released.
func (s *Scheduler) evictOnNode(ctx context.Context, plan rebalancePlan) (evicted int, freedGiB uint64) {
	for _, c := range plan.candidates {
		if freedGiB >= plan.lackGiB || ctx.Err() != nil {
			break
		}
		if gib, ok := s.evictCandidate(ctx, plan.node, c); ok {
			evicted++
			freedGiB += gib
		}
	}
	return evicted, freedGiB
}

// evictCandidate gives up one listed candidate's disk on nodeID the way disk
// pressure does: it takes the sandbox guard (bounded by rebalanceGuardWait; a
// busy sandbox, for example one a save or stop is finishing on, is skipped),
// re-reads the row (still archived, disk on nodeID, not expired, not
// deleted), commits [db.Store.EvictSandboxDisk] with the version it read and
// only then deletes the node's copy and closes the eviction row, all under
// the guard. It reports the GiB released and whether the eviction committed,
// however the delete went: a failed delete leaves the open row for VM
// reconciliation.
func (s *Scheduler) evictCandidate(ctx context.Context, nodeID string, listed db.Sandbox) (uint64, bool) {
	gctx, cancel := context.WithTimeout(ctx, rebalanceGuardWait)
	release, err := s.rebalanceStore.AcquireEvictionGuard(gctx, listed.OwnerID, listed.ID)
	cancel()
	if err != nil {
		s.log.Debug("rebalance skipped busy sandbox", "sandbox", listed.ID, "node", nodeID, "reason", probeReason(err))
		return 0, false
	}
	defer release()
	sbx, err := s.rebalanceStore.SandboxAny(ctx, listed.OwnerID, listed.ID)
	if err != nil || sbx.DeletedAt != nil || sbx.State != db.StateArchived ||
		derefNodeID(sbx.DiskNodeID) != nodeID || sbx.DataExpiredAt != nil {
		return 0, false
	}
	_, err = s.rebalanceStore.EvictSandboxDisk(ctx, db.DiskPressureParams{
		Owner: sbx.OwnerID, SandboxID: sbx.ID, Node: nodeID, Version: sbx.Version, Reason: db.RebalanceReason,
	})
	switch {
	case err == nil:
	case errors.Is(err, db.ErrConflict), errors.Is(err, db.ErrNotFound), errors.Is(err, db.ErrNoRestorableData):
		return 0, false // taken, resumed, deleted or expired meanwhile
	default:
		s.log.Warn("rebalance eviction failed", "sandbox", sbx.ID, "node", nodeID, "reason", probeReason(err))
		return 0, false
	}
	s.deleteEvictedCopy(ctx, nodeID, sbx.ID)
	return sbx.Reserved.DiskGiB, true
}

// deleteEvictedCopy deletes the node's copy of an evicted sandbox and closes
// its eviction row. A failure leaves the open row for VM reconciliation.
func (s *Scheduler) deleteEvictedCopy(ctx context.Context, nodeID, sandboxID string) {
	dctx, cancel := context.WithTimeout(ctx, evictDeleteTimeout)
	defer cancel()
	if err := s.evictor.DeleteVM(dctx, nodeID, sandboxID); err != nil {
		s.log.Warn("evicted copy delete pending; reconciliation retries",
			"sandbox", sandboxID, "node", nodeID, "reason", probeReason(err))
		return
	}
	if err := s.rebalanceStore.MarkEvictionDone(ctx, nodeID, sandboxID); err != nil {
		s.log.Warn("eviction close failed; reconciliation retries",
			"sandbox", sandboxID, "node", nodeID, "reason", probeReason(err))
	}
}
