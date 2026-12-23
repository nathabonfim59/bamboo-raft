package scheduler

// A failFast admission has one short budget for everything, so each node probe
// in it gets only a share: a hung node cannot spend the time another node and
// the admission transaction need.

import (
	"context"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// minProbeShare is the least time a node gets to answer a probe of a failFast
// admission, however many candidates there are.
const minProbeShare = 200 * time.Millisecond

// probeShare is how long one of n candidate nodes may take to answer when left
// remains of a failFast budget for all of them.
func probeShare(left time.Duration, n int) time.Duration {
	return max(left/time.Duration(max(n, 1)), minProbeShare)
}

// diskProbeShare bounds the probe of the disk node in a failFast resume that
// can move: its share of the budget among it and the nodes the sandbox could
// move to. Zero means only the budget bounds it, which is the case without
// failFast, without a generation to restore or without another node to restore
// it on; a lookup that fails counts as none, and the resume reports it later
// if it matters.
//
// TODO(p3): the node list is queried here and again by place when the resume
// moves off the disk node. Passing this list on is not a one-line change (it
// goes through Place's request, which other callers build) and it would be
// stale after the same-node attempt, which can take the whole budget, so both
// lookups stay.
func (s *Scheduler) diskProbeShare(ctx context.Context, req ResumeRequest, sbx db.Sandbox) time.Duration {
	deadline, ok := ctx.Deadline()
	if !req.FailFast || !ok || !sbx.SnapshotsEnabled {
		return 0
	}
	gen, ok, err := s.elsewhere.LatestGeneration(ctx, req.Owner, req.SandboxID)
	if err != nil || !ok {
		return 0
	}
	nodes, err := s.store.NodesWithCapacity(ctx, resumeReserve(req, sbx, gen), s.freshWithin)
	if err != nil {
		return 0
	}
	disk := derefNodeID(sbx.DiskNodeID)
	others := 0
	for _, n := range nodes {
		if n.ID != disk && n.ObjectStoreOK {
			others++
		}
	}
	if others == 0 {
		return 0
	}
	return probeShare(time.Until(deadline), others+1)
}
