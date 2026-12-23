package api

import (
	"context"
	"time"

	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// hydrationProbeTimeout bounds the live GetVM behind GET /sandboxes/{id}. A
// node that does not answer in time leaves hydration null; the row's hydrated
// flag is still reported, so a slow node never delays the detail response for
// longer than this.
const hydrationProbeTimeout = 1500 * time.Millisecond

// hydrationProgress reads live restore progress for one sandbox whose row says
// the restore is still pending. It never fails the GET and never reports
// hydrated: a nil factory, a sandbox that is not running, a dial failure, a
// timeout or a hydrated VM all yield nil, and the row's hydrated flag stands.
func (h *coreHandlers) hydrationProgress(ctx context.Context, row db.Sandbox) *Hydration {
	if h.clients == nil || !row.HydrationPending || row.NodeID == nil || *row.NodeID == "" {
		return nil
	}
	switch row.State {
	case db.StateReady, db.StateIdle, db.StateRunning:
	default:
		return nil
	}
	nodeID := *row.NodeID
	probeCtx, cancel := context.WithTimeout(ctx, hydrationProbeTimeout)
	defer cancel()
	client, closeClient, err := h.clients(nodeID)
	if closeClient != nil {
		defer func() {
			if err := closeClient(); err != nil {
				h.logger.DebugContext(ctx, "api: close hydration node client",
					"node_id", nodeID, "error", coreErrorName(err))
			}
		}()
	}
	if err != nil || client == nil {
		if err != nil && ctx.Err() == nil {
			h.logger.DebugContext(ctx, "api: hydration node client failed",
				"node_id", nodeID, "error", coreErrorName(err))
		}
		return nil
	}
	vm, err := client.GetVM(probeCtx, &nodev1.GetVMRequest{SandboxId: row.ID})
	if err != nil {
		if ctx.Err() == nil {
			h.logger.DebugContext(ctx, "api: hydration GetVM failed",
				"sandbox_id", row.ID, "node_id", nodeID, "code", status.Code(err).String())
		}
		return nil
	}
	if vm == nil {
		return nil
	}
	hydration := vm.GetHydration()
	if hydration == nil || hydration.GetHydrated() {
		return nil
	}
	return hydrationObject(hydration.GetChunksDone(), hydration.GetChunksTotal())
}

// hydrationObject maps the node's chunk counters to the pinned object. Percent
// is floor(done*100/total) capped at 99 because hydrated is the end signal, and
// 0 when the restore has no chunks.
func hydrationObject(done, total uint64) *Hydration {
	percent := 0
	if total > 0 && done > 0 {
		percent = int(min(done*100/total, 99))
	}
	return &Hydration{
		Phase:        HydrationPhaseHydrating,
		EntriesDone:  done,
		EntriesTotal: total,
		Percent:      percent,
	}
}
