package lifecycle

// The health watcher. A node with the health feature probes each of its running
// VMs and reports the result in VM.health. Each round asks every fresh node of
// that kind for its inventory once and records what changed: a healthy sandbox
// reported DEGRADED becomes degraded, a degraded one reported OK recovers, and
// UNKNOWN changes nothing. Each write is fenced to the boot it was observed on.
// It has no node side effect, so it takes no guard.
//
// Health is not cleared here when a sandbox stops, fails, moves or is deleted:
// the database does that in the same transaction (see db/health.go).

import (
	"context"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// DefaultHealthPoll is the health watcher's period.
const DefaultHealthPoll = 15 * time.Second

// healthStore is the persistence the health watcher needs besides the node
// list.
type healthStore interface {
	HealthTargets(ctx context.Context, nodeID string) ([]db.HealthTarget, error)
	MarkDegraded(ctx context.Context, f db.HealthFence, reason string, since time.Time) (bool, error)
	MarkRecovered(ctx context.Context, f db.HealthFence) (bool, error)
}

// healthLoop runs a round at once and then every health poll until ctx ends.
func (w *Worker) healthLoop(ctx context.Context) {
	tick := func() {
		if _, err := w.WatchHealthOnce(ctx); err != nil && ctx.Err() == nil {
			w.log.Warn("health watch failed", "reason", classify(err))
		}
	}
	tick()
	ticker := time.NewTicker(w.healthPoll)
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

// WatchHealthOnce runs one health round and reports how many sandboxes changed
// health. A node that does not answer is skipped until the next round. Run
// calls it on the health tick; tests call it directly.
func (w *Worker) WatchHealthOnce(ctx context.Context) (int, error) {
	nodes, err := w.store.Nodes(ctx)
	if err != nil {
		return 0, err
	}
	cutoff := time.Now().Add(-scheduler.DefaultFreshWithin)
	changed := 0
	for _, n := range nodes {
		if ctx.Err() != nil {
			return changed, nil
		}
		if !n.Has(db.FeatureHealth) || n.LastSeenAt.Before(cutoff) {
			continue
		}
		changed += w.watchNodeHealth(ctx, n.ID)
	}
	return changed, nil
}

// watchNodeHealth compares one node's running sandboxes with one ListVMs
// answer and reports how many it changed.
func (w *Worker) watchNodeHealth(ctx context.Context, nodeID string) int {
	// The rows are read before the node is asked: a sandbox that resumes or
	// moves in between still carries the old generation here, so the write
	// about its new boot is refused.
	targets, err := w.store.HealthTargets(ctx, nodeID)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("health watch: sandbox list failed", "node", nodeID, "reason", classify(err))
		}
		return 0
	}
	if len(targets) == 0 {
		return 0
	}
	vms, err := w.listVMs(ctx, nodeID)
	if err != nil {
		if ctx.Err() == nil && w.healthWarned.mark(nodeID, nodeID) {
			w.log.Warn("health watch: node inventory unavailable", "node", nodeID, "reason", classify(err))
		}
		return 0
	}
	w.healthWarned.forget(nodeID)
	byID := make(map[string]*nodev1.VM, len(vms))
	for _, vm := range vms {
		byID[vm.GetSandboxId()] = vm
	}
	changed := 0
	for _, t := range targets {
		health := byID[t.SandboxID].GetHealth()
		fence := db.HealthFence{
			Owner:               t.Owner,
			SandboxID:           t.SandboxID,
			NodeID:              nodeID,
			LifecycleGeneration: t.LifecycleGeneration,
		}
		var (
			wrote bool
			event string
		)
		switch state := health.GetState(); {
		case state == nodev1.HealthState_HEALTH_STATE_DEGRADED && !t.Degraded:
			var since time.Time
			if ms := health.GetSinceUnixMs(); ms > 0 {
				since = time.UnixMilli(ms)
			}
			event = "sandbox degraded"
			wrote, err = w.store.MarkDegraded(ctx, fence, healthReason(health.GetReason()), since)
		case state == nodev1.HealthState_HEALTH_STATE_OK && t.Degraded:
			event = "sandbox recovered"
			wrote, err = w.store.MarkRecovered(ctx, fence)
		default:
			continue
		}
		if err != nil {
			if ctx.Err() == nil {
				w.log.Warn("health record failed", "node", nodeID, "sandbox", t.SandboxID, "reason", classify(err))
			}
			continue
		}
		if wrote {
			changed++
			w.log.Info(event, "node", nodeID, "sandbox", t.SandboxID)
		}
	}
	return changed
}

// healthReason keeps only the reasons the node contract defines, so no other
// node text reaches the sandbox, its events or the logs. Anything else is
// reported without a reason.
func healthReason(reason string) string {
	switch reason {
	case "network_unreachable", "guest_agent_unreachable":
		return reason
	default:
		return ""
	}
}
