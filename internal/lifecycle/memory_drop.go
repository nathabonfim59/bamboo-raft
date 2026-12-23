package lifecycle

import (
	"context"
	"encoding/json/v2"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// dropMemory runs a [db.JobMemoryDrop]: it asks the node to delete the file of
// a memory snapshot whose key row was erased already. The file is unreadable
// without the key, so this only gives the node its space back, and nothing
// here can touch a key (the job holds none).
//
// A node that is forgotten, or has no row, or answers UNIMPLEMENTED, has
// nothing to drop: the job is done. A node that is known but does not report
// the memory_snapshots feature now may have been rolled back with the file
// still on its disk: the job retries with backoff until the feature is back
// (or its attempts run out). DropMemory is idempotent, so a repeat is
// harmless. A node that is offline or answers UNAVAILABLE retries with
// backoff.
func (w *Worker) dropMemory(ctx context.Context, job db.Job, lease *Lease) error {
	if job.SandboxID == nil || *job.SandboxID == "" {
		return permanent("missing sandbox id")
	}
	var p db.MemoryDropPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil || p.NodeID == "" || p.MemoryID == "" {
		return permanent("invalid memory drop payload")
	}
	node, err := w.store.Node(ctx, p.NodeID)
	if errors.Is(err, db.ErrNotFound) {
		return nil // no such node: nothing holds the file
	}
	if err != nil {
		return retry("node read failed", w.backoff(job.Attempts))
	}
	if node.ForgottenAt != nil {
		return nil
	}
	if !node.Has(db.FeatureMemorySnapshots) {
		return retry("node lacks memory snapshots", w.backoff(job.Attempts))
	}
	client, closer, err := w.dial(p.NodeID)
	if err != nil {
		return retry("node gateway unavailable", w.backoff(job.Attempts))
	}
	defer closer.Close()

	cctx, cancel := context.WithTimeout(ctx, w.cleanupTimeout)
	_, err = client.DropMemory(cctx, &nodev1.DropMemoryRequest{SandboxId: *job.SandboxID, MemoryId: p.MemoryID})
	cancel()
	switch {
	case lease.Lost() || ctx.Err() != nil:
		return nil // the redelivered attempt owns the job
	case err == nil, status.Code(err) == codes.Unimplemented, status.Code(err) == codes.NotFound:
		return nil
	case status.Code(err) == codes.Unavailable:
		return retry("node unavailable", w.backoff(job.Attempts))
	}
	w.log.Warn("memory drop failed", "sandbox", *job.SandboxID, "node", p.NodeID, "memory", p.MemoryID, "reason", classify(err))
	return retry("memory drop failed", w.backoff(job.Attempts))
}
