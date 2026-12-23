package db

// Node listing for rebalancing (-lifecycle.rebalance): the scheduler makes
// room for a create that answers out_of_capacity only for want of disk by
// giving up stopped sandboxes' safe disks ([Store.EvictSandboxDisk]) on a
// node whose vCPUs and memory already fit.

import (
	"context"
	"time"

	"uuid"
)

// NodesWithComputeRoom lists fresh nodes with at least need.VCPUs and
// need.MemoryMiB free, whatever their free disk, most free vCPUs first. The
// freshness rule is [Store.NodesWithCapacity]'s. Stopped sandboxes hold no
// vCPUs or memory, so only these nodes can be made to fit by evicting
// stopped disks; the caller decides from the node's live inventory how much
// disk is missing.
func (s *Store) NodesWithComputeRoom(ctx context.Context, need Resources, freshWithin time.Duration) ([]Node, error) {
	cutoff := time.Now().Add(-freshWithin)
	rows, err := s.pool.Query(ctx, `SELECT `+nodeCols+` FROM nodes
		WHERE last_seen_at >= $3
		  AND total_vcpus - reserved_vcpus >= $1
		  AND total_memory_mib - reserved_memory_mib >= $2
		ORDER BY total_vcpus - reserved_vcpus DESC, id`,
		need.VCPUs, need.MemoryMiB, cutoff)
	if err != nil {
		return nil, fmtError("list nodes with compute room", err)
	}
	defer rows.Close()
	var nodes []Node
	for rows.Next() {
		n, err := scanNode(rows)
		if err != nil {
			return nil, fmtError("scan node", err)
		}
		nodes = append(nodes, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list nodes with compute room", err)
	}
	return nodes, nil
}

// AcquireEvictionGuard takes the per-sandbox guard ([Store.AcquireSandboxGuard])
// that serializes node-side work on a sandbox's disk, waiting until it is
// free or ctx ends, and returns its release. Rebalancing holds it from the
// row recheck to the end of the copy's deletion, as disk pressure does.
func (s *Store) AcquireEvictionGuard(ctx context.Context, owner uuid.UUID, sandboxID string) (func(), error) {
	g, err := s.AcquireSandboxGuard(ctx, owner, sandboxID)
	if err != nil {
		return nil, err
	}
	return func() {
		// Release never inherits a cancelled caller context; bound it anyway.
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		g.Release(rctx)
	}, nil
}
