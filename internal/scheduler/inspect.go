package scheduler

// The node that reads a snapshot's files: where an inspector (node.proto,
// OpenInspector) can open a manifest.

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Errors of [Scheduler.InspectorNodes] besides [ErrNoCapacity]: every node
// answered, so asking again does not help until a node changes.
var (
	// ErrNoInspector means no node can open snapshots: none has the inspector
	// and a usable object store.
	ErrNoInspector = errors.New("scheduler: no node can open snapshots")
	// ErrNoInspectorImage means nodes can open snapshots, but none has the base
	// image this one was taken over.
	ErrNoInspectorImage = errors.New("scheduler: no node has the snapshot's base image")
)

// inspectorReserve is the room an inspector takes on its node (node.proto).
var inspectorReserve = db.Resources{VCPUs: 1, MemoryMiB: 512}

// InspectorRequest describes the snapshot an inspector will read.
type InspectorRequest struct {
	// Image is the manifest's base image: only nodes whose live Info lists it
	// can open the manifest.
	Image string
	// Manifest is the manifest key. Nodes that lately wrote or restored it, or
	// another of its chain, rank first: their chunk cache saves downloads. Every
	// node reads the manifest itself from the object store.
	Manifest string
	// Exclude lists node ids never to return.
	Exclude []string
}

// InspectorNodes lists the nodes that can open an inspector for req, best
// first. Candidates are fresh nodes whose live Info has the inspector and the
// image. A node that looks full is listed after every node with room instead of
// being left out: it may hold an inspector of this very manifest, which it
// answers with whatever its room, and it refuses with RESOURCE_EXHAUSTED
// otherwise. Nothing is reserved.
//
// [ErrNoCapacity] means asking again can help: no node is connected, or one that
// might do did not answer. When every node answered it is [ErrNoInspector] or
// [ErrNoInspectorImage].
func (s *Scheduler) InspectorNodes(ctx context.Context, req InspectorRequest) ([]Candidate, error) {
	nodes, err := s.store.NodesWithCapacity(ctx, db.Resources{}, s.freshWithin)
	if err != nil {
		return nil, fmt.Errorf("scheduler: list nodes: %w", err)
	}
	nodes = slices.DeleteFunc(nodes, func(n db.Node) bool { return slices.Contains(req.Exclude, n.ID) })
	infos := s.probeAll(ctx, nodes, true, nil, func(_ int, info *nodev1.InfoResponse) bool {
		return info.GetInspector() && hasImage(info, req.Image)
	})
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var (
		out                  []Candidate
		silent, hasInspector bool
	)
	for i, info := range infos {
		switch {
		case !nodes[i].ObjectStoreOK:
			// Not probed: it cannot read a manifest.
		case info == nil:
			silent = true
		case !info.GetInspector():
			s.log.Debug("inspector placement skipped node", "node", nodes[i].ID, "reason", "no inspector")
		case !hasImage(info, req.Image):
			hasInspector = true
			s.log.Debug("inspector placement skipped node", "node", nodes[i].ID, "reason", "image missing")
		default:
			out = append(out, Candidate{Node: nodes[i], Info: info})
		}
	}
	switch {
	case len(out) > 0:
		rankCandidates(PlaceRequest{Manifest: req.Manifest}, out)
		slices.SortStableFunc(out, func(a, b Candidate) int {
			return boolRank(inspectorFits(a)) - boolRank(inspectorFits(b))
		})
		return out, nil
	case silent, len(nodes) == 0:
		return nil, ErrNoCapacity
	case hasInspector:
		return nil, ErrNoInspectorImage
	default:
		return nil, ErrNoInspector
	}
}

// inspectorFits reports whether c looks to have room for one more inspector.
func inspectorFits(c Candidate) bool {
	return fits(c.Info, inspectorReserve) && holds(c.Node.Free(), inspectorReserve)
}

// boolRank sorts true before false.
func boolRank(first bool) int {
	if first {
		return 0
	}
	return 1
}
