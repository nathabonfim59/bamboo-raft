package server

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
)

// nodeLinkStore records a node's connection, refusing a forgotten node.
type nodeLinkStore interface {
	LinkNode(ctx context.Context, nodeID string) error
}

// refuseForgottenNodes wraps the hub's token check: a node that passed it is
// recorded as linked (nodes.linked_at), and a node the operator forgot
// (`bbraft-server node forget`) is refused, as is any node while that record
// cannot be written: a forgotten node never serves again, and `node forget`
// refuses while a link is recorded. The token is checked first, so a peer
// without one learns nothing of the node rows.
func refuseForgottenNodes(store nodeLinkStore, next nodelink.Authenticator) nodelink.Authenticator {
	return func(ctx context.Context, h nodelink.Hello) error {
		if err := next(ctx, h); err != nil {
			return err
		}
		return store.LinkNode(ctx, h.NodeID)
	}
}

var _ nodeLinkStore = (*db.Store)(nil)
