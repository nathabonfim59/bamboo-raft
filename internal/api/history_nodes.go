package api

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// historyNodes opens clients for the nodes that command records name.
type historyNodes struct {
	clients NodeClientFactory
}

// Client implements reader.Nodes.
func (n historyNodes) Client(_ context.Context, nodeID string) (nodev1.NodeClient, func(), error) {
	client, closeClient, err := n.clients(nodeID)
	if err != nil {
		return nil, nil, err
	}
	return client, func() {
		if closeClient != nil {
			_ = closeClient()
		}
	}, nil
}
