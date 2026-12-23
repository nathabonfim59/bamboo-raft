package node

import (
	"context"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// CollectOutput implements nodev1.NodeServer (node.proto, "Command output").
// The journals are the node's and not a VM's: no state of a VM matters here,
// nor whether there is one. The stream ends with the link, with a newer stream
// or when Shutdown closes the store, also while its client reads nothing.
func (m *Manager) CollectOutput(stream grpc.BidiStreamingServer[nodev1.OutputAck, nodev1.OutputEvent]) error {
	return m.output.store.Collect(stream)
}

// ReadCommandOutput implements nodev1.NodeServer. It answers from the journal
// alone, in any state of the VM and after DeleteVM.
func (m *Manager) ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest) (*nodev1.ReadCommandOutputResponse, error) {
	return m.output.store.ReadCommand(ctx, req)
}
