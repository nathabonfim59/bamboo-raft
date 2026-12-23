package lifecycle

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// rawPortRPCTimeout bounds one PublishPort call.
	rawPortRPCTimeout = 10 * time.Second
	// rawPortRepublishTimeout bounds the calls for all of a sandbox's ports:
	// the boot job holds the sandbox guard while they run.
	rawPortRepublishTimeout = 30 * time.Second
)

// rawPortStore is the persistence re-publishing raw ports needs.
type rawPortStore interface {
	SandboxAny(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	RawPorts(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.RawPort, error)
	SetRawPortPublished(ctx context.Context, p db.RawPortPublication) (db.RawPort, error)
	ClearRawPortPublished(ctx context.Context, owner uuid.UUID, sandboxID, nodeID string, generation int64, guestPort int, protocol string) error
}

// republishRawPorts publishes every open raw port of a sandbox whose machine
// just booted: a node forgets its publications when a VM stops. Call it after
// the boot is committed. It never fails the caller: a port that cannot be
// published is logged, left unpublished and tried again on the next boot.
//
// Every write is fenced to the boot read here, so a sandbox that stops or
// moves meanwhile keeps nothing.
func (w *Worker) republishRawPorts(ctx context.Context, owner uuid.UUID, sandboxID string) {
	sbx, err := w.store.SandboxAny(ctx, owner, sandboxID)
	if err != nil {
		w.log.Warn("raw ports not published", "sandbox", sandboxID, "reason", classify(err))
		return
	}
	if sbx.DeletedAt != nil || !readyState(sbx.State) || sbx.NodeID == nil {
		return
	}
	ports, err := w.store.RawPorts(ctx, owner, sandboxID)
	if err != nil {
		w.log.Warn("raw ports not published", "sandbox", sandboxID, "reason", classify(err))
		return
	}
	if len(ports) == 0 {
		return
	}
	nodeID := *sbx.NodeID
	client, closer, err := w.dial(nodeID)
	if err != nil {
		w.log.Warn("raw ports not published", "sandbox", sandboxID, "node", nodeID, "reason", "node gateway unavailable")
		// An address of an earlier start of this boot is no longer true.
		for _, port := range ports {
			w.clearRawPort(ctx, sbx, port)
		}
		return
	}
	defer closer.Close()

	budget, cancelBudget := context.WithTimeout(ctx, rawPortRepublishTimeout)
	defer cancelBudget()
	for _, port := range ports {
		protocol := nodev1.Protocol_PROTOCOL_TCP
		if port.Protocol == db.ProtocolUDP {
			protocol = nodev1.Protocol_PROTOCOL_UDP
		}
		rpcCtx, cancel := context.WithTimeout(budget, rawPortRPCTimeout)
		answer, err := client.PublishPort(rpcCtx, &nodev1.PublishPortRequest{
			SandboxId: sbx.ID, GuestPort: uint32(port.GuestPort), Protocol: protocol,
		})
		cancel()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			reason := classify(err)
			if status.Code(err) == codes.Unimplemented {
				reason = "node has no raw ports"
			}
			w.log.Warn("raw port not published", "sandbox", sbx.ID, "node", nodeID,
				"port", port.GuestPort, "protocol", port.Protocol, "reason", reason)
			w.clearRawPort(ctx, sbx, port)
			continue
		}
		_, err = w.store.SetRawPortPublished(ctx, db.RawPortPublication{
			Owner:      owner,
			SandboxID:  sbx.ID,
			GuestPort:  port.GuestPort,
			Protocol:   port.Protocol,
			NodeID:     nodeID,
			Generation: sbx.LifecycleGeneration,
			Host:       answer.GetHost(),
			HostPort:   int(answer.GetPort()),
		})
		switch {
		case err == nil:
		case errors.Is(err, db.ErrRawPortNotFound):
			// Closed while the node was publishing it: take it back.
			rpcCtx, cancel := context.WithTimeout(ctx, rawPortRPCTimeout)
			_, err := client.UnpublishPort(rpcCtx, &nodev1.UnpublishPortRequest{
				SandboxId: sbx.ID, GuestPort: uint32(port.GuestPort), Protocol: protocol,
			})
			cancel()
			if err != nil {
				w.log.Warn("closed raw port not unpublished", "sandbox", sbx.ID, "node", nodeID,
					"port", port.GuestPort, "protocol", port.Protocol, "reason", classify(err))
			}
		case errors.Is(err, db.ErrRawPortStale), errors.Is(err, db.ErrNotFound):
			return // the boot ended: nothing here is true any more
		default:
			w.log.Warn("raw port publication not recorded", "sandbox", sbx.ID,
				"port", port.GuestPort, "protocol", port.Protocol, "reason", classify(err))
		}
	}
}

// clearRawPort forgets a recorded address after a failed publish. Only a
// sandbox that stayed ready across a restart of its VM (a lifted self-fence)
// has one.
func (w *Worker) clearRawPort(ctx context.Context, sbx db.Sandbox, port db.RawPort) {
	if !port.Published() {
		return
	}
	err := w.store.ClearRawPortPublished(ctx, sbx.OwnerID, sbx.ID, *sbx.NodeID, sbx.LifecycleGeneration,
		port.GuestPort, port.Protocol)
	if err != nil && !errors.Is(err, db.ErrRawPortStale) && !errors.Is(err, db.ErrNotFound) {
		w.log.Warn("raw port address not cleared", "sandbox", sbx.ID,
			"port", port.GuestPort, "protocol", port.Protocol, "reason", classify(err))
	}
}
