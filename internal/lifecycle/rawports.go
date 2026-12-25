package lifecycle

import (
	"cmp"
	"context"
	"errors"
	"slices"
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
// published is logged and left unpublished, and VM reconciliation queues a
// sandbox.access job for it. The ports of a suspended account are not published.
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
	suspended, err := w.store.AccountSuspended(ctx, owner)
	if err != nil {
		w.log.Warn("raw ports not published", "sandbox", sandboxID, "reason", classify(err))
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
	if suspended {
		// A reset VM keeps its publications.
		if err := w.unpublishRawPorts(ctx, client, sbx, ports); err != nil {
			w.log.Warn("raw ports of a suspended account not taken back; reconciliation tries again",
				"sandbox", sandboxID, "node", nodeID, "reason", classify(err))
		}
		return
	}
	// What it could not publish is logged there.
	_ = w.publishRawPorts(ctx, client, sbx, ports)
}

// enforceRawPorts makes the publications of a running sandbox what they should
// be: none while its account is suspended, else every open port. The rows of the
// ports stay through a suspension; they are what is published again.
func (w *Worker) enforceRawPorts(ctx context.Context, client NodeClient, sbx db.Sandbox, suspended bool) error {
	ports, err := w.store.RawPorts(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return err
	}
	if suspended {
		return w.unpublishRawPorts(ctx, client, sbx, ports)
	}
	return w.publishRawPorts(ctx, client, sbx, slices.DeleteFunc(ports, db.RawPort.Published))
}

// unpublishRawPorts takes every port of ports back from the node, whatever its
// row says: a publish whose answer was lost left no address. A row loses its
// address only once the node has answered, so one that failed is still due.
func (w *Worker) unpublishRawPorts(ctx context.Context, client NodeClient, sbx db.Sandbox, ports []db.RawPort) error {
	budget, cancelBudget := context.WithTimeout(ctx, rawPortRepublishTimeout)
	defer cancelBudget()
	var failed error
	for _, port := range ports {
		rpcCtx, cancel := context.WithTimeout(budget, rawPortRPCTimeout)
		_, err := client.UnpublishPort(rpcCtx, &nodev1.UnpublishPortRequest{
			SandboxId: sbx.ID, GuestPort: uint32(port.GuestPort), Protocol: rawPortProtocol(port),
		})
		cancel()
		if err != nil && status.Code(err) != codes.Unimplemented { // such a node published none
			w.log.Warn("raw port not taken back", "sandbox", sbx.ID, "node", derefNode(sbx.NodeID),
				"port", port.GuestPort, "protocol", port.Protocol, "reason", classify(err))
			failed = cmp.Or(failed, err)
			continue
		}
		w.clearRawPort(ctx, sbx, port)
	}
	return failed
}

// publishRawPorts publishes ports and records their addresses. Its error is the
// first one that another try may get past.
func (w *Worker) publishRawPorts(ctx context.Context, client NodeClient, sbx db.Sandbox, ports []db.RawPort) error {
	nodeID := derefNode(sbx.NodeID)
	budget, cancelBudget := context.WithTimeout(ctx, rawPortRepublishTimeout)
	defer cancelBudget()
	var failed error
	for _, port := range ports {
		protocol := rawPortProtocol(port)
		rpcCtx, cancel := context.WithTimeout(budget, rawPortRPCTimeout)
		answer, err := client.PublishPort(rpcCtx, &nodev1.PublishPortRequest{
			SandboxId: sbx.ID, GuestPort: uint32(port.GuestPort), Protocol: protocol,
		})
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			reason := classify(err)
			if status.Code(err) == codes.Unimplemented {
				reason = "node has no raw ports"
			} else {
				failed = cmp.Or(failed, err)
			}
			w.log.Warn("raw port not published", "sandbox", sbx.ID, "node", nodeID,
				"port", port.GuestPort, "protocol", port.Protocol, "reason", reason)
			w.clearRawPort(ctx, sbx, port)
			continue
		}
		_, err = w.store.SetRawPortPublished(ctx, db.RawPortPublication{
			Owner:      sbx.OwnerID,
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
			return nil // the boot ended: nothing here is true any more
		default:
			w.log.Warn("raw port publication not recorded", "sandbox", sbx.ID,
				"port", port.GuestPort, "protocol", port.Protocol, "reason", classify(err))
			failed = cmp.Or(failed, err)
		}
	}
	return failed
}

// rawPortProtocol is the node's name of a port's protocol.
func rawPortProtocol(port db.RawPort) nodev1.Protocol {
	if port.Protocol == db.ProtocolUDP {
		return nodev1.Protocol_PROTOCOL_UDP
	}
	return nodev1.Protocol_PROTOCOL_TCP
}

// clearRawPort forgets a recorded address that is not true any more: a publish
// failed after a restart of the VM under a sandbox that stayed ready (a lifted
// self-fence), or the port was taken back.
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
