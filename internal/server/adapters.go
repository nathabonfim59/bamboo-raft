// Package server wires bbraft-server's roles into one runnable daemon. Each
// role opens its own PostgreSQL pool, listener and clients; roles share only
// the configured network and database boundaries.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
	"github.com/nathabonfim59/bamboo-raft/internal/warmpool"
)

// admissionPlacer is scheduler's admission surface.
type admissionPlacer interface {
	Admit(ctx context.Context, req scheduler.AdmitRequest) (db.CreateSandboxResult, error)
}

// batchAdmissionPlacer is scheduler's create-from-count surface.
type batchAdmissionPlacer interface {
	AdmitBatchFrom(ctx context.Context, reqs []scheduler.AdmitRequest) ([]db.CreateSandboxResult, error)
}

// snapshotRestoreResolver adapts the API restore policy to the scheduler's
// budget-owning resolver interface. The API package owns the wire errors; the
// scheduler only sees the resolved immutable source and machine shape.
type snapshotRestoreResolver struct {
	store api.SnapshotRestoreResolver
}

// ResolveRestore implements scheduler.RestoreResolver.
func (r snapshotRestoreResolver) ResolveRestore(ctx context.Context, owner uuid.UUID,
	name string, typeExplicit bool, requestedType string,
) (db.SnapshotSource, string, db.Resources, error) {
	target, apiErr := api.ResolveSnapshotRestore(ctx, r.store, owner, name, typeExplicit, requestedType)
	// A lookup that ended because the admission budget or the caller ended
	// must keep its context classification; the wire policy turns an
	// ordinary lookup fault into the safe 500, not a deadline.
	if err := ctx.Err(); err != nil {
		return db.SnapshotSource{}, "", db.Resources{}, err
	}
	if apiErr != nil {
		return db.SnapshotSource{}, "", db.Resources{}, apiErr
	}
	return target.Source, target.MachineType, target.Resources, nil
}

// apiAdmission adapts the accepted scheduler to the api role's admission
// contract. It is the only bridge between the two, so the API never sees a
// node, hub or gateway.
type apiAdmission struct {
	placer  admissionPlacer
	batches batchAdmissionPlacer
}

// Admit maps an API create to a scheduler admit and back. Replay, create-from
// resolution and placement all run inside the scheduler's single failFast
// budget; this adapter never reads a snapshot itself.
func (a apiAdmission) Admit(ctx context.Context, request api.AdmissionRequest) (api.AdmissionResult, error) {
	result, err := a.placer.Admit(ctx, schedulerRequest(request))
	return admissionResult(result, err)
}

// AdmitBatch maps a create with count above one to the scheduler's
// replay-first batch-from admission. Every request is one sandbox of the same
// owner and saved snapshot; only the first carries the idempotency key.
func (a apiAdmission) AdmitBatch(ctx context.Context, requests []api.AdmissionRequest) ([]api.AdmissionResult, error) {
	if a.batches == nil {
		return nil, errors.New("server: batch admission is not configured")
	}
	reqs := make([]scheduler.AdmitRequest, len(requests))
	for i, request := range requests {
		reqs[i] = schedulerRequest(request)
	}
	results, err := a.batches.AdmitBatchFrom(ctx, reqs)
	if err != nil {
		switch {
		case errors.Is(err, scheduler.ErrNoCapacity):
			return nil, errors.Join(db.ErrNoCapacity, err)
		case errors.Is(err, scheduler.ErrNoNode):
			return nil, errors.Join(api.ErrNoReadyMachine, err)
		default:
			return nil, err
		}
	}
	out := make([]api.AdmissionResult, len(results))
	for i, result := range results {
		out[i] = api.AdmissionResult{Sandbox: result.Sandbox, Replayed: result.Replayed}
	}
	return out, nil
}

// schedulerRequest is the one mapping of an API create to a scheduler admit.
func schedulerRequest(request api.AdmissionRequest) scheduler.AdmitRequest {
	return scheduler.AdmitRequest{
		ID:               request.SandboxID,
		Owner:            request.Owner,
		CreatedBy:        request.CreatedBy,
		Visibility:       request.Visibility,
		MachineType:      request.MachineType,
		Name:             request.Name,
		Labels:           request.Labels,
		Env:              request.Env,
		TTLSeconds:       request.TTLSeconds,
		Reserve:          request.Resources,
		FailFast:         request.FailFast,
		IdempotencyKey:   request.IdempotencyKey,
		RequestSHA256:    request.RequestSHA256[:],
		From:             request.From,
		TypeExplicit:     request.TypeExplicit,
		SnapshotsEnabled: request.SnapshotsEnabled,
		Monitoring:       request.Monitoring,
		CreatedByKeyID:   request.CreatedByKeyID,
		HostedPorts:      request.HostedPorts,
		Environment:      request.Environment,
		Setup:            request.Setup,
	}
}

// admissionResult maps the scheduler's capacity and connectivity refusals
// to the API's pinned sentinels and preserves the original classification
// alongside them, so wrapped and joined forms keep errors.Is working for
// both the scheduler cause and any context cancellation. Every other error
// is untouched.
func admissionResult(result db.CreateSandboxResult, err error) (api.AdmissionResult, error) {
	switch {
	case err == nil:
		return api.AdmissionResult{Sandbox: result.Sandbox, Replayed: result.Replayed}, nil
	case errors.Is(err, scheduler.ErrNoCapacity):
		// The API's failFast policy already splits db.ErrNoCapacity into
		// out_of_capacity and no_ready_machine; without this normalization
		// a scheduler capacity refusal is an unknown fault and becomes 500.
		return api.AdmissionResult{}, errors.Join(db.ErrNoCapacity, err)
	case errors.Is(err, scheduler.ErrNoNode):
		return api.AdmissionResult{}, errors.Join(api.ErrNoReadyMachine, err)
	default:
		return api.AdmissionResult{}, err
	}
}

// commandTargetStore is the owner-scoped read the command handler needs.
type commandTargetStore interface {
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
}

// commandTargets adapts the store to api.CommandTargetLookup.
type commandTargets struct {
	store commandTargetStore
}

// TargetLookup resolves one owner-scoped sandbox. Only db.ErrNotFound becomes
// the handler's missing-target sentinel; other store errors stay internal.
func (l commandTargets) TargetLookup(ctx context.Context, owner, sandboxID string) (api.CommandTarget, error) {
	target, _, err := lookupTarget(ctx, l.store, owner, sandboxID)
	return target, err
}

// lookupTarget is the read behind every target lookup, with the row it read.
func lookupTarget(ctx context.Context, store commandTargetStore, owner, sandboxID string) (api.CommandTarget, db.Sandbox, error) {
	ownerID, err := uuid.Parse(owner)
	if err != nil || ownerID == uuid.Nil() {
		return api.CommandTarget{}, db.Sandbox{}, errors.New("api: command owner is not an account id")
	}
	row, err := store.Sandbox(ctx, ownerID, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return api.CommandTarget{}, db.Sandbox{}, api.ErrCommandTargetNotFound
	}
	if err != nil {
		return api.CommandTarget{}, db.Sandbox{}, err
	}
	return api.CommandTarget{NodeID: derefString(row.NodeID), State: api.SandboxState(row.State)}, row, nil
}

// nodeInventoryStore is the inventory persistence the nodehub adapter uses.
type nodeInventoryStore interface {
	UpsertNodeInfo(ctx context.Context, info db.NodeInfo) error
	TouchNodeSeen(ctx context.Context, id string, at time.Time) error
}

// inventoryWriter adapts nodegateway.NodeState to the accepted inventory
// methods. The epoch ordering guarantee belongs to nodegateway's poller, so
// this adapter writes what it is given.
type inventoryWriter struct {
	store nodeInventoryStore
	now   func() time.Time
	// kernel logs each node's host kernel at connect and the growth of its
	// ring fills (node_kernel.go). nil logs nothing.
	kernel *nodeKernelLog
}

// WriteNode stores one observation. A live node with fresh info refreshes its
// vCPU and memory totals and its free disk; a disconnected or info-failed
// observation marks the node stale immediately so placement cannot use old
// inventory. Reservations are never touched here.
//
// Errors returned here are what the accepted inventory poller logs verbatim:
// they carry a fixed operation and classification only, never the store cause
// or a node-supplied identity.
func (w inventoryWriter) WriteNode(ctx context.Context, state nodegateway.NodeState) error {
	if state.Connected && state.Info != nil {
		if state.Info.GetNodeId() != state.NodeID {
			return errors.New("server: node info identifies a different node")
		}
		w.kernel.observe(state)
		if err := w.store.UpsertNodeInfo(ctx, db.NodeInfo{
			ID:           state.NodeID,
			CPUModel:     state.Info.GetCpuModel(),
			QEMUVersion:  state.Info.GetQemuVersion(),
			DefaultImage: state.Info.GetDefaultImage(),
			Capacity: db.Resources{
				VCPUs:     state.Info.GetVcpus(),
				MemoryMiB: state.Info.GetMemoryMib(),
			},
			// Free disk for new sandboxes, already net of the node's own
			// reservations: the store turns it into a total plus the
			// reservations it holds, so they are not subtracted twice.
			DiskFreeGiB: state.Info.GetDiskFreeMib() / 1024,
			SeenAt:      w.now().UTC(),
			// Proto3 scalars: a node that predates them reports 0 and
			// false, which read the same as no self-fence and eager.
			SelfFenceSeconds: new(state.Info.GetSelfFenceSeconds()),
			LazyRestore:      new(state.Info.GetLazyRestore()),
			Features:         nodeFeatures(state.Info),
			// The last DropChunks epoch the node completed (0 for a new data
			// directory or a node without erase): the GC's epochs continue
			// above it and its cache is brought up to date from it.
			CacheEpoch: new(state.Info.GetCacheEpoch()),
			// The key memory snapshots are sealed to; empty when the node
			// has none (the columns then read NULL).
			MemoryKeyPublic: state.Info.GetMemoryKeyPublic(),
			MemoryKeyID:     state.Info.GetMemoryKeyId(),
			// Only the erase decision of a node with the feature off.
			MemorySnapshotBytes: state.Info.GetMemorySnapshotBytes(),
		}); err != nil {
			return inventoryWriteError("update", err)
		}
		return nil
	}
	if !state.Connected {
		w.kernel.forget(state.NodeID, state.ConnectedAt)
	}
	err := w.store.TouchNodeSeen(ctx, state.NodeID, time.Unix(0, 0).UTC())
	if errors.Is(err, db.ErrNotFound) {
		return nil // never registered: nothing to mark stale
	}
	if err != nil {
		return inventoryWriteError("touch", err)
	}
	return nil
}

// nodeFeatures lists the capabilities info reports, sorted.
func nodeFeatures(info *nodev1.InfoResponse) []string {
	features := []string{}
	// In name order, so the list needs no sorting.
	for _, f := range []struct {
		name string
		has  bool
	}{
		{db.FeatureAssign, info.GetAssign()},
		{db.FeatureCommandOutput, info.GetCommandOutput()},
		{db.FeatureDesktop, info.GetDesktop()},
		{db.FeatureEnvironment, info.GetEnvironment()},
		{db.FeatureErase, info.GetErase()},
		{db.FeatureGuestCalls, info.GetGuestCalls()},
		{db.FeatureHealth, info.GetHealth()},
		{db.FeatureLogins, info.GetLogins()},
		{db.FeatureMemorySnapshots, info.GetMemorySnapshots()},
		{db.FeaturePortStreams, info.GetPortStreams()},
		{db.FeatureProcesses, info.GetProcesses()},
		{db.FeatureRawPorts, info.GetRawPorts()},
		{db.FeatureSSHIngress, info.GetSshIngress()},
	} {
		if f.has {
			features = append(features, f.name)
		}
	}
	return features
}

// inventoryWriteError classifies a store failure without wrapping it: the
// poller logs this text, so the driver cause (which may carry a DSN) never
// reaches a log line.
func inventoryWriteError(operation string, err error) error {
	return fmt.Errorf("server: inventory %s failed: %s", operation, safeErrorName(err))
}

// gatewayAPICommands adapts the internal gateway factory to the API command
// handler's node-client seam.
func gatewayAPICommands(factory *nodegateway.ClientFactory) api.NodeClientFactory {
	return func(nodeID string) (nodev1.NodeClient, func() error, error) {
		client, err := factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client.Close, nil
	}
}

// gatewayLifecycleDial adapts the factory to lifecycle's gateway dialer.
func gatewayLifecycleDial(factory *nodegateway.ClientFactory) lifecycle.Dial {
	return func(nodeID string) (lifecycle.NodeClient, io.Closer, error) {
		client, err := factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client, nil
	}
}

// gatewayPoolDial adapts the factory to the warm pool's node client seam.
func gatewayPoolDial(factory *nodegateway.ClientFactory) warmpool.Dial {
	return func(nodeID string) (nodev1.NodeClient, io.Closer, error) {
		client, err := factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client, nil
	}
}

// gatewaySchedulerDial adapts the factory to scheduler's placement probe.
func gatewaySchedulerDial(factory *nodegateway.ClientFactory) scheduler.Dial {
	return func(nodeID string) (scheduler.NodeClient, io.Closer, error) {
		client, err := factory.Dial(nodeID)
		if err != nil {
			return nil, nil, err
		}
		return client, client, nil
	}
}

// gatewayEvictor implements scheduler.Evictor through the internal gateway:
// it deletes the copy of an evicted sandbox on its node.
type gatewayEvictor struct {
	factory *nodegateway.ClientFactory
}

// DeleteVM dials nodeID through the gateway and deletes sandboxID's VM
// (idempotent, as the node contract says).
func (e gatewayEvictor) DeleteVM(ctx context.Context, nodeID, sandboxID string) error {
	client, err := e.factory.Dial(nodeID)
	if err != nil {
		return err
	}
	defer client.Close()
	_, err = client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: sandboxID})
	return err
}

// derefString returns the pointed-to string, or "" for nil.
func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// safeErrorName classifies an error for logs without echoing driver text,
// which can carry SQL, a connection string or request material. A failed
// database start describes itself in safe facts only.
func safeErrorName(err error) string {
	if start, ok := errors.AsType[*db.StartError](err); ok {
		return start.Reason()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, db.ErrNotFound):
		return "not_found"
	case errors.Is(err, db.ErrKeyOwned):
		return "key_owned"
	case errors.Is(err, db.ErrKeyRevoked):
		return "key_revoked"
	case errors.Is(err, db.ErrMasterKeyMismatch):
		return "master_key_mismatch"
	default:
		return fmt.Sprintf("%T", err)
	}
}
