package server

import (
	"context"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// callEnvStore is what [callEnvTargets] reads. *db.Store implements it.
type callEnvStore interface {
	commandTargetStore
	SandboxCallEnv(ctx context.Context, owner uuid.UUID, sandboxID string) (map[string]string, error)
}

// callEnvTargets is the target lookup of the commands. For a sandbox whose guest
// agent is too old to hold an environment it adds the variables that each call
// has to carry; for every other one it reads nothing more.
type callEnvTargets struct{ store callEnvStore }

// TargetLookup implements [api.CommandTargetLookup].
func (l callEnvTargets) TargetLookup(ctx context.Context, owner, sandboxID string) (api.CommandTarget, error) {
	target, row, err := lookupTarget(ctx, l.store, owner, sandboxID)
	if err != nil || row.EnvDelivery != db.EnvDeliveryCall {
		return target, err
	}
	switch row.State {
	case db.StateReady, db.StateIdle, db.StateRunning:
		target.Env, err = l.store.SandboxCallEnv(ctx, row.OwnerID, sandboxID)
	}
	if err != nil {
		return api.CommandTarget{}, err
	}
	return target, nil
}
