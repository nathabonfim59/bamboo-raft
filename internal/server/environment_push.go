package server

// The hot push of POST /api/v1/secrets: the new version of the default
// environment goes to the sandboxes that run on it, through the same flow as the
// upgrade (internal/envupgrade). Stopped sandboxes keep their version; the
// upgrade moves them. The version pushed is the one the request wrote, not the
// latest at the time, and a pin never moves backwards, so a slow push of an older
// version does nothing.

import (
	"context"
	"log/slog"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
)

// pushCounter reads what a push left behind; *db.Store is the real one.
type pushCounter interface {
	PushOutcome(ctx context.Context, owner, environment uuid.UUID, target db.EnvironmentVersion) (db.PushCounts, error)
}

// pushCountTimeout bounds the read that follows a failed flow. It runs on a
// context of its own: the flow may have failed because its time was up.
const pushCountTimeout = 5 * time.Second

// environmentPusher implements [api.SecretsPusher].
type environmentPusher struct {
	runner  *envupgrade.Runner
	counter pushCounter
	log     *slog.Logger
}

var _ api.SecretsPusher = environmentPusher{}

// PushSecrets implements [api.SecretsPusher]: Updated are the running sandboxes
// that now hold the version, Failed the running or starting ones that do not.
// When the flow itself fails the result is what one plain read of the rows says
// (the same sandboxes and states the accept uses); when that read fails too, or
// there is nobody to read, the result is not Known and the answer has no `pushed`:
// never zeros. The log lines have fixed reasons and no value.
func (p environmentPusher) PushSecrets(ctx context.Context, owner uuid.UUID, env db.Environment, version db.EnvironmentVersion) api.SecretsPushResult {
	res, err := p.runner.Run(ctx, db.UpgradeRequest{
		Owner: owner, Environment: env.ID, Version: version.ID, LiveOnly: true,
	}, nil)
	if err == nil {
		return api.SecretsPushResult{Known: true, Updated: res.Live, Failed: res.Failed}
	}
	if p.counter == nil {
		p.log.WarnContext(ctx, "secrets push failed", "environment", env.ID.String(), "reason", "flow", "count", "none")
		return api.SecretsPushResult{}
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pushCountTimeout)
	defer cancel()
	counts, cerr := p.counter.PushOutcome(cctx, owner, env.ID, version)
	if cerr != nil {
		p.log.WarnContext(ctx, "secrets push failed", "environment", env.ID.String(), "reason", "flow and count")
		return api.SecretsPushResult{}
	}
	p.log.WarnContext(ctx, "secrets push failed", "environment", env.ID.String(), "reason", "flow", "updated", counts.Updated, "failed", counts.Failed)
	return api.SecretsPushResult{Known: true, Updated: counts.Updated, Failed: counts.Failed}
}
