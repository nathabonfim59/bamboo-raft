package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
)

// pushStore is the store of a runner under the pusher.
type pushStore struct {
	req    db.UpgradeRequest
	err    error
	counts db.UpgradeCounts
}

func (s *pushStore) AcceptEnvironmentUpgrade(_ context.Context, r db.UpgradeRequest) (db.UpgradeAccepted, error) {
	s.req = r
	if s.err != nil {
		return db.UpgradeAccepted{}, s.err
	}
	return db.UpgradeAccepted{Target: db.EnvironmentVersion{ID: r.Version}}, nil
}
func (s *pushStore) UpgradeJobsPending(context.Context, []uuid.UUID) (int, int, error) {
	return 0, 0, nil
}
func (s *pushStore) WithdrawUpgradeJobs(context.Context, []uuid.UUID) (int64, error) { return 0, nil }
func (s *pushStore) UpgradeOutcome(context.Context, uuid.UUID, []string, db.EnvironmentVersion) (db.UpgradeCounts, error) {
	return s.counts, nil
}

// pushCount is what the read after a failed flow answers.
type pushCount struct {
	counts db.PushCounts
	err    error
	calls  int
	// ctxErr is the error of the context the read got.
	ctxErr error
	got    struct {
		owner, env uuid.UUID
		number     int
	}
}

func (c *pushCount) PushOutcome(ctx context.Context, owner, env uuid.UUID, target db.EnvironmentVersion) (db.PushCounts, error) {
	c.calls++
	c.ctxErr = ctx.Err()
	c.got.owner, c.got.env, c.got.number = owner, env, target.Number
	return c.counts, c.err
}

func pushRig(t *testing.T) (*pushStore, *pushCount, environmentPusher, *bytes.Buffer) {
	t.Helper()
	store := &pushStore{counts: db.UpgradeCounts{Live: 2, Failed: 1}}
	logs := &bytes.Buffer{}
	log := slog.New(slog.NewTextHandler(logs, nil))
	runner, err := envupgrade.New(envupgrade.Options{Store: store, Logger: log, Poll: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	counter := &pushCount{counts: db.PushCounts{Updated: 3, Failed: 2}}
	return store, counter, environmentPusher{runner: runner, counter: counter, log: log}, logs
}

// TestEnvironmentPusher: the push moves the running sandboxes to the version the
// request wrote, never the stopped ones, and reports Live as updated and the rest
// as failed, as counts that are Known.
func TestEnvironmentPusher(t *testing.T) {
	store, counter, p, _ := pushRig(t)
	owner, env, version := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	got := p.PushSecrets(t.Context(), owner, db.Environment{ID: env}, db.EnvironmentVersion{ID: version, Number: 5})
	if !got.Known || got.Updated != 2 || got.Failed != 1 {
		t.Fatalf("%+v", got)
	}
	r := store.req
	if r.Owner != owner || r.Environment != env || r.Version != version || !r.LiveOnly || r.AgentIDsGiven {
		t.Fatalf("the accept got %+v", r)
	}
	if counter.calls != 0 {
		t.Fatal("the rows were read although the flow worked")
	}
}

// TestEnvironmentPusherFlowFails: when the flow fails, the answer is what one read
// of the rows says (both counts non-zero here), from the same owner, environment
// and version number; the flow's error text, which can hold anything, is in no log.
func TestEnvironmentPusherFlowFails(t *testing.T) {
	store, counter, p, logs := pushRig(t)
	store.err = errors.New("connection reset by PLANTED-VALUE")
	owner, env, version := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	got := p.PushSecrets(t.Context(), owner, db.Environment{ID: env}, db.EnvironmentVersion{ID: version, Number: 5})
	if !got.Known || got.Updated != 3 || got.Failed != 2 {
		t.Fatalf("%+v after a failed flow, want the counts of the read", got)
	}
	if counter.got.owner != owner || counter.got.env != env || counter.got.number != 5 {
		t.Fatalf("the read got %+v", counter.got)
	}
	if strings.Contains(logs.String(), "PLANTED-VALUE") || !strings.Contains(logs.String(), "secrets push failed") {
		t.Fatalf("log: %s", logs)
	}
}

// TestEnvironmentPusherCountFails: a flow that failed and a read that failed too is
// not known: the result says so, and no zero is invented. The read's error text is
// not logged either, and the log says which of the two failed.
func TestEnvironmentPusherCountFails(t *testing.T) {
	store, counter, p, logs := pushRig(t)
	store.err = errors.New("flow")
	counter.err = errors.New("read broke at PLANTED-VALUE")
	got := p.PushSecrets(t.Context(), uuid.NewV7(), db.Environment{ID: uuid.NewV7()}, db.EnvironmentVersion{ID: uuid.NewV7(), Number: 5})
	if got != (api.SecretsPushResult{}) || got.Known {
		t.Fatalf("%+v, want the zero value: not known", got)
	}
	if strings.Contains(logs.String(), "PLANTED-VALUE") || !strings.Contains(logs.String(), "flow and count") {
		t.Fatalf("log: %s", logs)
	}

	// Nobody to read with is the same.
	p.counter = nil
	if got := p.PushSecrets(t.Context(), uuid.NewV7(), db.Environment{ID: uuid.NewV7()}, db.EnvironmentVersion{ID: uuid.NewV7()}); got.Known {
		t.Fatalf("%+v without a counter", got)
	}
}

// TestEnvironmentPusherContextOver: the flow failed because its time was up (the
// context is over): the read still runs, on a context that is not over.
func TestEnvironmentPusherContextOver(t *testing.T) {
	store, counter, p, _ := pushRig(t)
	store.err = context.DeadlineExceeded
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got := p.PushSecrets(ctx, uuid.NewV7(), db.Environment{ID: uuid.NewV7()}, db.EnvironmentVersion{ID: uuid.NewV7(), Number: 2})
	if counter.calls != 1 || counter.ctxErr != nil {
		t.Fatalf("read %d times, context error %v", counter.calls, counter.ctxErr)
	}
	if !got.Known || got.Updated != 3 || got.Failed != 2 {
		t.Fatalf("%+v", got)
	}
}
