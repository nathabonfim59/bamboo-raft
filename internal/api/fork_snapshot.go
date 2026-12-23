package api

// Fork from a named snapshot: POST /api/bbraft/snapshots/{snapshotId}/fork. It
// is the v1 fork with one difference, how the source is found: the path names
// one generation, that generation (not the latest, not a fresh cut) is the one
// the fork restores, and the sandbox it belongs to is the source. It exists to
// go back to a state from before a crash or a mistake. The body, the parser,
// the limits, the idempotency and the answers are the v1 fork's: the handler
// is the same function (see forkHandler), configured with a [SnapshotLookup].

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathSnapshotFork is the route of a fork from a named snapshot.
const PathSnapshotFork = "/api/bbraft/snapshots/{snapshotId}/fork"

// ParamSnapshotID is the path parameter of [PathSnapshotFork]: a snapshot id as
// the snapshot listings report it.
const ParamSnapshotID = "snapshotId"

// SnapshotLookup finds one generation by id for the owner, in any status. A
// foreign or unknown id answers [db.ErrNotFound]. [*db.Store] satisfies it.
type SnapshotLookup interface {
	ForkGeneration(ctx context.Context, owner, id uuid.UUID) (db.Generation, error)
}

var _ SnapshotLookup = (*db.Store)(nil)

// ForkReplayer is the second face a [ForkAdmission] must have to serve forks
// from a snapshot: it answers a keyed duplicate of an accepted fork without
// placing anything or reading the source again. The fork-from-snapshot handler
// uses it so a retry of a fork that was accepted still gets its first answer
// after the snapshot's data was purged. found is false when the key is absent
// or expired; a request whose hash differs answers [db.ErrIdempotencyReused].
// Only Owner, IdempotencyKey and RequestSHA256 of the request are set.
type ForkReplayer interface {
	Replay(ctx context.Context, request ForkRequest) (ForkResult, bool, error)
}

// NewSnapshotForkHandler returns the handler for POST
// /api/bbraft/snapshots/{snapshotId}/fork. options is the v1 fork handler's:
// the same store (which reads the source sandbox), admission, limits and
// retry hint. The admission must also be a [ForkReplayer]: a retry of an
// accepted fork has to answer its first result after the snapshot was purged,
// so an admission that has no Replay method is refused here. The caller
// registers it on [PathSnapshotFork].
func NewSnapshotForkHandler(options ForkOptions, snapshots SnapshotLookup) (http.HandlerFunc, error) {
	if snapshots == nil {
		return nil, errors.New("api: snapshot fork handler needs a snapshot lookup")
	}
	replayer, ok := options.Admission.(ForkReplayer)
	if !ok && options.Admission != nil {
		return nil, errors.New("api: snapshot fork handler needs an admission with a Replay method")
	}
	return newForkHandler(options, snapshots, replayer)
}

// errForkSnapshotNotCompleted marks a snapshot that is pending or failed: it
// has no disk to restore.
var errForkSnapshotNotCompleted = errors.New("api: snapshot is not completed")

// findSnapshot reads the generation the path names and the live sandbox it
// belongs to. pinned is the generation to restore (nil when gone). gone means
// the stored data was purged or the owner deleted the snapshot, which the caller answers 409 snapshot_data_expired
// unless a keyed replay answers first. A deleted sandbox is [db.ErrNotFound]
// like for the v1 fork. The source's state does not matter: a generation never
// changes and the fork does not touch the source.
func (h *forkHandler) findSnapshot(ctx context.Context, owner, id uuid.UUID) (source db.Sandbox, pinned *db.Generation, gone bool, err error) {
	gen, err := h.snapshots.ForkGeneration(ctx, owner, id)
	if err != nil {
		return db.Sandbox{}, nil, false, err
	}
	if gen.ID != id || gen.OwnerID != owner {
		// The lookup contract makes this unreachable; fail closed.
		return db.Sandbox{}, nil, false, errors.New("api: snapshot lookup returned another generation")
	}
	source, err = h.store.Sandbox(ctx, owner, gen.SandboxID)
	if err != nil {
		return db.Sandbox{}, nil, false, err
	}
	switch {
	case gen.PurgedAt != nil, gen.DeletedAt != nil:
		// Purged by the collector, or deleted by its owner: hidden at once,
		// whether or not the data is still stored.
		return source, nil, true, nil
	case gen.Status != db.GenerationCompleted:
		return db.Sandbox{}, nil, false, errForkSnapshotNotCompleted
	}
	return source, &gen, false, nil
}

// replayAccepted answers a keyed duplicate of a fork that was already
// accepted, and reports whether it wrote an answer. It writes nothing when the
// request has no key or no fork holds the key.
func (h *forkHandler) replayAccepted(w http.ResponseWriter, r *http.Request, owner uuid.UUID, input forkInput) bool {
	if input.idempotencyKey == "" {
		return false
	}
	ctx := r.Context()
	result, found, err := h.replayer.Replay(ctx, ForkRequest{
		Owner:          owner,
		IdempotencyKey: input.idempotencyKey,
		RequestSHA256:  input.requestSHA256,
	})
	if err != nil {
		if apiErr := h.admissionFailure(ctx, input.failFast, true, err); apiErr != nil {
			apierr.WriteError(w, r, apiErr)
		}
		return true
	}
	if !found {
		return false
	}
	if result.Sandbox.ID == "" || result.Sandbox.OwnerID != owner {
		h.logger.ErrorContext(ctx, "api: fork replay returned a malformed or foreign sandbox")
		apierr.WriteError(w, r, coreInternal())
		return true
	}
	apierr.Write(w, http.StatusAccepted, TypeSandboxForking,
		NewForkActionResponse(result.Sandbox.ID, labeledSandbox(ctx, h.store, h.logger, owner, result.Sandbox)))
	return true
}

// forkSnapshotRequestHash is the idempotency hash of a fork from a snapshot: it
// covers the snapshot id and the v1 request hash, so one key with another
// snapshot is a conflict and a v1 fork's body hash never equals it.
func forkSnapshotRequestHash(snapshot uuid.UUID, body [sha256.Size]byte) [sha256.Size]byte {
	return sha256.Sum256(append([]byte("snapshot:"+snapshot.String()+"\n"), body[:]...))
}
