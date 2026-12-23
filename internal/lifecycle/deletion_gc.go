package lifecycle

// The collector's deletion steps (P18): snapshots proves a deletion's
// generations gone with a completed collector round, caches proves every
// node dropped its cached copies of the chunks that round deleted. The epoch
// loop keeps nodes' caches current between deletions and prunes the epochs
// every node has.
//
// Evidence holds counts, times, kinds and round ids only: never a key, a
// hash, a sandbox or snapshot name.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// roundRecheck is how often a snapshots step whose proof may start
	// looks for the round that proves it.
	roundRecheck = 2 * time.Minute
	// heldRecheck is how often a step whose generation the sandbox's own
	// disk holds looks again (the collector's rule 6).
	heldRecheck = 5 * time.Minute
	// epochEvery is how often the epoch loop syncs every node's cache.
	epochEvery = 5 * time.Minute
	// epochMaxAge bounds how long an epoch is kept for a node that does not
	// report it; such a node is told to drop its whole cache.
	epochMaxAge = 7 * 24 * time.Hour
	// syncCalls bounds the DropChunks calls of one sync of one node.
	syncCalls = 64
	// dropTimeout bounds one DropChunks call.
	dropTimeout = time.Minute
)

// keptEvidence counts the generations kept because something else reads
// them, by reason.
type keptEvidence struct {
	Saved      int `json:"saved"`
	ForkSource int `json:"forkSource"`
	Job        int `json:"job"`
	Attempt    int `json:"attempt"`
}

// snapshotsEvidence is the evidence of the snapshots step.
type snapshotsEvidence struct {
	ObjectStore     bool         `json:"objectStore"`
	Generations     int          `json:"generations"`
	RoundID         int64        `json:"roundId,omitzero"`
	RoundStartedAt  *time.Time   `json:"roundStartedAt,omitzero"`
	GraceCut        *time.Time   `json:"graceCut,omitzero"`
	WrittenBy       *time.Time   `json:"writtenBy,omitzero"`
	ManifestsAbsent int          `json:"manifestsAbsent"`
	KeptForOthers   keptEvidence `json:"keptForOthers"`
	Chunks          int64        `json:"chunks"`
	ChunksShared    int64        `json:"chunksShared"`
	ChunksYoung     int64        `json:"chunksYoung"`
	// LastEpoch is the proving round's last epoch: the caches step waits
	// for every node to report it.
	LastEpoch int64 `json:"lastEpoch"`
}

// cachesEvidence is the evidence of the caches step.
type cachesEvidence struct {
	ObjectStore   bool  `json:"objectStore"`
	RequiredEpoch int64 `json:"requiredEpoch"`
	Nodes         int   `json:"nodes"`
	Forgotten     int   `json:"forgotten"`
}

// gcGrace is the grace the collector runs with, as it published it.
func (w *Worker) gcGrace(ctx context.Context) (time.Duration, error) {
	set, ok, err := w.store.GCPublishedSettings(ctx)
	if err != nil {
		return 0, err
	}
	if !ok || set.Grace <= 0 {
		return db.DefaultGCGrace, nil
	}
	return set.Grace, nil
}

// proveSnapshots proves a deletion's generations gone from the object store.
//
// W, the time every write of a target ended by, is the request or, for an
// attempt that may still upload, its deadline plus a margin. The proof waits
// until W plus the grace (not_before) and then needs a completed collector
// round that started at or after not_before and whose grace cut is at or
// after W: that round saw every target's manifest and chunks as candidates.
// Then every target is either kept because something else reads it (a fork,
// a saved snapshot, a job: counted) or its manifest is absent (Head answers
// not found; any other answer is no proof). A manifest a round deleted
// without recording its sweep (it failed after its manifest batch) asks
// for a round that started after that deletion, which sweeps its chunks. A generation the sandbox's own
// disk holds (rule 6) waits for that disk; a manifest still present after
// the round asks for a round that starts later.
func (w *Worker) proveSnapshots(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	targets, now, err := w.store.DeletionGCTargets(ctx, st.Operation)
	if err != nil {
		return failed(st)
	}
	if len(targets) == 0 {
		return db.StepOutcome{Evidence: snapshotsEvidence{ObjectStore: w.objectStore != nil}}
	}
	if w.objectStore == nil {
		// Generations exist but the store that holds them is gone: nothing
		// can be proven here.
		if w.deletionNotice.due("snapshots-no-store") {
			w.log.Warn("deletion snapshots step: no object store; waiting", "generations", len(targets))
		}
		return failed(st)
	}
	grace, err := w.gcGrace(ctx)
	if err != nil {
		return failed(st)
	}
	writtenBy := st.Operation.RequestedAt
	for _, t := range targets {
		writtenBy = later(writtenBy, t.DeadlineAt.Add(db.DefaultGCPendingMargin))
	}
	notBefore := writtenBy.Add(grace)
	if st.NotBefore != nil {
		notBefore = later(notBefore, *st.NotBefore)
	}
	if now.Before(notBefore) {
		return db.StepOutcome{Wait: db.WaitTime, Delay: notBefore.Sub(now), NotBefore: &notBefore}
	}
	for _, t := range targets {
		if t.Live && (t.KeptBy == db.KeptNewest || t.KeptBy == db.KeptOther) {
			return db.StepOutcome{Wait: db.WaitDependency, Delay: heldRecheck, NotBefore: &notBefore}
		}
		if t.Live && t.KeptBy == db.KeptPending {
			return db.StepOutcome{Wait: db.WaitTime, Delay: roundRecheck, NotBefore: &notBefore}
		}
	}
	round, err := w.store.GCProvingRound(ctx, writtenBy, notBefore)
	if errors.Is(err, db.ErrNotFound) {
		return db.StepOutcome{Wait: db.WaitTime, Delay: roundRecheck, NotBefore: &notBefore}
	}
	if err != nil {
		return failed(st)
	}
	ev := snapshotsEvidence{
		ObjectStore: true, Generations: len(targets), RoundID: round.ID,
		RoundStartedAt: new(round.StartedAt.UTC()), GraceCut: new(round.GraceCut.UTC()),
		WrittenBy: new(writtenBy.UTC()),
	}
	if round.LastEpoch != nil {
		ev.LastEpoch = *round.LastEpoch
	}
	for _, t := range targets {
		if t.Sweep != nil {
			ev.Chunks += t.Sweep.Chunks
			ev.ChunksShared += t.Sweep.ChunksShared
			ev.ChunksYoung += t.Sweep.ChunksYoung
		}
		if t.Live {
			switch t.KeptBy {
			case db.KeptSaved:
				ev.KeptForOthers.Saved++
			case db.KeptForkSource:
				ev.KeptForOthers.ForkSource++
			case db.KeptJob:
				ev.KeptForOthers.Job++
			default:
				ev.KeptForOthers.Attempt++
			}
			continue
		}
		if t.ManifestKey == "" {
			ev.ManifestsAbsent++
			continue
		}
		_, err := w.objectStore.Head(ctx, t.ManifestKey)
		switch {
		case errors.Is(err, objstore.ErrNotFound) && t.Sweep == nil && t.PurgedAt != nil && round.StartedAt.Before(*t.PurgedAt):
			// Its manifest went after the proving round started, in a
			// round that did not record its sweep (one that failed after
			// its manifest batch): its chunks go in a round that starts
			// after that.
			return db.StepOutcome{Wait: db.WaitTime, Delay: roundRecheck, NotBefore: new(*t.PurgedAt)}
		case errors.Is(err, objstore.ErrNotFound):
			ev.ManifestsAbsent++
		case err != nil:
			// Not an answer about the object: no proof.
			return failed(st)
		default:
			// Still there although not live: it was live when that round
			// ran. A round that starts after now proves it.
			return db.StepOutcome{Wait: db.WaitTime, Delay: roundRecheck, NotBefore: &now}
		}
	}
	return db.StepOutcome{Evidence: ev}
}

// later returns the later of a and b.
func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// proveCaches proves that every node dropped its cached copies of the chunks
// the round that proved the snapshots step deleted: every node not forgotten,
// read now (one registered after the request included), reports at least
// that round's last epoch. Nodes behind are synced first.
func (w *Worker) proveCaches(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	raw, done, err := w.store.DeletionStepEvidence(ctx, db.DeletionStepKey{OperationID: st.OperationID, Kind: db.StepSnapshots})
	if err != nil {
		return failed(st)
	}
	if !done {
		return db.StepOutcome{Wait: db.WaitDependency, Delay: heldRecheck}
	}
	var snap snapshotsEvidence
	if err := json.Unmarshal(raw, &snap); err != nil {
		return failed(st)
	}
	nodes, err := w.store.Nodes(ctx)
	if err != nil {
		return failed(st)
	}
	ev := cachesEvidence{ObjectStore: snap.ObjectStore, RequiredEpoch: snap.LastEpoch}
	var worst cacheSync
	for _, n := range nodes {
		if n.ForgottenAt != nil {
			ev.Forgotten++
			continue
		}
		ev.Nodes++
		if int64(min(n.CacheEpoch, 1<<62)) >= snap.LastEpoch {
			continue
		}
		res := w.syncNodeCache(ctx, n)
		if res == cacheCurrent {
			n2, err := w.store.Node(ctx, n.ID)
			if err != nil {
				return failed(st)
			}
			if int64(min(n2.CacheEpoch, 1<<62)) >= snap.LastEpoch {
				continue
			}
			res = cacheBehind
		}
		worst = max(worst, res)
	}
	switch worst {
	case cacheCurrent:
		return db.StepOutcome{Evidence: ev}
	case cacheBehind:
		return db.StepOutcome{Wait: db.WaitTime, Delay: deletionRetryMin}
	case cacheOffline:
		return db.StepOutcome{Wait: db.WaitOffline, Delay: deletionBackoff(st.Attempts, deletionOfflineMax)}
	case cacheUpgrade:
		return db.StepOutcome{Wait: db.WaitUpgrade, Delay: deletionUpgradeGap}
	}
	return failed(st)
}

// cacheSync is how a sync of a node's cache ended, mildest first.
type cacheSync int

const (
	cacheCurrent cacheSync = iota // the node reports the last epoch
	cacheBehind                   // progress, but more epochs to send
	cacheOffline                  // not linked or not answering
	cacheUpgrade                  // a build without DropChunks
	cacheFailed                   // a refused request or a database error
)

// syncNodeCache brings a node's cache to the last epoch: the epochs after
// the one it reports, one call each, or its whole cache when one of them is
// pruned, when it answers below what it was asked, or when it reports more
// than the database ever issued (a restored database: numbering then moves
// above the node's). Every answer is stored.
func (w *Worker) syncNodeCache(ctx context.Context, n db.Node) cacheSync {
	if n.ForgottenAt != nil {
		return cacheCurrent
	}
	c := int64(min(n.CacheEpoch, 1<<62))
	if last, err := w.store.GCLastEpoch(ctx); err != nil {
		return cacheFailed
	} else if c == last {
		return cacheCurrent // nothing to send: no call
	}
	if !n.Has(db.FeatureErase) {
		return cacheUpgrade
	}
	client, closer, err := w.dial(n.ID)
	if err != nil {
		return cacheOffline
	}
	defer closer.Close()
	all := false
	for range syncCalls {
		last, err := w.store.GCLastEpoch(ctx)
		if err != nil {
			return cacheFailed
		}
		req := &nodev1.DropChunksRequest{}
		switch {
		case c == last && !all:
			return cacheCurrent
		case c > last:
			if last, err = w.store.GCEpochAbove(ctx, c); err != nil {
				return cacheFailed
			}
			req.Epoch, req.All = uint64(last), true
		case all:
			req.Epoch, req.All = uint64(last), true
		default:
			hashes, ok, err := w.store.GCEpochHashes(ctx, c+1)
			if err != nil {
				return cacheFailed
			}
			if ok {
				req.Epoch, req.Hashes = uint64(c+1), hashes
			} else {
				req.Epoch, req.All = uint64(last), true
			}
		}
		cctx, cancel := context.WithTimeout(ctx, dropTimeout)
		resp, err := client.DropChunks(cctx, req)
		cancel()
		if err != nil {
			switch status.Code(err) {
			case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
				return cacheOffline
			case codes.Unimplemented:
				return cacheUpgrade
			}
			if w.deletionNotice.due("drop-chunks") {
				w.log.Warn("node refused DropChunks", "node", n.ID, "code", status.Code(err).String())
			}
			return cacheFailed
		}
		got := resp.GetEpoch()
		if err := w.store.SetNodeCacheEpoch(ctx, n.ID, got); err != nil {
			return cacheFailed
		}
		if got < req.Epoch {
			if req.All {
				// Its whole cache at the last epoch was not taken.
				return cacheFailed
			}
			// It missed an epoch: drop everything.
			all = true
			continue
		}
		all = false
		c = int64(min(got, 1<<62))
	}
	return cacheBehind
}

// epochLoop syncs every node's cache every five minutes and prunes the
// epochs every node has (or older than seven days), until ctx ends.
func (w *Worker) epochLoop(ctx context.Context) {
	t := time.NewTicker(epochEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		w.SyncNodeCaches(ctx)
	}
}

// SyncNodeCaches runs one pass of the epoch loop. Tests call it.
func (w *Worker) SyncNodeCaches(ctx context.Context) {
	nodes, err := w.store.Nodes(ctx)
	if err != nil {
		if ctx.Err() == nil && w.deletionNotice.due("epochs") {
			w.log.Warn("epoch sync: list nodes failed", "reason", classify(err))
		}
		return
	}
	for _, n := range nodes {
		if ctx.Err() != nil {
			return
		}
		if n.ForgottenAt != nil || !n.Has(db.FeatureErase) {
			continue
		}
		w.syncNodeCache(ctx, n)
	}
	if _, err := w.store.GCPruneEpochs(ctx, epochMaxAge); err != nil && ctx.Err() == nil && w.deletionNotice.due("epochs-prune") {
		w.log.Warn("epoch sync: prune failed", "reason", classify(err))
	}
}
