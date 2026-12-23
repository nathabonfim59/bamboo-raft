// Package gc is the chunk garbage collector: it deletes the chunk and
// manifest objects of the object store that no generation can still restore.
// Only the server deletes objects, and only this package does.
//
// # Liveness
//
// A generation is live (its manifest and chunks are kept) when
//
//  1. it is its chain's latest completed generation on a sandbox that is
//     neither deleted nor expired, or a completed one younger than the history
//     window;
//  2. it is the restore source of such a sandbox (the generation its disk was
//     restored from) until the sandbox has a completed generation of its own
//     cut after the restore;
//  3. it is newer than the latest completed generation of such a sandbox, in
//     any status, as long as its manifest object exists: a failed attempt may
//     have written a manifest whose chunks the next attempt skipped uploading;
//  4. a live saved snapshot or a queued or running job names it;
//  5. it is pending, for any sandbox: an attempt may still be writing it.
//
// db.Store.GCLiveGenerations computes the set in PostgreSQL.
//
// # A round
//
// The mark reads every manifest object that is not a sweep candidate (live,
// or younger than the grace period, so a generation that stopped being live
// but is still listed and restorable keeps its chunks) and unions their chunk
// hashes. The sweep candidates are the manifest objects of generations that
// are not live and are older than the grace period, and the chunk objects that
// no marked manifest names and that are older than the grace period. A
// listing, read or decode error aborts the round: nothing is deleted that the
// round could not prove dead.
//
// # The fence
//
// An attempt that skips uploading a chunk because it already exists races the
// sweep that is about to delete it. The sweep therefore works in batches, and
// each batch runs under the fence: gc_state.sweeping is set (serializing with
// the transaction that begins an attempt, which then refuses with
// db.ErrGCSweeping), the sweep waits until no attempt that could still be
// writing remains (pending, or failed by a takeover before its deadline),
// re-marks (reads the manifests of every generation that became live or was
// written since the mark, which covers attempts that finished while it waited
// and new pins), purges the batch's generation rows and only then deletes the
// objects, and clears the flag. An attempt whose owner died keeps the fence
// waiting until its deadline plus a margin, and so does a failed or
// taken-over one: only the attempt's own deadline proves its call ended. The
// wait is capped (the snapshot timeout plus the margin) and a round that hits
// the cap clears the flag and stops without deleting that batch.
//
// A crash leaves the flag set. The flag records when its sweep started, and
// a flag older than the snapshot timeout plus the margin plus ten minutes is
// stale: the collector clears it at start and then every minute, and a sweep
// that finds a stale flag takes it over.
//
// # What a round proves
//
// Every round is recorded (db.Store.GCStartRound): when it started (database
// time), its grace cut (its own clock minus the grace: every object older was
// a candidate) and how it ended. Only a round that ran every listing to its
// end and swept every batch is completed; a round that hit an error, found
// the fence held (skipped), or whose listing ended because its context was
// cut is not, and proves nothing. A deletion's snapshots step waits for a
// completed round that started after its writes plus the grace
// (internal/lifecycle, deletion_gc.go), and the collector starts such a round
// as soon as one is due (db.Store.GCRoundDue) instead of waiting for its
// interval.
//
// The chunks a batch deletes are named in an epoch, committed before the
// batch deletes its first object (db.Store.GCIssueEpochs): the nodes drop
// their cached copies of them (DropChunks), and a deletion's caches step waits
// until every node reports the epoch of the round that proved it. Before it
// deletes the manifest of a generation a deletion tracks, the round reads it,
// and at its end records how many of its chunks stayed because a live
// manifest names them or because they are younger than the grace cut.
package gc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Defaults of the collector.
const (
	// DefaultInterval is the time between rounds.
	DefaultInterval = db.DefaultGCInterval
	// DefaultGrace is how old an object must be before it can be deleted.
	DefaultGrace = db.DefaultGCGrace
	// DefaultHistory is how long completed generations other than the latest
	// stay live.
	DefaultHistory = 24 * time.Hour
	// DefaultBatch is the number of objects deleted per fenced batch.
	DefaultBatch = 1000
	// DefaultSnapshotTimeout bounds a snapshot attempt (the lifecycle
	// default); with the margin it caps how long a sweep waits.
	DefaultSnapshotTimeout = 600 * time.Second
	// DefaultPendingMargin is added to an in-flight attempt's deadline before
	// the sweep stops waiting for it.
	DefaultPendingMargin = db.DefaultGCPendingMargin
	// DefaultPollInterval is how often the fence rechecks for in-flight
	// attempts.
	DefaultPollInterval = 2 * time.Second

	// staleSlack is added to the wait cap to get the age at which a left-over
	// sweeping flag is a crashed sweep's.
	staleSlack = 10 * time.Minute
	// recoverEvery is how often Run looks for a stale flag between rounds.
	recoverEvery = time.Minute
	// firstRoundDelay is the wait before the first round after start.
	firstRoundDelay = time.Minute
	// endSweepTimeout bounds clearing the flag after a sweep, which must
	// happen even when the round's context is gone; it bounds recording the
	// end of a round too.
	endSweepTimeout = 30 * time.Second
	// abandonAfter is how long a round may stay running before a collector
	// takes its process for dead and marks it abandoned.
	abandonAfter = 24 * time.Hour
	// dueRetryMin is the first wait before a round that a deletion is due for
	// runs again after it failed or was skipped; it doubles up to the
	// interval.
	dueRetryMin = time.Minute
)

// Errors of a round.
var (
	// ErrPendingTimeout means an attempt that could still be writing kept the
	// fence waiting past the cap; the batch was not deleted and the flag was
	// cleared.
	ErrPendingTimeout = errors.New("gc: pending snapshot attempts did not finish within the wait cap")
)

// Store is the database surface the collector uses; *db.Store implements it.
type Store interface {
	GCLiveGenerations(ctx context.Context, historyCutoff time.Time) ([]db.GCLiveGeneration, error)
	GCBeginSweep(ctx context.Context, staleAfter time.Duration) (bool, error)
	GCEndSweep(ctx context.Context) error
	GCRecoverStaleSweep(ctx context.Context, staleAfter time.Duration) (bool, error)
	GCInFlightGenerations(ctx context.Context, margin time.Duration) ([]db.GCInFlightGeneration, error)
	GCPurgeGenerations(ctx context.Context, historyCutoff time.Time, manifestKeys []string) ([]string, error)

	// The round's records (db/gc_rounds.go).
	GCStartRound(ctx context.Context, holder string, graceCut time.Time) (db.GCRound, error)
	GCEndRound(ctx context.Context, id int64, end db.GCRoundEnd) (db.GCRound, error)
	GCAbandonRounds(ctx context.Context, olderThan time.Duration) (int64, error)
	GCRoundDue(ctx context.Context) (bool, error)
	GCPublishSettings(ctx context.Context, set db.GCSettings) error
	GCIssueEpochs(ctx context.Context, roundID int64, hashes []snapformat.Hash) (int64, error)
	GCTrackedManifests(ctx context.Context, manifestKeys []string) (map[string]uuid.UUID, error)
	GCRecordSweeps(ctx context.Context, roundID int64, sweeps []db.GCGenerationSweep) error
}

var _ Store = (*db.Store)(nil)

// Options configures a Collector. Store, Objects and Logger are required.
type Options struct {
	Store   Store
	Objects objstore.Store
	Logger  *slog.Logger

	// Interval is the time between rounds and Batch the objects deleted per
	// fenced batch; zero selects the default (DefaultInterval, DefaultBatch).
	// Grace is the minimum age of an object before it is deleted and History
	// how long completed generations other than a chain's latest stay live;
	// both are used as given, so the caller supplies DefaultGrace and
	// DefaultHistory (zero deletes anything unreferenced at once and is for
	// tests). Negative values are rejected.
	Interval, Grace, History time.Duration
	Batch                    int
	// SnapshotTimeout is the longest a snapshot attempt may run (the
	// lifecycle's -lifecycle.snapshot-timeout-seconds) and PendingMargin the
	// slack added to an attempt's deadline. Together they cap how long a
	// batch waits for in-flight attempts, and so how long the sweeping flag
	// stays set. PollInterval is how often the fence rechecks.
	SnapshotTimeout, PendingMargin, PollInterval time.Duration

	// Now is the clock the grace and history ages are measured on (compared
	// with the objects' modification times); nil uses time.Now. Tests set it.
	Now func() time.Time

	// Holder names this collector in its round records; empty picks a new
	// random name.
	Holder string
	// CheckInterval is for tests only: how often Run looks for a stale flag
	// and for a round a deletion is due for. Zero selects the real minute;
	// no flag, variable or configuration sets it.
	CheckInterval time.Duration
}

// Summary is what one round did.
type Summary struct {
	// ManifestsMarked is the number of manifests read for the mark and
	// ChunksMarked the distinct chunks they name.
	ManifestsMarked, ChunksMarked int
	// ChunksKept is the number of listed chunks not deleted: marked or
	// younger than the grace period.
	ChunksKept int
	// ChunksDeleted and ManifestsDeleted count deleted objects and BytesFreed
	// their stored size.
	ChunksDeleted, ManifestsDeleted int
	BytesFreed                      int64
	// Batches is the number of fenced batches.
	Batches int
	// Skipped is true when another sweep held the fence and the round
	// stopped without finishing.
	Skipped bool
	// RoundID is the round's record; Epochs is the number of epochs it
	// issued and LastEpoch the last one (0 when it issued none).
	RoundID           int64
	Epochs, LastEpoch int64
}

// Collector runs rounds. Construct it with New.
type Collector struct {
	store   Store
	objects objstore.Store
	log     *slog.Logger

	interval, grace, history time.Duration
	batch                    int
	maxWait, margin, poll    time.Duration
	staleAfter               time.Duration
	now                      func() time.Time
	holder                   string
	checkEvery               time.Duration
}

// New validates opts and returns a Collector.
func New(opts Options) (*Collector, error) {
	if opts.Store == nil || opts.Objects == nil || opts.Logger == nil {
		return nil, errors.New("gc: New needs a Store, an object store and a logger")
	}
	if opts.Interval < 0 || opts.Grace < 0 || opts.History < 0 || opts.Batch < 0 ||
		opts.SnapshotTimeout < 0 || opts.PendingMargin < 0 || opts.PollInterval < 0 || opts.CheckInterval < 0 {
		return nil, errors.New("gc: durations and batch must not be negative")
	}
	c := &Collector{
		store:    opts.Store,
		objects:  opts.Objects,
		log:      opts.Logger,
		interval: durationOr(opts.Interval, DefaultInterval),
		grace:    opts.Grace,
		history:  opts.History,
		batch:    opts.Batch,
		margin:   durationOr(opts.PendingMargin, DefaultPendingMargin),
		poll:     durationOr(opts.PollInterval, DefaultPollInterval),
		now:      opts.Now,
		holder:   opts.Holder,

		checkEvery: durationOr(opts.CheckInterval, recoverEvery),
	}
	if c.holder == "" {
		c.holder = "gc-" + uuid.NewV7().String()
	}
	if c.batch == 0 {
		c.batch = DefaultBatch
	}
	c.maxWait = durationOr(opts.SnapshotTimeout, DefaultSnapshotTimeout) + c.margin
	c.staleAfter = c.maxWait + staleSlack
	if c.now == nil {
		c.now = time.Now
	}
	return c, nil
}

func durationOr(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// Run publishes its settings, recovers a stale sweeping flag, then runs a
// round every interval (the first shortly after start) and looks every minute
// for a stale flag and for a round a deletion is due for, until ctx ends. A
// failed round is logged and the next one starts on schedule; a due round that
// failed or was skipped is tried again after a backoff of a minute doubling up
// to the interval.
func (c *Collector) Run(ctx context.Context) error {
	published := c.publish(ctx)
	c.recoverStale(ctx)
	round := time.NewTimer(min(firstRoundDelay, c.interval))
	defer round.Stop()
	recoverTick := time.NewTicker(c.checkEvery)
	defer recoverTick.Stop()
	var (
		dueBackoff time.Duration
		dueAfter   time.Time
	)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-recoverTick.C:
			if !published {
				published = c.publish(ctx)
			}
			c.recoverStale(ctx)
			if time.Now().Before(dueAfter) || !c.roundDue(ctx) {
				continue
			}
			if c.runRound(ctx) {
				dueBackoff, dueAfter = 0, time.Time{}
				continue
			}
			dueBackoff = min(max(2*dueBackoff, dueRetryMin), c.interval)
			dueAfter = time.Now().Add(dueBackoff)
		case <-round.C:
			c.runRound(ctx)
			round.Reset(c.interval)
		}
	}
}

// runRound runs one round, logs a failure and reports whether it completed.
func (c *Collector) runRound(ctx context.Context) bool {
	sum, err := c.Round(ctx)
	if err != nil && ctx.Err() == nil {
		c.log.Warn("gc round failed", "error", err)
	}
	return err == nil && !sum.Skipped
}

// publish records the collector's grace and interval and reports whether it
// could.
func (c *Collector) publish(ctx context.Context) bool {
	err := c.store.GCPublishSettings(ctx, db.GCSettings{Grace: c.grace, Interval: c.interval})
	if err != nil && ctx.Err() == nil {
		c.log.Warn("gc settings not published; trying again", "error", err)
	}
	return err == nil
}

// roundDue reports whether a deletion waits for a round now.
func (c *Collector) roundDue(ctx context.Context) bool {
	due, err := c.store.GCRoundDue(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.log.Warn("gc due round check failed", "error", err)
		}
		return false
	}
	return due
}

func (c *Collector) recoverStale(ctx context.Context) {
	if n, err := c.store.GCAbandonRounds(ctx, abandonAfter); err != nil {
		if ctx.Err() == nil {
			c.log.Warn("gc abandoned round check failed", "error", err)
		}
	} else if n > 0 {
		c.log.Warn("gc marked rounds of a dead process abandoned", "rounds", n)
	}
	cleared, err := c.store.GCRecoverStaleSweep(ctx, c.staleAfter)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			c.log.Warn("gc stale sweep check failed", "error", err)
		}
	case cleared:
		c.log.Warn("gc cleared a stale sweeping flag left by a crashed sweep")
	}
}

// round is the state of one Round: the marked chunk hashes, the manifests
// already read and the running summary.
type round struct {
	c          *Collector
	id         int64     // the round's record
	cutoff     time.Time // history cutoff for liveness
	graceCut   time.Time // objects modified after this are too young to delete
	marked     map[snapformat.Hash]struct{}
	read       map[string]struct{}
	sum        Summary
	waitLogged bool
	// tracked holds the chunks of the deleted manifests a deletion tracks,
	// by generation; young the unmarked chunks the listing found too young.
	tracked map[uuid.UUID]map[snapformat.Hash]struct{}
	young   map[snapformat.Hash]struct{}
}

// Round runs one mark and sweep, records it and logs its summary. A round
// that cannot finish returns its error together with the summary of what it
// did; a round that finds another sweep holding the fence returns Skipped and
// no error. Only a round that returns no error and is not skipped is recorded
// as completed.
func (c *Collector) Round(ctx context.Context) (Summary, error) {
	now := c.now()
	r := &round{
		c:        c,
		cutoff:   now.Add(-c.history),
		graceCut: now.Add(-c.grace),
		marked:   map[snapformat.Hash]struct{}{},
		read:     map[string]struct{}{},
		tracked:  map[uuid.UUID]map[snapformat.Hash]struct{}{},
		young:    map[snapformat.Hash]struct{}{},
	}
	rec, err := c.store.GCStartRound(ctx, c.holder, r.graceCut)
	if err != nil {
		err = fmt.Errorf("gc: record round start: %w", err)
		c.log.Warn("gc round aborted", "error", err)
		return r.sum, err
	}
	r.id, r.sum.RoundID = rec.ID, rec.ID
	err = r.run(ctx)
	if err == nil {
		err = r.recordSweeps(ctx)
	}
	if errors.Is(err, errSkipped) {
		err = nil
	}
	err = errors.Join(err, r.end(ctx, err))
	r.sum.ChunksMarked = len(r.marked)
	attrs := []any{
		"manifests_marked", r.sum.ManifestsMarked, "chunks_marked", r.sum.ChunksMarked,
		"chunks_kept", r.sum.ChunksKept, "chunks_deleted", r.sum.ChunksDeleted,
		"manifests_deleted", r.sum.ManifestsDeleted, "bytes_freed", r.sum.BytesFreed,
		"batches", r.sum.Batches, "skipped", r.sum.Skipped,
	}
	attrs = append(attrs, "round", r.id, "epochs", r.sum.Epochs, "last_epoch", r.sum.LastEpoch)
	if err != nil {
		c.log.Warn("gc round aborted", append(attrs, "error", err)...)
	} else {
		c.log.Info("gc round finished", attrs...)
	}
	return r.sum, err
}

// end records how the round ended, even when its context is gone. A round
// that ended without an error is completed unless it was skipped.
func (r *round) end(ctx context.Context, runErr error) error {
	end := db.GCRoundEnd{Status: db.GCRoundCompleted}
	switch {
	case runErr != nil:
		end = db.GCRoundEnd{Status: db.GCRoundFailed, ErrorKind: errorKind(ctx, runErr)}
	case r.sum.Skipped:
		end.Status = db.GCRoundSkipped
	}
	end.Summary = roundSummary{
		ManifestsMarked: r.sum.ManifestsMarked, ChunksMarked: len(r.marked), ChunksKept: r.sum.ChunksKept,
		ChunksDeleted: r.sum.ChunksDeleted, ManifestsDeleted: r.sum.ManifestsDeleted,
		BytesFreed: r.sum.BytesFreed, Batches: r.sum.Batches, Epochs: r.sum.Epochs,
	}
	endCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), endSweepTimeout)
	defer cancel()
	if _, err := r.c.store.GCEndRound(endCtx, r.id, end); err != nil {
		return fmt.Errorf("gc: record round end: %w", err)
	}
	return nil
}

// roundSummary is the summary a round's record keeps: counts only.
type roundSummary struct {
	ManifestsMarked  int   `json:"manifestsMarked"`
	ChunksMarked     int   `json:"chunksMarked"`
	ChunksKept       int   `json:"chunksKept"`
	ChunksDeleted    int   `json:"chunksDeleted"`
	ManifestsDeleted int   `json:"manifestsDeleted"`
	BytesFreed       int64 `json:"bytesFreed"`
	Batches          int   `json:"batches"`
	Epochs           int64 `json:"epochs"`
}

// roundError is an error of a round with the kind its record shows.
type roundError struct {
	kind db.GCErrorKind
	err  error
}

func (e *roundError) Error() string { return e.err.Error() }
func (e *roundError) Unwrap() error { return e.err }

// failure wraps err with the kind a failed round records.
func failure(kind db.GCErrorKind, err error) error {
	if err == nil {
		return nil
	}
	return &roundError{kind: kind, err: err}
}

// errorKind classifies the error that ended a round.
func errorKind(ctx context.Context, err error) db.GCErrorKind {
	switch {
	case errors.Is(err, ErrPendingTimeout):
		return db.GCErrorPendingTimeout
	case ctx.Err() != nil, errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return db.GCErrorCancelled
	}
	if re, ok := errors.AsType[*roundError](err); ok {
		return re.kind
	}
	return db.GCErrorDatabase
}

// errListCut ends a listing that stopped because its context was cut: it may
// have stopped quietly, so it is never taken for a complete one.
var errListCut = errors.New("gc: listing cut short")

// listEnded checks the end of a listing loop: a listing whose context is
// done did not necessarily run to its end.
func listEnded(ctx context.Context, what string) error {
	if err := ctx.Err(); err != nil {
		return failure(db.GCErrorCancelled, fmt.Errorf("gc: list %s: %w: %w", what, errListCut, err))
	}
	return nil
}

func (r *round) run(ctx context.Context) error {
	live, err := r.c.store.GCLiveGenerations(ctx, r.cutoff)
	if err != nil {
		return err
	}
	liveKeys := make(map[string]struct{}, len(live))
	for _, g := range live {
		liveKeys[g.ManifestKey] = struct{}{}
	}

	// Mark every manifest that is not a sweep candidate; collect the rest.
	var candidates []objstore.Info
	for info, err := range r.c.objects.List(ctx, snapformat.ManifestPrefix) {
		if err != nil {
			return failure(db.GCErrorList, fmt.Errorf("gc: list manifests: %w", err))
		}
		if _, _, perr := snapformat.ParseManifestKey(info.Key); perr != nil {
			continue // not ours: never touched
		}
		if _, ok := liveKeys[info.Key]; !ok && info.Modified.Before(r.graceCut) {
			candidates = append(candidates, info)
			continue
		}
		if err := r.mark(ctx, info.Key); err != nil {
			return err
		}
	}
	if err := listEnded(ctx, "manifests"); err != nil {
		return err
	}

	for len(candidates) > 0 {
		n := min(r.c.batch, len(candidates))
		batch := candidates[:n]
		candidates = candidates[n:]
		if err := r.fenced(ctx, func() error { return r.sweepManifests(ctx, batch) }); err != nil {
			return err
		}
	}

	var batch []objstore.Info
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		b := batch
		batch = nil
		return r.fenced(ctx, func() error { return r.sweepChunks(ctx, b) })
	}
	for info, err := range r.c.objects.List(ctx, snapformat.ChunkPrefix) {
		if err != nil {
			return failure(db.GCErrorList, fmt.Errorf("gc: list chunks: %w", err))
		}
		hash, perr := snapformat.ParseChunkKey(info.Key)
		if perr != nil {
			continue // not ours: never touched
		}
		if _, ok := r.marked[hash]; ok || !info.Modified.Before(r.graceCut) {
			if !ok {
				r.young[hash] = struct{}{}
			}
			r.sum.ChunksKept++
			continue
		}
		batch = append(batch, info)
		if len(batch) >= r.c.batch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := listEnded(ctx, "chunks"); err != nil {
		return err
	}
	return flush()
}

// recordSweeps records, for every tracked manifest the round deleted, how
// many of its chunks stayed because a live manifest names them or because
// they are younger than the grace cut.
func (r *round) recordSweeps(ctx context.Context) error {
	if len(r.tracked) == 0 {
		return nil
	}
	sweeps := make([]db.GCGenerationSweep, 0, len(r.tracked))
	for id, chunks := range r.tracked {
		sw := db.GCGenerationSweep{GenerationID: id, Chunks: int64(len(chunks))}
		for h := range chunks {
			if _, ok := r.marked[h]; ok {
				sw.ChunksShared++
			} else if _, ok := r.young[h]; ok {
				sw.ChunksYoung++
			}
		}
		sweeps = append(sweeps, sw)
	}
	if err := r.c.store.GCRecordSweeps(ctx, r.id, sweeps); err != nil {
		return failure(db.GCErrorDatabase, err)
	}
	return nil
}

// mark reads one manifest object and adds its chunks to the mark. A missing
// object marks nothing (a pending or failed attempt that never wrote it, or a
// manifest deleted meanwhile) and is read again by a later re-mark.
func (r *round) mark(ctx context.Context, key string) error {
	if _, ok := r.read[key]; ok {
		return nil
	}
	m, found, err := r.readManifest(ctx, key)
	if err != nil || !found {
		return err
	}
	for _, e := range m.Chunks {
		if !e.Zero {
			r.marked[e.Hash] = struct{}{}
		}
	}
	r.read[key] = struct{}{}
	r.sum.ManifestsMarked++
	return nil
}

// readManifest reads and decodes one manifest object; found is false when it
// does not exist.
func (r *round) readManifest(ctx context.Context, key string) (m *snapformat.Manifest, found bool, err error) {
	rc, err := r.c.objects.Get(ctx, key, 0, -1)
	if errors.Is(err, objstore.ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, failure(db.GCErrorRead, fmt.Errorf("gc: read manifest %s: %w", key, err))
	}
	defer rc.Close()
	// The object is a zstd frame; the decoder bounds the decoded size.
	raw, err := io.ReadAll(io.LimitReader(rc, snapformat.MaxManifestBytes+1))
	if err != nil {
		return nil, false, failure(db.GCErrorRead, fmt.Errorf("gc: read manifest %s: %w", key, err))
	}
	m, err = snapformat.DecodeManifest(raw)
	if err != nil {
		return nil, false, failure(db.GCErrorRead, fmt.Errorf("gc: manifest %s: %w", key, err))
	}
	return m, true, nil
}

// fenced runs fn as one batch under the sweep fence: flag set, pending
// attempts waited for, marks refreshed, then fn, then the flag cleared.
func (r *round) fenced(ctx context.Context, fn func() error) (err error) {
	ok, err := r.c.store.GCBeginSweep(ctx, r.c.staleAfter)
	if err != nil {
		return err
	}
	if !ok {
		r.sum.Skipped = true
		return errSkipped
	}
	r.sum.Batches++
	defer func() {
		endCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), endSweepTimeout)
		defer cancel()
		if endErr := r.c.store.GCEndSweep(endCtx); endErr != nil {
			err = errors.Join(err, fmt.Errorf("gc: clear sweeping flag: %w", endErr))
		}
	}()
	if err := r.waitInFlight(ctx); err != nil {
		return err
	}
	if err := r.remark(ctx); err != nil {
		return err
	}
	return fn()
}

// errSkipped stops a round that found the fence held; Round reports it as a
// skip, not a failure.
var errSkipped = errors.New("gc: another sweep holds the fence")

// waitInFlight blocks until no attempt that could still be writing remains,
// pending or failed, for at most the wait cap.
func (r *round) waitInFlight(ctx context.Context) error {
	timer := time.NewTimer(r.c.maxWait)
	defer timer.Stop()
	for {
		inFlight, err := r.c.store.GCInFlightGenerations(ctx, r.c.margin)
		if err != nil {
			return err
		}
		if len(inFlight) == 0 {
			return nil
		}
		if !r.waitLogged {
			r.waitLogged = true
			r.c.log.Info("gc sweep waiting for a pending snapshot attempt",
				"generation_id", inFlight[0].ID, "sandbox", inFlight[0].SandboxID,
				"generation", inFlight[0].Number, "deadline", inFlight[0].DeadlineAt,
				"pending", len(inFlight))
		}
		select {
		case <-ctx.Done():
			return failure(db.GCErrorCancelled, ctx.Err())
		case <-timer.C:
			return ErrPendingTimeout
		case <-time.After(r.c.poll):
		}
	}
}

// remark reads the manifests of every generation that is live now and was not
// read yet: attempts that finished while the fence waited, manifests written
// since the mark and new pins.
func (r *round) remark(ctx context.Context) error {
	live, err := r.c.store.GCLiveGenerations(ctx, r.cutoff)
	if err != nil {
		return err
	}
	for _, g := range live {
		if err := r.mark(ctx, g.ManifestKey); err != nil {
			return err
		}
	}
	return nil
}

// sweepManifests deletes a batch of dead manifests: it purges their rows
// first (a row that is live again is refused and its manifest, and so its
// chunks, is kept), then deletes the objects. Runs under the fence, after the
// re-mark, so the batch's own liveness was just evaluated.
func (r *round) sweepManifests(ctx context.Context, batch []objstore.Info) error {
	keys := make([]string, len(batch))
	for i, info := range batch {
		keys[i] = info.Key
	}
	// Read before the purge: a tracked generation's row is still unpurged.
	tracked, err := r.c.store.GCTrackedManifests(ctx, keys)
	if err != nil {
		return err
	}
	declined, err := r.c.store.GCPurgeGenerations(ctx, r.cutoff, keys)
	if err != nil {
		return err
	}
	kept := make(map[string]struct{}, len(declined))
	for _, key := range declined {
		kept[key] = struct{}{}
		if err := r.mark(ctx, key); err != nil {
			return err
		}
	}
	for _, info := range batch {
		if _, ok := kept[info.Key]; ok {
			continue
		}
		if id, ok := tracked[info.Key]; ok {
			if err := r.track(ctx, id, info.Key); err != nil {
				return err
			}
		}
		if err := r.c.objects.Delete(ctx, info.Key); err != nil {
			return failure(db.GCErrorDelete, fmt.Errorf("gc: delete manifest: %w", err))
		}
		r.sum.ManifestsDeleted++
		r.sum.BytesFreed += info.Size
	}
	return nil
}

// track remembers the chunks of a tracked manifest about to be deleted.
func (r *round) track(ctx context.Context, id uuid.UUID, key string) error {
	m, found, err := r.readManifest(ctx, key)
	if err != nil || !found {
		return err
	}
	chunks := map[snapformat.Hash]struct{}{}
	for _, e := range m.Chunks {
		if !e.Zero {
			chunks[e.Hash] = struct{}{}
		}
	}
	r.tracked[id] = chunks
	return nil
}

// sweepChunks deletes a batch of chunk candidates that the re-mark did not
// claim. Their hashes are issued as epochs, committed, before the first one
// is deleted, so that no chunk leaves the store without the nodes being able
// to learn it.
func (r *round) sweepChunks(ctx context.Context, batch []objstore.Info) error {
	dead := make([]objstore.Info, 0, len(batch))
	hashes := make([]snapformat.Hash, 0, len(batch))
	for _, info := range batch {
		hash, err := snapformat.ParseChunkKey(info.Key)
		if err != nil {
			return err
		}
		if _, ok := r.marked[hash]; ok {
			r.sum.ChunksKept++
			continue
		}
		dead = append(dead, info)
		hashes = append(hashes, hash)
	}
	if len(dead) == 0 {
		return nil
	}
	last, err := r.c.store.GCIssueEpochs(ctx, r.id, hashes)
	if err != nil {
		return failure(db.GCErrorDatabase, fmt.Errorf("gc: issue epochs: %w", err))
	}
	r.sum.Epochs += int64((len(hashes) + db.MaxEpochHashes - 1) / db.MaxEpochHashes)
	r.sum.LastEpoch = last
	for _, info := range dead {
		if err := r.c.objects.Delete(ctx, info.Key); err != nil {
			return failure(db.GCErrorDelete, fmt.Errorf("gc: delete chunk: %w", err))
		}
		r.sum.ChunksDeleted++
		r.sum.BytesFreed += info.Size
	}
	return nil
}
