package db

// The chunk collector's records (migration 00033): its rounds, the epochs of
// the chunks it deleted, what it found in the manifests of deleted
// generations, the settings it runs with, and the epoch each node's chunk
// cache reached. A deletion's proof reads them (snapshot_deletion.go).
//
// Every transaction here that waits for a row lock sets the lock timeout
// first: SQLSTATE 55P03 means nothing was written, try again.

import (
	"context"
	"errors"
	"iter"
	"math"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// GCRoundStatus is the state of one collector round.
type GCRoundStatus string

// Round states. Only a completed round proves anything.
const (
	// GCRoundRunning: the round has not ended (or its process died; see
	// GCRoundAbandoned).
	GCRoundRunning GCRoundStatus = "running"
	// GCRoundCompleted: every listing ran to its end and every batch was
	// swept.
	GCRoundCompleted GCRoundStatus = "completed"
	// GCRoundFailed: an error ended the round (GCRound.ErrorKind says which
	// kind).
	GCRoundFailed GCRoundStatus = "failed"
	// GCRoundSkipped: another sweep held the fence.
	GCRoundSkipped GCRoundStatus = "skipped"
	// GCRoundAbandoned: a round left running by a process that died.
	GCRoundAbandoned GCRoundStatus = "abandoned"
)

// GCErrorKind names why a round failed. They are fixed words: no store or
// driver text reaches the row.
type GCErrorKind string

// Kinds of round failure.
const (
	GCErrorList           GCErrorKind = "list"
	GCErrorRead           GCErrorKind = "read"
	GCErrorDelete         GCErrorKind = "delete"
	GCErrorDatabase       GCErrorKind = "database"
	GCErrorPendingTimeout GCErrorKind = "pending_timeout"
	GCErrorCancelled      GCErrorKind = "cancelled"
)

// The collector's defaults: package gc runs with them unless configured,
// and a deletion's expected time and proof read them when no collector
// published its own settings. Defined here, once, because both sides need
// them and gc imports db.
const (
	// DefaultGCInterval is the time between rounds.
	DefaultGCInterval = 6 * time.Hour
	// DefaultGCGrace is how old an object must be before a round may delete
	// it.
	DefaultGCGrace = 24 * time.Hour
	// DefaultGCPendingMargin is added to an in-flight attempt's deadline:
	// the time its last upload may still land. It also bounds how far the
	// clocks of the database, the lifecycle processes and the object store
	// may disagree for a deletion's proof to hold.
	DefaultGCPendingMargin = time.Minute
)

// MaxEpochHashes is the most hashes one epoch names (DropChunksRequest's
// limit).
const MaxEpochHashes = 65536

// GCRound is one gc_rounds row.
type GCRound struct {
	ID     int64
	Holder string
	Status GCRoundStatus
	// StartedAt is database time; GraceCut is the collector's clock minus its
	// grace when the round started: every object older than it was a
	// candidate.
	StartedAt time.Time
	GraceCut  time.Time
	EndedAt   *time.Time
	// LastEpoch is gc_state.last_epoch when a completed round ended.
	LastEpoch *int64
	ErrorKind GCErrorKind
}

const gcRoundCols = `id, holder, status, started_at, grace_cut, ended_at, last_epoch, COALESCE(error_kind, '')`

func scanGCRound(row scanner) (GCRound, error) {
	var r GCRound
	err := row.Scan(&r.ID, &r.Holder, &r.Status, &r.StartedAt, &r.GraceCut, &r.EndedAt, &r.LastEpoch, &r.ErrorKind)
	return r, err
}

// GCStartRound records the start of a round run by holder whose objects older
// than graceCut are candidates.
func (s *Store) GCStartRound(ctx context.Context, holder string, graceCut time.Time) (GCRound, error) {
	if holder == "" {
		return GCRound{}, errors.New("db: a gc round needs a holder")
	}
	r, err := scanGCRound(s.pool.QueryRow(ctx, `
		INSERT INTO gc_rounds (holder, grace_cut) VALUES ($1, $2)
		RETURNING `+gcRoundCols, holder, graceCut))
	if err != nil {
		return GCRound{}, fmtError("gc start round", err)
	}
	return r, nil
}

// GCRoundEnd is how a round ended.
type GCRoundEnd struct {
	Status GCRoundStatus
	// ErrorKind is required with GCRoundFailed and refused otherwise.
	ErrorKind GCErrorKind
	// Summary is encoded as a JSON object of counts; nil stores none.
	Summary any
}

// GCEndRound records the end of a running round. A completed round records
// the last epoch issued so far. A round that is no longer running (it was
// abandoned meanwhile) is left as it is and answers [ErrConflict]: it proves
// nothing.
func (s *Store) GCEndRound(ctx context.Context, id int64, end GCRoundEnd) (GCRound, error) {
	switch end.Status {
	case GCRoundCompleted, GCRoundSkipped:
		if end.ErrorKind != "" {
			return GCRound{}, errors.New("db: only a failed gc round has an error kind")
		}
	case GCRoundFailed:
		if end.ErrorKind == "" {
			return GCRound{}, errors.New("db: a failed gc round needs an error kind")
		}
	default:
		return GCRound{}, errors.New("db: a gc round ends completed, failed or skipped")
	}
	var summary []byte
	if end.Summary != nil {
		b, err := jsonMarshal(end.Summary)
		if err != nil {
			return GCRound{}, err
		}
		summary = b
	}
	var kind *string
	if end.ErrorKind != "" {
		kind = new(string(end.ErrorKind))
	}
	r, err := scanGCRound(s.pool.QueryRow(ctx, `
		UPDATE gc_rounds SET status = $2, error_kind = $3, summary = $4::jsonb, ended_at = now(),
			last_epoch = CASE WHEN $2 = 'completed' THEN (SELECT last_epoch FROM gc_state WHERE id) END
		WHERE id = $1 AND status = 'running'
		RETURNING `+gcRoundCols, id, string(end.Status), kind, summary))
	if errors.Is(err, pgx.ErrNoRows) {
		return GCRound{}, ErrConflict
	}
	if err != nil {
		return GCRound{}, fmtError("gc end round", err)
	}
	return r, nil
}

// GCAbandonRounds marks rounds still running after olderThan as abandoned:
// their process died. It reports how many it marked.
func (s *Store) GCAbandonRounds(ctx context.Context, olderThan time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE gc_rounds SET status = 'abandoned', ended_at = now()
		WHERE status = 'running' AND started_at < now() - $1 * interval '1 microsecond'`,
		olderThan.Microseconds())
	if err != nil {
		return 0, fmtError("gc abandon rounds", err)
	}
	return tag.RowsAffected(), nil
}

// GCRoundByID reads one round.
func (s *Store) GCRoundByID(ctx context.Context, id int64) (GCRound, error) {
	r, err := scanGCRound(s.pool.QueryRow(ctx, `SELECT `+gcRoundCols+` FROM gc_rounds WHERE id = $1`, id))
	if err != nil {
		return GCRound{}, errNoRows("gc round", err)
	}
	return r, nil
}

// GCProvingRound returns the first completed round that can prove a deletion
// whose last write to the object store ended by writtenBy and whose proof may
// start at notBefore: it started at or after notBefore (database time) and
// treated every object older than writtenBy as a candidate (its grace cut,
// on its own clock). [ErrNotFound] when there is none yet. A failed, skipped,
// abandoned or running round never counts.
func (s *Store) GCProvingRound(ctx context.Context, writtenBy, notBefore time.Time) (GCRound, error) {
	r, err := scanGCRound(s.pool.QueryRow(ctx, `
		SELECT `+gcRoundCols+` FROM gc_rounds
		WHERE status = 'completed' AND started_at >= $2 AND grace_cut >= $1
		ORDER BY started_at, id LIMIT 1`, writtenBy, notBefore))
	if err != nil {
		return GCRound{}, errNoRows("gc proving round", err)
	}
	return r, nil
}

// GCRoundDue reports whether a deletion waits for a round that has not run:
// an open snapshots step whose proof may start (its not_before has come) and
// no completed or running round that started at or after that time. The
// collector then starts a round without waiting for its interval.
func (s *Store) GCRoundDue(ctx context.Context) (bool, error) {
	var due bool
	err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM deletion_steps d
			WHERE d.step = 'snapshots' AND d.status = 'pending'
			  AND d.not_before IS NOT NULL AND d.not_before <= now()
			  AND NOT EXISTS (
				SELECT 1 FROM gc_rounds r
				WHERE r.status IN ('completed', 'running') AND r.started_at >= d.not_before))`).Scan(&due)
	if err != nil {
		return false, fmtError("gc round due", err)
	}
	return due, nil
}

// GCSettings are what the collector of a lifecycle role runs with.
type GCSettings struct {
	Grace, Interval time.Duration
}

// GCPublishSettings records the collector's grace and interval, for the
// expected end of deletions accepted by other roles. Several processes may
// publish; the last write wins (they read the same configuration).
func (s *Store) GCPublishSettings(ctx context.Context, set GCSettings) error {
	if set.Grace < 0 || set.Interval <= 0 {
		return errors.New("db: gc settings need a grace >= 0 and an interval > 0")
	}
	return s.runTx(ctx, "gc publish settings", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE gc_state SET grace_seconds = $1, interval_seconds = $2
			WHERE id AND (grace_seconds IS DISTINCT FROM $1 OR interval_seconds IS DISTINCT FROM $2)`,
			durationSeconds(set.Grace), max(durationSeconds(set.Interval), 1)); err != nil {
			return fmtError("gc publish settings", err)
		}
		return nil
	})
}

// GCPublishedSettings returns the settings a collector published; ok is
// false when none did yet.
func (s *Store) GCPublishedSettings(ctx context.Context) (set GCSettings, ok bool, err error) {
	return gcPublishedSettings(ctx, s.pool)
}

func gcPublishedSettings(ctx context.Context, q rowQuerier) (GCSettings, bool, error) {
	var grace, interval *int64
	if err := q.QueryRow(ctx, `SELECT grace_seconds, interval_seconds FROM gc_state WHERE id`).
		Scan(&grace, &interval); err != nil {
		return GCSettings{}, false, fmtError("gc settings", err)
	}
	if grace == nil || interval == nil {
		return GCSettings{}, false, nil
	}
	return GCSettings{Grace: time.Duration(*grace) * time.Second, Interval: time.Duration(*interval) * time.Second}, true, nil
}

// durationSeconds rounds d up to whole seconds, bounded to an int32 column.
func durationSeconds(d time.Duration) int64 {
	sec := (d + time.Second - 1) / time.Second
	return min(int64(sec), math.MaxInt32)
}

// --- epochs ----------------------------------------------------------------------

// GCIssueEpochs names the chunks a batch of round roundID is about to delete:
// in one transaction it takes the next epoch numbers and writes the hashes,
// at most [MaxEpochHashes] per epoch. The next number is above both the last
// one issued and every node's reported cache epoch: after a database restore
// the numbering continues above what the nodes already did. It returns the
// last epoch issued; the caller deletes the objects only after this returns.
func (s *Store) GCIssueEpochs(ctx context.Context, roundID int64, hashes []snapformat.Hash) (int64, error) {
	if len(hashes) == 0 {
		return 0, errors.New("db: an epoch needs at least one hash")
	}
	var last int64
	err := s.runTx(ctx, "gc issue epochs", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `
			SELECT GREATEST(g.last_epoch, COALESCE((SELECT max(cache_epoch) FROM nodes), 0))
			FROM gc_state g WHERE g.id FOR UPDATE`).Scan(&last); err != nil {
			return fmtError("gc epoch number", err)
		}
		for chunk := range chunkHashes(hashes, MaxEpochHashes) {
			last++
			if _, err := tx.Exec(ctx, `
				INSERT INTO gc_epochs (epoch, round_id, hashes) VALUES ($1, $2, $3)`,
				last, roundID, chunk); err != nil {
				return fmtError("gc insert epoch", err)
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE gc_state SET last_epoch = $1 WHERE id`, last); err != nil {
			return fmtError("gc last epoch", err)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return last, nil
}

// chunkHashes yields the hashes as byte slices in groups of at most n.
func chunkHashes(hashes []snapformat.Hash, n int) iter.Seq[[][]byte] {
	return func(yield func([][]byte) bool) {
		for i := 0; i < len(hashes); i += n {
			part := hashes[i:min(i+n, len(hashes))]
			out := make([][]byte, len(part))
			for j := range part {
				out[j] = part[j][:]
			}
			if !yield(out) {
				return
			}
		}
	}
}

// GCLastEpoch returns the last epoch issued.
func (s *Store) GCLastEpoch(ctx context.Context) (int64, error) {
	var last int64
	if err := s.pool.QueryRow(ctx, `SELECT last_epoch FROM gc_state WHERE id`).Scan(&last); err != nil {
		return 0, fmtError("gc last epoch", err)
	}
	return last, nil
}

// GCEpochHashes returns the hashes of one epoch; ok is false when the row is
// gone (pruned, or an epoch issued only to make a node drop its whole cache).
func (s *Store) GCEpochHashes(ctx context.Context, epoch int64) (hashes [][]byte, ok bool, err error) {
	err = s.pool.QueryRow(ctx, `SELECT hashes FROM gc_epochs WHERE epoch = $1`, epoch).Scan(&hashes)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmtError("gc epoch hashes", err)
	}
	return hashes, true, nil
}

// GCEpochAbove returns an epoch number above nodeEpoch for a node that
// reports more than the database ever issued (a restored database, or a node
// it never heard of): last_epoch moves to nodeEpoch + 1 unless it is there
// already, and that number, which names no hashes, is the one the node is
// told to drop its whole cache at. It returns the last epoch afterwards.
func (s *Store) GCEpochAbove(ctx context.Context, nodeEpoch int64) (int64, error) {
	var last int64
	err := s.runTx(ctx, "gc epoch above", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `
			UPDATE gc_state SET last_epoch = GREATEST(last_epoch, $1::bigint + 1) WHERE id
			RETURNING last_epoch`, nodeEpoch).Scan(&last)
	})
	if err != nil {
		return 0, fmtError("gc epoch above", err)
	}
	return last, nil
}

// SetNodeCacheEpoch records a DropChunks answer: the node completed epoch. A
// smaller value than the stored one is ignored (an older answer); Info at
// link stores the exact value instead ([NodeInfo.CacheEpoch]).
func (s *Store) SetNodeCacheEpoch(ctx context.Context, nodeID string, epoch uint64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE nodes SET cache_epoch = GREATEST(cache_epoch, $2), cache_epoch_at = now()
		WHERE id = $1`, nodeID, int64(min(epoch, math.MaxInt64)))
	if err != nil {
		return fmtError("set node cache epoch", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// GCPruneEpochs deletes the epochs every node that is not forgotten has
// completed, and every epoch older than maxAge whatever the nodes say (a node
// behind a missing epoch is told to drop its whole cache). With no node at
// all every epoch goes. It reports how many it deleted.
func (s *Store) GCPruneEpochs(ctx context.Context, maxAge time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM gc_epochs
		WHERE epoch <= COALESCE(
				(SELECT min(cache_epoch) FROM nodes WHERE forgotten_at IS NULL),
				(SELECT last_epoch FROM gc_state WHERE id))
		   OR created_at < now() - $1 * interval '1 microsecond'`, maxAge.Microseconds())
	if err != nil {
		return 0, fmtError("gc prune epochs", err)
	}
	return tag.RowsAffected(), nil
}

// --- what a round found in a deleted generation's manifest ---------------------

// GCGenerationSweep is what a round found in the manifest of a tracked
// generation (one its owner deleted, or one of a deleted sandbox) before it
// deleted that manifest.
type GCGenerationSweep struct {
	GenerationID uuid.UUID
	// Chunks is the number of non-zero chunks the manifest named;
	// ChunksShared those kept because a live manifest names them too, and
	// ChunksYoung those kept because they were written after the round's
	// grace cut.
	Chunks, ChunksShared, ChunksYoung int64
}

// GCTrackedManifests returns, among manifestKeys, the generations a deletion
// tracks: deleted by their owner or belonging to a deleted sandbox, and not
// purged yet. The map goes from manifest key to generation id.
func (s *Store) GCTrackedManifests(ctx context.Context, manifestKeys []string) (map[string]uuid.UUID, error) {
	out := map[string]uuid.UUID{}
	if len(manifestKeys) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT g.manifest_key, g.id FROM snapshots g JOIN sandboxes s ON s.id = g.sandbox_id
		WHERE g.manifest_key = ANY ($1) AND g.purged_at IS NULL
		  AND (g.deleted_at IS NOT NULL OR s.deleted_at IS NOT NULL)`, manifestKeys)
	if err != nil {
		return nil, fmtError("gc tracked manifests", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			key string
			id  uuid.UUID
		)
		if err := rows.Scan(&key, &id); err != nil {
			return nil, fmtError("gc tracked manifests scan", err)
		}
		out[key] = id
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("gc tracked manifests", err)
	}
	return out, nil
}

// GCRecordSweeps records what round roundID found in the manifests it
// deleted. A generation recorded before keeps its first row.
func (s *Store) GCRecordSweeps(ctx context.Context, roundID int64, sweeps []GCGenerationSweep) error {
	if len(sweeps) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(sweeps))
	chunks := make([]int64, len(sweeps))
	shared := make([]int64, len(sweeps))
	young := make([]int64, len(sweeps))
	for i, sw := range sweeps {
		ids[i], chunks[i], shared[i], young[i] = sw.GenerationID, sw.Chunks, sw.ChunksShared, sw.ChunksYoung
	}
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO gc_generation_sweeps (generation_id, round_id, chunks, chunks_shared, chunks_young)
		SELECT t.id, $1, t.chunks, t.shared, t.young
		FROM unnest($2::uuid[], $3::bigint[], $4::bigint[], $5::bigint[]) AS t (id, chunks, shared, young)
		ON CONFLICT (generation_id) DO NOTHING`, roundID, ids, chunks, shared, young); err != nil {
		return fmtError("gc record sweeps", err)
	}
	return nil
}
