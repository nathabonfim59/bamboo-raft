package db

// Agent store, part 6: retention of agent data. Two jobs of the logs role, both
// in small transactions that take the sandbox's clock row first (like every
// writer of events), so that they cannot deadlock with, or overwrite, the
// agent server's batches:
//
//   - [Store.SweepAgentToolResults] replaces the tool results over
//     [AgentToolResultMaxBytes] of a sandbox's events with
//     [AgentToolResultMarker] once the sandbox has had no new event for the
//     retention period. The event keeps its id, timestamp and position; the
//     update takes a new revision from the trigger of migration 00045, so the
//     event stream sends the event again like any replacement.
//   - [Store.EraseExpiredAgentData] erases the agent rows of a sandbox whose
//     stored data expired (its disk is gone and resume is refused), a batch of
//     rows of one table at a time. It keeps no state: a crash between batches
//     is resumed by the next run finding the rows left.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// AgentToolResultMarker is what a swept tool result's content reads.
	AgentToolResultMarker = "[Output deleted after 7 days without activity]"
	// AgentToolResultMaxBytes is the size a tool result may keep: the swept
	// ones are those whose "result" object, as Postgres writes the jsonb
	// text, is longer than this.
	AgentToolResultMaxBytes = 1024

	// DefaultAgentRetentionBatch is the rows of one transaction of the
	// agent retention jobs.
	DefaultAgentRetentionBatch = 100
	// DefaultAgentRetentionBatches bounds the transactions of one run.
	DefaultAgentRetentionBatches = 2000
)

// AgentSweepParams are the settings of [Store.SweepAgentToolResults].
type AgentSweepParams struct {
	// Now and Age: a sandbox is swept when its newest new event is at or
	// before Now-Age.
	Now time.Time
	Age time.Duration
	// Batch is the events of one transaction (default
	// [DefaultAgentRetentionBatch]); MaxBatches bounds the transactions of
	// the run (default [DefaultAgentRetentionBatches]).
	Batch, MaxBatches int
}

// AgentSweepResult counts what a sweep did.
type AgentSweepResult struct {
	// Sandboxes swept clean, and Events whose results were replaced.
	Sandboxes, Events int
	// More says the run stopped at its bound with work left.
	More bool
}

// agentBigResultSQL is true for a tool call t (a jsonb object of data.tools)
// whose result is to be replaced (over [AgentToolResultMaxBytes], the number
// written out below). $3 is the marker: a result that already
// holds it is never replaced again, so a second pass changes nothing.
const agentBigResultSQL = `(jsonb_typeof(t) = 'object' AND jsonb_typeof(t->'result') = 'object'
	AND octet_length((t->'result')::text) > 1024
	AND (t->'result'->'content') IS DISTINCT FROM to_jsonb($3::text))`

// SweepAgentToolResults replaces the tool results over
// [AgentToolResultMaxBytes] in the response events of every live sandbox with
// stored data whose newest new event is old enough and that has no prompt
// queued or running. A late replacement of an old event does not count as
// activity. It is idempotent.
func (s *Store) SweepAgentToolResults(ctx context.Context, p AgentSweepParams) (AgentSweepResult, error) {
	batch := clamp(p.Batch, 1, 1000, DefaultAgentRetentionBatch)
	budget := clamp(p.MaxBatches, 1, 1<<20, DefaultAgentRetentionBatches)
	cutoff := p.Now.Add(-p.Age).UnixMilli()
	var res AgentSweepResult
	after := ""
	for {
		ids, err := s.agentSweepCandidates(ctx, cutoff, after)
		if err != nil {
			return res, err
		}
		if len(ids) == 0 {
			return res, nil
		}
		after = ids[len(ids)-1]
		for _, id := range ids {
			// Each batch starts after the last ts of the one before, so that a
			// sandbox's events are read once, not once per batch.
			var afterTS int64 = -1
			for {
				if budget == 0 {
					res.More = true
					return res, nil
				}
				budget--
				n, lastTS, done, marked, err := s.agentSweepBatch(ctx, id, cutoff, batch, afterTS)
				if err != nil {
					return res, err
				}
				afterTS = lastTS
				res.Events += n
				if marked {
					res.Sandboxes++
				}
				if done {
					break
				}
			}
		}
	}
}

// agentSweepCandidates lists up to 100 sandboxes after the id whose clock says
// they may have results to replace.
func (s *Store) agentSweepCandidates(ctx context.Context, cutoff int64, after string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT k.sandbox_id FROM agent_event_clocks k
		JOIN sandboxes s ON s.id = k.sandbox_id
		WHERE s.deleted_at IS NULL AND s.data_expired_at IS NULL
		  AND k.last_event_ts <= $1 AND k.swept_ts IS DISTINCT FROM k.last_event_ts
		  AND k.sandbox_id > $2
		ORDER BY k.sandbox_id LIMIT 100`, cutoff, after)
	if err != nil {
		return nil, fmtError("list agent sweep candidates", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmtError("scan agent sweep candidate", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmtError("list agent sweep candidates", err)
	}
	return ids, nil
}

// agentSweepBatch replaces the results of up to batch events of one sandbox in
// one transaction, rechecking its conditions under the clock row's lock. done
// is true when nothing is left for this run: the sandbox is clean (marked says
// it was marked now), no longer eligible, or busy. Events at or before afterTS
// are not read (-1: from the start); lastTS is where the next batch starts.
func (s *Store) agentSweepBatch(ctx context.Context, sandboxID string, cutoff int64, batch int, afterTS int64) (n int, lastTS int64, done, marked bool, err error) {
	lastTS = afterTS
	err = s.runTx(ctx, "sweep agent tool results", func(ctx context.Context, tx pgx.Tx) error {
		var last int64
		var swept *int64
		err := tx.QueryRow(ctx, `
			SELECT k.last_event_ts, k.swept_ts FROM agent_event_clocks k
			JOIN sandboxes s ON s.id = k.sandbox_id
			WHERE k.sandbox_id = $1 AND s.deleted_at IS NULL AND s.data_expired_at IS NULL
			FOR UPDATE OF k`, sandboxID).Scan(&last, &swept)
		if errors.Is(err, pgx.ErrNoRows) {
			done = true
			return nil
		}
		if err != nil {
			return fmtError("lock agent clock for sweep", err)
		}
		if last > cutoff || (swept != nil && *swept == last) {
			done = true
			return nil
		}
		var busy bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM prompt_runs
			               WHERE sandbox_id = $1 AND status IN `+agentActiveStatuses+`)`, sandboxID).Scan(&busy); err != nil {
			return fmtError("check agent sweep prompts", err)
		}
		if busy {
			done = true
			return nil
		}
		var n64 int64
		err = tx.QueryRow(ctx, `
			WITH pick AS (
				SELECT e.id FROM agent_events e
				WHERE e.sandbox_id = $1 AND e.type = 'response' AND e.ts > $4
				  AND jsonb_typeof(e.data->'tools') = 'array'
				  AND EXISTS (SELECT 1 FROM jsonb_array_elements(e.data->'tools') AS t
				              WHERE `+agentBigResultSQL+`)
				ORDER BY e.ts LIMIT $2 FOR UPDATE),
			upd AS (
				UPDATE agent_events e
				SET data = jsonb_set(e.data, '{tools}', (
					SELECT jsonb_agg(CASE WHEN `+agentBigResultSQL+`
					                      THEN jsonb_set(t, '{result,content}', to_jsonb($3::text))
					                      ELSE t END ORDER BY ord)
					FROM jsonb_array_elements(e.data->'tools') WITH ORDINALITY AS a(t, ord))),
					updated_at = now()
				FROM pick WHERE e.sandbox_id = $1 AND e.id = pick.id
				RETURNING e.ts)
			SELECT count(*), COALESCE(max(ts), $4) FROM upd`,
			sandboxID, batch, AgentToolResultMarker, afterTS).Scan(&n64, &lastTS)
		if err != nil {
			return fmtError("replace agent tool results", err)
		}
		n = int(n64)
		if n > 0 {
			if err := agentStreamNotifyTx(ctx, tx, sandboxID); err != nil {
				return err
			}
		}
		if n < batch {
			done = true
			if _, err := tx.Exec(ctx,
				`UPDATE agent_event_clocks SET swept_ts = last_event_ts WHERE sandbox_id = $1`, sandboxID); err != nil {
				return fmtError("mark agent sweep", err)
			}
			marked = true
		}
		return nil
	})
	if err != nil {
		return 0, afterTS, false, false, err
	}
	return n, lastTS, done, marked, nil
}

// AgentEraseResult counts the rows [Store.EraseExpiredAgentData] erased.
type AgentEraseResult struct {
	Sandboxes int
	Rows      int64
	// More says the run stopped at its bound with rows left.
	More bool
}

// agentEraseTables are the tables of a sandbox's agent rows in erasure order:
// the big ones first, the clock and the runner last.
var agentEraseTables = []string{
	"agent_texts", "agent_events", "agent_commands", "prompt_runs",
	"agent_conversations", "agent_event_clocks", "agent_runners",
}

// EraseExpiredAgentData erases the agent rows of the live sandboxes whose
// stored data has expired, a batch of one table per transaction.
func (s *Store) EraseExpiredAgentData(ctx context.Context, batch, maxBatches int) (AgentEraseResult, error) {
	batch = clamp(batch, 1, 1000, DefaultAgentRetentionBatch)
	budget := clamp(maxBatches, 1, 1<<20, DefaultAgentRetentionBatches)
	var res AgentEraseResult
	after := ""
	for {
		rows, err := s.pool.Query(ctx, `
			SELECT s.id FROM sandboxes s
			WHERE s.deleted_at IS NULL AND s.data_expired_at IS NOT NULL AND s.id > $1
			  AND (EXISTS (SELECT 1 FROM agent_events WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM agent_texts WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM agent_commands WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM prompt_runs WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM agent_conversations WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM agent_event_clocks WHERE sandbox_id = s.id)
			    OR EXISTS (SELECT 1 FROM agent_runners WHERE sandbox_id = s.id))
			ORDER BY s.id LIMIT 100`, after)
		if err != nil {
			return res, fmtError("list expired agent data", err)
		}
		var ids []string
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return res, fmtError("scan expired agent data", err)
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return res, fmtError("list expired agent data", err)
		}
		if len(ids) == 0 {
			return res, nil
		}
		after = ids[len(ids)-1]
		for _, id := range ids {
			for {
				if budget == 0 {
					res.More = true
					return res, nil
				}
				budget--
				n, gone, err := s.agentEraseBatch(ctx, id, batch)
				if err != nil {
					return res, err
				}
				if gone {
					break
				}
				if n == 0 {
					res.Sandboxes++
					break
				}
				res.Rows += n
			}
		}
	}
}

// agentEraseBatch deletes up to batch rows of the first table that has rows of
// the sandbox, and returns how many. It takes the locks in the order of every
// writer (sandbox, runner, clock) and first checks, under the sandbox lock,
// that the sandbox is still live and its data expired: one that was deleted
// meanwhile is the deletion's to erase (gone is true, nothing is deleted),
// which also keeps this job and the records step from waiting on each other.
func (s *Store) agentEraseBatch(ctx context.Context, sandboxID string, batch int) (n int64, gone bool, err error) {
	err = s.runTx(ctx, "erase expired agent data", func(ctx context.Context, tx pgx.Tx) error {
		var one int
		err := tx.QueryRow(ctx, `
			SELECT 1 FROM sandboxes
			WHERE id = $1 AND deleted_at IS NULL AND data_expired_at IS NOT NULL FOR NO KEY UPDATE`,
			sandboxID).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			gone = true
			return nil
		}
		if err != nil {
			return fmtError("lock expired sandbox for erase", err)
		}
		// The agent server cannot write for an archived sandbox; the locks are
		// for the order all writers keep. No row is no matter.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM agent_runners WHERE sandbox_id = $1 FOR UPDATE`, sandboxID); err != nil {
			return fmtError("lock agent runner for erase", err)
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM agent_event_clocks WHERE sandbox_id = $1 FOR UPDATE`, sandboxID); err != nil {
			return fmtError("lock agent clock for erase", err)
		}
		for _, table := range agentEraseTables {
			tag, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE ctid IN (
				SELECT ctid FROM `+table+` WHERE sandbox_id = $1 LIMIT $2)`, sandboxID, batch)
			if err != nil {
				return fmtError("erase "+table, err)
			}
			if n = tag.RowsAffected(); n > 0 {
				return nil
			}
		}
		return nil
	})
	return n, gone, err
}
