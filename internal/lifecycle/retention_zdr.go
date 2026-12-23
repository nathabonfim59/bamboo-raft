package lifecycle

// The sweep of zero data retention. Every transaction that archives a sandbox
// deletes it at once when its account has the setting on (db.acceptZDRDeletionIfOnTx),
// and turning the setting on queues what already exists. This sweep is what is
// left: it finishes an enabling that was interrupted (the server died between
// the pages), deletes a saved snapshot whose save was still running when the
// setting came on, and is the backstop for an archive path that forgot the
// call. It names itself in the log when it finds anything, because a sandbox of
// such an account must not be archived for one round.

import (
	"context"
	"time"

	"uuid"
)

// zdrSweepBudget is how many sandboxes and saved snapshot names one round of
// the sweep deletes at most; more is left for the next round.
const zdrSweepBudget = 200

// reapZDR deletes what the accounts with zero data retention on must not keep.
func (w *Worker) reapZDR(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	started := time.Now()
	res, err := w.store.QueueZDR(ctx, uuid.Nil(), zdrSweepBudget)
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("zero data retention sweep failed", "reason", classify(err))
		}
		return
	}
	if res.Sandboxes > 0 || res.Snapshots > 0 || res.Busy > 0 {
		w.log.Warn("zero data retention sweep found data to delete: an interrupted enabling, "+
			"a save that ended after it, or an archive path without the check",
			"sandboxes", res.Sandboxes, "snapshots", res.Snapshots, "busy", res.Busy,
			"more", res.More, "took", time.Since(started).Round(time.Millisecond))
	}
}
