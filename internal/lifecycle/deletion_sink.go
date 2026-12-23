package lifecycle

import (
	"context"
	"errors"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// sinkEvidence is the proof of a sink step: the copy in the log sink has aged
// out. Times only, never names.
type sinkEvidence struct {
	Kind             string    `json:"kind"`
	ShippedUntil     time.Time `json:"shippedUntil,omitzero"`
	RetentionSeconds int64     `json:"retentionSeconds"`
	AgedAt           time.Time `json:"agedAt,omitzero"`
}

// proveSinkAged proves the sink step of a sandbox deletion: the log sink has
// no delete, so its copy of the sandbox's output can only age out there. The
// step is done once the time is past the sandbox's shipped-until bound plus
// the step's retention plus [db.SinkAgeMargin].
//
// The bound is read again on every run, not taken from the acceptance: output
// pushed before the deletion may still sit in a sink's queue while the store
// is down, and the sink tracker of that process keeps moving the bound ahead
// until a Flush started after the push returns (logsink.Sink.Flush settles
// only what was pushed before it). So while the store is down the bound moves
// on and the step waits, which is the honest answer: the copy may still
// arrive. A process that dies loses its queue, so its bumps stopping then is
// correct: nothing of that queue can arrive any more.
func (w *Worker) proveSinkAged(ctx context.Context, st db.ClaimedDeletionStep) db.StepOutcome {
	age, err := w.store.SinkStep(ctx, st.Operation)
	if errors.Is(err, db.ErrNotFound) {
		// The sandbox row stays as a tombstone, so this is not expected;
		// without a bound there is nothing the sink can still hold.
		return db.StepOutcome{Evidence: sinkEvidence{Kind: "aged"}}
	}
	if err != nil {
		return failed(st)
	}
	now := age.Now
	if w.sinkClock != nil {
		now = w.sinkClock()
	}
	ev := sinkEvidence{Kind: "aged", RetentionSeconds: int64(age.Retention / time.Second)}
	if age.Until == nil {
		return db.StepOutcome{Evidence: ev}
	}
	agedAt := age.AgedAt
	if st.NotBefore != nil && st.NotBefore.After(agedAt) {
		agedAt = *st.NotBefore
	}
	if now.Before(agedAt) {
		return db.StepOutcome{Wait: db.WaitTime, Delay: agedAt.Sub(now), NotBefore: &agedAt}
	}
	ev.ShippedUntil, ev.AgedAt = age.Until.UTC(), agedAt.UTC()
	return db.StepOutcome{Evidence: ev}
}
