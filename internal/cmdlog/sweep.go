package cmdlog

import (
	"context"
	"fmt"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Sweep defaults.
const (
	// DefaultSweepMargin is how long past its own end a command is given
	// before the sweep calls it lost.
	DefaultSweepMargin = 5 * time.Minute
	// DefaultSweepMaxTimeout is the longest a sync or stream command can run
	// (the stream cap, 7200 s).
	DefaultSweepMaxTimeout = 2 * time.Hour
	// DefaultSweepCapturedGrace is how long a captured command's VM must have
	// been gone before the sweep gives up on its node reporting the end.
	DefaultSweepCapturedGrace = 24 * time.Hour
	// DefaultSweepBatch is the page size of one sweep query.
	DefaultSweepBatch = 500
)

// SweepStore is the store the sweep reads and writes; *db.Store satisfies it.
type SweepStore interface {
	OpenCommandsForSweep(ctx context.Context, createdBefore time.Time, afterID string, limit int) ([]db.SweepCommand, error)
	LoseCommand(ctx context.Context, sandboxID, commandID string, truncated bool) (bool, error)
}

// SweepParams are the time limits of one sweep. A zero field takes its default.
type SweepParams struct {
	// Now is the time the sweep judges by; zero is the clock's now.
	Now time.Time
	// Margin is added to MaxTimeout, or to the time a command's VM went away,
	// before an uncaptured row is called lost.
	Margin time.Duration
	// MaxTimeout is the longest a sync, stream or process command can run.
	// The caller must pass the configured stream cap
	// (-commands.stream-max-seconds): the default only fits the default cap.
	MaxTimeout time.Duration
	// CapturedGrace is how long a captured command's VM must have been gone.
	CapturedGrace time.Duration
	// Batch is the page size of the store query.
	Batch int
}

func (p SweepParams) withDefaults() SweepParams {
	if p.Now.IsZero() {
		p.Now = time.Now()
	}
	if p.Margin <= 0 {
		p.Margin = DefaultSweepMargin
	}
	if p.MaxTimeout <= 0 {
		p.MaxTimeout = DefaultSweepMaxTimeout
	}
	if p.CapturedGrace <= 0 {
		p.CapturedGrace = DefaultSweepCapturedGrace
	}
	if p.Batch <= 0 {
		p.Batch = DefaultSweepBatch
	}
	return p
}

// SweepVerdict decides whether an open command row will never be finished by
// anyone and should become lost, and whether its output is then incomplete.
//
//   - The sandbox has a memory snapshot (c.Suspended): never lost, the
//     command is suspended with it. After the snapshot is erased the time
//     counts from the erase (c.ErasedAt) when that is later than the VM's end.
//   - The VM the command ran in is gone (c.GoneSince): lost once that has been
//     so for Margin, or for CapturedGrace when the command is captured. A
//     captured command's node may come back and report the end, which is why
//     it gets the long grace; the collector can still append to and finish
//     the row after it was swept, and the status stays lost.
//   - The VM is still there: a command that is not captured, not detached and
//     older than MaxTimeout plus Margin is lost (its API process died before
//     it wrote the end). A detached command has no timeout, so it is never
//     lost by age, and a captured command is its node's to finish.
//
// truncated is true for a command without a journal: its output is not in the
// history.
func SweepVerdict(c db.SweepCommand, p SweepParams) (lose, truncated bool) {
	p = p.withDefaults()
	switch {
	case c.Suspended:
		lose = false
	case c.GoneSince != nil:
		grace := p.Margin
		if c.Captured {
			grace = p.CapturedGrace
		}
		since := *c.GoneSince
		if c.ErasedAt != nil && c.ErasedAt.After(since) {
			since = *c.ErasedAt
		}
		lose = p.Now.Sub(since) >= grace
	case !c.Captured && c.Mode != db.CommandModeDetached:
		lose = p.Now.Sub(c.CreatedAt) >= p.MaxTimeout+p.Margin
	}
	return lose, !c.Captured
}

// SweepResult counts one sweep.
type SweepResult struct {
	// Examined is the number of open rows looked at.
	Examined int
	// Lost is the number of rows moved to lost.
	Lost int
}

// SweepOnce is the body of the sweep loop: it walks the open command rows old
// enough to be judged and moves the ones nobody will finish to lost. It is
// safe to run from several servers at once and to repeat: a row that is final
// is never changed. It stops at the first store error, returning what it did.
func SweepOnce(ctx context.Context, store SweepStore, p SweepParams) (SweepResult, error) {
	p = p.withDefaults()
	var (
		res   SweepResult
		after string
	)
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		page, err := store.OpenCommandsForSweep(ctx, p.Now.Add(-p.Margin), after, p.Batch)
		if err != nil {
			return res, fmt.Errorf("cmdlog: sweep list: %w", err)
		}
		for _, c := range page {
			res.Examined++
			after = c.CommandID
			lose, truncated := SweepVerdict(c, p)
			if !lose {
				continue
			}
			changed, err := store.LoseCommand(ctx, c.SandboxID, c.CommandID, truncated)
			if err != nil {
				return res, fmt.Errorf("cmdlog: sweep lose: %w", err)
			}
			if changed {
				res.Lost++
			}
		}
		if len(page) < p.Batch {
			return res, nil
		}
	}
}
