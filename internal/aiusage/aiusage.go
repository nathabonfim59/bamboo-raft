// Package aiusage counts what the AI credentials proxy forwards: one Usage
// per request, added up in memory by (UTC day, sandbox, wallet owner, profile,
// credential, model) and written to the ai_usage table about every 5 seconds
// and at shutdown. A crash loses at most one interval of counts (5 seconds by
// default); a database that is down keeps them in memory, up to twice the cap
// on distinct keys, and counts what it had to drop ([Stats]).
//
// The buffer never holds a prompt, a key, a placeholder or a header: a Usage
// has ids, a model name and numbers.
package aiusage

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Defaults of [Options].
const (
	// DefaultInterval is how often the buffer is written.
	DefaultInterval = 5 * time.Second
	// DefaultMaxKeys is the cap on distinct keys held between two writes.
	DefaultMaxKeys = 4096
	// sweepEvery is how often the retention sweep runs.
	sweepEvery = time.Hour
	// finalFlushTimeout bounds the write at shutdown.
	finalFlushTimeout = 10 * time.Second
	// flushTimeout bounds one periodic write.
	flushTimeout = 30 * time.Second

	maxCredentialBytes = 80
	maxModelBytes      = 200
)

// Store is the persistence the buffer writes to. *db.Store implements it.
type Store interface {
	AddAIUsage(ctx context.Context, adds []db.AIUsageAdd) error
	DeleteAIUsageBefore(ctx context.Context, day time.Time) (int64, error)
}

var _ Store = (*db.Store)(nil)

// Usage is one proxied request. A token count that is nil was not reported
// (the provider's reply had none, or the parser failed): it adds nothing, which
// is not the same as a reported 0 for the caller, and never makes a request
// vanish. A negative count is ignored like a missing one.
type Usage struct {
	SandboxID string
	// Owner is the sandbox's account. WalletOwner is the account that pays; the
	// zero value means Owner.
	Owner       uuid.UUID
	WalletOwner uuid.UUID
	Profile     uuid.UUID
	// Credential is an API key id, or custom:NAME.
	Credential string
	// Model is the model the provider reported or the request named; "" if none.
	Model string
	// Errored: the provider answered with an HTTP error, or did not answer.
	Errored bool

	InputTokens      *int64
	OutputTokens     *int64
	CacheReadTokens  *int64
	CacheWriteTokens *int64
}

// Options configures a [Buffer].
type Options struct {
	// Store receives the counts. Required.
	Store Store
	// Logger receives failures (never a Usage). Nil discards them.
	Logger *slog.Logger
	// Interval is the time between writes. Zero: [DefaultInterval].
	Interval time.Duration
	// MaxKeys caps the distinct keys held; a new key at the cap writes the
	// buffer at once. Zero: [DefaultMaxKeys].
	MaxKeys int
	// Now is the clock. Nil: time.Now. The day of a count is the UTC day of it.
	Now func() time.Time
}

// Stats counts what the buffer did, for tests and for the operator's logs.
type Stats struct {
	// Recorded is the Usages accepted.
	Recorded int64
	// Rejected is the Usages refused for lacking a sandbox, an owner or a profile.
	Rejected int64
	// Dropped is the keys given up after a failed write because the buffer was
	// over twice its cap.
	Dropped int64
	// Flushes is the successful writes.
	Flushes int64
}

// Buffer adds Usages up and writes them. Its methods are safe for concurrent
// use. Make one with [New] and run [Buffer.Run] for the interval and the final
// write.
type Buffer struct {
	store    Store
	logger   *slog.Logger
	interval time.Duration
	maxKeys  int
	now      func() time.Time

	mu      sync.Mutex
	entries map[db.AIUsageKey]*db.AIUsageCounters

	// flushMu serializes writes, so that a write that fails puts its counts
	// back before the next one takes the map.
	flushMu sync.Mutex

	recorded, rejected, dropped, flushes atomic.Int64
	lastSweep                            time.Time
}

// New validates o and returns a buffer.
func New(o Options) (*Buffer, error) {
	if o.Store == nil {
		return nil, errors.New("aiusage: a store is required")
	}
	b := &Buffer{store: o.Store, logger: o.Logger, interval: o.Interval, maxKeys: o.MaxKeys, now: o.Now,
		entries: map[db.AIUsageKey]*db.AIUsageCounters{}}
	if b.logger == nil {
		b.logger = slog.New(slog.DiscardHandler)
	}
	if b.interval <= 0 {
		b.interval = DefaultInterval
	}
	if b.maxKeys <= 0 {
		b.maxKeys = DefaultMaxKeys
	}
	if b.now == nil {
		b.now = time.Now
	}
	return b, nil
}

// Stats returns the buffer's counters.
func (b *Buffer) Stats() Stats {
	return Stats{Recorded: b.recorded.Load(), Rejected: b.rejected.Load(), Dropped: b.dropped.Load(), Flushes: b.flushes.Load()}
}

// Record counts one request. It never blocks on the database, except that the
// request that adds a key past the cap writes the buffer first. A Usage
// without a sandbox, an owner or a profile is counted in [Stats] and dropped.
func (b *Buffer) Record(u Usage) {
	if u.SandboxID == "" || u.Owner == uuid.Nil() || u.Profile == uuid.Nil() {
		b.rejected.Add(1)
		return
	}
	wallet := u.WalletOwner
	if wallet == uuid.Nil() {
		wallet = u.Owner
	}
	key := db.AIUsageKey{
		Day:         db.UTCDay(b.now()),
		SandboxID:   u.SandboxID,
		Owner:       u.Owner,
		WalletOwner: wallet,
		Profile:     u.Profile,
		Credential:  truncate(u.Credential, maxCredentialBytes),
		Model:       truncate(u.Model, maxModelBytes),
	}
	add := db.AIUsageCounters{
		Requests:         1,
		InputTokens:      reported(u.InputTokens),
		OutputTokens:     reported(u.OutputTokens),
		CacheReadTokens:  reported(u.CacheReadTokens),
		CacheWriteTokens: reported(u.CacheWriteTokens),
	}
	if u.Errored {
		add.Errors = 1
	}
	b.recorded.Add(1)

	b.mu.Lock()
	if c, ok := b.entries[key]; ok {
		*c = c.Add(add)
		b.mu.Unlock()
		return
	}
	full := len(b.entries) >= b.maxKeys
	b.mu.Unlock()
	if full {
		// The early write: bounded memory. A failure puts the counts back.
		ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
		if err := b.Flush(ctx); err != nil {
			b.logger.Error("aiusage: early write failed", "error", errorName(err))
		}
		cancel()
	}
	b.mu.Lock()
	c, ok := b.entries[key]
	if !ok {
		c = new(db.AIUsageCounters)
		b.entries[key] = c
	}
	*c = c.Add(add)
	b.mu.Unlock()
}

// reported is the value of a reported count; a missing or negative one adds 0.
func reported(p *int64) int64 {
	if p == nil || *p < 0 {
		return 0
	}
	return *p
}

// truncate cuts s to at most n bytes at a rune boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n]
}

// errorName names the kind of an error for a log line, never its text (which
// may carry a driver's detail).
func errorName(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	return "store error"
}

// Flush writes what the buffer holds. On failure the counts go back into the
// buffer (summed with what came meanwhile), so the next write carries them;
// past twice the cap the keys that do not fit are dropped and counted.
func (b *Buffer) Flush(ctx context.Context) error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()

	b.mu.Lock()
	taken := b.entries
	b.entries = make(map[db.AIUsageKey]*db.AIUsageCounters, len(taken))
	b.mu.Unlock()
	if len(taken) == 0 {
		return nil
	}
	adds := make([]db.AIUsageAdd, 0, len(taken))
	for k, c := range taken {
		adds = append(adds, db.AIUsageAdd{AIUsageKey: k, AIUsageCounters: *c})
	}
	if err := b.store.AddAIUsage(ctx, adds); err != nil {
		b.putBack(taken)
		return err
	}
	b.flushes.Add(1)
	return nil
}

// putBack returns the counts of a failed write to the buffer.
func (b *Buffer) putBack(taken map[db.AIUsageKey]*db.AIUsageCounters) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, c := range taken {
		if have, ok := b.entries[k]; ok {
			*have = have.Add(*c)
			continue
		}
		if len(b.entries) >= 2*b.maxKeys {
			b.dropped.Add(1)
			continue
		}
		b.entries[k] = c
	}
}

// Run writes the buffer every interval until ctx ends, then writes it a last
// time (with a context of its own, bounded to 10 seconds, since ctx is done)
// and returns the error of that write. About once an hour it also drops the
// usage older than [db.AIUsageMaxDays] days.
func (b *Buffer) Run(ctx context.Context) error {
	t := time.NewTicker(b.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			final, cancel := context.WithTimeout(context.WithoutCancel(ctx), finalFlushTimeout)
			defer cancel()
			return b.Flush(final)
		case <-t.C:
			fctx, cancel := context.WithTimeout(ctx, flushTimeout)
			if err := b.Flush(fctx); err != nil && ctx.Err() == nil {
				b.logger.Error("aiusage: write failed", "error", errorName(err))
			}
			b.sweep(fctx)
			cancel()
		}
	}
}

// sweep drops the usage past the retention window, at most once an hour.
func (b *Buffer) sweep(ctx context.Context) {
	now := b.now()
	if !b.lastSweep.IsZero() && now.Sub(b.lastSweep) < sweepEvery {
		return
	}
	b.lastSweep = now
	cutoff := db.UTCDay(now).AddDate(0, 0, -db.AIUsageMaxDays)
	n, err := b.store.DeleteAIUsageBefore(ctx, cutoff)
	if err != nil {
		if ctx.Err() == nil {
			b.logger.Error("aiusage: retention sweep failed", "error", errorName(err))
		}
		return
	}
	if n > 0 {
		b.logger.Info("aiusage: dropped old usage", "rows", n)
	}
}
