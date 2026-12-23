package aiproxy

import (
	"cmp"
	"sync"
	"time"
)

// Limits bounds what a sandbox, a placeholder and a node may ask of the
// proxy. Every refusal is the same 429 in the provider's shape, whichever
// limit refused. A zero field takes its default ([DefaultLimits]).
type Limits struct {
	// PlaceholderRate and PlaceholderBurst are a token bucket of requests
	// per placeholder: requests per second on average, and at once.
	PlaceholderRate  float64
	PlaceholderBurst int
	// PlaceholderOpen is the most requests of one placeholder in flight
	// (a stream is in flight until it ends).
	PlaceholderOpen int
	// SandboxRate, SandboxBurst and SandboxOpen are the same per sandbox,
	// over all its placeholders.
	SandboxRate  float64
	SandboxBurst int
	SandboxOpen  int
	// FailureRate and FailureBurst are a token bucket of failed placeholder
	// lookups (unknown or revoked) per remote address. Only failures take a
	// token; while the bucket is empty, a placeholder the proxy has not seen
	// valid within [knownGoodTTL] is refused before it is looked up.
	FailureRate  float64
	FailureBurst int
	// IdleTimeout ends a request when the provider sends nothing, or the
	// client takes nothing, for this long.
	IdleTimeout time.Duration
	// MaxBody is the largest request body of the three wire shapes the
	// proxy reads (Messages, Chat Completions, Responses); other paths are
	// streamed through unread.
	MaxBody int64
}

// DefaultLimits returns the default limits. The reasons are in
// docs/ai-proxy.md.
func DefaultLimits() Limits {
	return Limits{
		PlaceholderRate:  10,
		PlaceholderBurst: 60,
		PlaceholderOpen:  32,
		SandboxRate:      20,
		SandboxBurst:     120,
		SandboxOpen:      64,
		FailureRate:      2,
		FailureBurst:     120,
		IdleTimeout:      10 * time.Minute,
		MaxBody:          32 << 20,
	}
}

// withDefaults fills the zero fields.
func (l Limits) withDefaults() Limits {
	d := DefaultLimits()
	return Limits{
		PlaceholderRate:  cmp.Or(l.PlaceholderRate, d.PlaceholderRate),
		PlaceholderBurst: cmp.Or(l.PlaceholderBurst, d.PlaceholderBurst),
		PlaceholderOpen:  cmp.Or(l.PlaceholderOpen, d.PlaceholderOpen),
		SandboxRate:      cmp.Or(l.SandboxRate, d.SandboxRate),
		SandboxBurst:     cmp.Or(l.SandboxBurst, d.SandboxBurst),
		SandboxOpen:      cmp.Or(l.SandboxOpen, d.SandboxOpen),
		FailureRate:      cmp.Or(l.FailureRate, d.FailureRate),
		FailureBurst:     cmp.Or(l.FailureBurst, d.FailureBurst),
		IdleTimeout:      cmp.Or(l.IdleTimeout, d.IdleTimeout),
		MaxBody:          cmp.Or(l.MaxBody, d.MaxBody),
	}
}

// bucket is one token bucket with a count of requests in flight.
type bucket struct {
	tokens float64
	last   time.Time
	open   int
}

// refill adds the tokens earned since the last refill.
func (b *bucket) refill(now time.Time, rate, burst float64) {
	if d := now.Sub(b.last).Seconds(); d > 0 {
		b.tokens = min(burst, b.tokens+d*rate)
	}
	b.last = now
}

// sweepAt is the size of a bucket map at which idle, full buckets are
// dropped.
const sweepAt = 4096

// limiter holds the buckets. One mutex: a request takes its placeholder's
// and its sandbox's together or neither.
type limiter struct {
	l         Limits
	mu        sync.Mutex
	byPH      map[string]*bucket
	bySandbox map[string]*bucket
	failures  map[string]*bucket
}

func newLimiter(l Limits) *limiter {
	return &limiter{l: l, byPH: map[string]*bucket{}, bySandbox: map[string]*bucket{}, failures: map[string]*bucket{}}
}

// getBucket returns the bucket of key, made full when new, refilled to now.
func getBucket(m map[string]*bucket, key string, now time.Time, rate, burst float64) *bucket {
	b, ok := m[key]
	if !ok {
		if len(m) >= sweepAt {
			sweep(m, now, rate, burst)
		}
		b = &bucket{tokens: burst, last: now}
		m[key] = b
	}
	b.refill(now, rate, burst)
	return b
}

// sweep drops the buckets that hold nothing: nothing in flight and full.
func sweep(m map[string]*bucket, now time.Time, rate, burst float64) {
	for k, b := range m {
		b.refill(now, rate, burst)
		if b.open == 0 && b.tokens >= burst {
			delete(m, k)
		}
	}
}

// acquire takes one request of the placeholder (by its hash) and the
// sandbox, or neither, and reports whether both had room. A true answer is
// paired with one release.
func (lm *limiter) acquire(ph, sandbox string, now time.Time) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	l := lm.l
	p := getBucket(lm.byPH, ph, now, l.PlaceholderRate, float64(l.PlaceholderBurst))
	s := getBucket(lm.bySandbox, sandbox, now, l.SandboxRate, float64(l.SandboxBurst))
	if p.tokens < 1 || s.tokens < 1 || p.open >= l.PlaceholderOpen || s.open >= l.SandboxOpen {
		return false
	}
	p.tokens--
	s.tokens--
	p.open++
	s.open++
	return true
}

// release ends one request taken by acquire.
func (lm *limiter) release(ph, sandbox string) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	if b := lm.byPH[ph]; b != nil && b.open > 0 {
		b.open--
	}
	if b := lm.bySandbox[sandbox]; b != nil && b.open > 0 {
		b.open--
	}
}

// lookupAllowed reports whether the address has failures left.
func (lm *limiter) lookupAllowed(addr string, now time.Time) bool {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	b := getBucket(lm.failures, addr, now, lm.l.FailureRate, float64(lm.l.FailureBurst))
	return b.tokens >= 1
}

// failed takes one failure of the address.
func (lm *limiter) failed(addr string, now time.Time) {
	lm.mu.Lock()
	defer lm.mu.Unlock()
	b := getBucket(lm.failures, addr, now, lm.l.FailureRate, float64(lm.l.FailureBurst))
	b.tokens = max(0, b.tokens-1)
}
