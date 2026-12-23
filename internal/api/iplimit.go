package api

import (
	"container/list"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// IPRateLimitWindow is the sliding window of the per-IP request limit, the w
// in its RateLimit-Policy entry.
const IPRateLimitWindow = time.Minute

// ipWindowSeconds is the window width in whole seconds; each tracked address
// holds one counter per second.
const ipWindowSeconds = int(IPRateLimitWindow / time.Second)

// IPLimiterOptions configures [NewIPLimiter].
type IPLimiterOptions struct {
	// Limit is the requests one client address may make inside the window.
	// Zero or negative disables the limiter.
	Limit int
	// Tracked caps how many client addresses the limiter holds at once.
	Tracked int
	// TrustedProxies are the prefixes of the proxies whose X-Forwarded-For
	// entries [ClientAddr] honors. Empty trusts no peer.
	TrustedProxies []netip.Prefix
	// Now supplies the clock; nil uses time.Now.
	Now func() time.Time
	// Logger receives the table-full notices; nil discards them.
	Logger *slog.Logger
}

// IPLimiter is the middleware enforcing the per-IP request limit. It is
// per-process state only: nothing is shared between roles or restarts.
type IPLimiter struct {
	limit   int
	tracked int
	trusted []netip.Prefix
	now     func() time.Time
	log     *slog.Logger

	mu      sync.Mutex
	entries map[netip.Addr]*list.Element // each Value is an *ipEntry
	lru     *list.List                   // front is the most recently active
	// lastOverflow is the last time a table-full admit was logged; logging is
	// throttled to one line a minute.
	lastOverflow time.Time
	// overflow is the one entry shared by every address that finds the table
	// full of busy addresses. It is not in the LRU and is never evicted.
	overflow ipEntry
}

// ipEntry is one tracked address's request history: a fixed ring of 60
// one-second counters (~250 bytes), so per-address memory is constant
// whatever the configured limit is. buckets[i] counts the hits of second
// secs[i]; a bucket whose second fell out of the window simply stops being
// summed and is overwritten when the ring wraps back to it.
type ipEntry struct {
	addr    netip.Addr
	buckets [ipWindowSeconds]uint32
	secs    [ipWindowSeconds]int64
}

// used sums the hits still inside the window ending at sec.
func (e *ipEntry) used(sec int64) int {
	n := 0
	for i := range ipWindowSeconds {
		if e.buckets[i] > 0 && e.secs[i] > sec-int64(ipWindowSeconds) {
			n += int(e.buckets[i])
		}
	}
	return n
}

// waitForSlot is how long until the oldest live bucket ages out of the
// window, at least one second.
func (e *ipEntry) waitForSlot(sec int64) time.Duration {
	oldest := sec
	found := false
	for i := range ipWindowSeconds {
		if e.buckets[i] > 0 && e.secs[i] > sec-int64(ipWindowSeconds) && e.secs[i] <= sec && (!found || e.secs[i] < oldest) {
			oldest, found = e.secs[i], true
		}
	}
	if !found {
		return time.Second
	}
	return max(time.Duration(oldest+int64(ipWindowSeconds)-sec)*time.Second, time.Second)
}

// hit records one request in the current second's bucket.
func (e *ipEntry) hit(sec int64) {
	idx := int(sec % int64(ipWindowSeconds))
	if e.secs[idx] != sec {
		e.secs[idx] = sec
		e.buckets[idx] = 0
	}
	e.buckets[idx]++
}

// NewIPLimiter returns the per-IP request limiter. A nonpositive limit makes
// an inert limiter; a tracked cap under 1 is a configuration error.
func NewIPLimiter(options IPLimiterOptions) (*IPLimiter, error) {
	if options.Limit > 0 && options.Tracked < 1 {
		return nil, errors.New("api: ip limiter needs to track at least one address")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &IPLimiter{
		limit:   options.Limit,
		tracked: options.Tracked,
		trusted: options.TrustedProxies,
		now:     now,
		log:     logger,
		entries: make(map[netip.Addr]*list.Element),
		lru:     list.New(),
	}, nil
}

// Wrap limits requests under /api/v1 and /api/bbraft. Other paths — the
// health endpoint — pass through uncounted, and so does every request when
// the limiter is disabled. Limited responses always carry RateLimit-Policy
// and RateLimit; over the limit the answer is 429 IP_RATE_LIMIT_EXCEEDED with
// Retry-After.
func (l *IPLimiter) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if l.limit <= 0 || !limitedPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		remaining, wait, allowed := l.admit(ClientAddr(r, l.trusted))
		quota.SetIPHeaders(w.Header(), l.limit, IPRateLimitWindow, remaining, wait)
		if !allowed {
			err := apierr.New(http.StatusTooManyRequests, apierr.CodeIPRateLimitExceeded, "IP rate limit exceeded")
			err.RetryAfter = quota.Seconds(wait)
			apierr.WriteError(w, r, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// limitedPath reports whether path is an API route the limiter covers.
func limitedPath(path string) bool {
	return strings.HasPrefix(path, "/api/v1/") || strings.HasPrefix(path, "/api/bbraft/")
}

// admit records one request from addr, when it fits the window, and reports
// what is left of its limit and the wait until a slot frees. A refused
// request is not counted.
func (l *IPLimiter) admit(addr netip.Addr) (remaining int, wait time.Duration, allowed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	sec := now.Unix()
	var entry *ipEntry
	if elem, ok := l.entries[addr]; ok {
		entry = elem.Value.(*ipEntry)
		l.lru.MoveToFront(elem)
	} else if len(l.entries) >= l.tracked && !l.evictOldestIdle(sec) {
		// Every tracked address is still busy: this one shares the overflow
		// entry with every other newcomer, so a spray of addresses is limited
		// as a group. The overflow is logged at most once a minute.
		if l.lastOverflow.IsZero() || !now.Before(l.lastOverflow.Add(time.Minute)) {
			l.lastOverflow = now
			l.log.Warn("api: ip rate limit address table is full; new addresses are sharing the overflow limit", "tracked", l.tracked)
		}
		entry = &l.overflow
	} else {
		entry = &ipEntry{addr: addr}
		l.entries[addr] = l.lru.PushFront(entry)
	}
	used := entry.used(sec)
	if used >= l.limit {
		return 0, entry.waitForSlot(sec), false
	}
	entry.hit(sec)
	remaining = l.limit - used - 1
	if remaining == 0 {
		return 0, entry.waitForSlot(sec), true
	}
	return remaining, IPRateLimitWindow, true
}

// evictOldestIdle drops the least recently active address when nothing it
// remembers is inside the window. The list orders entries by last activity,
// so an idle back means the oldest idle entry goes first — and a busy back
// means no entry is idle at all.
func (l *IPLimiter) evictOldestIdle(sec int64) bool {
	back := l.lru.Back()
	if back == nil {
		return false
	}
	entry := back.Value.(*ipEntry)
	if entry.used(sec) != 0 {
		return false
	}
	l.lru.Remove(back)
	delete(l.entries, entry.addr)
	return true
}
