// Package logsink sends log entries to a Loki-compatible store (parkana) as an
// optional, best-effort copy.
//
// The sink is a convenience copy: the platform's own store stays the
// authority. So it never slows, blocks or fails anything else. Push only
// appends to a bounded in-memory queue; when the queue is full the oldest
// entries go and are counted. One goroutine, Run, sends: batches of about 1 MiB
// or after 1 s, gzip-compressed Loki JSON, retried with backoff while the
// store is down or pushing back, split when the store rejects an entry.
//
// The package knows nothing about the server that wires it. Entries are
// repaired on the way in so that nothing the store would reject enters a batch
// (one bad line rejects a whole push): see [Entry].
package logsink

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxQueueBytes is the queue bound when Config.MaxQueueBytes is 0.
	DefaultMaxQueueBytes = 64 << 20

	pushPath      = "/loki/api/v1/push"
	batchBytes    = 1 << 20 // accounted bytes of entries per batch
	batchDelay    = time.Second
	backoffMin    = 500 * time.Millisecond
	backoffMax    = 30 * time.Second
	retryAfterMax = 5 * time.Minute
	logEvery      = time.Minute
	bodyExcerpt   = 200
	// maxSplitRequests is how many refusals (400, 413, 422) one batch may
	// get without a single success before the rest of it is dropped.
	maxSplitRequests = 64
	defaultTimeout   = 30 * time.Second
	defaultShutdown  = 5 * time.Second
)

// Config configures a Sink. Only URL is required.
type Config struct {
	// URL is the base URL of the store, for example http://logs.example.test:3100.
	// "/loki/api/v1/push" is appended. User info in the URL is sent as basic
	// authentication and never logged.
	URL string
	// TenantID is sent as X-Scope-OrgID when not empty.
	TenantID string
	// MaxQueueBytes bounds the memory of everything waiting or being sent,
	// counted as the bytes of lines, label and metadata strings plus a fixed
	// cost per entry and per pair (see itemBytes) and the encoded body being
	// sent. Default DefaultMaxQueueBytes.
	MaxQueueBytes int64
	// Client sends the requests. It is copied; redirects are never followed.
	// Default: a client with no timeout of its own (Timeout bounds each request).
	Client *http.Client
	// Log receives the sink's own messages. Default: discard.
	Log *slog.Logger
	// Now is the clock. Default time.Now.
	Now func() time.Time
	// After is the timer used for batching and backoff. Default time.After.
	// Tests replace Now and After together with a fake clock.
	After func(time.Duration) <-chan time.Time
	// Timeout bounds one request. Default 30 s.
	Timeout time.Duration
	// ShutdownTimeout bounds the one attempt Run makes after its context
	// ends. Default 5 s.
	ShutdownTimeout time.Duration
}

// Stats is a snapshot of a sink's counters.
type Stats struct {
	// Sent is the number of entries the store accepted.
	Sent uint64
	// Dropped is the number of entries discarded because the queue was full.
	Dropped uint64
	// Rejected is the number of entries the store refused (400, 413 or 422)
	// and that were discarded, including what is left of a batch after 64
	// refusals in a row. Any other 4xx and any redirect is retried, not counted.
	Rejected uint64
	// QueuedEntries and QueuedBytes count everything waiting or being sent.
	QueuedEntries int
	QueuedBytes   int64
	// LastSuccess is the time of the last accepted push; zero before the first.
	LastSuccess time.Time
	// Failing is true from the first failed attempt until the next success.
	Failing bool
}

// Sink queues entries and sends them. Use New; Push and Stats are safe for
// concurrent use, Run and Flush need a running Run to make progress.
type Sink struct {
	endpoint        string // without credentials
	target          string // scheme://host, for logs
	user, pass      string
	hasAuth         bool
	tenant          string
	max             int64
	client          *http.Client
	log             *slog.Logger
	now             func() time.Time
	after           func(time.Duration) <-chan time.Time
	timeout         time.Duration
	shutdownTimeout time.Duration

	running atomic.Bool
	wake    chan struct{} // capacity 1: the sender should look at the queue

	mu            sync.Mutex
	q             itemQueue // entries waiting
	queueBytes    int64
	inflightBytes int64  // entries being sent plus their encoded bodies
	inflightCount int    // entries being sent
	inflightLow   uint64 // seq of the oldest unresolved entry being sent; 0: none
	lastSeq       uint64
	flushSeq      uint64
	changed       chan struct{} // closed and replaced when entries settle
	sent          uint64
	dropped       uint64
	rejected      uint64
	lastSuccess   time.Time
	failing       bool

	// Owned by the Run goroutine.
	fails         int       // consecutive failed attempts
	failedTotal   int       // failed attempts in the current outage
	failSince     time.Time // start of the current outage
	droppedAtFail uint64    // dropped count when the outage began
	lastFailLog   time.Time
	lastDropLog   time.Time
	loggedDrops   uint64
	lastRejLog    time.Time
	loggedReject  uint64
}

// New validates cfg and returns a Sink. It starts nothing: call Run.
func New(cfg Config) (*Sink, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, errors.New("logsink: invalid URL") // not %w: the error text holds the URL
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("logsink: URL scheme must be http or https")
	}
	if u.Hostname() == "" {
		return nil, errors.New("logsink: URL has no host")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("logsink: URL must not have a query or fragment")
	}
	if cfg.MaxQueueBytes < 0 {
		return nil, errors.New("logsink: MaxQueueBytes must not be negative")
	}
	if cfg.Timeout < 0 || cfg.ShutdownTimeout < 0 {
		return nil, errors.New("logsink: Timeout and ShutdownTimeout must not be negative")
	}
	for i := 0; i < len(cfg.TenantID); i++ {
		if c := cfg.TenantID[i]; c < 0x21 || c > 0x7e {
			// Not a valid header value: every request would fail for ever.
			return nil, errors.New("logsink: TenantID must be printable ASCII without spaces")
		}
	}
	s := &Sink{
		tenant:          cfg.TenantID,
		max:             cfg.MaxQueueBytes,
		log:             cfg.Log,
		now:             cfg.Now,
		after:           cfg.After,
		timeout:         cfg.Timeout,
		shutdownTimeout: cfg.ShutdownTimeout,
		wake:            make(chan struct{}, 1),
		changed:         make(chan struct{}),
	}
	if u.User != nil {
		s.user = u.User.Username()
		s.pass, _ = u.User.Password()
		s.hasAuth = true
	}
	s.target = u.Scheme + "://" + u.Host
	clean := *u
	clean.User = nil
	clean.Path = strings.TrimRight(clean.Path, "/") + pushPath
	clean.RawPath = ""
	s.endpoint = clean.String()

	if s.max == 0 {
		s.max = DefaultMaxQueueBytes
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.after == nil {
		s.after = time.After
	}
	if s.timeout <= 0 {
		s.timeout = defaultTimeout
	}
	if s.shutdownTimeout <= 0 {
		s.shutdownTimeout = defaultShutdown
	}
	var c http.Client
	if cfg.Client != nil {
		c = *cfg.Client
	}
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	s.client = &c
	return s, nil
}

// Push queues entries. It never blocks on the network and never fails: when
// the queue is over its bound the oldest entries are dropped and counted (see
// [Stats]). Entries are repaired as described at [Entry].
func (s *Sink) Push(entries ...Entry) {
	if len(entries) == 0 {
		return
	}
	now := s.now()
	var lc labelCache
	items := make([]item, len(entries))
	for i := range entries {
		items[i] = normalize(entries[i], now, &lc)
	}

	s.mu.Lock()
	wasEmpty := s.q.len() == 0
	before := s.queueBytes
	for i := range items {
		s.lastSeq++
		items[i].seq = s.lastSeq
		s.queueBytes += items[i].cost
	}
	for i := range items {
		s.q.push(items[i])
	}
	drop := false
	for s.queueBytes+s.inflightBytes > s.max && s.q.len() > 0 {
		s.queueBytes -= s.q.front().cost
		s.q.pop()
		s.dropped++
		drop = true
	}
	s.q.release()
	if drop {
		s.notifyLocked()
	}
	signal := wasEmpty || (before < batchBytes && s.queueBytes >= batchBytes)
	s.mu.Unlock()
	if signal {
		s.signal()
	}
}

// Stats returns a snapshot of the counters.
func (s *Sink) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{
		Sent:          s.sent,
		Dropped:       s.dropped,
		Rejected:      s.rejected,
		QueuedEntries: s.q.len() + s.inflightCount,
		QueuedBytes:   s.queueBytes + s.inflightBytes,
		LastSuccess:   s.lastSuccess,
		Failing:       s.failing,
	}
}

// Flush returns once every entry pushed before the call has been sent,
// rejected or dropped, or with ctx's error. It makes the sender skip the
// 1 s wait but not the backoff: while the store is down it waits for ctx.
// Run must be running.
func (s *Sink) Flush(ctx context.Context) error {
	s.mu.Lock()
	target := s.lastSeq
	s.flushSeq = max(s.flushSeq, target)
	s.mu.Unlock()
	s.signal()
	for {
		s.mu.Lock()
		if s.settledLocked() >= target {
			s.mu.Unlock()
			return nil
		}
		ch := s.changed
		s.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return fmt.Errorf("logsink: flush: %w", ctx.Err())
		}
	}
}

// settledLocked returns the highest seq such that every entry up to it was
// sent, rejected or dropped.
func (s *Sink) settledLocked() uint64 {
	low := s.lastSeq + 1
	switch {
	case s.inflightLow != 0:
		low = s.inflightLow
	case s.q.len() > 0:
		low = s.q.front().seq
	}
	return low - 1
}

func (s *Sink) notifyLocked() {
	close(s.changed)
	s.changed = make(chan struct{})
}

func (s *Sink) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}
