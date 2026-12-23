package telemetry

import "time"

// The numbers of the exporter, in one place.
const (
	// MetricsInterval is how often gauges are exported.
	MetricsInterval = 60 * time.Second
	// MetricsMaxAge is how old a sample may be to be exported. It is also the
	// longest Retry-After that is honored.
	MetricsMaxAge = 10 * time.Minute
	// MetricsBackoffMax is the longest wait between metrics exports of a receiver
	// that keeps failing.
	MetricsBackoffMax = 5 * time.Minute
	// RequestTimeout bounds one request, from connect to the end of the answer.
	RequestTimeout = 10 * time.Second
	// ClaimDeadline bounds everything one claim sends (events and metrics): it is
	// shorter than [Lease], so no other sender starts while this one still sends.
	ClaimDeadline = 45 * time.Second
	// Lease is how long a claim holds a destination.
	Lease = 60 * time.Second
	// ResultTimeout bounds writing the result of a send.
	ResultTimeout = 5 * time.Second
	// EventBatch is how many events one request carries at most.
	EventBatch = 200
	// MetricsPerRequest is how many sandboxes one metrics request carries at most.
	MetricsPerRequest = 250
	// MetricsMaxRequests is how many metrics requests one export makes at most;
	// sandboxes beyond MetricsPerRequest*MetricsMaxRequests are not exported.
	MetricsMaxRequests = 10
	// MaxBody bounds a request body.
	MaxBody = 1 << 20
	// ResponseLimit bounds how much of an answer is read.
	ResponseLimit = 64 << 10
	// EventBackoffBase and EventBackoffFactor give the wait after the n-th failed
	// batch: base × factor^(n-1), at most [RetryCap].
	EventBackoffBase   = 5 * time.Second
	EventBackoffFactor = 3
	// RetryCap is the longest wait after a failed batch, and the longest
	// Retry-After that is honored.
	RetryCap = 10 * time.Minute
	// MaxAttempts is how many batches an event may be in.
	MaxAttempts = 8
	// MaxEventAge is how old a queued event may get.
	MaxEventAge = 24 * time.Hour
	// MaxQueued is how many events one account may have queued.
	MaxQueued = 10000
	// Concurrency is how many destinations one process sends for at once.
	Concurrency = 8
	// TestConcurrency is how many test exports of a PUT one process makes at once.
	TestConcurrency = 8
	// PollInterval is how often the sender and the fan-out look for work when
	// nothing woke them.
	PollInterval = time.Second
	// FanoutBatch is how many events one fan-out round takes.
	FanoutBatch = 200
)

// Limits are the numbers a [Sender] uses; tests shorten them. A zero field is
// the constant above.
type Limits struct {
	RequestTimeout, ClaimDeadline, Lease time.Duration
	MetricsInterval, MetricsMaxAge       time.Duration
	MetricsBackoffMax, RetryCap          time.Duration
	EventBackoffBase                     time.Duration
	EventBatch, MaxAttempts              int
	Concurrency                          int
}

// withDefaults fills the zero fields.
func (l Limits) withDefaults() Limits {
	set := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	setInt := func(n *int, v int) {
		if *n == 0 {
			*n = v
		}
	}
	set(&l.RequestTimeout, RequestTimeout)
	set(&l.ClaimDeadline, ClaimDeadline)
	set(&l.Lease, Lease)
	set(&l.MetricsInterval, MetricsInterval)
	set(&l.MetricsMaxAge, MetricsMaxAge)
	set(&l.MetricsBackoffMax, MetricsBackoffMax)
	set(&l.RetryCap, RetryCap)
	set(&l.EventBackoffBase, EventBackoffBase)
	setInt(&l.EventBatch, EventBatch)
	setInt(&l.MaxAttempts, MaxAttempts)
	setInt(&l.Concurrency, Concurrency)
	return l
}
