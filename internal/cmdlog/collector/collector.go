// Package collector moves the output of captured commands from the nodes'
// journals into the server's own store (node.proto: "Command output" and
// CollectOutput). It is the writing half of command history; the reading half
// is internal/cmdlog/reader.
//
// # One node
//
// Run follows every node that Options.Nodes lists. For each it takes the
// node's lease, opens one CollectOutput stream and renews the lease while the
// stream is open. Everything the stream causes (PUTs, appends, reads) runs
// under a context that ends with the lease; only what follows a PUT at the
// deletion fence (fence.go) may outlive it, by a second. The lease also ends
// locally, a little before its TTL has passed since the last successful
// renewal, so a collector that can't reach Postgres stops before another one
// may start. The store refuses bytes that do not continue at its stored
// offset, so even two collectors at once can't repeat or mix output.
//
// # One command
//
// Per stream of a command the collector keeps the bytes between the stored
// offset and the last one received. They are joined to segments (contiguous
// bytes, at most Options.SegmentMax, flushed early at a gap, at the command's
// end and after Options.FlushDelay), stored, and acknowledged after the commit,
// never before. A segment goes
//
//   - inline into Postgres when it encodes to Options.InlineMax or less, or
//     when the install has no object store;
//   - to the object store otherwise, then its row into Postgres;
//   - to the spool (inline in Postgres, marked) when its PUT failed
//     Options.PutTries times or the object store is known to be failing. The
//     mover uploads it later.
//
// What can't be kept becomes a gap that names its reason: node (the node did
// not keep it), budget (the account's hourly budget is spent), spool (the spool
// is more than half full and the account over its own cap) or lost (the store
// lost bytes the node had already released). When the spool is at the install's
// cap, or Postgres fails, nothing is dropped: the segment waits, unacknowledged,
// and the node's window closes by itself.
//
// # Isolation
//
// The receive loop never waits for a store. Work is done in three bounded
// lanes per node: lookups (which also answer discard for commands the server
// does not want), appends, and transfers (PUTs and journal reads). A wait for a
// retry is a timer and occupies no lane. At most one append per sandbox runs at
// a time, since the store serializes them anyway: a sandbox whose row is locked
// holds up one append slot, not all of them.
//
// # Bounds
//
// Per node, with the defaults: at most 8 MiB of received bytes (the contract's
// window; a node that sends more is cut off), their encoded form while they
// wait (as much again), 4 segments being joined (16 MiB), 4 recovered ranges of
// 1 MiB, and about 1 KiB of state for every command whose journal the node
// holds. Goroutines: 4 and at most 12 in the lanes. Postgres connections: at
// most 8 at once for the lanes, one for the lease. Per process: the mover holds
// 4 segments (16 MiB) and one connection of its own, the sweep 10000 keys and
// one connection. The compressor of the segments (package outsegment) runs 4
// encodes at once, whatever the number of CPUs, and keeps about 16 MiB for the
// process for as long as it lives.
//
// Logs never hold output, command text or a node's error text, and every
// repeated condition is logged at most once a minute and node.
package collector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Defaults of Options.
const (
	DefaultHourlyBudget         = 10 << 20
	DefaultHourlyBudgetNoStore  = 2 << 20
	DefaultSpoolInstallCap      = 256 << 20
	DefaultSpoolAccountCap      = 32 << 20
	DefaultInlineMax            = 16 << 10
	DefaultSegmentMax           = outsegment.MaxRaw
	DefaultSegmentMaxNoStore    = 512 << 10
	DefaultFlushDelay           = 500 * time.Millisecond
	DefaultNodeRefresh          = 10 * time.Second
	DefaultLeaseTTL             = 30 * time.Second
	DefaultLeaseRenew           = 10 * time.Second
	DefaultMinBackoff           = time.Second
	DefaultMaxBackoff           = 30 * time.Second
	DefaultAbortedDelay         = 5 * time.Second
	DefaultUnimplementedRetry   = 5 * time.Minute
	DefaultPutTimeout           = 20 * time.Second
	DefaultPutTries             = 3
	DefaultPutRetryDelay        = 500 * time.Millisecond
	DefaultStoreProbe           = 30 * time.Second
	DefaultRetryDelay           = 500 * time.Millisecond
	DefaultMaxRetryDelay        = 5 * time.Second
	DefaultDrainTimeout         = 6 * time.Second
	DefaultMoveInterval         = 5 * time.Second
	DefaultMoveSkip             = time.Minute
	DefaultSweepInterval        = time.Hour
	DefaultSweepAge             = 24 * time.Hour
	DefaultLookups              = 4
	DefaultAppends              = 4
	DefaultTransfers            = 4
	window                      = 8 << 20         // node.proto: CollectOutput, "Window"
	closeTimeout                = time.Second     // each of: flushing acks, the node's OK, the release, a late object's delete
	logEvery                    = time.Minute     // one line per condition and node
	firstSweep                  = 5 * time.Minute // a server that restarts often still sweeps
	maxNotices, maxSpoolNotices = 4096, 4096
)

// NodeClient is what the collector needs from a connection to one node; the
// gateway's bound client (nodegateway.Client) satisfies it.
type NodeClient interface {
	CollectOutput(ctx context.Context, opts ...grpc.CallOption) (grpc.BidiStreamingClient[nodev1.OutputAck, nodev1.OutputEvent], error)
	ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest, opts ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error)
	Close() error
}

// Store is the part of *db.Store the collector uses; the comments there are
// the contract.
type Store interface {
	AcquireCollector(ctx context.Context, nodeID, holder string, ttl time.Duration) (db.CollectorLease, error)
	RenewCollector(ctx context.Context, nodeID string, token uuid.UUID, ttl time.Duration) (time.Time, error)
	ReleaseCollector(ctx context.Context, nodeID string, token uuid.UUID) error

	OutputCommand(ctx context.Context, sandboxID, commandID string) (db.OutputCommandState, error)
	AppendSegment(ctx context.Context, p db.AppendSegmentParams) (int64, error)
	FinishOutput(ctx context.Context, p db.FinishOutputParams) (db.CommandRecord, error)

	SpooledAfter(ctx context.Context, after *db.SpoolCursor, limit int) ([]db.OutputSegment, error)
	UnspoolSegment(ctx context.Context, commandID string, stream db.OutputStream, start int64, objectKey string) (bool, error)
	StoredOutputObjects(ctx context.Context, objs []db.OutputObject) (map[string]bool, error)
	TryLockOutputJob(ctx context.Context, job db.OutputJob) (release func(), locked bool, err error)
}

var _ Store = (*db.Store)(nil)

// Options configures a Collector. Nodes, Dial and Store are required; every
// zero limit means its default (the Default constants).
type Options struct {
	// Nodes lists the ids of the nodes to follow: the fresh ones with
	// command_output ([NodesWithOutput]). An error keeps the current set.
	Nodes func(ctx context.Context) ([]string, error)
	// Dial returns a client bound to one node. The collector closes it.
	Dial func(nodeID string) (NodeClient, error)
	// Store is the output index.
	Store Store
	// Objects is the object store; nil for an install without one.
	Objects objstore.Store
	// Logger receives the collector's log lines; nil discards.
	Logger *slog.Logger
	// Holder names this process in the leases; empty for a random name.
	Holder string

	// HourlyBudget is the most encoded output one account may store per hour,
	// in bytes; negative for no limit. Default 10 MiB, 2 MiB without Objects.
	HourlyBudget int64
	// SpoolInstallCap is the most the install keeps in the spool, 256 MiB. At
	// the cap nothing is dropped; output waits on the nodes.
	SpoolInstallCap int64
	// SpoolAccountCap is the most one account keeps in the spool once that is
	// more than half full, 32 MiB; above it the account's output is dropped.
	SpoolAccountCap int64
	// InlineMax is the largest encoded segment kept in Postgres although there
	// is an object store, 16 KiB.
	InlineMax int
	// SegmentMax is the most raw bytes in a segment. Default 4 MiB
	// (outsegment.MaxRaw). Without Objects it is 512 KiB: a segment is charged
	// to the budget whole, so an incompressible one of 4 MiB would never fit
	// the 2 MiB an hour of such an install and nothing of it would be kept.
	SegmentMax int
	// FlushDelay is how long received bytes wait for more to join, 500 ms. The
	// node itself already holds small output back (node.proto: up to 30 s).
	FlushDelay time.Duration

	// NodeRefresh is how often Nodes is asked again, 10 s.
	NodeRefresh time.Duration
	// LeaseTTL is how long a lease lasts without a renewal, 30 s. Another
	// collector takes over a dead one's node after that.
	LeaseTTL time.Duration
	// LeaseRenew is how often it is renewed, 10 s; also how often a node whose
	// lease somebody else holds is tried again.
	LeaseRenew time.Duration
	// MinBackoff and MaxBackoff bound the doubling wait before a broken stream
	// is opened again, 1 s and 30 s.
	MinBackoff, MaxBackoff time.Duration
	// AbortedDelay is the wait after the node gave the stream to another
	// collector although this one still holds the lease, 5 s.
	AbortedDelay time.Duration
	// UnimplementedRetry is how long a node that does not know CollectOutput
	// is left alone, 5 min.
	UnimplementedRetry time.Duration

	// PutTimeout is the deadline of one PUT, 20 s. It must be below LeaseTTL.
	PutTimeout time.Duration
	// PutTries is how often a segment is put before it is spooled, 3.
	PutTries int
	// PutRetryDelay is the wait after the first failed try, 500 ms; it doubles.
	PutRetryDelay time.Duration
	// StoreProbe is how often an object store that is known to be failing is
	// tried with a new segment, 30 s. The mover usually finds out earlier that
	// it works again.
	StoreProbe time.Duration
	// RetryDelay and MaxRetryDelay bound the doubling wait before a step is
	// repeated that Postgres or a full spool refused, 500 ms and 5 s.
	RetryDelay, MaxRetryDelay time.Duration
	// DrainTimeout is how long running steps may finish once their stream ended
	// or Run was told to stop, 6 s. Run returns at most 5 s after that.
	DrainTimeout time.Duration

	// MoveInterval is how often the mover looks at the spool, 5 s.
	MoveInterval time.Duration
	// MoveSkip is how long the mover passes over a segment whose upload
	// failed, so that the ones behind it get their turn, 1 min.
	MoveSkip time.Duration
	// SweepInterval is how often objects without a row are looked for, 1 h.
	SweepInterval time.Duration
	// SweepAge is how old such an object must be to be deleted, 24 h.
	SweepAge time.Duration

	// Lookups, Appends and Transfers are the lanes' widths per node, 4 each.
	Lookups, Appends, Transfers int

	// Sink, when set, gets a copy of every stored data segment the store
	// allows to ship (db.Store.AppendSegmentShip: never for a sandbox with
	// monitoring off or an account with zero data retention), after the
	// commit. Store must then have AppendSegmentShip. SinkWindow is how far
	// ahead the append records the sandbox's shipped-until bound; required
	// with Sink.
	Sink       OutputSink
	SinkWindow time.Duration
}

// fill checks o and puts the defaults in.
func (o *Options) fill() error {
	if o.Nodes == nil || o.Dial == nil || o.Store == nil {
		return errors.New("collector: Nodes, Dial and Store are required")
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Sink != nil {
		if _, ok := o.Store.(shipAppender); !ok {
			return errSinkStore
		}
		if o.SinkWindow <= 0 {
			return errors.New("collector: Sink needs a positive SinkWindow")
		}
	}
	if o.Holder == "" {
		o.Holder = "collector-" + uuid.NewV7().String()
	}
	budget, segment := int64(DefaultHourlyBudget), DefaultSegmentMax
	if o.Objects == nil {
		budget, segment = DefaultHourlyBudgetNoStore, DefaultSegmentMaxNoStore
	}
	o.HourlyBudget = cmp.Or(o.HourlyBudget, budget)
	o.SpoolInstallCap = cmp.Or(o.SpoolInstallCap, DefaultSpoolInstallCap)
	o.SpoolAccountCap = cmp.Or(o.SpoolAccountCap, DefaultSpoolAccountCap)
	for _, f := range []struct {
		name string
		v    *int
		def  int
	}{
		{"InlineMax", &o.InlineMax, DefaultInlineMax},
		{"SegmentMax", &o.SegmentMax, segment},
		{"PutTries", &o.PutTries, DefaultPutTries},
		{"Lookups", &o.Lookups, DefaultLookups},
		{"Appends", &o.Appends, DefaultAppends},
		{"Transfers", &o.Transfers, DefaultTransfers},
	} {
		if *f.v = cmp.Or(*f.v, f.def); *f.v < 0 {
			return fmt.Errorf("collector: negative %s", f.name)
		}
	}
	for _, f := range []struct {
		name string
		v    *time.Duration
		def  time.Duration
	}{
		{"FlushDelay", &o.FlushDelay, DefaultFlushDelay},
		{"NodeRefresh", &o.NodeRefresh, DefaultNodeRefresh},
		{"LeaseTTL", &o.LeaseTTL, DefaultLeaseTTL},
		{"LeaseRenew", &o.LeaseRenew, DefaultLeaseRenew},
		{"MinBackoff", &o.MinBackoff, DefaultMinBackoff},
		{"MaxBackoff", &o.MaxBackoff, DefaultMaxBackoff},
		{"AbortedDelay", &o.AbortedDelay, DefaultAbortedDelay},
		{"UnimplementedRetry", &o.UnimplementedRetry, DefaultUnimplementedRetry},
		{"PutTimeout", &o.PutTimeout, DefaultPutTimeout},
		{"PutRetryDelay", &o.PutRetryDelay, DefaultPutRetryDelay},
		{"StoreProbe", &o.StoreProbe, DefaultStoreProbe},
		{"RetryDelay", &o.RetryDelay, DefaultRetryDelay},
		{"MaxRetryDelay", &o.MaxRetryDelay, DefaultMaxRetryDelay},
		{"DrainTimeout", &o.DrainTimeout, DefaultDrainTimeout},
		{"MoveInterval", &o.MoveInterval, DefaultMoveInterval},
		{"MoveSkip", &o.MoveSkip, DefaultMoveSkip},
		{"SweepInterval", &o.SweepInterval, DefaultSweepInterval},
		{"SweepAge", &o.SweepAge, DefaultSweepAge},
	} {
		if *f.v = cmp.Or(*f.v, f.def); *f.v < 0 {
			return fmt.Errorf("collector: negative %s", f.name)
		}
	}
	// The largest encoded segment, by the same sum as outsegment.MaxEncoded.
	largest := int64(o.SegmentMax) + outsegment.MaxEncoded - outsegment.MaxRaw
	switch {
	case o.SegmentMax > outsegment.MaxRaw:
		return fmt.Errorf("collector: SegmentMax %d is above %d", o.SegmentMax, outsegment.MaxRaw)
	case o.SpoolAccountCap < 0:
		return errors.New("collector: negative SpoolAccountCap")
	case o.SpoolInstallCap < largest:
		// Such a segment would wait for room for ever.
		return fmt.Errorf("collector: SpoolInstallCap %d can't hold one segment of %d bytes", o.SpoolInstallCap, largest)
	case o.LeaseRenew >= o.LeaseTTL:
		return fmt.Errorf("collector: LeaseRenew %s is not below LeaseTTL %s", o.LeaseRenew, o.LeaseTTL)
	case o.PutTimeout >= o.LeaseTTL:
		return fmt.Errorf("collector: PutTimeout %s is not below LeaseTTL %s", o.PutTimeout, o.LeaseTTL)
	case o.MaxBackoff < o.MinBackoff:
		return fmt.Errorf("collector: MaxBackoff %s is below MinBackoff %s", o.MaxBackoff, o.MinBackoff)
	case o.MaxRetryDelay < o.RetryDelay:
		return fmt.Errorf("collector: MaxRetryDelay %s is below RetryDelay %s", o.MaxRetryDelay, o.RetryDelay)
	}
	return nil
}

// NodesWithOutput returns the ids of the nodes a collector follows: those that
// report command_output and were seen within freshWithin of now, the rule
// placement applies (scheduler.DefaultFreshWithin).
func NodesWithOutput(nodes []db.Node, now time.Time, freshWithin time.Duration) []string {
	cutoff := now.Add(-freshWithin)
	var ids []string
	for _, n := range nodes {
		if n.Has(db.FeatureCommandOutput) && !n.LastSeenAt.Before(cutoff) {
			ids = append(ids, n.ID)
		}
	}
	return ids
}

// Collector follows the nodes' output. Run it once.
type Collector struct {
	o       Options
	log     *slog.Logger
	started atomic.Bool

	health  health
	budgets budgets
	garbage chan string // keys of objects no row will name

	mu        sync.Mutex
	noticed   map[string]time.Time   // condition and node -> last line
	spoolFull map[uuid.UUID]struct{} // accounts logged in this outage
}

// New checks opts and returns a collector.
func New(opts Options) (*Collector, error) {
	if err := opts.fill(); err != nil {
		return nil, err
	}
	c := &Collector{
		o:         opts,
		log:       opts.Logger,
		garbage:   make(chan string, 1024),
		noticed:   map[string]time.Time{},
		spoolFull: map[uuid.UUID]struct{}{},
	}
	c.health.probe = opts.StoreProbe
	return c, nil
}

// Run follows the nodes until ctx ends. It then takes no more events, lets
// what is running finish within DrainTimeout, acknowledges it, releases the
// leases, waits for every goroutine it started and returns nil. Anything
// unfinished is still in the nodes' journals. It returns an error only when
// called twice.
func (c *Collector) Run(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return errors.New("collector: Run called twice")
	}
	var upkeep sync.WaitGroup
	defer upkeep.Wait()
	if c.o.Objects != nil {
		upkeep.Go(func() { c.runMover(ctx) })
		upkeep.Go(func() { c.runSweep(ctx) })
		// Runs before the Wait above and after every session has ended, so the
		// janitor sees the objects they gave up.
		stop := make(chan struct{})
		defer close(stop)
		upkeep.Go(func() { c.runJanitor(stop) })
	}

	type follower struct {
		cancel context.CancelFunc
		done   chan struct{}
	}
	following := map[string]follower{}
	defer func() {
		for _, f := range following {
			f.cancel()
		}
		for _, f := range following {
			<-f.done
		}
	}()
	ticker := time.NewTicker(c.o.NodeRefresh)
	defer ticker.Stop()
	for {
		ids, err := c.o.Nodes(ctx)
		if err != nil {
			if ctx.Err() == nil && c.notice("nodes") {
				c.log.WarnContext(ctx, "output collector: list nodes failed; keeping the current ones", "error", err)
			}
		} else {
			for id, f := range following {
				if !slices.Contains(ids, id) {
					f.cancel()
				}
				select {
				case <-f.done: // a node that comes back is followed again
					delete(following, id)
				default:
				}
			}
			for _, id := range ids {
				if _, ok := following[id]; ok || id == "" {
					continue
				}
				nctx, cancel := context.WithCancel(ctx)
				f := follower{cancel: cancel, done: make(chan struct{})}
				following[id] = f
				go func() {
					defer close(f.done)
					defer cancel()
					c.follow(nctx, id)
				}()
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// follow keeps one node's lease and stream until ctx ends.
func (c *Collector) follow(ctx context.Context, nodeID string) {
	backoff := c.o.MinBackoff
	for ctx.Err() == nil {
		l, err := c.acquire(ctx, nodeID)
		var wait time.Duration
		switch {
		case err == nil:
			backoff = c.o.MinBackoff
			wait = c.serve(ctx, l)
			l.release()
		case errors.Is(err, db.ErrLeaseHeld), errors.Is(err, db.ErrNotFound):
			wait = c.o.LeaseRenew
		default:
			if ctx.Err() == nil && c.notice("acquire", nodeID) {
				c.log.WarnContext(ctx, "output collector: lease not acquired; trying again", "node_id", nodeID, "error", err)
			}
			wait, backoff = backoff, min(2*backoff, c.o.MaxBackoff)
		}
		sleep(ctx, wait)
	}
}

// serve opens streams to a leased node, one after the other, until ctx or the
// lease ends, and returns how long to leave the node alone.
func (c *Collector) serve(ctx context.Context, l *lease) time.Duration {
	backoff := c.o.MinBackoff
	for {
		start := time.Now()
		err := c.collect(ctx, l)
		if ctx.Err() != nil {
			return 0
		}
		var wait time.Duration
		code := status.Code(err)
		switch code {
		case codes.Unimplemented:
			if c.notice("unimplemented", l.nodeID) {
				c.log.InfoContext(ctx, "output collector: node does not deliver output; leaving it alone",
					"node_id", l.nodeID, "retry_in", c.o.UnimplementedRetry)
			}
			return c.o.UnimplementedRetry
		case codes.Aborted:
			// Another stream replaced this one. Whoever holds the lease is the
			// collector, so ask before opening another.
			if !l.held(ctx) {
				break
			}
			wait = c.o.AbortedDelay
		default:
			if time.Since(start) >= c.o.MaxBackoff {
				backoff = c.o.MinBackoff
			}
			wait, backoff = backoff, min(2*backoff, c.o.MaxBackoff)
		}
		if l.ctx.Err() != nil {
			if c.notice("lease", l.nodeID) {
				c.log.WarnContext(ctx, "output collector: lease lost; stopped following the node", "node_id", l.nodeID)
			}
			return c.o.RetryDelay
		}
		if c.notice("stream", l.nodeID) {
			attrs := []any{"node_id", l.nodeID, "code", code.String(), "retry_in", wait}
			if v, ok := errors.AsType[violation](err); ok {
				attrs = append(attrs, "violation", string(v))
			}
			c.log.WarnContext(ctx, "output collector: stream ended; opening another", attrs...)
		}
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
		case <-l.ctx.Done():
		}
		timer.Stop()
		if ctx.Err() != nil || l.ctx.Err() != nil {
			return 0
		}
	}
}

// notice reports whether a repeated condition may be logged now: at most once
// per logEvery for the same parts.
func (c *Collector) notice(parts ...string) bool {
	key := fmt.Sprintf("%q", parts)
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if last, ok := c.noticed[key]; ok && now.Sub(last) < logEvery {
		return false
	}
	if len(c.noticed) >= maxNotices {
		clear(c.noticed)
	}
	c.noticed[key] = now
	return true
}

// sleep waits for d or until ctx ends.
func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}
