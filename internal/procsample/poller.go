package procsample

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Defaults of the poller.
const (
	// DefaultInterval is the time between two polls of a node.
	DefaultInterval = 30 * time.Second
	// DefaultMaxDB is the most database calls the poller makes at once, whatever
	// the number of nodes: it must not take the pool from the output collector.
	DefaultMaxDB = 4
	// DefaultDBTimeout is the longest one database call may take.
	DefaultDBTimeout = 10 * time.Second
	// noticeEvery is how often one condition of one node is logged.
	noticeEvery = 10 * time.Minute
)

// Client is the part of a node client the poller uses.
type Client interface {
	SandboxStats(ctx context.Context, in *nodev1.SandboxStatsRequest, opts ...grpc.CallOption) (*nodev1.SandboxStatsResponse, error)
	Close() error
}

// Store is the part of *db.Store the poller uses; the comments there are the
// contract.
type Store interface {
	ClaimProcessPoll(ctx context.Context, nodeID string, interval time.Duration) (bool, error)
	MonitoredSandboxes(ctx context.Context, nodeID string, ids []string) (map[string]struct{}, error)
	StoreProcessSamples(ctx context.Context, nodeID string, samples []db.ProcessSample) ([]db.ProcessSample, error)
}

var _ Store = (*db.Store)(nil)

// Options configure a [Poller].
type Options struct {
	// Nodes lists the nodes to poll: the ones that can answer SandboxStats and
	// are connected. Required. It is read every round and counts as a database
	// call when it uses one.
	Nodes func(ctx context.Context) ([]string, error)
	// Dial opens a client for one node; the poller closes it. Required. It must
	// return a nil interface with an error, never a typed nil.
	Dial func(nodeID string) (Client, error)
	// Store is required.
	Store Store
	// Logger receives counts and kinds of errors, never a command line, a node's
	// message or the text of a store error. Nil discards.
	Logger *slog.Logger

	// Interval is the time between two polls of a node; zero means
	// [DefaultInterval]. The nodes are spread over it by their ids. A poll lives
	// two of them at most, which must stay under [db.ProcessSampleStale].
	Interval time.Duration
	// ClaimWindow is how recent a claim of another server must be to keep this
	// one from polling; zero means five sixths of Interval, so the claim of the
	// last round has run out by the next.
	ClaimWindow time.Duration
	// StatsTimeout bounds one SandboxStats call (the node waits 5 s for each
	// guest); zero means 25 s or the Interval, the smaller.
	StatsTimeout time.Duration
	// DBTimeout bounds one database call; zero means [DefaultDBTimeout].
	DBTimeout time.Duration
	// MaxDB is the most database calls at once; zero means [DefaultMaxDB].
	MaxDB int
	// Now replaces time.Now. A test seam.
	Now func() time.Time
}

// Poller asks every node that can answer for the process samples of its
// sandboxes and stores the last sample of each sandbox that has monitoring on.
// Run it once. Of several servers that run one, only one polls a node in a
// round (the claim in the database); a node that is slow, dead or old delays no
// other node, because every poll has its own goroutine and deadline.
type Poller struct {
	o       Options
	log     *slog.Logger
	started atomic.Bool
	slots   chan struct{} // database calls in flight
	// clean is [Clean]; a test replaces it to see which samples are looked at.
	clean func(*nodev1.SandboxSample, time.Time) (db.ProcessSample, bool)

	mu       sync.Mutex
	inFlight map[string]struct{}
	noticed  map[string]time.Time
}

// New returns a poller for o.
func New(o Options) (*Poller, error) {
	if o.Nodes == nil || o.Dial == nil || o.Store == nil {
		return nil, errors.New("procsample: Nodes, Dial and Store are required")
	}
	if o.Interval <= 0 {
		o.Interval = DefaultInterval
	}
	if o.ClaimWindow <= 0 {
		o.ClaimWindow = o.Interval - o.Interval/6
	}
	if o.StatsTimeout <= 0 {
		o.StatsTimeout = min(25*time.Second, o.Interval)
	}
	if o.DBTimeout <= 0 {
		o.DBTimeout = DefaultDBTimeout
	}
	if o.MaxDB <= 0 {
		o.MaxDB = DefaultMaxDB
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	log := o.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Poller{
		o: o, log: log,
		slots:    make(chan struct{}, o.MaxDB),
		clean:    Clean,
		inFlight: map[string]struct{}{},
		noticed:  map[string]time.Time{},
	}, nil
}

// Run polls until ctx ends and returns nil after every poll has returned. It
// can be called once.
func (p *Poller) Run(ctx context.Context) error {
	if !p.started.CompareAndSwap(false, true) {
		return errors.New("procsample: Run was already called")
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(p.o.Interval)
	defer ticker.Stop()
	for {
		p.round(ctx, &wg)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// round starts the poll of every node not still being polled, each after its
// own offset into the interval.
func (p *Poller) round(ctx context.Context, wg *sync.WaitGroup) {
	var nodes []string
	err := p.db(ctx, func(ctx context.Context) error {
		var err error
		nodes, err = p.o.Nodes(ctx)
		return err
	})
	if err != nil {
		if ctx.Err() == nil && p.notice("nodes", "") {
			p.log.WarnContext(ctx, "process poller: nodes not listed", "error", errorKind(err))
		}
		return
	}
	for _, id := range nodes {
		wg.Go(func() {
			if !sleep(ctx, p.offset(id)) {
				return
			}
			// The place is taken when the poll starts, not at the tick: a poll
			// that is still running skips this round only, and a node with a
			// late offset is not busy for a round it has not started.
			if !p.begin(id) {
				return
			}
			defer p.end(id)
			pollCtx, cancel := context.WithTimeout(ctx, 2*p.o.Interval)
			defer cancel()
			p.poll(pollCtx, id)
		})
	}
}

// offset is where in the interval a node is polled: the same for every server,
// different between nodes.
func (p *Poller) offset(nodeID string) time.Duration {
	// A hash that mixes every bit (names like node-001 and node-002 differ in
	// one character), taken as a fraction of the interval.
	sum := sha256.Sum256([]byte(nodeID))
	fraction := float64(binary.BigEndian.Uint64(sum[:8])>>11) / (1 << 53)
	return time.Duration(fraction * float64(p.o.Interval))
}

func (p *Poller) begin(nodeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, busy := p.inFlight[nodeID]; busy {
		return false
	}
	p.inFlight[nodeID] = struct{}{}
	return true
}

func (p *Poller) end(nodeID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.inFlight, nodeID)
}

// notice reports whether a condition may be logged now: once in a while per
// condition and node, so a node that is down fills no log.
func (p *Poller) notice(condition, nodeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := condition + "/" + nodeID
	now := p.o.Now()
	if last, ok := p.noticed[key]; ok && now.Sub(last) < noticeEvery {
		return false
	}
	p.noticed[key] = now
	return true
}

// db runs one database call under a slot, so that at most MaxDB run at once,
// and under the call's own deadline. Waiting for a slot ends with ctx.
func (p *Poller) db(ctx context.Context, fn func(ctx context.Context) error) error {
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-p.slots }()
	callCtx, cancel := context.WithTimeout(ctx, p.o.DBTimeout)
	defer cancel()
	return fn(callCtx)
}

// poll is one round of one node.
func (p *Poller) poll(ctx context.Context, nodeID string) {
	var claimed bool
	err := p.db(ctx, func(ctx context.Context) error {
		var err error
		claimed, err = p.o.Store.ClaimProcessPoll(ctx, nodeID, p.o.ClaimWindow)
		return err
	})
	if err != nil {
		p.failed(ctx, "claim", nodeID, err)
		return
	}
	if !claimed {
		return // another server polls this node this round
	}

	answer, err := p.stats(ctx, nodeID)
	if err != nil {
		p.failed(ctx, "stats", nodeID, err)
		return
	}

	// Of an answer only the sandbox id and the time are looked at until the
	// database has said which sandboxes keep samples: nothing of a sandbox
	// without monitoring is inspected, counted by content or logged.
	candidates, ignored, badTime := p.candidates(answer, p.o.Now())
	if badTime > 0 && ctx.Err() == nil && p.notice("sample_time", nodeID) {
		p.log.WarnContext(ctx, "process poller: samples without a usable time dropped", "node_id", nodeID, "samples", badTime)
	}
	if len(candidates) == 0 {
		return
	}
	idList := make([]string, 0, len(candidates))
	for id := range candidates {
		idList = append(idList, id)
	}
	var monitored map[string]struct{}
	err = p.db(ctx, func(ctx context.Context) error {
		var err error
		monitored, err = p.o.Store.MonitoredSandboxes(ctx, nodeID, idList)
		return err
	})
	if err != nil {
		// The flag cannot be read: nothing is stored.
		p.failed(ctx, "monitoring", nodeID, err)
		return
	}
	now := p.o.Now()
	samples := make([]db.ProcessSample, 0, len(monitored))
	for id := range monitored {
		if cleaned, ok := p.clean(candidates[id], now); ok {
			samples = append(samples, cleaned)
		} else {
			ignored++
		}
	}
	if len(samples) == 0 {
		return
	}
	var stored []db.ProcessSample
	err = p.db(ctx, func(ctx context.Context) error {
		var err error
		stored, err = p.o.Store.StoreProcessSamples(ctx, nodeID, samples)
		return err
	})
	if err != nil {
		p.failed(ctx, "store", nodeID, err)
		return
	}
	p.accepted(ctx, nodeID, stored, ignored)
}

// accepted is the one place the samples that were stored pass: what the
// database accepted, after the node's answer was checked against the sandbox's
// row. It logs counts only.
func (p *Poller) accepted(ctx context.Context, nodeID string, stored []db.ProcessSample, ignored int) {
	p.log.DebugContext(ctx, "process poller: samples stored", "node_id", nodeID, "stored", len(stored), "ignored", ignored)
}

// stats asks the node for its samples under their own deadline.
func (p *Poller) stats(ctx context.Context, nodeID string) (*nodev1.SandboxStatsResponse, error) {
	client, err := p.o.Dial(nodeID)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("procsample: no client")
	}
	defer func() { _ = client.Close() }() // a failed close changes nothing
	callCtx, cancel := context.WithTimeout(ctx, p.o.StatsTimeout)
	defer cancel()
	return client.SandboxStats(callCtx, &nodev1.SandboxStatsRequest{})
}

// candidates keeps, per valid sandbox id, the newest sample of an answer, up to
// the most samples one answer is read for. It returns the ones it set aside
// (invalid ids, double samples and the ones past the cap) and, of those, how
// many had no time or one older than what is kept.
func (p *Poller) candidates(answer *nodev1.SandboxStatsResponse, now time.Time) (kept map[string]*nodev1.SandboxSample, ignored, badTime int) {
	all := answer.GetSamples()
	set := min(len(all), maxSamplesPerAnswer)
	ignored = len(all) - set
	out := make(map[string]*nodev1.SandboxSample, set)
	for _, sample := range all[:set] {
		id := sample.GetSandboxId()
		if !ids.ValidSandbox(id) {
			ignored++
			continue
		}
		if !SampleTimeOK(time.UnixMilli(sample.GetSampledAtUnixMs()), now) {
			ignored++
			badTime++
			continue
		}
		if have, ok := out[id]; ok {
			ignored++
			if have.GetSampledAtUnixMs() >= sample.GetSampledAtUnixMs() {
				continue
			}
		}
		out[id] = sample
	}
	return out, ignored, badTime
}

// failed logs a failure of one step of one node, with its kind and nothing
// else: a node's message may echo a command line, a store's an SQL text.
func (p *Poller) failed(ctx context.Context, step, nodeID string, err error) {
	if ctx.Err() != nil {
		return
	}
	if step == "stats" && status.Code(err) == codes.Unimplemented {
		if p.notice("unimplemented", nodeID) {
			p.log.InfoContext(ctx, "process poller: node cannot sample processes", "node_id", nodeID)
		}
		return
	}
	if p.notice(step, nodeID) {
		p.log.WarnContext(ctx, "process poller: poll failed", "step", step, "node_id", nodeID, "error", errorKind(err))
	}
}

// errorKind names an error for a log line without its text.
func errorKind(err error) string {
	if s, ok := status.FromError(err); ok && s.Code() != codes.Unknown {
		return "grpc_" + s.Code().String()
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case db.IsLockTimeout(err):
		return "lock_timeout"
	case errors.Is(err, db.ErrNotFound):
		return "not_found"
	}
	return fmt.Sprintf("%T", err)
}

// sleep waits d or until ctx ends and reports whether ctx is still alive.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
