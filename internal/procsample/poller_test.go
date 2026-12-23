package procsample_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/procsample"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// pollInterval is the poll interval of these tests; the claim window is five
// sixths of it.
const pollInterval = 150 * time.Millisecond

// plantedCommand is a command line with a secret in it. No log may hold it.
const plantedCommand = "curl -H 'Authorization: Bearer planted-secret-7f3a9c' https://example.test"

// logBuffer is a log handler's output that tests search.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newLogBuffer() (*slog.Logger, *logBuffer) {
	b := &logBuffer{}
	return slog.New(slog.NewTextHandler(b, &slog.HandlerOptions{Level: slog.LevelDebug})), b
}

// sandboxRow is what the fake database knows of a sandbox.
type sandboxRow struct {
	node       string
	monitoring bool
	deleted    bool
}

// fakeDB is the database that several fake stores (several servers) share. It
// does what the SQL does: the claim is a window in time, the read of the flag
// and the write both look at the row, and a stored sample is kept.
type fakeDB struct {
	mu        sync.Mutex
	rows      map[string]sandboxRow
	claimedAt map[string]time.Time
	claims    map[string]int
	stored    map[string]db.ProcessSample
	storeCall int
	received  map[string]struct{} // every id a write was asked for, accepted or not
}

func newFakeDB() *fakeDB {
	return &fakeDB{rows: map[string]sandboxRow{}, claimedAt: map[string]time.Time{}, claims: map[string]int{}, stored: map[string]db.ProcessSample{}, received: map[string]struct{}{}}
}

func (d *fakeDB) add(id, node string, monitoring bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rows[id] = sandboxRow{node: node, monitoring: monitoring}
}

func (d *fakeDB) sample(id string) (db.ProcessSample, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	s, ok := d.stored[id]
	return s, ok
}

func (d *fakeDB) storedIDs() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, 0, len(d.stored))
	for id := range d.stored {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (d *fakeDB) storeCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.storeCall
}

// fakeStore is one server's handle to a fakeDB, with the hooks of the tests.
type fakeStore struct {
	d *fakeDB
	// before runs at the start of every call (kind: claim, monitored, store, nodes), outside any lock.
	before func(ctx context.Context, kind, node string)
	// monitoredErr makes the read of the flag fail.
	monitoredErr error
	// tried and granted count the claims of this server.
	tried, granted atomic.Int64
}

func (s *fakeStore) hook(ctx context.Context, kind, node string) {
	if s.before != nil {
		s.before(ctx, kind, node)
	}
}

func (s *fakeStore) ClaimProcessPoll(ctx context.Context, nodeID string, window time.Duration) (bool, error) {
	s.hook(ctx, "claim", nodeID)
	s.tried.Add(1)
	s.d.mu.Lock()
	defer s.d.mu.Unlock()
	if at, ok := s.d.claimedAt[nodeID]; ok && time.Since(at) < window {
		return false, nil
	}
	s.d.claimedAt[nodeID] = time.Now()
	s.d.claims[nodeID]++
	s.granted.Add(1)
	return true, nil
}

func (s *fakeStore) MonitoredSandboxes(ctx context.Context, nodeID string, idList []string) (map[string]struct{}, error) {
	s.hook(ctx, "monitored", nodeID)
	if s.monitoredErr != nil {
		return nil, s.monitoredErr
	}
	s.d.mu.Lock()
	defer s.d.mu.Unlock()
	out := map[string]struct{}{}
	for _, id := range idList {
		if r, ok := s.d.rows[id]; ok && r.node == nodeID && r.monitoring && !r.deleted {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

func (s *fakeStore) StoreProcessSamples(ctx context.Context, nodeID string, samples []db.ProcessSample) ([]db.ProcessSample, error) {
	s.hook(ctx, "store", nodeID)
	s.d.mu.Lock()
	defer s.d.mu.Unlock()
	s.d.storeCall++
	for _, sample := range samples {
		s.d.received[sample.SandboxID] = struct{}{}
	}
	var out []db.ProcessSample
	for _, sample := range samples {
		if r, ok := s.d.rows[sample.SandboxID]; ok && r.node == nodeID && r.monitoring && !r.deleted {
			s.d.stored[sample.SandboxID] = sample
			out = append(out, sample)
		}
	}
	return out, nil
}

// fakeNodes serves SandboxStats for several nodes.
type fakeNodes struct {
	mu    sync.Mutex
	stats map[string]func(ctx context.Context) (*nodev1.SandboxStatsResponse, error)
	calls map[string]*atomic.Int64
	times map[string][]time.Time
}

func newFakeNodes() *fakeNodes {
	return &fakeNodes{
		stats: map[string]func(context.Context) (*nodev1.SandboxStatsResponse, error){},
		calls: map[string]*atomic.Int64{}, times: map[string][]time.Time{},
	}
}

func (n *fakeNodes) answer(node string, resp *nodev1.SandboxStatsResponse) {
	n.set(node, func(context.Context) (*nodev1.SandboxStatsResponse, error) { return resp, nil })
}

func (n *fakeNodes) set(node string, fn func(ctx context.Context) (*nodev1.SandboxStatsResponse, error)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stats[node] = fn
	if n.calls[node] == nil {
		n.calls[node] = new(atomic.Int64)
	}
}

func (n *fakeNodes) callCount(node string) int64 {
	n.mu.Lock()
	c := n.calls[node]
	n.mu.Unlock()
	if c == nil {
		return 0
	}
	return c.Load()
}

type fakeClient struct {
	n    *fakeNodes
	node string
}

func (c fakeClient) SandboxStats(ctx context.Context, _ *nodev1.SandboxStatsRequest, _ ...grpc.CallOption) (*nodev1.SandboxStatsResponse, error) {
	c.n.mu.Lock()
	fn := c.n.stats[c.node]
	counter := c.n.calls[c.node]
	c.n.times[c.node] = append(c.n.times[c.node], time.Now())
	c.n.mu.Unlock()
	counter.Add(1)
	return fn(ctx)
}

func (c fakeClient) Close() error { return nil }

func (n *fakeNodes) dial(node string) (procsample.Client, error) {
	n.mu.Lock()
	_, ok := n.stats[node]
	n.mu.Unlock()
	if !ok {
		return nil, errors.New("no such node")
	}
	return fakeClient{n: n, node: node}, nil
}

// pollerFor builds a poller over the stores and nodes, with test intervals.
func pollerFor(t *testing.T, store procsample.Store, n *fakeNodes, nodeIDs []string, log *slog.Logger, edit ...func(*procsample.Options)) *procsample.Poller {
	t.Helper()
	o := procsample.Options{
		Nodes:    func(context.Context) ([]string, error) { return nodeIDs, nil },
		Dial:     n.dial,
		Store:    store,
		Logger:   log,
		Interval: pollInterval,
	}
	for _, e := range edit {
		e(&o)
	}
	p, err := procsample.New(o)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// run starts the poller and stops it, and waits for it, when the test ends.
func run(t *testing.T, p *procsample.Poller) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("the poller did not stop")
		}
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// statsOf builds a node's answer for the sandboxes, sampled now.
func statsOf(ids ...string) *nodev1.SandboxStatsResponse {
	var resp nodev1.SandboxStatsResponse
	for _, id := range ids {
		resp.Samples = append(resp.Samples, &nodev1.SandboxSample{
			SandboxId: id, SampledAtUnixMs: time.Now().UnixMilli(), Vcpus: 2, CpuPercent: 10,
			MemoryUsedBytes: 100, MemoryTotalBytes: 200, ProcessesTotal: 1,
			Processes: []*nodev1.ProcessInfo{{Pid: 1, Command: plantedCommand}},
		})
	}
	return &resp
}

// TestN1MonitoringOffStoresNothing: the node reports a sandbox with monitoring
// off like any other; nothing of it is stored, and its command line is in no log
// (the control proves the search finds a planted line when it is logged).
func TestN1MonitoringOffStoresNothing(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	on, off := ids.Sandbox(), ids.Sandbox()
	d.add(on, "n1", true)
	d.add(off, "n1", false)
	n.answer("n1", statsOf(on, off))
	log, logs := newLogBuffer()
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, log))

	waitFor(t, "the sample of the monitored sandbox", func() bool { _, ok := d.sample(on); return ok })
	time.Sleep(2 * pollInterval) // another round or two
	if _, ok := d.sample(off); ok {
		t.Fatal("a sample of a sandbox with monitoring off was stored")
	}
	if got := d.storedIDs(); !slices.Equal(got, []string{on}) {
		t.Fatalf("stored %v, want only %s", got, on)
	}
	// Not even offered to the write: the database never sees it.
	d.mu.Lock()
	_, offered := d.received[off]
	d.mu.Unlock()
	if offered {
		t.Fatal("the sample of a sandbox with monitoring off was handed to the write")
	}
	if strings.Contains(logs.String(), "planted-secret") {
		t.Fatalf("a command line is in the log:\n%s", logs.String())
	}

	// Control: the same search finds the line when something does log it.
	control, controlLogs := newLogBuffer()
	control.Info("control", "command", plantedCommand)
	if !strings.Contains(controlLogs.String(), "planted-secret") {
		t.Fatal("the search does not find a planted line")
	}
}

// TestN1UnreadableFlagStoresNothing: when the flag cannot be read, no sample is
// stored (it would be one of a sandbox that may have monitoring off).
func TestN1UnreadableFlagStoresNothing(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	id := ids.Sandbox()
	d.add(id, "n1", true)
	n.answer("n1", statsOf(id))
	log, logs := newLogBuffer()
	store := &fakeStore{d: d, monitoredErr: errors.New("connection reset; password=hunter2 " + plantedCommand)}
	run(t, pollerFor(t, store, n, []string{"n1"}, log))

	waitFor(t, "a poll", func() bool { return n.callCount("n1") >= 2 })
	if d.storeCalls() != 0 || len(d.storedIDs()) != 0 {
		t.Fatal("a sample was stored without the flag")
	}
	// The error's text is in no log, only its kind.
	if s := logs.String(); strings.Contains(s, "hunter2") || strings.Contains(s, "planted-secret") {
		t.Fatalf("the text of an error is in the log:\n%s", s)
	}
}

// TestN2SamplesOfTheAnswerAreChecked: a node reports any id, an id twice, bad
// times and broken text; only what belongs to a monitored sandbox of the node is
// stored, once, cleaned.
func TestN2SamplesOfTheAnswerAreChecked(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	mine, foreign, other, deleted, twice, brokenText := ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox(), ids.Sandbox()
	d.add(mine, "n1", true)
	d.add(other, "n2", true) // on another node: n1 may not report it
	d.add(twice, "n1", true)
	d.add(brokenText, "n1", true)
	d.add(deleted, "n1", true)
	d.mu.Lock()
	r := d.rows[deleted]
	r.deleted = true
	d.rows[deleted] = r
	d.mu.Unlock()

	resp := statsOf(mine, foreign, other, deleted, twice, twice, brokenText, "not-an-id", "")
	old, newer := resp.Samples[4], resp.Samples[5]
	old.SampledAtUnixMs = time.Now().Add(-time.Minute).UnixMilli()
	old.CpuPercent = 11
	newer.CpuPercent = 22
	bt := resp.Samples[6]
	bt.CpuPercent = math.NaN()
	bt.Processes[0].Command = "a\x00b\xff" + strings.Repeat("é", 500)
	bt.Processes[0].CpuPercent = math.Inf(1)
	n.answer("n1", resp)
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, nil))

	waitFor(t, "stored samples", func() bool { return len(d.storedIDs()) >= 3 })
	want := []string{brokenText, mine, twice}
	slices.Sort(want)
	if got := d.storedIDs(); !slices.Equal(got, want) {
		t.Fatalf("stored %v, want %v", got, want)
	}
	if s, _ := d.sample(twice); s.CPUPercent != 22 {
		t.Fatalf("the older sample of a sandbox won: cpu %v", s.CPUPercent)
	}
	s, _ := d.sample(brokenText)
	if s.CPUPercent != 0 || s.Processes[0].CPUPercent != 0 || strings.ContainsRune(s.Processes[0].Command, 0) ||
		len([]rune(s.Processes[0].Command)) != procsample.StoredCommandChars {
		t.Fatalf("the sample was not cleaned: %+v", s)
	}
}

// TestN2TenThousandSamplesAreCapped: an answer is read for at most 5000
// samples, and 10000 processes in one cost the 12.
func TestN2TenThousandSamplesAreCapped(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	var resp nodev1.SandboxStatsResponse
	var first []string
	for i := range 10000 {
		id := ids.Sandbox()
		d.add(id, "n1", true)
		if i < 5000 {
			first = append(first, id)
		}
		resp.Samples = append(resp.Samples, statsOf(id).Samples[0])
	}
	n.answer("n1", &resp)
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, nil))
	waitFor(t, "the samples", func() bool { return len(d.storedIDs()) > 0 })
	if got := len(d.storedIDs()); got != 5000 {
		t.Fatalf("stored %d samples of 10000, want the first 5000", got)
	}
	for _, id := range first[:10] {
		if _, ok := d.sample(id); !ok {
			t.Fatalf("a sample of the first 5000 is missing")
		}
	}
}

// TestN4HungNodeDelaysNoOther: one node does not answer; another is polled at
// its time, round after round, and the hung one is never polled twice at once
// (its poll ends at its own deadline, then the next round starts a new one).
func TestN4HungNodeDelaysNoOther(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	a, b := ids.Sandbox(), ids.Sandbox()
	d.add(a, "hung", true)
	d.add(b, "fast", true)
	var running, most atomic.Int64
	n.set("hung", func(ctx context.Context) (*nodev1.SandboxStatsResponse, error) {
		cur := running.Add(1)
		defer running.Add(-1)
		for {
			m := most.Load()
			if cur <= m || most.CompareAndSwap(m, cur) {
				break
			}
		}
		<-ctx.Done() // until the poll's own deadline (two intervals)
		return nil, ctx.Err()
	})
	n.answer("fast", statsOf(b))
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"hung", "fast"}, nil, func(o *procsample.Options) {
		o.StatsTimeout = 10 * time.Second // longer than the poll: only the poll's deadline ends the call
	}))

	waitFor(t, "five rounds of the fast node", func() bool { return n.callCount("fast") >= 5 })
	if got := most.Load(); got != 1 {
		t.Fatalf("the hung node was asked %d times at once, want 1", got)
	}
	if hung, fast := n.callCount("hung"), n.callCount("fast"); hung >= fast {
		t.Fatalf("the hung node was asked %d times and the fast one %d: the hung one held rounds back", hung, fast)
	}
	if _, ok := d.sample(b); !ok {
		t.Fatal("the fast node's sample was not stored")
	}
}

// TestN4StatsTimeoutEndsAHungPoll: the deadline of the call frees the node's
// place for the next round.
func TestN4StatsTimeoutEndsAHungPoll(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	n.set("hung", func(ctx context.Context) (*nodev1.SandboxStatsResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"hung"}, nil, func(o *procsample.Options) {
		o.StatsTimeout = 40 * time.Millisecond
	}))
	waitFor(t, "a second poll after the timeout", func() bool { return n.callCount("hung") >= 2 })
}

// TestN4OldNodeIsLoggedOnce: a node that answers UNIMPLEMENTED is not an error
// worth a line every round.
func TestN4OldNodeIsLoggedOnce(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	n.set("old", func(context.Context) (*nodev1.SandboxStatsResponse, error) {
		return nil, status.Error(codes.Unimplemented, "method SandboxStats not implemented "+plantedCommand)
	})
	log, logs := newLogBuffer()
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"old"}, log))
	waitFor(t, "three polls", func() bool { return n.callCount("old") >= 3 })
	if got := strings.Count(logs.String(), "cannot sample processes"); got != 1 {
		t.Fatalf("logged %d times:\n%s", got, logs.String())
	}
	if strings.Contains(logs.String(), "planted-secret") {
		t.Fatalf("the node's message is in the log:\n%s", logs.String())
	}
}

// TestN5FailuresLogKindsOnly: a dial error, a node error and a store error with
// a secret in their text are logged by kind.
func TestN5FailuresLogKindsOnly(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	id := ids.Sandbox()
	d.add(id, "n1", true)
	n.set("n1", func(context.Context) (*nodev1.SandboxStatsResponse, error) {
		return nil, status.Error(codes.Internal, plantedCommand)
	})
	log, logs := newLogBuffer()
	store := &fakeStore{d: d}
	run(t, pollerFor(t, store, n, []string{"n1", "nodial"}, log, func(o *procsample.Options) {
		o.Dial = func(node string) (procsample.Client, error) {
			if node == "nodial" {
				return nil, errors.New("dial " + plantedCommand)
			}
			return n.dial(node)
		}
	}))
	waitFor(t, "both failures logged", func() bool {
		return strings.Contains(logs.String(), "grpc_Internal") && strings.Contains(logs.String(), "errors.errorString")
	})
	if strings.Contains(logs.String(), "planted-secret") {
		t.Fatalf("a secret is in the log:\n%s", logs.String())
	}
}

// TestBTheDatabaseIsUsedByFourCallsAtMost: with 100 nodes polled in one round
// and a database that holds every call, never more than four calls run at once,
// and the nodes that got past the claim go on while others wait.
func TestBTheDatabaseIsUsedByFourCallsAtMost(t *testing.T) {
	const nodeCount = 100
	d, n := newFakeDB(), newFakeNodes()
	var nodeIDs []string
	for i := range nodeCount {
		node := fmt.Sprintf("node-%03d", i)
		nodeIDs = append(nodeIDs, node)
		id := ids.Sandbox()
		d.add(id, node, true)
		n.answer(node, statsOf(id))
	}
	var (
		inFlight, most atomic.Int64
		gate           = make(chan struct{})
		holders        atomic.Int64
	)
	store := &fakeStore{d: d, before: func(ctx context.Context, kind, _ string) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := most.Load()
			if cur <= m || most.CompareAndSwap(m, cur) {
				break
			}
		}
		// The first three writes hold their connection until the gate opens.
		if kind == "store" && holders.Add(1) <= 3 {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}}
	var once sync.Once
	openGate := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(openGate)
	run(t, pollerFor(t, store, n, nodeIDs, nil, func(o *procsample.Options) {
		o.Interval = 2 * time.Second // offsets spread over 2 s; every node is polled once
		o.DBTimeout = 30 * time.Second
	}))

	// Three connections are held; the 97 others are served by the fourth.
	waitFor(t, "97 nodes stored while three writes are held", func() bool { return len(d.storedIDs()) >= nodeCount-3 })
	if got := most.Load(); got > 4 {
		t.Fatalf("%d database calls at once, want at most 4", got)
	}
	openGate()
	waitFor(t, "every node stored", func() bool { return len(d.storedIDs()) == nodeCount })
	if got := most.Load(); got > 4 {
		t.Fatalf("%d database calls at once, want at most 4", got)
	}
}

// TestBAllFourSlotsHeld: with four calls held, the rest wait for a slot instead
// of opening connections, and run when one is released.
func TestBAllFourSlotsHeld(t *testing.T) {
	const nodeCount = 20
	d, n := newFakeDB(), newFakeNodes()
	var nodeIDs []string
	for i := range nodeCount {
		node := fmt.Sprintf("node-%02d", i)
		nodeIDs = append(nodeIDs, node)
		id := ids.Sandbox()
		d.add(id, node, true)
		n.answer(node, statsOf(id))
	}
	var (
		inFlight, most, held atomic.Int64
		gate                 = make(chan struct{})
	)
	store := &fakeStore{d: d, before: func(ctx context.Context, kind, _ string) {
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := most.Load()
			if cur <= m || most.CompareAndSwap(m, cur) {
				break
			}
		}
		if kind == "claim" && held.Add(1) <= 4 {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
	}}
	var once sync.Once
	openGate := func() { once.Do(func() { close(gate) }) }
	t.Cleanup(openGate)
	run(t, pollerFor(t, store, n, nodeIDs, nil, func(o *procsample.Options) {
		o.Interval = 2 * time.Second
		o.DBTimeout = 30 * time.Second
	}))
	waitFor(t, "four held calls", func() bool { return inFlight.Load() == 4 })
	time.Sleep(300 * time.Millisecond)
	if got := inFlight.Load(); got != 4 {
		t.Fatalf("%d calls in flight with all four slots held", got)
	}
	openGate()
	waitFor(t, "every node stored", func() bool { return len(d.storedIDs()) == nodeCount })
	if got := most.Load(); got > 4 {
		t.Fatalf("%d database calls at once, want at most 4", got)
	}
}

// TestTwoServersPollANodeOncePerRound: two role processes (two pollers on one
// database) and one node: both try the claim every round, and the node is asked
// only as often as claims were granted. (That the window itself holds is
// TestClaimProcessPoll's job on a real database.)
func TestTwoServersPollANodeOncePerRound(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	id := ids.Sandbox()
	d.add(id, "n1", true)
	n.answer("n1", statsOf(id))
	a, b := &fakeStore{d: d}, &fakeStore{d: d}
	run(t, pollerFor(t, a, n, []string{"n1"}, nil))
	run(t, pollerFor(t, b, n, []string{"n1"}, nil))

	waitFor(t, "four polls", func() bool { return n.callCount("n1") >= 4 })
	waitFor(t, "both servers to have tried", func() bool { return a.tried.Load() >= 2 && b.tried.Load() >= 2 })
	granted, calls := a.granted.Load()+b.granted.Load(), n.callCount("n1")
	if calls > granted {
		t.Fatalf("the node was asked %d times with %d claims granted: a server polled without the claim", calls, granted)
	}
	if tried := a.tried.Load() + b.tried.Load(); granted >= tried {
		t.Fatalf("%d of %d claims were granted: the claim refused nobody", granted, tried)
	}
}

// TestAServerTakesOverAfterTheWindow: the server that holds the claim stalls in
// its poll (the claim moves on); the other polls the node in the next window and
// is not held up by the first.
func TestAServerTakesOverAfterTheWindow(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	id := ids.Sandbox()
	d.add(id, "n1", true)
	var first atomic.Bool
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	n.set("n1", func(ctx context.Context) (*nodev1.SandboxStatsResponse, error) {
		if first.CompareAndSwap(false, true) {
			select { // the first poll hangs
			case <-release:
			case <-ctx.Done():
			}
			return nil, ctx.Err()
		}
		return statsOf(id), nil
	})
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, nil, func(o *procsample.Options) { o.StatsTimeout = time.Minute }))
	waitFor(t, "the first poll to hang", func() bool { return n.callCount("n1") == 1 })
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, nil))
	waitFor(t, "the second server's sample", func() bool { _, ok := d.sample(id); return ok })
}

// TestOptionsAreChecked: a poller needs its parts, and Run is called once.
func TestOptionsAreChecked(t *testing.T) {
	if _, err := procsample.New(procsample.Options{}); err == nil {
		t.Fatal("a poller without parts was built")
	}
	d, n := newFakeDB(), newFakeNodes()
	p := pollerFor(t, &fakeStore{d: d}, n, nil, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := p.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if err := p.Run(t.Context()); err == nil {
		t.Fatal("a second Run was accepted")
	}
}

// TestSamplesWithoutAUsableTimeAreLoggedOnce: a sample with no time or one older
// than what is kept is dropped, and one line says how many and for which node,
// once in a while, with nothing of the sample.
func TestSamplesWithoutAUsableTimeAreLoggedOnce(t *testing.T) {
	d, n := newFakeDB(), newFakeNodes()
	unset, old, good := ids.Sandbox(), ids.Sandbox(), ids.Sandbox()
	for _, id := range []string{unset, old, good} {
		d.add(id, "n1", true)
	}
	resp := statsOf(unset, old, good)
	resp.Samples[0].SampledAtUnixMs = 0
	resp.Samples[1].SampledAtUnixMs = time.Now().Add(-8 * 24 * time.Hour).UnixMilli()
	n.answer("n1", resp)
	log, logs := newLogBuffer()
	run(t, pollerFor(t, &fakeStore{d: d}, n, []string{"n1"}, log))

	waitFor(t, "three polls", func() bool { return n.callCount("n1") >= 3 })
	if got := d.storedIDs(); !slices.Equal(got, []string{good}) {
		t.Fatalf("stored %v, want only %s", got, good)
	}
	s := logs.String()
	if got := strings.Count(s, "without a usable time"); got != 1 || !strings.Contains(s, "samples=2") || !strings.Contains(s, "node_id=n1") {
		t.Fatalf("want one line with the count and the node:\n%s", s)
	}
	if strings.Contains(s, "planted-secret") || strings.Contains(s, unset) {
		t.Fatalf("the line names a sample:\n%s", s)
	}
}
