package procsample

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestOffsetSpreadsNodesOverTheInterval: every node has its own place in the
// interval, the same in every server, so 100 nodes are not asked on the tick.
func TestOffsetSpreadsNodesOverTheInterval(t *testing.T) {
	newPoller := func() *Poller {
		p, err := New(Options{
			Nodes: func(context.Context) ([]string, error) { return nil, nil },
			Dial:  func(string) (Client, error) { return nil, nil },
			Store: nilStore{},
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a, b := newPoller(), newPoller()
	buckets := map[int]int{}
	for i := range 100 {
		node := fmt.Sprintf("node-%03d", i)
		off := a.offset(node)
		if off < 0 || off >= DefaultInterval {
			t.Fatalf("offset of %s is %v, outside the interval", node, off)
		}
		if off != b.offset(node) {
			t.Fatalf("two servers give %s different offsets", node)
		}
		buckets[int(off/(DefaultInterval/10))]++
	}
	// Ten tenths of the interval: none holds more than a quarter of the nodes
	// and at least eight hold one.
	if len(buckets) < 8 {
		t.Fatalf("100 nodes fall into %d tenths of the interval", len(buckets))
	}
	for tenth, n := range buckets {
		if n > 25 {
			t.Fatalf("%d of 100 nodes start in tenth %d", n, tenth)
		}
	}
}

type nilStore struct{}

func (nilStore) ClaimProcessPoll(context.Context, string, time.Duration) (bool, error) {
	return false, nil
}

func (nilStore) MonitoredSandboxes(context.Context, string, []string) (map[string]struct{}, error) {
	return nil, nil
}

func (nilStore) StoreProcessSamples(context.Context, string, []db.ProcessSample) ([]db.ProcessSample, error) {
	return nil, nil
}

// iStore is a store for the internal tests: every claim is granted, the flag is
// a map, and what a write gets is kept.
type iStore struct {
	mu        sync.Mutex
	monitored map[string]struct{}
	written   []db.ProcessSample
}

func (s *iStore) ClaimProcessPoll(context.Context, string, time.Duration) (bool, error) {
	return true, nil
}

func (s *iStore) MonitoredSandboxes(_ context.Context, _ string, idList []string) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	for _, id := range idList {
		if _, ok := s.monitored[id]; ok {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

func (s *iStore) StoreProcessSamples(_ context.Context, _ string, samples []db.ProcessSample) ([]db.ProcessSample, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.written = append(s.written, samples...)
	return samples, nil
}

func (s *iStore) writes() []db.ProcessSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.written)
}

// iClient answers SandboxStats with fn.
type iClient struct {
	fn func(ctx context.Context) (*nodev1.SandboxStatsResponse, error)
}

func (c iClient) SandboxStats(ctx context.Context, _ *nodev1.SandboxStatsRequest, _ ...grpc.CallOption) (*nodev1.SandboxStatsResponse, error) {
	return c.fn(ctx)
}

func (iClient) Close() error { return nil }

// iRun runs the poller until the test ends.
func iRun(t *testing.T, p *Poller) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); _ = p.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
}

// TestNodeWithALateOffsetIsPolledEveryRound: a node whose place in the interval
// is near its end, and whose poll ends after the next tick, is still polled in
// every round. (It counted as busy from the tick on, so the next round skipped
// it: one poll in two.)
func TestNodeWithALateOffsetIsPolledEveryRound(t *testing.T) {
	const interval = 300 * time.Millisecond
	probe, err := New(Options{Nodes: func(context.Context) ([]string, error) { return nil, nil },
		Dial: func(string) (Client, error) { return nil, nil }, Store: nilStore{}, Interval: interval})
	if err != nil {
		t.Fatal(err)
	}
	var node string
	for i := range 10000 {
		if id := fmt.Sprintf("node-%d", i); probe.offset(id) >= interval*85/100 {
			node = id
			break
		}
	}
	if node == "" {
		t.Fatal("no node id with an offset near the end of the interval")
	}
	var calls, running, most atomic.Int64
	p, err := New(Options{
		Nodes: func(context.Context) ([]string, error) { return []string{node}, nil },
		Dial: func(string) (Client, error) {
			return iClient{fn: func(ctx context.Context) (*nodev1.SandboxStatsResponse, error) {
				calls.Add(1)
				cur := running.Add(1)
				defer running.Add(-1)
				for m := most.Load(); cur > m && !most.CompareAndSwap(m, cur); m = most.Load() {
				}
				// The poll ends after the next tick.
				sleep(ctx, interval*40/100)
				return &nodev1.SandboxStatsResponse{}, nil
			}}, nil
		},
		Store: &iStore{}, Interval: interval,
	})
	if err != nil {
		t.Fatal(err)
	}
	iRun(t, p)
	time.Sleep(6*interval + interval/2)
	if got := calls.Load(); got < 5 {
		t.Fatalf("%d polls in 6 rounds, want one per round", got)
	}
	if most.Load() > 1 {
		t.Fatalf("%d polls of one node at once", most.Load())
	}
}

// TestNodeWithAClockAheadIsStillMonitored: a node whose clock is ten minutes
// ahead has its samples stored with the server's time, not refused; the next
// sample is later than the first.
func TestNodeWithAClockAheadIsStillMonitored(t *testing.T) {
	id := ids.Sandbox()
	store := &iStore{monitored: map[string]struct{}{id: {}}}
	p, err := New(Options{
		Nodes: func(context.Context) ([]string, error) { return []string{"n1"}, nil },
		Dial: func(string) (Client, error) {
			return iClient{fn: func(context.Context) (*nodev1.SandboxStatsResponse, error) {
				return &nodev1.SandboxStatsResponse{Samples: []*nodev1.SandboxSample{{
					SandboxId: id, SampledAtUnixMs: time.Now().Add(10 * time.Minute).UnixMilli(), Vcpus: 1,
				}}}, nil
			}}, nil
		},
		Store: store, Interval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	iRun(t, p)
	deadline := time.Now().Add(10 * time.Second)
	for len(store.writes()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := store.writes()
	if len(got) < 2 {
		t.Fatalf("%d samples stored from a node whose clock is ahead", len(got))
	}
	if got[0].SampledAt.After(time.Now()) || !got[1].SampledAt.After(got[0].SampledAt) {
		t.Fatalf("times %v and %v: a time in the future was kept, or the next is not later", got[0].SampledAt, got[1].SampledAt)
	}
}

// TestOffSandboxIsNeverCleaned (N1): the processes of a sample are looked at
// (cleaned) only after the database said the sandbox keeps samples. The test
// counts the calls to the cleaning.
func TestOffSandboxIsNeverCleaned(t *testing.T) {
	on, off := ids.Sandbox(), ids.Sandbox()
	store := &iStore{monitored: map[string]struct{}{on: {}}}
	var cleaned sync.Map
	p, err := New(Options{
		Nodes: func(context.Context) ([]string, error) { return []string{"n1"}, nil },
		Dial: func(string) (Client, error) {
			return iClient{fn: func(context.Context) (*nodev1.SandboxStatsResponse, error) {
				sample := func(id string) *nodev1.SandboxSample {
					return &nodev1.SandboxSample{SandboxId: id, SampledAtUnixMs: time.Now().UnixMilli(),
						Processes: []*nodev1.ProcessInfo{{Pid: 1, Command: "secret"}}}
				}
				return &nodev1.SandboxStatsResponse{Samples: []*nodev1.SandboxSample{sample(on), sample(off)}}, nil
			}}, nil
		},
		Store: store, Interval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	p.clean = func(sample *nodev1.SandboxSample, now time.Time) (db.ProcessSample, bool) {
		cleaned.Store(sample.GetSandboxId(), true)
		return Clean(sample, now)
	}
	iRun(t, p)
	deadline := time.Now().Add(10 * time.Second)
	for len(store.writes()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if _, ok := cleaned.Load(on); !ok {
		t.Fatal("the monitored sandbox was never cleaned: the test proves nothing")
	}
	if _, ok := cleaned.Load(off); ok {
		t.Fatal("the processes of a sandbox with monitoring off were looked at")
	}
}
