package scheduler

// The warm pool in admission (Phase 5, B3): which creates may take a pool VM,
// the take before placement, and the ready pool VMs counted as room when no
// node has any. No PostgreSQL: the store is a fake; the transaction itself is
// tested in internal/db (pool_take_test.go).

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// poolTakeStore answers a create that asks for a pool VM with take (the pool
// VM's sandbox) or takeErr, and any other create as roomStore does. It counts
// the ordinary node listings.
type poolTakeStore struct {
	*roomStore
	take    db.Sandbox
	takeErr error
	listed  int
}

func (s *poolTakeStore) NodesWithCapacity(ctx context.Context, need db.Resources, fresh time.Duration) ([]db.Node, error) {
	s.listed++
	return s.roomStore.NodesWithCapacity(ctx, need, fresh)
}

func (s *poolTakeStore) CreateSandbox(ctx context.Context, p db.CreateSandboxParams) (db.CreateSandboxResult, error) {
	if !p.TakePool {
		return s.roomStore.CreateSandbox(ctx, p)
	}
	s.created = append(s.created, p)
	if s.takeErr != nil {
		return db.CreateSandboxResult{}, s.takeErr
	}
	sbx := s.take
	sbx.OwnerID = p.Owner
	return db.CreateSandboxResult{Sandbox: sbx}, nil
}

// poolTakeRoom is a PoolStore listing fixed nodes with their pool room.
type poolTakeRoom struct {
	nodes []db.Node
	asked int
}

func (r *poolTakeRoom) NodesWithPoolRoom(context.Context, db.Resources, time.Duration) ([]db.Node, error) {
	r.asked++
	return r.nodes, nil
}

// poolTakeScheduler is a scheduler over store whose one node answers info,
// with pool as its PoolStore (nil: the pool is off).
func poolTakeScheduler(t *testing.T, store Store, pool PoolStore, info *nodev1.InfoResponse) *Scheduler {
	t.Helper()
	opts := Options{
		Store: store,
		Dial: func(string) (NodeClient, io.Closer, error) {
			return roomNode{info: info}, io.NopCloser(nil), nil
		},
		Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	if pool != nil {
		opts.Pool, opts.PoolMaxAge = pool, m1fixPoolMaxAge
	}
	s, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var poolTakeNeed = db.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10}

func poolTakeRequest() AdmitRequest {
	return AdmitRequest{ID: "bx_minted", Owner: uuid.NewV7(), MachineType: "default", Reserve: poolTakeNeed}
}

// TestPoolTakeEligibility: only a single create from nothing, without hosted
// ports, may take a pool VM.
func TestPoolTakeEligibility(t *testing.T) {
	gen := uuid.NewV7()
	cases := []struct {
		name string
		edit func(*AdmitRequest)
		want bool
	}{
		{"plain create", func(*AdmitRequest) {}, true},
		{"create from a saved snapshot name", func(r *AdmitRequest) { r.From = "mine" }, false},
		{"node-local saved snapshot", func(r *AdmitRequest) { r.Restore = &db.SnapshotSource{NodeID: "node-a"} }, false},
		{"generation (fork, manifest, saved snapshot)", func(r *AdmitRequest) {
			r.Source = &GenerationSource{ManifestKey: "m", GenerationID: gen}
		}, false},
		{"share code", func(r *AdmitRequest) { r.ShareID = "share" }, false},
		{"hosted ports", func(r *AdmitRequest) { r.HostedPorts = []db.HostedPortSpec{{Port: 80, Public: true}} }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := poolTakeRequest()
			tc.edit(&req)
			if got := poolEligible(req); got != tc.want {
				t.Fatalf("poolEligible = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestPoolTakeCapacityWithPoolRoom: the live offer plus the ready pool VMs'
// room is what a yielding create compares with; no room leaves the offer as
// it is.
func TestPoolTakeCapacityWithPoolRoom(t *testing.T) {
	info := &nodev1.InfoResponse{NodeId: "node-a", Vcpus: 1, MemoryMib: 1024, DiskFreeMib: 5 * 1024}
	cases := []struct {
		name  string
		room  db.Resources
		fits  bool
		short []string
	}{
		{"no room", db.Resources{}, false, []string{"vcpus", "memory", "disk"}},
		{"one pool VM", db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 5}, true, nil},
		{"memory still short", db.Resources{VCPUs: 4, MemoryMiB: 512, DiskGiB: 50}, false, []string{"memory"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			offer := withPoolRoom(info, tc.room)
			if tc.room == (db.Resources{}) && offer != info {
				t.Fatal("no room changed the offer")
			}
			if got := fits(offer, poolTakeNeed); got != tc.fits {
				t.Fatalf("fits = %v, want %v", got, tc.fits)
			}
			var short []string
			for _, s := range capacityShortfalls(offer, poolTakeNeed) {
				short = append(short, s.Resource)
			}
			if len(short) != len(tc.short) {
				t.Fatalf("shortfalls %v, want %v", short, tc.short)
			}
			for i := range short {
				if short[i] != tc.short[i] {
					t.Fatalf("shortfalls %v, want %v", short, tc.short)
				}
			}
			if info.GetVcpus() != 1 || info.GetMemoryMib() != 1024 {
				t.Fatal("the live answer was modified")
			}
		})
	}
}

// TestPoolTakeAdmit: an eligible create asks for a pool VM before any
// placement and answers the sandbox the store made (the pool VM's id); with
// none ready it places as before; an ineligible create, or a scheduler without
// the pool, never asks.
func TestPoolTakeAdmit(t *testing.T) {
	roomy := &nodev1.InfoResponse{NodeId: "node-a", Vcpus: 64, MemoryMib: 1 << 20, DiskFreeMib: 1 << 30}
	cases := []struct {
		name     string
		pool     bool
		edit     func(*AdmitRequest)
		takeErr  error
		wantID   string
		wantCall []bool // TakePool of each CreateSandbox call
		listed   int
	}{
		{"takes", true, nil, nil, "bx_pool", []bool{true}, 0},
		{"none ready: ordinary", true, nil, db.ErrNoPoolVM, "bx_minted", []bool{true, false}, 1},
		{"ineligible: ordinary", true, func(r *AdmitRequest) { r.HostedPorts = []db.HostedPortSpec{{Port: 80, Public: true}} },
			nil, "bx_minted", []bool{false}, 1},
		{"pool off: ordinary", false, nil, nil, "bx_minted", []bool{false}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &poolTakeStore{
				roomStore: &roomStore{nodes: []db.Node{{ID: "node-a"}}},
				take:      db.Sandbox{ID: "bx_pool"},
				takeErr:   tc.takeErr,
			}
			var pool PoolStore
			if tc.pool {
				pool = &poolTakeRoom{}
			}
			s := poolTakeScheduler(t, store, pool, roomy)
			req := poolTakeRequest()
			if tc.edit != nil {
				tc.edit(&req)
			}
			res, err := s.Admit(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if res.Sandbox.ID != tc.wantID {
				t.Fatalf("admitted %q, want %q", res.Sandbox.ID, tc.wantID)
			}
			if len(store.created) != len(tc.wantCall) {
				t.Fatalf("CreateSandbox calls %d, want %d", len(store.created), len(tc.wantCall))
			}
			for i, p := range store.created {
				if p.TakePool != tc.wantCall[i] {
					t.Fatalf("call %d TakePool = %v", i, p.TakePool)
				}
				if p.TakePool && (p.NodeID != "" || p.PoolFresh != s.freshWithin || p.PoolMaxAge != m1fixPoolMaxAge || p.ID != "bx_minted") {
					t.Fatalf("take params: node %q fresh %v max age %v id %q", p.NodeID, p.PoolFresh, p.PoolMaxAge, p.ID)
				}
				if !p.TakePool && (p.NodeID != "node-a" || p.YieldPool) {
					t.Fatalf("ordinary params: node %q yield %v", p.NodeID, p.YieldPool)
				}
			}
			if store.listed != tc.listed {
				t.Fatalf("ordinary node listings %d, want %d", store.listed, tc.listed)
			}
		})
	}
}

// TestPoolTakeAdmitRefusalIsNotRetriedOrdinary: a take refused for another
// reason (quota) answers that refusal; it does not create normally.
func TestPoolTakeAdmitRefusalIsNotRetriedOrdinary(t *testing.T) {
	refused := errors.New("quota")
	store := &poolTakeStore{roomStore: &roomStore{nodes: []db.Node{{ID: "node-a"}}}, takeErr: refused}
	s := poolTakeScheduler(t, store, &poolTakeRoom{}, &nodev1.InfoResponse{NodeId: "node-a", Vcpus: 64, MemoryMib: 1 << 20, DiskFreeMib: 1 << 30})
	if _, err := s.Admit(t.Context(), poolTakeRequest()); !errors.Is(err, refused) {
		t.Fatalf("Admit = %v, want the refusal", err)
	}
	if len(store.created) != 1 {
		t.Fatalf("CreateSandbox calls %d, want 1", len(store.created))
	}
}

// TestPoolTakeYield: with no node that has room, a create places on a node
// whose ready pool VMs would make room and asks the store to yield them; not
// enough pool room is no capacity, as before; a placement that does not ask
// for pool room (the pool's own filler) never counts it.
func TestPoolTakeYield(t *testing.T) {
	// The node counts its pool VMs as used: it offers less than the create needs.
	tight := &nodev1.InfoResponse{NodeId: "node-a", Vcpus: 1, MemoryMib: 1024, DiskFreeMib: 5 * 1024}
	enough := db.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10}
	cases := []struct {
		name      string
		room      db.Resources
		wantErr   error
		wantYield bool
	}{
		{"pool room covers the create", enough, nil, true},
		{"pool room too small", db.Resources{VCPUs: 2, MemoryMiB: 512, DiskGiB: 10}, ErrNoCapacity, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &poolTakeStore{roomStore: &roomStore{}, takeErr: db.ErrNoPoolVM}
			pool := &poolTakeRoom{nodes: []db.Node{{ID: "node-a", PoolReady: tc.room}}}
			s := poolTakeScheduler(t, store, pool, tight)
			res, err := s.Admit(t.Context(), poolTakeRequest())
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Admit = %v, want %v", err, tc.wantErr)
			}
			var yields []bool
			for _, p := range store.created {
				if !p.TakePool {
					yields = append(yields, p.YieldPool)
				}
			}
			if tc.wantYield {
				if len(yields) != 1 || !yields[0] || res.Sandbox.ID != "bx_minted" {
					t.Fatalf("ordinary creates %v, admitted %q", yields, res.Sandbox.ID)
				}
			} else if len(yields) != 0 {
				t.Fatalf("ordinary creates %v, want none", yields)
			}
			if pool.asked != 1 {
				t.Fatalf("pool room asked %d times, want 1", pool.asked)
			}
		})
	}

	t.Run("placement without pool room", func(t *testing.T) {
		pool := &poolTakeRoom{nodes: []db.Node{{ID: "node-a", PoolReady: enough}}}
		s := poolTakeScheduler(t, &poolTakeStore{roomStore: &roomStore{}}, pool, tight)
		if _, err := s.Place(t.Context(), PlaceRequest{Reserve: poolTakeNeed}); !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("Place = %v, want no capacity", err)
		}
		if pool.asked != 0 {
			t.Fatal("a placement without PoolRoom counted pool room")
		}
	})
}

// m1fixPoolMaxAge is the -pool.max-age of the schedulers above.
const m1fixPoolMaxAge = 3 * time.Hour

// TestM1fixPoolNeedsMaxAge: a scheduler with the warm pool and no max age is
// refused (a take must know which ready VMs are too old); without the pool
// none is needed.
func TestM1fixPoolNeedsMaxAge(t *testing.T) {
	for _, tc := range []struct {
		name    string
		pool    PoolStore
		maxAge  time.Duration
		wantErr bool
	}{
		{"pool without max age", &poolTakeRoom{}, 0, true},
		{"pool with a negative max age", &poolTakeRoom{}, -time.Hour, true},
		{"pool with max age", &poolTakeRoom{}, time.Hour, false},
		{"no pool", nil, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(Options{
				Store:      &poolTakeStore{},
				Dial:       func(string) (NodeClient, io.Closer, error) { return nil, nil, errors.New("no dial") },
				Log:        slog.New(slog.NewTextHandler(io.Discard, nil)),
				Pool:       tc.pool,
				PoolMaxAge: tc.maxAge,
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("New = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}
