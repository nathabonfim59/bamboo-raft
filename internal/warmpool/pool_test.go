package warmpool

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// poolFakeStore is an in-memory Store with the semantics the pool relies on:
// the target check and the insert are atomic, a row is claimed by its token,
// and a node's reservation moves with the row.
type poolFakeStore struct {
	mu       sync.Mutex
	rows     map[string]*db.PoolVM
	reserved map[string]db.Resources // per node
	order    []string
	image    map[string]string // node default image
	// renewErr, when set, is what every RenewPoolLease answers (a database
	// outage, or db.ErrConflict for a lost lease).
	renewErr error
}

func newPoolFakeStore() *poolFakeStore {
	return &poolFakeStore{rows: map[string]*db.PoolVM{}, reserved: map[string]db.Resources{}, image: map[string]string{}}
}

func (s *poolFakeStore) InsertPoolVM(_ context.Context, p db.InsertPoolVMParams) (db.PoolVM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.rows {
		if r.MachineType == p.MachineType && (r.State == db.PoolCreating || r.State == db.PoolReady) {
			n++
		}
	}
	if n >= p.Target {
		return db.PoolVM{}, db.ErrPoolFull
	}
	token := p.Token
	until := time.Now().Add(p.Lease)
	row := &db.PoolVM{
		ID: p.ID, NodeID: p.NodeID, MachineType: p.MachineType, State: db.PoolCreating,
		MachineID: "0123456789abcdef0123456789abcdef", Reserved: p.Reserve, Agents: p.Agents,
		CreatedAt: time.Now(), LeaseToken: &token, LeaseUntil: &until,
	}
	s.rows[p.ID] = row
	s.order = append(s.order, p.ID)
	r := s.reserved[p.NodeID]
	r.VCPUs += p.Reserve.VCPUs
	s.reserved[p.NodeID] = r
	return *row, nil
}

func (s *poolFakeStore) held(id string, token uuid.UUID) (*db.PoolVM, bool) {
	r, ok := s.rows[id]
	if !ok || r.LeaseToken == nil || *r.LeaseToken != token {
		return nil, false
	}
	return r, true
}

func (s *poolFakeStore) RenewPoolLease(_ context.Context, id string, token uuid.UUID, lease time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.renewErr != nil {
		return s.renewErr
	}
	r, ok := s.held(id, token)
	if !ok {
		return db.ErrConflict
	}
	r.LeaseUntil = new(time.Now().Add(lease))
	return nil
}

func (s *poolFakeStore) MarkPoolVMReady(_ context.Context, id string, token uuid.UUID, image string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.held(id, token)
	if !ok || r.State != db.PoolCreating {
		return db.ErrConflict
	}
	r.State, r.Image, r.ReadyAt, r.LeaseToken, r.LeaseUntil = db.PoolReady, image, new(time.Now()), nil, nil
	return nil
}

func (s *poolFakeStore) MarkPoolVMDeleting(_ context.Context, id string, token uuid.UUID, lease time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.held(id, token)
	if !ok {
		return db.ErrConflict
	}
	r.State, r.LeaseUntil = db.PoolDeleting, new(time.Now().Add(lease))
	return nil
}

func (s *poolFakeStore) MarkPoolVMReleased(_ context.Context, id string, token uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.held(id, token); ok {
		r.LeaseToken, r.LeaseUntil = nil, nil
	}
	return nil
}

func (s *poolFakeStore) DropPoolVM(_ context.Context, id string, token uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.held(id, token)
	if !ok {
		return db.ErrConflict
	}
	res := s.reserved[r.NodeID]
	res.VCPUs -= r.Reserved.VCPUs
	s.reserved[r.NodeID] = res
	delete(s.rows, id)
	return nil
}

func (s *poolFakeStore) ClaimPoolWork(_ context.Context, p db.ClaimPoolWorkParams) ([]db.PoolVM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.PoolVM
	now := time.Now()
	expired := func(r *db.PoolVM) bool { return r.LeaseUntil == nil || r.LeaseUntil.Before(now) }
	for _, id := range s.order {
		r, ok := s.rows[id]
		if !ok {
			continue
		}
		claim := false
		switch r.State {
		case db.PoolCreating, db.PoolDeleting:
			claim = expired(r)
		case db.PoolReady:
			if now.Sub(*r.ReadyAt) > p.MaxAge || (s.image[r.NodeID] != "" && r.Image != s.image[r.NodeID]) || r.Agents != p.Agents {
				r.State = db.PoolDeleting
				claim = true
			}
		}
		if claim {
			token := p.Token
			r.LeaseToken, r.LeaseUntil = &token, new(now.Add(p.Lease))
			out = append(out, *r)
		}
	}
	return out, nil
}

func (s *poolFakeStore) TrimPoolVMs(_ context.Context, machineType string, target int, _ time.Duration, token uuid.UUID, lease time.Duration) ([]db.PoolVM, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	have := 0
	for _, r := range s.rows {
		if r.MachineType == machineType && (r.State == db.PoolCreating || r.State == db.PoolReady) {
			have++
		}
	}
	var out []db.PoolVM
	for _, id := range s.order {
		r, ok := s.rows[id]
		if have <= target {
			break
		}
		if ok && r.MachineType == machineType && r.State == db.PoolReady {
			r.State, r.LeaseToken, r.LeaseUntil = db.PoolDeleting, &token, new(time.Now().Add(lease))
			out = append(out, *r)
			have--
		}
	}
	return out, nil
}

// SweepTakenPoolVMs drops every taken row: the fake has no sandboxes, so
// none of them boots.
func (s *poolFakeStore) SweepTakenPoolVMs(context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for id, r := range s.rows {
		if r.State == db.PoolTaken {
			delete(s.rows, id)
			n++
		}
	}
	return n, nil
}

func (s *poolFakeStore) PoolCounts(context.Context, time.Duration) ([]db.PoolCount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	type key struct{ node, typ string }
	m := map[key]*db.PoolCount{}
	for _, r := range s.rows {
		if r.State != db.PoolCreating && r.State != db.PoolReady {
			continue
		}
		c := m[key{r.NodeID, r.MachineType}]
		if c == nil {
			c = &db.PoolCount{NodeID: r.NodeID, MachineType: r.MachineType}
			m[key{r.NodeID, r.MachineType}] = c
		}
		if r.State == db.PoolCreating {
			c.Creating++
		} else {
			c.Ready++
		}
	}
	var out []db.PoolCount
	for _, c := range m {
		out = append(out, *c)
	}
	return out, nil
}

func (s *poolFakeStore) states() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]string{}
	for id, r := range s.rows {
		out[id] = r.State
	}
	return out
}

func (s *poolFakeStore) count(state string) int {
	n := 0
	for _, st := range s.states() {
		if st == state {
			n++
		}
	}
	return n
}

// poolFakePlacer returns the same candidates every time. Rounds that run at
// once call Place concurrently, so calls is atomic.
type poolFakePlacer struct {
	cands []scheduler.Candidate
	err   error
	calls atomic.Int64
}

func (p *poolFakePlacer) Place(context.Context, scheduler.PlaceRequest) ([]scheduler.Candidate, error) {
	p.calls.Add(1)
	return slices.Clone(p.cands), p.err
}

func poolCandidate(id string, assign bool) scheduler.Candidate {
	total := db.Resources{VCPUs: 64, MemoryMiB: 256 << 10, DiskGiB: 1024}
	return scheduler.Candidate{
		Node: db.Node{ID: id, Total: total},
		Info: &nodev1.InfoResponse{NodeId: id, Assign: assign, Environment: true},
	}
}

// poolRecorder wraps a client and records CreateVM and DeleteVM requests.
type poolRecorder struct {
	nodev1.NodeClient
	mu      sync.Mutex
	creates []*nodev1.CreateVMRequest
	deletes []string
	failNew bool
	// execs records every Exec request. exec scripts them: it answers the
	// exit code of a command, or an error for the stream, or blocks until the
	// context ends when it returns hang. Nil: every command exits 0.
	execs []*nodev1.ExecRequest
	// execEOF makes a command start and its stream end without an exit.
	execEOF bool
	exec    func(*nodev1.ExecRequest) (code int32, hang bool, err error)
}

// Exec answers from the script (see [poolRecorder].exec); it never touches
// the wrapped client, whose shell would not have bbraft-agents.
func (r *poolRecorder) Exec(ctx context.Context, in *nodev1.ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	r.mu.Lock()
	r.execs = append(r.execs, in)
	script, eof := r.exec, r.execEOF
	r.mu.Unlock()
	if eof {
		return &poolExecStream{ctx: ctx, events: []*nodev1.ExecEvent{
			{Event: &nodev1.ExecEvent_Started_{Started: &nodev1.ExecEvent_Started{Pid: 1}}},
		}}, nil
	}
	var code int32
	if script != nil {
		var hang bool
		var err error
		code, hang, err = script(in)
		if err != nil {
			return nil, err
		}
		if hang {
			return &poolExecStream{ctx: ctx, hang: true}, nil
		}
	}
	return &poolExecStream{ctx: ctx, events: []*nodev1.ExecEvent{
		{Event: &nodev1.ExecEvent_Started_{Started: &nodev1.ExecEvent_Started{Pid: 1}}},
		{Event: &nodev1.ExecEvent_Stdout{Stdout: []byte("noise")}},
		{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: &code}}},
	}}, nil
}

// poolExecStream is a canned Exec stream.
type poolExecStream struct {
	grpc.ClientStream
	ctx    context.Context
	events []*nodev1.ExecEvent
	hang   bool
}

func (s *poolExecStream) Recv() (*nodev1.ExecEvent, error) {
	if s.hang {
		<-s.ctx.Done()
		return nil, s.ctx.Err()
	}
	if len(s.events) == 0 {
		return nil, io.EOF
	}
	ev := s.events[0]
	s.events = s.events[1:]
	return ev, nil
}

// execCommands lists the commands of the recorded Execs.
func (r *poolRecorder) execCommands() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, e := range r.execs {
		out = append(out, e.GetCommand())
	}
	return out
}

func (r *poolRecorder) CreateVM(ctx context.Context, in *nodev1.CreateVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	r.mu.Lock()
	r.creates = append(r.creates, in)
	fail := r.failNew
	r.mu.Unlock()
	if fail {
		return nil, errors.New("boot failed")
	}
	return r.NodeClient.CreateVM(ctx, in, opts...)
}

func (r *poolRecorder) DeleteVM(ctx context.Context, in *nodev1.DeleteVMRequest, opts ...grpc.CallOption) (*nodev1.DeleteVMResponse, error) {
	r.mu.Lock()
	r.deletes = append(r.deletes, in.GetSandboxId())
	r.mu.Unlock()
	return r.NodeClient.DeleteVM(ctx, in, opts...)
}

// poolFakeNode serves a nodefake over an in-memory connection.
func poolFakeNode(t *testing.T, id string) (*nodefake.Node, *poolRecorder) {
	t.Helper()
	fake := nodefake.New(id, t.TempDir())
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	fake.Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///"+id,
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return fake, &poolRecorder{NodeClient: nodev1.NewNodeClient(conn)}
}

type poolRig struct {
	opts  Options
	store *poolFakeStore
	place *poolFakePlacer
	nodes map[string]*poolRecorder
	fakes map[string]*nodefake.Node
	pool  *Pool
}

func newPoolRig(t *testing.T, size map[string]int, nodeIDs ...string) *poolRig {
	t.Helper()
	return newPoolRigOpts(t, size, nil, nodeIDs...)
}

// newPoolRigOpts is newPoolRig with mod applied to the pool's options.
func newPoolRigOpts(t *testing.T, size map[string]int, mod func(*Options), nodeIDs ...string) *poolRig {
	t.Helper()
	r := &poolRig{store: newPoolFakeStore(), place: &poolFakePlacer{}, nodes: map[string]*poolRecorder{}, fakes: map[string]*nodefake.Node{}}
	for _, id := range nodeIDs {
		r.fakes[id], r.nodes[id] = poolFakeNode(t, id)
		r.place.cands = append(r.place.cands, poolCandidate(id, true))
		r.store.image[id] = nodefake.Image
	}
	var err error
	opts := Options{
		Store: r.store, Placer: r.place, Logger: slog.New(slog.DiscardHandler), Size: size,
		Dial: func(id string) (nodev1.NodeClient, io.Closer, error) {
			c, ok := r.nodes[id]
			if !ok {
				return nil, nil, errors.New("no such node")
			}
			return c, io.NopCloser(nil), nil
		},
		CreateTimeout: 10 * time.Second,
	}
	if mod != nil {
		mod(&opts)
	}
	r.opts = opts
	r.pool, err = New(opts)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *poolRig) totalCreates() int {
	n := 0
	for _, c := range r.nodes {
		c.mu.Lock()
		n += len(c.creates)
		c.mu.Unlock()
	}
	return n
}

func TestPoolFillArithmetic(t *testing.T) {
	for _, tt := range []struct {
		name  string
		size  map[string]int
		nodes []string
		runs  int
		ready int
	}{
		{name: "size zero creates nothing", size: map[string]int{"default": 0}, nodes: []string{"n1"}, runs: 2, ready: 0},
		{name: "no sizes at all", size: nil, nodes: []string{"n1"}, runs: 1, ready: 0},
		{name: "fills to the target", size: map[string]int{"default": 3}, nodes: []string{"n1"}, runs: 1, ready: 3},
		{name: "and no further", size: map[string]int{"default": 3}, nodes: []string{"n1"}, runs: 4, ready: 3},
		{name: "two types", size: map[string]int{"default": 2, "small": 1}, nodes: []string{"n1", "n2"}, runs: 2, ready: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newPoolRig(t, tt.size, tt.nodes...)
			for range tt.runs {
				r.pool.RunOnce(t.Context())
			}
			if got := r.store.count(db.PoolReady); got != tt.ready {
				t.Fatalf("ready rows = %d, want %d (%v)", got, tt.ready, r.store.states())
			}
			if got := r.totalCreates(); got != tt.ready {
				t.Fatalf("CreateVM calls = %d, want %d", got, tt.ready)
			}
		})
	}
}

func TestPoolCreateRequest(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 1}, "n1")
	r.pool.RunOnce(t.Context())
	c := r.nodes["n1"]
	if len(c.creates) != 1 {
		t.Fatalf("CreateVM calls = %d, want 1", len(c.creates))
	}
	req := c.creates[0]
	if !req.GetPool() || !req.GetHoldIngress() || req.GetHostname() != "" || req.GetImage() != "" {
		t.Fatalf("request = %v, want pool and hold_ingress, no hostname, no image", req)
	}
	if req.GetMachineId() == "" || req.GetResources().GetVcpus() != 4 {
		t.Fatalf("request = %v, want a machine id and the default size", req)
	}
	for id, st := range r.store.states() {
		if id != req.GetSandboxId() || st != db.PoolReady {
			t.Fatalf("row %s is %s, want %s ready", id, st, req.GetSandboxId())
		}
	}
}

func TestPoolSpreadsOverNodes(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 4}, "n1", "n2")
	r.pool.RunOnce(t.Context())
	for id, c := range r.nodes {
		if len(c.creates) != 2 {
			t.Fatalf("node %s got %d pool VMs, want 2", id, len(c.creates))
		}
	}
}

func TestPoolNodeWithoutAssignGetsNone(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 2}, "n1", "n2")
	r.place.cands[0] = poolCandidate("n1", false)
	r.pool.RunOnce(t.Context())
	if got := len(r.nodes["n1"].creates); got != 0 {
		t.Fatalf("node without assign got %d CreateVM calls", got)
	}
	if got := len(r.nodes["n2"].creates); got != 2 {
		t.Fatalf("node with assign got %d CreateVM calls, want 2", got)
	}
}

func TestPoolNoNodeNoRows(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 2}, "n1")
	r.place.err = scheduler.ErrNoCapacity
	r.place.cands = nil
	r.pool.RunOnce(t.Context())
	if n := len(r.store.states()); n != 0 {
		t.Fatalf("rows = %d, want none when no node fits", n)
	}
}

func TestPoolFailedCreateDeletesAndDrops(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 1}, "n1")
	r.nodes["n1"].failNew = true
	r.pool.RunOnce(t.Context())
	if n := len(r.store.states()); n != 0 {
		t.Fatalf("rows = %v, want the failed one dropped", r.store.states())
	}
	if len(r.nodes["n1"].deletes) != 1 {
		t.Fatalf("DeleteVM calls = %v, want one", r.nodes["n1"].deletes)
	}
	if got := r.store.reserved["n1"].VCPUs; got != 0 {
		t.Fatalf("reserved vCPUs = %d after a failed create, want 0", got)
	}
}

func TestPoolReplacesStale(t *testing.T) {
	for _, tt := range []struct {
		name  string
		stale func(r *poolRig, id string)
	}{
		{"image differs from the node default", func(r *poolRig, id string) { r.store.image["n1"] = "other-image" }},
		{"older than max age", func(r *poolRig, id string) {
			r.store.rows[id].ReadyAt = new(time.Now().Add(-48 * time.Hour))
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newPoolRig(t, map[string]int{"default": 1}, "n1")
			r.pool.RunOnce(t.Context())
			var old string
			for id := range r.store.states() {
				old = id
			}
			tt.stale(r, old)
			r.pool.RunOnce(t.Context()) // deletes the stale VM and fills the gap
			if _, there := r.store.states()[old]; there {
				t.Fatalf("stale row %s is still there", old)
			}
			if !slices.Contains(r.nodes["n1"].deletes, old) {
				t.Fatalf("DeleteVM calls = %v, want %s", r.nodes["n1"].deletes, old)
			}
			if _, err := r.nodes["n1"].GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: old}); err == nil {
				t.Fatal("the stale VM still exists on the node")
			}
			if got := r.store.count(db.PoolReady); got != 1 {
				t.Fatalf("ready rows = %d, want the replacement", got)
			}
		})
	}
}

func TestPoolRecoversCreatingRow(t *testing.T) {
	for _, tt := range []struct {
		name     string
		boot     bool // the VM exists on the node
		wantRows string
	}{
		{"VM booted before the crash", true, db.PoolReady},
		{"VM never created", false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := newPoolRig(t, map[string]int{"default": 1}, "n1")
			// A filler inserted the row and died: an expired lease.
			token := uuid.NewV7()
			row, err := r.store.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
				ID: "bx_crashed00", NodeID: "n1", MachineType: "default", Target: 1, Token: token, Lease: time.Hour,
				Reserve: db.Resources{VCPUs: 4},
			})
			if err != nil {
				t.Fatal(err)
			}
			if tt.boot {
				if _, err := r.nodes["n1"].CreateVM(t.Context(), &nodev1.CreateVMRequest{
					SandboxId: row.ID, Resources: &nodev1.Resources{Vcpus: 4, MemoryMib: 1024, DiskGib: 10}, Pool: true, HoldIngress: true,
				}); err != nil {
					t.Fatal(err)
				}
			}
			r.nodes["n1"].creates = nil
			r.store.rows[row.ID].LeaseUntil = new(time.Now().Add(-time.Second))

			r.pool.RunOnce(t.Context())
			st, there := r.store.states()[row.ID]
			if tt.wantRows == "" && there {
				t.Fatalf("row is %s, want it dropped", st)
			}
			if tt.wantRows != "" && st != tt.wantRows {
				t.Fatalf("row is %q, want %q", st, tt.wantRows)
			}
			// Every reservation belongs to a live row (the dropped one is released;
			// the round may have refilled the gap).
			if got, want := r.store.reserved["n1"].VCPUs, uint32(4*len(r.store.states())); got != want {
				t.Fatalf("reserved vCPUs = %d, want %d for %d rows", got, want, len(r.store.states()))
			}
		})
	}
}

func TestPoolDeletingRowsAreRetried(t *testing.T) {
	r := newPoolRig(t, map[string]int{}, "n1")
	token := uuid.NewV7()
	row, err := r.store.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
		ID: "bx_deleting0", NodeID: "n1", MachineType: "default", Target: 1, Token: token, Lease: time.Hour,
		Reserve: db.Resources{VCPUs: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.store.rows[row.ID].State, r.store.rows[row.ID].LeaseToken, r.store.rows[row.ID].LeaseUntil = db.PoolDeleting, nil, nil
	delete(r.nodes, "n1") // node unreachable: DeleteVM cannot be sent
	r.pool.RunOnce(t.Context())
	if r.store.states()[row.ID] != db.PoolDeleting {
		t.Fatalf("row is %q after a failed delete, want it kept deleting", r.store.states()[row.ID])
	}
	_, rec := poolFakeNode(t, "n1")
	r.nodes["n1"] = rec
	r.pool.RunOnce(t.Context())
	if _, there := r.store.states()[row.ID]; there {
		t.Fatal("the deleting row was not dropped once the node answered")
	}
}

func TestPoolTrimsAboveTarget(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 3}, "n1")
	r.pool.RunOnce(t.Context())
	r.pool.size = map[string]int{"default": 1}
	r.pool.RunOnce(t.Context())
	if got := r.store.count(db.PoolReady); got != 1 {
		t.Fatalf("ready rows = %d after lowering the size to 1, want 1", got)
	}
	if got := len(r.nodes["n1"].deletes); got != 2 {
		t.Fatalf("DeleteVM calls = %d, want 2", got)
	}
}

func TestPoolConcurrentRoundsNeverExceedTarget(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 3}, "n1", "n2")
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() { r.pool.RunOnce(t.Context()) })
	}
	wg.Wait()
	if got := r.store.count(db.PoolReady) + r.store.count(db.PoolCreating); got != 3 {
		t.Fatalf("rows = %d after concurrent rounds, want exactly the target 3", got)
	}
	if got := r.totalCreates(); got != 3 {
		t.Fatalf("CreateVM calls = %d, want 3", got)
	}
}

func TestPoolNewRefusesBadOptions(t *testing.T) {
	good := Options{Store: newPoolFakeStore(), Placer: &poolFakePlacer{}, Logger: slog.New(slog.DiscardHandler),
		Dial: func(string) (nodev1.NodeClient, io.Closer, error) { return nil, nil, errors.New("x") }}
	for name, mut := range map[string]func(*Options){
		"no store":     func(o *Options) { o.Store = nil },
		"no logger":    func(o *Options) { o.Logger = nil },
		"unknown type": func(o *Options) { o.Size = map[string]int{"huge": 1} },
		"negative":     func(o *Options) { o.Size = map[string]int{"default": -1} },
		"bad percent":  func(o *Options) { o.DiskLowPercent = 101 },
	} {
		t.Run(name, func(t *testing.T) {
			o := good
			mut(&o)
			if _, err := New(o); err == nil {
				t.Fatal("New accepted it")
			}
		})
	}
}

func TestPoolLowDiskNodeIsSkipped(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 1}, "n1", "n2")
	r.pool.diskLowPercent = 10
	// n1 has 60 GiB free of 1024: one more 51 GiB VM would leave it below 10 %.
	r.place.cands[0].Node.Reserved.DiskGiB = 1024 - 60
	r.pool.RunOnce(t.Context())
	if got := len(r.nodes["n1"].creates); got != 0 {
		t.Fatalf("low-disk node got %d pool VMs", got)
	}
	if got := len(r.nodes["n2"].creates); got != 1 {
		t.Fatalf("other node got %d pool VMs, want 1", got)
	}
}

// TestPoolAllSizesZeroDrains: an operator who turns the pool off keeps no VMs
// and no reservations, and the rounds never ask placement for a node.
func TestPoolAllSizesZeroDrains(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 2, "small": 1}, "n1")
	r.pool.RunOnce(t.Context())
	if got := r.store.count(db.PoolReady); got != 3 {
		t.Fatalf("ready rows = %d, want 3", got)
	}
	r.place.calls.Store(0)
	r.pool.size = map[string]int{"default": 0, "small": 0}
	r.pool.RunOnce(t.Context())
	if n := len(r.store.states()); n != 0 {
		t.Fatalf("rows left = %v, want none", r.store.states())
	}
	if got := len(r.nodes["n1"].deletes); got != 3 {
		t.Fatalf("DeleteVM calls = %d, want 3", got)
	}
	if n := r.place.calls.Load(); n != 0 {
		t.Fatalf("placement was asked %d times with every size 0", n)
	}
	if got := r.store.reserved["n1"].VCPUs; got != 0 {
		t.Fatalf("reserved vCPUs = %d, want 0", got)
	}
	r.pool.RunOnce(t.Context()) // nothing left: still nothing to do
	if n := r.place.calls.Load(); n != 0 || r.totalCreates() != 3 {
		t.Fatalf("a later round did work: place %d, creates %d", n, r.totalCreates())
	}
}

// TestPoolTakeSweepsTakenRows: a round sweeps the taken rows the store says no
// longer boot, and never deletes their VMs: they are the sandboxes'.
func TestPoolTakeSweepsTakenRows(t *testing.T) {
	r := newPoolRig(t, map[string]int{"default": 0}, "n1")
	r.store.mu.Lock()
	r.store.rows["bx_taken"] = &db.PoolVM{ID: "bx_taken", NodeID: "n1", MachineType: "default", State: db.PoolTaken, TakenBySandbox: "bx_taken"}
	r.store.order = append(r.store.order, "bx_taken")
	r.store.mu.Unlock()
	r.pool.RunOnce(t.Context())
	if states := r.store.states(); len(states) != 0 {
		t.Fatalf("rows after the round: %v", states)
	}
	if got := len(r.nodes["n1"].deletes); got != 0 {
		t.Fatalf("DeleteVM calls = %d, want 0", got)
	}
}
