package server

// Phase 2b at scale: the real api and lifecycle roles, one node hub and four
// nodefake nodes (two dialing plaintext, two dialing TLS) share one PostgreSQL
// schema and one memstore object store. The test saves one snapshot and then
// counts 100 twice from it.
//
// The first batch proves the control plane admits, places, boots and hydrates
// a hundred lazy restores: every /api/v1 answer validates, all of them reach
// ready and hydrated with exactly one sandbox.hydrated event each, a live GET
// reports hydration progress meanwhile, and placement starts on the node that
// wrote the saved snapshot. The second batch proves every one of the hundred
// got the saved snapshot's learned prefetch list: the fake node reports the
// prefetch list first, so each VM's read order must start with the list stored
// at the saved snapshot.
//
// The node hub is wired in this test rather than by Run's nodehub role because
// a server has exactly one node listener (D11): to exercise both dial modes
// against one hub the test listens twice, which is a test's prerogative, while
// Run keeps running the api and lifecycle roles.
//
// The test needs PostgreSQL: it skips unless BBRAFT_TEST_DATABASE_URL names a
// database, like the other server integration tests. It uses the in-memory
// object store, so it needs nothing else.

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

const (
	// scaleNodeA is the node that writes the saved snapshot; scaleNodeB and
	// scaleNodeC dial TLS; scaleNodeD dials plaintext.
	scaleNodeA = "scale-a"
	scaleNodeB = "scale-b"
	scaleNodeC = "scale-c"
	scaleNodeD = "scale-d"
	// scaleSavedName is the saved snapshot both batches restore.
	scaleSavedName = "scale-base"
	// scaleBatch is the create count of each batch.
	scaleBatch = 100
	// scaleHydrate is the fake node's hydration time after READY. It is long
	// enough that GET /sandboxes/{id} has a real window to answer with a
	// hydration object (the test probes for one), and short enough that a
	// hundred restores finish in seconds.
	scaleHydrate = 2 * time.Second
	// scaleReadyBound bounds one batch's boot and hydration. Two lifecycle
	// workers boot a hundred tiny fake restores in a few seconds; the bound is
	// deliberately generous for a loaded CI VM while keeping both batches well
	// under the five minutes the package budgets.
	scaleReadyBound = 2 * time.Minute
	// scaleServerName is the name on the test certificate the TLS nodes trust.
	scaleServerName = "scale-node-link.test"
	// scaleFiles and scaleFileBytes make the source disk bigger than one 4 MiB
	// manifest chunk, so the learned read order has at least two entries and a
	// stored permutation can be told apart from the fake's index order.
	scaleFiles     = 6
	scaleFileBytes = 800 << 10
	// scaleNodeVCPUs, scaleNodeMemoryMiB and scaleNodeDiskGiB give every node
	// room for more than 50 default sandboxes (4 vCPU, 8 GiB, 51 GiB each):
	// each batch spreads 25 per node, and the source sandbox stays on the
	// first, so the two batches need 51 per node at most. Capacity therefore
	// never decides the spread.
	scaleNodeVCPUs     = 256
	scaleNodeMemoryMiB = 512 << 10
	scaleNodeDiskGiB   = 4096
)

// scaleNode is one fake node with its link credentials and dial mode.
type scaleNode struct {
	*nodefake.Node
	token string
	tls   bool
}

// scaleEnv is a running control plane with four fake nodes.
type scaleEnv struct {
	*runEnv
	v1      *compat.Validator
	ca      *tlsHubCA
	tlsAddr string
	nodes   map[string]*scaleNode
	account db.Account
}

// scaleStart runs the api and lifecycle roles over objects, serves one node
// hub on a plaintext and a TLS listener, and prepares four disconnected fake
// nodes.
func scaleStart(t *testing.T, objects objstore.Store) *scaleEnv {
	t.Helper()
	env := newRunEnv(t)
	v1, _ := runTestValidators(t)
	ca := tlsHubNewCA(t)
	certFile, keyFile := ca.serverPair(t, scaleServerName, net.ParseIP("127.0.0.1"))
	tlsLn, err := tlsListener(runTestListen(t), certFile, keyFile)
	if err != nil {
		t.Fatalf("wrap the second node listener in TLS: %v", err)
	}
	e := &scaleEnv{
		runEnv:  env,
		v1:      v1,
		ca:      ca,
		tlsAddr: tlsLn.Addr().String(),
		nodes:   map[string]*scaleNode{},
	}

	var entries []string
	for _, id := range []string{scaleNodeA, scaleNodeB, scaleNodeC, scaleNodeD} {
		token := "scale-token-" + id + "-" + strings.ReplaceAll(t.Name(), "/", "-")
		sum := sha256.Sum256([]byte(token))
		entries = append(entries, fmt.Sprintf(`{"id":%q,"tokenSha256":%q}`, id, hex.EncodeToString(sum[:])))
		fake := nodefake.New(id, t.TempDir())
		fake.Store = objects
		fake.VCPUs, fake.MemoryMiB, fake.DiskGiB = scaleNodeVCPUs, scaleNodeMemoryMiB, scaleNodeDiskGiB
		fake.LazyRestore = true
		fake.HydrateDuration = scaleHydrate
		e.nodes[id] = &scaleNode{
			Node:  fake,
			token: token,
			tls:   id == scaleNodeB || id == scaleNodeC,
		}
	}
	tokens := `{"nodes":[` + strings.Join(entries, ",") + `]}`
	if err := os.WriteFile(env.cfg.Node.TokensFile, []byte(tokens), 0o600); err != nil {
		t.Fatal(err)
	}
	nodeTokens, err := auth.LoadNodeTokensFile(t.Context(), env.cfg.Node.TokensFile)
	if err != nil {
		t.Fatalf("load node tokens: %v", err)
	}

	logger := env.options().Logger
	hub := nodelink.NewHub(nodeTokens.Authenticator(), logger)
	gateway, err := nodegateway.New(hub, env.cfg.Node.GatewayToken)
	if err != nil {
		t.Fatalf("node gateway: %v", err)
	}
	inventory, err := nodegateway.NewInventory(hub, inventoryWriter{store: env.store, now: time.Now}, logger)
	if err != nil {
		t.Fatalf("node inventory: %v", err)
	}
	inventory.Interval = 20 * time.Millisecond

	// The hub serves both dial modes; keeping the links in one hub is what
	// makes placement see all four nodes.
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	watch := func(name string, run func() error) {
		wg.Go(func() {
			if err := run(); err != nil && ctx.Err() == nil {
				t.Errorf("%s: %v", name, err)
			}
		})
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	watch("plaintext node link", func() error { return hub.Serve(ctx, env.listeners.Node) })
	watch("TLS node link", func() error { return hub.Serve(ctx, tlsLn) })
	watch("node gateway", func() error { return gateway.Serve(ctx, env.listeners.Gateway) })
	watch("node inventory", func() error { return inventory.Run(ctx) })

	cfg := *env.cfg
	cfg.Roles = config.Roles{config.RoleAPI: true, config.RoleLifecycle: true}
	cfg.Lifecycle.HydrationPollSeconds = 1
	cfg.Lifecycle.JobPollSeconds = 1
	cfg.Lifecycle.RetrySeconds = 1
	cfg.Lifecycle.ReaperSeconds = 1
	cfg.Lifecycle.NodeLostSeconds = 0
	options := env.options()
	options.ObjectStore = objects
	runCtx, runCancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(runCtx, &cfg, options) }()
	t.Cleanup(func() {
		runCancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run = %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("Run did not stop")
		}
	})

	account, err := env.store.EnsureAccount(t.Context(), env.owner)
	if err != nil {
		t.Fatalf("owner account: %v", err)
	}
	e.account = account
	env.waitAPI()
	return e
}

// up connects one fake node and waits for a fresh inventory row for it.
func (e *scaleEnv) up(id string) {
	e.t.Helper()
	n := e.nodes[id]
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(srv, n.Node)
	dial := nodelink.DialConfig{
		Addr:       e.listeners.Node.Addr().String(),
		NodeID:     id,
		Token:      n.token,
		Log:        testLogger(),
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 50 * time.Millisecond,
	}
	if n.tls {
		dial.Addr = e.tlsAddr
		dial.TLS = &tls.Config{
			RootCAs:    e.ca.pool,
			ServerName: scaleServerName,
			MinVersion: tls.VersionTLS13,
		}
	}
	ctx, cancel := context.WithCancel(e.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = nodelink.Serve(ctx, dial, srv)
	}()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			e.t.Errorf("%s did not stop", id)
		}
	})
	e.waitFor(10*time.Second, id+" inventory fresh", func() bool {
		node, err := e.store.Node(e.t.Context(), id)
		return err == nil && time.Since(node.LastSeenAt) < time.Minute
	})
}

// scaleCreated is the part of a create response the batches read. Sandboxes
// preserves creation order and its first entry is the response's sandbox.
type scaleCreated struct {
	Sandbox struct {
		ID string `json:"id"`
	} `json:"sandbox"`
	Sandboxes []struct {
		ID string `json:"id"`
	} `json:"sandboxes"`
}

// ids returns the sandbox ids of the response in creation order.
func (c scaleCreated) ids() []string {
	ids := make([]string, 0, len(c.Sandboxes))
	for _, s := range c.Sandboxes {
		ids = append(ids, s.ID)
	}
	return ids
}

// createOne creates one sandbox, validates the answer against the v1 document
// and returns its id.
func (e *scaleEnv) createOne(body string) string {
	e.t.Helper()
	response := e.do(http.MethodPost, "/api/v1/sandboxes", e.key, body, nil)
	if response.status != http.StatusAccepted {
		e.t.Fatalf("create %s status = %d body = %s", body, response.status, response.body)
	}
	runTestCheck(e.t, e.v1, "create", response)
	var created scaleCreated
	if err := json.Unmarshal(response.body, &created); err != nil || created.Sandbox.ID == "" {
		e.t.Fatalf("create response has no readable sandbox: %v", err)
	}
	return created.Sandbox.ID
}

// writeScaleFile writes one of the source files that make the saved disk span
// more than one manifest chunk.
func (e *scaleEnv) writeScaleFile(id string, n int) {
	e.t.Helper()
	path := fmt.Sprintf("/home/user/scale-%d.bin", n)
	body := `{"path":` + strconv.Quote(path) + `,"content":"` + strings.Repeat("x", scaleFileBytes) + `"}`
	response := e.do(http.MethodPut, "/api/v1/sandboxes/"+id+"/files", e.key, body, nil)
	if response.status != http.StatusOK {
		e.t.Fatalf("write %s status = %d body = %s", path, response.status, response.body)
	}
	runTestCheck(e.t, e.v1, "writeFile", response)
}

// saveSnapshot saves id under name and waits until the artifact is ready,
// validating every answer.
func (e *scaleEnv) saveSnapshot(id, name string) {
	e.t.Helper()
	body := `{"sandboxId":` + strconv.Quote(id) + `,"name":` + strconv.Quote(name) + `}`
	saved := e.do(http.MethodPost, "/api/v1/saved-snapshots", e.key, body, nil)
	if saved.status != http.StatusAccepted {
		e.t.Fatalf("save %s status = %d body = %s", name, saved.status, saved.body)
	}
	runTestCheck(e.t, e.v1, "saveSavedSnapshot", saved)
	e.waitFor(scaleReadyBound, "saved snapshot "+name+" ready", func() bool {
		response := e.do(http.MethodGet, "/api/v1/saved-snapshots/"+name, e.key, "", nil)
		if response.status != http.StatusOK {
			return false
		}
		runTestCheck(e.t, e.v1, "getSavedSnapshot", response)
		var got struct {
			Snapshot struct {
				Status string `json:"status"`
				Error  string `json:"error"`
			} `json:"snapshot"`
		}
		if err := json.Unmarshal(response.body, &got); err != nil {
			return false
		}
		if got.Snapshot.Status == "failed" {
			e.t.Fatalf("saving %s failed: %s", name, got.Snapshot.Error)
		}
		return got.Snapshot.Status == "ready"
	})
}

// createBatch creates count sandboxes from the saved snapshot name, validates
// the answer and checks the response lists every sandbox once in creation
// order.
func (e *scaleEnv) createBatch(from string, count int) scaleCreated {
	e.t.Helper()
	body := `{"from":` + strconv.Quote(from) + `,"count":` + strconv.Itoa(count) + `}`
	response := e.do(http.MethodPost, "/api/v1/sandboxes", e.key, body, nil)
	if response.status != http.StatusAccepted {
		e.t.Fatalf("batch create status = %d body = %s", response.status, response.body)
	}
	runTestCheck(e.t, e.v1, "create", response)
	var created scaleCreated
	if err := json.Unmarshal(response.body, &created); err != nil {
		e.t.Fatalf("batch create response: %v", err)
	}
	if len(created.Sandboxes) != count {
		e.t.Fatalf("the response lists %d sandboxes, want %d", len(created.Sandboxes), count)
	}
	if created.Sandbox.ID != created.Sandboxes[0].ID {
		e.t.Fatalf("sandbox = %q, want the first of sandboxes (%q)", created.Sandbox.ID, created.Sandboxes[0].ID)
	}
	seen := make(map[string]bool, count)
	for _, s := range created.Sandboxes {
		if s.ID == "" {
			e.t.Fatal("the batch lists a sandbox without an id")
		}
		if seen[s.ID] {
			e.t.Fatalf("sandbox %s listed twice", s.ID)
		}
		seen[s.ID] = true
	}
	return created
}

// scaleSandbox is the GET /sandboxes/{id} sandbox object fields this test
// reads.
type scaleSandbox struct {
	State      string     `json:"state"`
	Error      *string    `json:"error"`
	Hydrated   bool       `json:"hydrated"`
	HydratedAt *time.Time `json:"hydratedAt"`
	Hydration  *struct {
		Phase        string `json:"phase"`
		EntriesDone  uint64 `json:"entriesDone"`
		EntriesTotal uint64 `json:"entriesTotal"`
		Percent      int    `json:"percent"`
	} `json:"hydration"`
}

// getSandbox reads one sandbox and validates the answer against the v1
// document.
func (e *scaleEnv) getSandbox(id string) scaleSandbox {
	e.t.Helper()
	response := e.do(http.MethodGet, "/api/v1/sandboxes/"+id, e.key, "", nil)
	if response.status != http.StatusOK {
		e.t.Fatalf("get %s status = %d body = %s", id, response.status, response.body)
	}
	runTestCheck(e.t, e.v1, "get", response)
	var body struct {
		Sandbox scaleSandbox `json:"sandbox"`
	}
	if err := json.Unmarshal(response.body, &body); err != nil {
		e.t.Fatalf("get %s: malformed body: %v", id, err)
	}
	if body.Sandbox.Error != nil {
		ServerFlakeLogJobs(e.t, e.store, id)
		e.t.Fatalf("sandbox %s is in error: %s", id, *body.Sandbox.Error)
	}
	return body.Sandbox
}

// scaleReadyState reports the ready-ish states of a sandbox row.
func scaleReadyState(state string) bool {
	return state == "ready" || state == "idle" || state == "running"
}

// observeHydrating polls a few early sandboxes until a GET carries a live
// hydration object, which proves the API reported progress while a lazy
// restore was still copying.
func (e *scaleEnv) observeHydrating(ids []string) {
	e.t.Helper()
	early := ids[:min(8, len(ids))]
	e.waitFor(30*time.Second, "a GET carrying hydration progress", func() bool {
		for _, id := range early {
			got := e.getSandbox(id)
			if got.Hydration == nil {
				continue
			}
			if got.Hydration.Phase != api.HydrationPhaseHydrating {
				e.t.Fatalf("sandbox %s hydration phase = %q, want %q", id, got.Hydration.Phase, api.HydrationPhaseHydrating)
			}
			if got.Hydration.EntriesTotal == 0 {
				e.t.Fatalf("sandbox %s reports hydration progress with no entries", id)
			}
			return true
		}
		return false
	})
}

// waitReadyAndHydrated polls one sandbox after the other until each was
// ready-ish and hydrated, validating each GET, then checks all of them once
// more: they still are, the hydrated timestamp is set and no hydration object
// remains.
func (e *scaleEnv) waitReadyAndHydrated(ids []string) {
	e.t.Helper()
	next := 0 // everything before it was ready and hydrated
	e.waitFor(scaleReadyBound, fmt.Sprintf("%d sandboxes ready and hydrated", len(ids)), func() bool {
		for ; next < len(ids); next++ {
			got := e.getSandbox(ids[next])
			if !scaleReadyState(got.State) || !got.Hydrated || got.HydratedAt == nil {
				return false
			}
		}
		return true
	})
	for _, id := range ids {
		got := e.getSandbox(id)
		if !scaleReadyState(got.State) || !got.Hydrated || got.HydratedAt == nil {
			e.t.Fatalf("sandbox %s: state %q, hydrated %v, hydratedAt %v; want a hydrated ready sandbox", id, got.State, got.Hydrated, got.HydratedAt)
		}
		if got.Hydration != nil {
			e.t.Fatalf("hydrated sandbox %s still reports hydration %+v", id, *got.Hydration)
		}
	}
}

// assertOneHydratedEventPerSandbox fails unless every sandbox recorded exactly
// one sandbox.hydrated event.
func (e *scaleEnv) assertOneHydratedEventPerSandbox(ids []string) {
	e.t.Helper()
	for _, id := range ids {
		events, err := e.store.SandboxEvents(e.t.Context(), e.account.ID, id, 1000)
		if err != nil {
			e.t.Fatalf("events of %s: %v", id, err)
		}
		n := 0
		for _, ev := range events {
			if ev.Type == db.EventSandboxHydrated {
				n++
			}
		}
		if n != 1 {
			e.t.Fatalf("sandbox %s has %d sandbox.hydrated events, want exactly 1", id, n)
		}
	}
}

// scaleRow reads one sandbox row of the test's account.
func (e *scaleEnv) scaleRow(id string) db.Sandbox {
	e.t.Helper()
	row, err := e.store.Sandbox(e.t.Context(), e.account.ID, id)
	if err != nil {
		e.t.Fatalf("sandbox row %s: %v", id, err)
	}
	return row
}

// nodeCounts returns how many of ids each node holds.
func (e *scaleEnv) nodeCounts(ids []string) map[string]int {
	e.t.Helper()
	counts := make(map[string]int, len(e.nodes))
	for _, id := range ids {
		counts[derefString(e.scaleRow(id).NodeID)]++
	}
	return counts
}

// savedReadOrder returns the stored prefetch list of the current saved
// snapshot row, nil while none is stored. It reads the column directly because
// the API does not expose it.
func (e *scaleEnv) savedReadOrder(name string) []byte {
	e.t.Helper()
	var raw []byte
	err := e.store.Pool().QueryRow(e.t.Context(), `
		SELECT read_order FROM saved_snapshots
		WHERE owner_id = $1 AND name = $2 AND is_current AND deleted_at IS NULL
		ORDER BY generation DESC LIMIT 1`, e.account.ID, name).Scan(&raw)
	if err != nil {
		e.t.Fatalf("read_order of saved snapshot %s: %v", name, err)
	}
	return raw
}

// waitSavedReadOrder waits until the saved snapshot learned a non-empty read
// order and returns it decoded.
func (e *scaleEnv) waitSavedReadOrder(name string) []uint32 {
	e.t.Helper()
	var order []uint32
	e.waitFor(scaleReadyBound, "saved snapshot "+name+" learned a read order", func() bool {
		decoded, err := db.DecodeReadOrder(e.savedReadOrder(name))
		if err != nil {
			return false
		}
		order = decoded
		return len(order) > 0
	})
	return order
}

// storeSavedReadOrder overwrites the current saved row's prefetch list.
func (e *scaleEnv) storeSavedReadOrder(name string, order []uint32) {
	e.t.Helper()
	raw, err := db.EncodeReadOrder(order)
	if err != nil {
		e.t.Fatalf("encode read order: %v", err)
	}
	tag, err := e.store.Pool().Exec(e.t.Context(), `
		UPDATE saved_snapshots SET read_order = $3
		WHERE owner_id = $1 AND name = $2 AND is_current AND deleted_at IS NULL`,
		e.account.ID, name, raw)
	if err != nil {
		e.t.Fatalf("store read order of %s: %v", name, err)
	}
	if tag.RowsAffected() != 1 {
		e.t.Fatalf("read order update touched %d saved rows, want 1", tag.RowsAffected())
	}
}

// vmReadOrder reads the read order the fake node reports for the sandbox's VM;
// the fake reports it final once hydrated.
func (e *scaleEnv) vmReadOrder(id string) []uint32 {
	e.t.Helper()
	nodeID := derefString(e.scaleRow(id).NodeID)
	node := e.nodes[nodeID]
	if node == nil {
		e.t.Fatalf("sandbox %s is on unknown node %q", id, nodeID)
	}
	vm, err := node.Node.GetVM(e.t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		e.t.Fatalf("GetVM %s on %s: %v", id, nodeID, err)
	}
	hydration := vm.GetHydration()
	if !hydration.GetHydrated() || !hydration.GetReadOrderFinal() {
		e.t.Fatalf("sandbox %s: hydrated %v, read order final %v; want both", id, hydration.GetHydrated(), hydration.GetReadOrderFinal())
	}
	return hydration.GetReadOrder()
}

// scalePhase logs the elapsed time of one phase.
func scalePhase(t *testing.T, name string, started time.Time) {
	t.Helper()
	t.Logf("%s: %s", name, time.Since(started).Round(time.Millisecond))
}

// TestRunPhase2bCountHundred deploys a saved snapshot with count 100 over four
// lazy fake nodes, then deploys it again and proves the learned prefetch list
// reached all 100 restores.
//
// It needs PostgreSQL: it skips unless BBRAFT_TEST_DATABASE_URL names a
// database, like the other server integration tests.
func TestRunPhase2bCountHundred(t *testing.T) {
	t.Parallel() // mostly waits for the restores
	started := time.Now()
	testStarted := started
	e := scaleStart(t, memstore.New())
	scalePhase(t, "control plane and four fake nodes", started)

	// One node first: the saved snapshot's writer is then known, because the
	// source sandbox can only land on the only connected node.
	started = time.Now()
	e.up(scaleNodeA)
	source := e.createOne(`{"type":"default"}`)
	e.waitFor(scaleReadyBound, "source sandbox ready", func() bool {
		return scaleReadyState(e.getSandbox(source).State)
	})
	writer := derefString(e.scaleRow(source).NodeID)
	if writer != scaleNodeA {
		t.Fatalf("the source landed on %q, want %s (test premise)", writer, scaleNodeA)
	}
	for i := range scaleFiles {
		e.writeScaleFile(source, i)
	}
	e.saveSnapshot(source, scaleSavedName)
	scalePhase(t, "source sandbox and saved snapshot", started)

	// The other three nodes join: two over TLS, one plaintext.
	started = time.Now()
	e.up(scaleNodeB)
	e.up(scaleNodeC)
	e.up(scaleNodeD)
	scalePhase(t, "three more nodes connected", started)

	// Batch 1: a hundred lazy restores spread over the four nodes.
	started = time.Now()
	first := e.createBatch(scaleSavedName, scaleBatch)
	ids := first.ids()
	scalePhase(t, "batch 1 create", started)

	// (d) Placement. "First" is well defined here: generationSourceFromSnapshot
	// makes the saved snapshot's writer node the creation's Prefer entry, and
	// that node is also the only one whose live Info lists the exact manifest
	// (it wrote it), so it ranks first. spread assigns the first request to the
	// top candidate and the create response preserves creation order. The
	// writer also takes at least as many as any other node because spread is
	// round-robin over nodes of equal capacity.
	if got := derefString(e.scaleRow(ids[0]).NodeID); got != writer {
		t.Fatalf("the first sandbox of the batch is on %q, want the writer %s", got, writer)
	}

	// (e) The API reports progress while the restores are still copying.
	started = time.Now()
	e.observeHydrating(ids)
	scalePhase(t, "hydration progress observed", started)

	// (b), (c) All ready, all hydrated, one event each.
	started = time.Now()
	e.waitReadyAndHydrated(ids)
	scalePhase(t, "batch 1 ready and hydrated", started)
	started = time.Now()
	e.assertOneHydratedEventPerSandbox(ids)
	scalePhase(t, "batch 1 hydrated events", started)

	counts := e.nodeCounts(ids)
	for _, node := range []string{scaleNodeA, scaleNodeB, scaleNodeC, scaleNodeD} {
		if counts[node] == 0 {
			t.Fatalf("no sandbox of the batch landed on %s: %v", node, counts)
		}
	}
	for node, n := range counts {
		if n > counts[writer] {
			t.Fatalf("node %s holds %d sandboxes, more than the writer %s (%d): %v", node, n, writer, counts[writer], counts)
		}
	}
	t.Logf("batch 1 spread over nodes: %v", counts)

	// The first restores taught the saved snapshot their read order. The fake
	// reports the prefetch list first and then the remaining data entries in
	// index order, so the learned list is that index order. Store its reverse
	// before batch 2: only a real prefetch list can make a VM report a
	// descending order, which distinguishes "the list reached the node" from
	// "the fake reported its natural order".
	started = time.Now()
	learned := e.waitSavedReadOrder(scaleSavedName)
	if len(learned) < 2 {
		t.Fatalf("saved snapshot learned read order %v, want at least two chunks (test premise)", learned)
	}
	saved := slices.Clone(learned)
	slices.Sort(saved)
	slices.Reverse(saved)
	e.storeSavedReadOrder(scaleSavedName, saved)
	scalePhase(t, "saved snapshot read order learned and stored", started)

	// Batch 2: a hundred restores that must all carry the stored list.
	started = time.Now()
	second := e.createBatch(scaleSavedName, scaleBatch)
	secondIDs := second.ids()
	scalePhase(t, "batch 2 create", started)
	for _, id := range secondIDs {
		if slices.Contains(ids, id) {
			t.Fatalf("batch 2 reused sandbox %s of batch 1", id)
		}
	}

	// (g) Still all ready and hydrated, with validated responses.
	started = time.Now()
	e.waitReadyAndHydrated(secondIDs)
	scalePhase(t, "batch 2 ready and hydrated", started)
	started = time.Now()
	e.assertOneHydratedEventPerSandbox(secondIDs)
	scalePhase(t, "batch 2 hydrated events", started)

	// (f) Every batch-2 VM's reported read order starts with the stored list.
	started = time.Now()
	for _, id := range secondIDs {
		order := e.vmReadOrder(id)
		if len(order) < len(saved) || !slices.Equal(order[:len(saved)], saved) {
			t.Fatalf("sandbox %s read order %v does not start with the saved list %v", id, order, saved)
		}
	}
	scalePhase(t, "batch 2 prefetch list on every restore", started)
	t.Logf("prefetch list %v reached all %d batch-2 restores", saved, len(secondIDs))

	// Cleanup is the database drop the harness registered; deleting 200
	// sandboxes through the API would only add time to a passing test.
	scalePhase(t, "whole test", testStarted)
}
