package agents_test

// Tests of the command dispatcher against a fake agent server reached through
// a fake node's OpenPort{localhost:true}, the path the lifecycle role uses.
// They need a Postgres database (dbtest.Open skips without
// BBRAFT_TEST_DATABASE_URL). Every helper carries the agentDispatch prefix.

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/edge/portconn"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const agentDispatchNode = "node-dispatch"

// agentDispatchToken is a runner token of a boot.
func agentDispatchToken(boot string) string {
	return "tok-" + boot + "-0123456789abcdefghijklmnopqrstuvwxyz"
}

// agentDispatchReply decides the fake agent server's answer to a command.
type agentDispatchReply func(cmd agentwire.Command, n int) (int, any)

// agentDispatchServer is a fake agent server: it checks the bearer token,
// records every command it is sent and answers through reply.
type agentDispatchServer struct {
	mu       sync.Mutex
	token    string
	reply    agentDispatchReply
	received []agentwire.Command
	unauth   int
}

func (f *agentDispatchServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != agentwire.PathCommands {
		http.NotFound(w, r)
		return
	}
	f.mu.Lock()
	token, reply := f.token, f.reply
	f.mu.Unlock()
	if r.Header.Get(agentwire.TokenHeader) != agentwire.BearerHeader(token) {
		f.mu.Lock()
		f.unauth++
		f.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var cmd agentwire.Command
	body, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(body, &cmd); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.received = append(f.received, cmd)
	n := len(f.received)
	f.mu.Unlock()
	status, answer := http.StatusAccepted, any(map[string]any{"ok": true})
	if reply != nil {
		status, answer = reply(cmd, n)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, answer)
}

func (f *agentDispatchServer) set(token string, reply agentDispatchReply) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.token, f.reply = token, reply
}

func (f *agentDispatchServer) ids() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.received {
		out = append(out, c.ID)
	}
	return out
}

func (f *agentDispatchServer) unauthorized() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.unauth
}

// agentDispatchEnv is one live sandbox on a fake node with a fake agent server
// on the runner port of its loopback.
type agentDispatchEnv struct {
	store   *db.Store
	owner   uuid.UUID
	sandbox string
	fake    *nodefake.Node
	dialer  *portconn.Dialer
	server  *agentDispatchServer
	logs    *agentDispatchLog
}

// agentDispatchLog is a concurrency-safe log buffer.
type agentDispatchLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *agentDispatchLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *agentDispatchLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func agentDispatchSetup(t *testing.T) *agentDispatchEnv {
	t.Helper()
	return agentDispatchSetupOn(t, dbtest.Open(t))
}

// agentDispatchSetupOn is agentDispatchSetup on a given store: a fake node
// reached through OpenPort, an account and its first sandbox.
func agentDispatchSetupOn(t *testing.T, store *db.Store) *agentDispatchEnv {
	t.Helper()
	ctx := t.Context()
	if err := store.UpsertNodeInfo(ctx, db.NodeInfo{
		ID: agentDispatchNode, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 64 << 10}, DiskFreeGiB: 1000, SeenAt: time.Now(),
	}); err != nil {
		t.Fatalf("UpsertNodeInfo: %v", err)
	}
	account, err := store.EnsureAccount(ctx, "dispatch-"+uuid.NewV7().String())
	if err != nil {
		t.Fatalf("EnsureAccount: %v", err)
	}
	fake := nodefake.New(agentDispatchNode, t.TempDir())
	gln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	nodev1.RegisterNodeServer(gs, fake)
	done := make(chan struct{})
	go func() { _ = gs.Serve(gln); close(done) }()
	t.Cleanup(func() { gs.Stop(); <-done })
	cc, err := grpc.NewClient(gln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	t.Cleanup(func() { cc.Close() })
	client := nodev1.NewNodeClient(cc)
	dialer, err := portconn.New(portconn.Options{
		Clients: func(string) (portconn.OpenPortClient, error) { return client, nil },
	})
	if err != nil {
		t.Fatalf("portconn.New: %v", err)
	}
	t.Cleanup(func() { dialer.Close() })
	base := &agentDispatchEnv{store: store, owner: account.ID, fake: fake, dialer: dialer, logs: &agentDispatchLog{}}
	return base.another(t)
}

// another adds a ready sandbox with its VM and a fake agent server on the
// same node, store, account and log, and returns its env.
func (e *agentDispatchEnv) another(t *testing.T) *agentDispatchEnv {
	t.Helper()
	ctx := t.Context()
	sandbox := ids.Sandbox()
	if _, err := e.store.Pool().Exec(ctx, `
		INSERT INTO sandboxes (
			id, owner_id, state, machine_type, name, labels, node_id,
			reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
			desired_vcpus, desired_memory_mib, desired_disk_gib,
			created_at, updated_at
		) VALUES ($1, $2, 'ready', 'default', 'fixture', '{}'::jsonb, $3,
			1, 1024, 10, 1, 1024, 10, now(), now())`,
		sandbox, e.owner, agentDispatchNode); err != nil {
		t.Fatalf("insert sandbox: %v", err)
	}
	if _, err := e.fake.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: sandbox, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatalf("create fake VM: %v", err)
	}
	fake := e.fake
	t.Cleanup(func() {
		_, _ = fake.DeleteVM(context.WithoutCancel(ctx), &nodev1.DeleteVMRequest{SandboxId: sandbox})
	})
	ln, err := fake.ListenVM(sandbox, agentwire.RunnerPort, true)
	if err != nil {
		t.Fatalf("ListenVM: %v", err)
	}
	server := &agentDispatchServer{}
	srv := &http.Server{Handler: server, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	out := *e
	out.sandbox, out.server = sandbox, server
	return &out
}

// hello records the agent server's hello of boot and points the fake server at
// its token.
func (e *agentDispatchEnv) hello(t *testing.T, boot string) {
	t.Helper()
	e.server.set(agentDispatchToken(boot), e.server.reply)
	req := &agentwire.HelloRequest{
		BootID: boot, Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentDispatchToken(boot),
		Harnesses: dispatchTestLoggedIn(),
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("hello fixture: %v", err)
	}
	if _, err := e.store.ApplyAgentHello(t.Context(), e.owner, e.sandbox, req, time.Now()); err != nil {
		t.Fatalf("hello: %v", err)
	}
	if _, err := e.store.WakeAgentCommands(t.Context(), e.owner, e.sandbox); err != nil {
		t.Fatalf("wake: %v", err)
	}
}

// prompt queues a prompt and returns its id.
func (e *agentDispatchEnv) prompt(t *testing.T, newConv bool) db.AgentPromptQueued {
	t.Helper()
	q, err := e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: e.owner, SandboxID: e.sandbox, Provider: agentwire.ProviderClaude,
		Prompt: "a secret prompt text", NewConversation: newConv,
	})
	if err != nil {
		t.Fatalf("enqueue prompt: %v", err)
	}
	return q
}

// run starts a dispatcher until the test ends.
func (e *agentDispatchEnv) run(t *testing.T, o agents.DispatcherOptions) *agents.Dispatcher {
	t.Helper()
	o.Store = e.store
	o.Dial = e.dialer
	o.Logger = slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if o.Poll == 0 {
		o.Poll = 50 * time.Millisecond
	}
	d, err := agents.NewDispatcher(o)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan struct{})
	go func() { _ = d.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return d
}

// command reads one command row.
func (e *agentDispatchEnv) command(t *testing.T, id string) db.AgentCommand {
	t.Helper()
	c, err := e.store.AgentCommandOf(t.Context(), e.owner, e.sandbox, id)
	if err != nil {
		t.Fatalf("AgentCommandOf %s: %v", id, err)
	}
	return c
}

// agentDispatchEventually waits up to 15 s for cond.
func agentDispatchEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// noSecrets fails when the log holds the token or the prompt text.
func (e *agentDispatchEnv) noSecrets(t *testing.T, boots ...string) {
	t.Helper()
	logs := e.logs.String()
	for _, b := range boots {
		if strings.Contains(logs, agentDispatchToken(b)) {
			t.Fatalf("the log holds a runner token")
		}
	}
	if strings.Contains(logs, "a secret prompt text") {
		t.Fatalf("the log holds a prompt text")
	}
}

func TestAgentDispatchDeliversInOrderAfterHello(t *testing.T) {
	e := agentDispatchSetup(t)
	a := e.prompt(t, true)
	b := e.prompt(t, false)
	c := e.prompt(t, true)
	e.run(t, agents.DispatcherOptions{})

	time.Sleep(300 * time.Millisecond)
	if got := e.server.ids(); len(got) != 0 {
		t.Fatalf("commands sent before any hello: %v", got)
	}
	e.hello(t, "boot-1")
	want := []string{a.Run.ID, b.Run.ID, c.Run.ID}
	agentDispatchEventually(t, "three deliveries", func() bool { return len(e.server.ids()) == 3 })
	if got := e.server.ids(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("order = %v, want %v", got, want)
	}
	for _, id := range want {
		agentDispatchEventually(t, "delivered state", func() bool { return e.command(t, id).State == db.AgentCommandDelivered })
		if c := e.command(t, id); c.DeliveredBootID != "boot-1" {
			t.Fatalf("command %s delivered to boot %q", id, c.DeliveredBootID)
		}
	}
	time.Sleep(200 * time.Millisecond)
	if n := len(e.server.ids()); n != 3 {
		t.Fatalf("%d sends, want each command once", n)
	}
	e.noSecrets(t, "boot-1")
}

func TestAgentDispatchRetryThenFail(t *testing.T) {
	e := agentDispatchSetup(t)
	e.server.set("", func(cmd agentwire.Command, n int) (int, any) {
		switch {
		case n <= 2:
			return http.StatusServiceUnavailable, map[string]any{"code": "stopping"}
		case n == 3:
			return http.StatusAccepted, map[string]any{"ok": true}
		default:
			return http.StatusBadRequest, map[string]any{"code": "invalid_command", "message": "a value of the command"}
		}
	})
	e.hello(t, "boot-1")
	a := e.prompt(t, true)
	b := e.prompt(t, false)
	c := e.prompt(t, false)
	e.run(t, agents.DispatcherOptions{})

	agentDispatchEventually(t, "the first prompt after two 503s", func() bool { return e.command(t, a.Run.ID).State == db.AgentCommandDelivered })
	if got := e.server.ids(); len(got) < 3 || got[0] != a.Run.ID || got[1] != a.Run.ID || got[2] != a.Run.ID {
		t.Fatalf("sends = %v; want the first prompt three times before any other", got)
	}
	// 4xx: failed with the status and the code, and the next one goes.
	agentDispatchEventually(t, "the 400 failures", func() bool {
		return e.command(t, b.Run.ID).State == db.AgentCommandFailed && e.command(t, c.Run.ID).State == db.AgentCommandFailed
	})
	if got := e.command(t, b.Run.ID).Error; !strings.Contains(got, "400 invalid_command") || strings.Contains(got, "a value of the command") {
		t.Fatalf("failure reason = %q; want the status and the code only", got)
	}
	run, err := e.store.AgentPromptRunOf(t.Context(), e.owner, e.sandbox, b.Run.ID)
	if err != nil || run.Status != agentwire.PromptFailed {
		t.Fatalf("failed prompt's run = %+v, %v", run, err)
	}
	e.noSecrets(t, "boot-1")
}

func TestAgentDispatchSteerAnswers(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	q := e.prompt(t, true)
	conv := q.Run.ConversationID
	e.server.set(agentDispatchToken("boot-1"), func(cmd agentwire.Command, n int) (int, any) {
		if cmd.Kind != agentwire.CommandSteer {
			return http.StatusAccepted, map[string]any{"ok": true}
		}
		if cmd.Steer.Message == "refuse" {
			return http.StatusConflict, agentwire.SteerRefused{ID: cmd.ID, Reason: agentwire.RefusalTurnEnded}
		}
		return http.StatusOK, agentwire.SteerResult{ID: cmd.ID, Mode: agentwire.SteerNative}
	})
	e.run(t, agents.DispatcherOptions{})
	agentDispatchEventually(t, "the prompt", func() bool { return e.command(t, q.Run.ID).State == db.AgentCommandDelivered })

	ok, err := e.store.EnqueueAgentSteer(t.Context(), e.owner, e.sandbox, conv, "go left")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	refused, err := e.store.EnqueueAgentSteer(t.Context(), e.owner, e.sandbox, conv, "refuse")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	// The answer is stored as jsonb: compare decoded values, not bytes.
	for id, want := range map[string][2]string{ok: {"mode", "native"}, refused: {"reason", "turn_ended"}} {
		agentDispatchEventually(t, "the steer's answer", func() bool { return e.command(t, id).State == db.AgentCommandDone })
		var got map[string]any
		if err := json.Unmarshal(e.command(t, id).Answer, &got); err != nil {
			t.Fatalf("steer %s answer does not decode: %v", id, err)
		}
		if got[want[0]] != want[1] || got["id"] != id {
			t.Fatalf("steer %s answer = %v, want %s %s", id, got, want[0], want[1])
		}
	}

	// A 2xx answer that is not a steer result: the agent server took the
	// steer; it is recorded as native.
	e.server.set(agentDispatchToken("boot-1"), func(cmd agentwire.Command, n int) (int, any) {
		if cmd.Kind == agentwire.CommandSteer {
			return http.StatusOK, "accepted"
		}
		return http.StatusAccepted, map[string]any{"ok": true}
	})
	odd, err := e.store.EnqueueAgentSteer(t.Context(), e.owner, e.sandbox, conv, "odd answer")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	agentDispatchEventually(t, "the odd steer's answer", func() bool { return e.command(t, odd).State == db.AgentCommandDone })
	var oddAnswer agentwire.SteerResult
	if err := json.Unmarshal(e.command(t, odd).Answer, &oddAnswer); err != nil || oddAnswer.Mode != agentwire.SteerNative || !oddAnswer.Native {
		t.Fatalf("odd steer answer = %+v, %v; want native", oddAnswer, err)
	}

	// A steer claimed by an earlier round (its outcome unknown) is never
	// sent again: it fails.
	claimed, err := e.store.EnqueueAgentSteer(t.Context(), e.owner, e.sandbox, conv, "claimed")
	if err != nil {
		t.Fatalf("enqueue steer: %v", err)
	}
	// The dispatcher may claim it itself first; either way it is sent at
	// most once.
	_, _ = e.store.ClaimAgentSteer(t.Context(), e.owner, e.sandbox, claimed, "boot-1")
	agentDispatchEventually(t, "the claimed steer settles", func() bool {
		s := e.command(t, claimed).State
		return s == db.AgentCommandFailed || s == db.AgentCommandDone
	})
	sent := 0
	for _, id := range e.server.ids() {
		if id == claimed {
			sent++
		}
	}
	if sent > 1 {
		t.Fatalf("a claimed steer was sent %d times", sent)
	}
}

// TestAgentDispatchUnauthorizedWaitsForHello: a 401 means the agent server
// started again and its hello is on its way: the command waits for it, never
// fails for it, and goes once the hello lands.
func TestAgentDispatchUnauthorizedWaitsForHello(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	e.server.set(agentDispatchToken("boot-2"), nil) // a newer start of the agent server
	q := e.prompt(t, true)
	e.run(t, agents.DispatcherOptions{})

	agentDispatchEventually(t, "two 401s", func() bool { return e.server.unauthorized() >= 2 })
	if c := e.command(t, q.Run.ID); c.State != db.AgentCommandPending || !strings.Contains(c.Error, "401") {
		t.Fatalf("command after 401s = %s %q, want pending, waiting for a hello", c.State, c.Error)
	}
	// Well past any grace: still pending.
	time.Sleep(3 * time.Second)
	if s := e.command(t, q.Run.ID).State; s != db.AgentCommandPending {
		t.Fatalf("command after a long 401 = %s, want pending", s)
	}
	// The new hello lands and wakes it.
	e.hello(t, "boot-2")
	agentDispatchEventually(t, "delivery with the new token", func() bool { return e.command(t, q.Run.ID).State == db.AgentCommandDelivered })
	e.noSecrets(t, "boot-1", "boot-2")
}

// TestAgentDispatchSmallPool: a pool of two connections and four sandboxes
// with due commands. Each worker holds the lock's connection and needs one
// more: the dispatcher must not run more workers than the pool serves, or
// every worker waits for a connection forever.
func TestAgentDispatchSmallPool(t *testing.T) {
	dsn := dbtest.NewDatabase(t)
	master := make([]byte, 32)
	if _, err := rand.Read(master); err != nil {
		t.Fatal(err)
	}
	secrets, err := db.NewSecrets(master)
	if err != nil {
		t.Fatal(err)
	}
	store, err := db.OpenSized(t.Context(), dsn, secrets, 2)
	if err != nil {
		t.Fatal("open a pool of two: connection failed")
	}
	t.Cleanup(store.Close)
	if err := store.Migrate(t.Context()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if got := store.AgentDispatchConns(); got != 2 {
		t.Fatalf("AgentDispatchConns = %d, want 2", got)
	}
	first := agentDispatchSetupOn(t, store)
	envs := []*agentDispatchEnv{first, first.another(t), first.another(t), first.another(t)}
	var prompts []string
	for _, e := range envs {
		e.hello(t, "boot-1")
		prompts = append(prompts, e.prompt(t, true).Run.ID)
	}
	first.run(t, agents.DispatcherOptions{Workers: 8})
	for i, e := range envs {
		agentDispatchEventually(t, "every sandbox's delivery", func() bool { return e.command(t, prompts[i]).State == db.AgentCommandDelivered })
	}
}

// TestAgentDispatchLiveBeforeEachCommand: a stop accepted while a sandbox's
// commands go out holds the rest back, with no attempt counted.
func TestAgentDispatchLiveBeforeEachCommand(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	stopped := make(chan struct{})
	e.server.set(agentDispatchToken("boot-1"), func(cmd agentwire.Command, n int) (int, any) {
		if n == 1 {
			// The sandbox stops while the first command is delivered.
			if _, err := e.store.Pool().Exec(context.Background(), `UPDATE sandboxes SET state = 'archiving' WHERE id = $1`, e.sandbox); err == nil {
				close(stopped)
			}
		}
		return http.StatusAccepted, map[string]any{"ok": true}
	})
	a := e.prompt(t, true)
	b := e.prompt(t, false)
	e.run(t, agents.DispatcherOptions{})
	<-stopped
	agentDispatchEventually(t, "the first delivery", func() bool { return e.command(t, a.Run.ID).State == db.AgentCommandDelivered })
	time.Sleep(500 * time.Millisecond)
	if c := e.command(t, b.Run.ID); c.State != db.AgentCommandPending || c.Attempts != 0 {
		t.Fatalf("second command after the stop = %s with %d attempts; want pending, none", c.State, c.Attempts)
	}
	if got := e.server.ids(); len(got) != 1 {
		t.Fatalf("sends after the stop: %v", got)
	}
}

// TestAgentDispatchNotLiveCountsNothing: a stopped sandbox's commands keep
// their attempts and order, and go after the next boot's hello.
func TestAgentDispatchNotLiveCountsNothing(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, e.sandbox); err != nil {
		t.Fatalf("stop: %v", err)
	}
	a := e.prompt(t, true)
	b := e.prompt(t, false)
	e.run(t, agents.DispatcherOptions{})
	time.Sleep(500 * time.Millisecond)
	if got := e.server.ids(); len(got) != 0 {
		t.Fatalf("commands sent to a stopped sandbox: %v", got)
	}
	for _, id := range []string{a.Run.ID, b.Run.ID} {
		if c := e.command(t, id); c.State != db.AgentCommandPending || c.Attempts != 0 {
			t.Fatalf("command %s = %s with %d attempts; want pending, none", id, c.State, c.Attempts)
		}
	}
	if _, err := e.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, e.sandbox); err != nil {
		t.Fatalf("start: %v", err)
	}
	e.hello(t, "boot-2")
	agentDispatchEventually(t, "both after the boot", func() bool { return len(e.server.ids()) == 2 })
	if got := e.server.ids(); got[0] != a.Run.ID || got[1] != b.Run.ID {
		t.Fatalf("order = %v", got)
	}
}

// TestAgentDispatchTwoDispatchers: two lifecycle roles share the work through
// the per-sandbox lock; each command goes once, in order.
func TestAgentDispatchTwoDispatchers(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	e.run(t, agents.DispatcherOptions{Poll: 20 * time.Millisecond})
	e.run(t, agents.DispatcherOptions{Poll: 20 * time.Millisecond})
	var want []string
	for i := range 10 {
		want = append(want, e.prompt(t, i == 0).Run.ID)
	}
	agentDispatchEventually(t, "ten deliveries", func() bool { return len(e.server.ids()) >= 10 })
	time.Sleep(300 * time.Millisecond)
	if got := e.server.ids(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("sends = %v, want %v once each in order", got, want)
	}
}

// TestAgentDispatchRedeliversAfterDrain: a prompt the old boot took behind a
// running one and never started goes to the new boot, under the same id, only
// once the old boot's outbox is applied; the batch that drains it wakes the
// dispatcher. The new boot starts the run before it answers (as the agent
// server does): its running item lands before the delivery is recorded, and
// the run runs.
func TestAgentDispatchRedeliversAfterDrain(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	e.run(t, agents.DispatcherOptions{})
	p1 := e.prompt(t, true)
	agentDispatchEventually(t, "p1 delivered", func() bool { return e.command(t, p1.Run.ID).State == db.AgentCommandDelivered })
	apply := func(boot string, items ...agentwire.Item) {
		t.Helper()
		if _, err := e.store.ApplyAgentEvents(t.Context(), e.owner, e.sandbox, &agentwire.EventsRequest{BootID: boot, Items: items}, time.Now()); err != nil {
			t.Fatalf("batch: %v", err)
		}
	}
	apply("boot-1", agentwire.Item{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p1.Run.ID, Status: agentwire.PromptRunning}})
	p2, err := e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: e.owner, SandboxID: e.sandbox, Provider: agentwire.ProviderClaude, Prompt: "behind p1",
		ConversationID: p1.Run.ConversationID,
	})
	if err != nil {
		t.Fatalf("enqueue p2: %v", err)
	}
	agentDispatchEventually(t, "p2 delivered to boot-1", func() bool { return e.command(t, p2.Run.ID).State == db.AgentCommandDelivered })

	// A disk stop and a new boot whose outbox still holds seq 2 of the old one.
	var startErr atomic.Value
	e.server.set(agentDispatchToken("boot-2"), func(cmd agentwire.Command, n int) (int, any) {
		if cmd.ID == p2.Run.ID {
			_, err := e.store.ApplyAgentEvents(context.Background(), e.owner, e.sandbox, &agentwire.EventsRequest{BootID: "boot-2", Items: []agentwire.Item{
				{Seq: 3, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p2.Run.ID, Status: agentwire.PromptRunning}},
			}}, time.Now())
			if err != nil {
				startErr.Store(err.Error())
			}
		}
		return http.StatusAccepted, map[string]any{"ok": true}
	})
	req := &agentwire.HelloRequest{
		BootID: "boot-2", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentDispatchToken("boot-2"),
		Harnesses: dispatchTestLoggedIn(),
		Outbox:    agentwire.OutboxRange{FirstSeq: 2, LastSeq: 2},
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("hello fixture: %v", err)
	}
	if _, err := e.store.ApplyAgentHello(t.Context(), e.owner, e.sandbox, req, time.Now()); err != nil {
		t.Fatalf("hello: %v", err)
	}
	if _, err := e.store.WakeAgentCommands(t.Context(), e.owner, e.sandbox); err != nil {
		t.Fatalf("wake: %v", err)
	}
	sentTo := func() int {
		n := 0
		for _, id := range e.server.ids() {
			if id == p2.Run.ID {
				n++
			}
		}
		return n
	}
	time.Sleep(500 * time.Millisecond)
	if n := sentTo(); n != 1 {
		t.Fatalf("p2 sent %d times before the old outbox was applied, want 1 (to boot-1)", n)
	}
	if st := e.command(t, p2.Run.ID).State; st != db.AgentCommandPending {
		t.Fatalf("p2 held = %s, want pending", st)
	}
	// The old boot's last item: p1 interrupted when the boot ended.
	apply("boot-2", agentwire.Item{Seq: 2, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p1.Run.ID, Status: agentwire.PromptFailed, Error: "stopped"}})
	agentDispatchEventually(t, "p2 redelivered to boot-2", func() bool {
		c := e.command(t, p2.Run.ID)
		return c.State == db.AgentCommandDelivered && c.DeliveredBootID == "boot-2"
	})
	if n := sentTo(); n != 2 {
		t.Fatalf("p2 sent %d times, want 2 (boot-1, then boot-2)", n)
	}
	if v := startErr.Load(); v != nil {
		t.Fatalf("boot-2's running item: %v", v)
	}
	run, err := e.store.AgentPromptRunOf(t.Context(), e.owner, e.sandbox, p2.Run.ID)
	if err != nil || run.Status != agentwire.PromptRunning || run.BootID != "boot-2" {
		t.Fatalf("p2 started by boot-2 before its delivery was recorded: %+v %v; want running in boot-2", run, err)
	}
	e.noSecrets(t, "boot-1", "boot-2")
}

// TestAgentDispatchHeldExpires: a held prompt whose old outbox never arrives
// within the hold ends failed and is never sent; the dispatcher then sends the
// commands after it to the new boot.
func TestAgentDispatchHeldExpires(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	e.run(t, agents.DispatcherOptions{})
	p1 := e.prompt(t, true)
	agentDispatchEventually(t, "p1 delivered", func() bool { return e.command(t, p1.Run.ID).State == db.AgentCommandDelivered })
	if _, err := e.store.ApplyAgentEvents(t.Context(), e.owner, e.sandbox, &agentwire.EventsRequest{BootID: "boot-1", Items: []agentwire.Item{
		{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p1.Run.ID, Status: agentwire.PromptRunning}},
	}}, time.Now()); err != nil {
		t.Fatalf("batch: %v", err)
	}
	p2, err := e.store.EnqueueAgentPrompt(t.Context(), db.AgentPromptInput{
		Owner: e.owner, SandboxID: e.sandbox, Provider: agentwire.ProviderClaude, Prompt: "behind p1",
		ConversationID: p1.Run.ConversationID,
	})
	if err != nil {
		t.Fatalf("enqueue p2: %v", err)
	}
	agentDispatchEventually(t, "p2 delivered to boot-1", func() bool { return e.command(t, p2.Run.ID).State == db.AgentCommandDelivered })

	// The new boot's outbox holds seqs 2 to 5 of the old one; none arrives.
	e.server.set(agentDispatchToken("boot-2"), e.server.reply)
	req := &agentwire.HelloRequest{
		BootID: "boot-2", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentDispatchToken("boot-2"),
		Harnesses: dispatchTestLoggedIn(),
		Outbox:    agentwire.OutboxRange{FirstSeq: 2, LastSeq: 5},
	}
	if _, err := e.store.ApplyAgentHello(t.Context(), e.owner, e.sandbox, req, time.Now()); err != nil {
		t.Fatalf("hello: %v", err)
	}
	p3 := e.prompt(t, false)
	time.Sleep(300 * time.Millisecond)
	if st := e.command(t, p3.Run.ID).State; st != db.AgentCommandPending {
		t.Fatalf("p3 behind a held prompt = %s, want pending", st)
	}
	// The hold passes.
	if _, err := e.store.Pool().Exec(t.Context(), `
		UPDATE agent_commands SET held_at = now() - interval '6 minutes' WHERE sandbox_id = $1 AND id = $2`,
		e.sandbox, p2.Run.ID); err != nil {
		t.Fatalf("age the hold: %v", err)
	}
	agentDispatchEventually(t, "p3 delivered to boot-2", func() bool {
		c := e.command(t, p3.Run.ID)
		return c.State == db.AgentCommandDelivered && c.DeliveredBootID == "boot-2"
	})
	run, err := e.store.AgentPromptRunOf(t.Context(), e.owner, e.sandbox, p2.Run.ID)
	if err != nil || run.Status != agentwire.PromptFailed || run.Error != db.AgentErrRedeliveryExpired {
		t.Fatalf("p2 after the hold: %+v %v; want failed", run, err)
	}
	sent := 0
	for _, id := range e.server.ids() {
		if id == p2.Run.ID {
			sent++
		}
	}
	if sent != 1 {
		t.Fatalf("p2 sent %d times, want 1 (to boot-1 only)", sent)
	}
}

// TestAgentDispatchFirstSendLostHeld: a prompt whose first request the agent
// server took but whose answer was lost (here: past the request timeout) is
// claimed for that boot before the request, so when the boot ends the next
// hello holds it behind the old outbox. The old outbox then reports it
// running: it ends interrupted and is never sent to the new boot, so it never
// runs twice.
func TestAgentDispatchFirstSendLostHeld(t *testing.T) {
	e := agentDispatchSetup(t)
	e.hello(t, "boot-1")
	e.server.set(agentDispatchToken("boot-1"), func(agentwire.Command, int) (int, any) {
		time.Sleep(400 * time.Millisecond) // taken; the answer comes too late
		return http.StatusAccepted, map[string]any{"ok": true}
	})
	e.run(t, agents.DispatcherOptions{RequestTimeout: 100 * time.Millisecond})
	p := e.prompt(t, true)
	agentDispatchEventually(t, "p taken by boot-1", func() bool { return slices.Contains(e.server.ids(), p.Run.ID) })
	agentDispatchEventually(t, "p's lost answer recorded as a retry", func() bool {
		c := e.command(t, p.Run.ID)
		return c.State == db.AgentCommandPending && c.Attempts > 0
	})

	// The boot ends; the new one's outbox holds seq 1 of the old one.
	var toBoot2 atomic.Int64
	e.server.set(agentDispatchToken("boot-2"), func(cmd agentwire.Command, _ int) (int, any) {
		if cmd.ID == p.Run.ID {
			toBoot2.Add(1)
		}
		return http.StatusAccepted, map[string]any{"ok": true}
	})
	req := &agentwire.HelloRequest{
		BootID: "boot-2", Version: "1.0.0", Port: agentwire.RunnerPort, Token: agentDispatchToken("boot-2"),
		Harnesses: dispatchTestLoggedIn(),
		Outbox:    agentwire.OutboxRange{FirstSeq: 1, LastSeq: 1},
	}
	hello, err := e.store.ApplyAgentHello(t.Context(), e.owner, e.sandbox, req, time.Now())
	if err != nil {
		t.Fatalf("hello: %v", err)
	}
	if !slices.Contains(hello.RequeuedCommands, p.Run.ID) {
		t.Fatalf("held by the hello %v, want p", hello.RequeuedCommands)
	}
	// Longer than the retry backoff: an unheld p would go to boot-2 now.
	time.Sleep(agents.MinDispatchBackoff + 500*time.Millisecond)
	if n := toBoot2.Load(); n != 0 {
		t.Fatalf("p sent to boot-2 %d times before the old outbox arrived; want held", n)
	}
	// The old outbox: p was running in boot-1.
	if _, err := e.store.ApplyAgentEvents(t.Context(), e.owner, e.sandbox, &agentwire.EventsRequest{BootID: "boot-2", Items: []agentwire.Item{
		{Seq: 1, Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: p.Run.ID, Status: agentwire.PromptRunning}},
	}}, time.Now()); err != nil {
		t.Fatalf("old outbox: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if n := toBoot2.Load(); n != 0 {
		t.Fatalf("p sent to boot-2 %d times; it ran in boot-1, want never", n)
	}
	run, err := e.store.AgentPromptRunOf(t.Context(), e.owner, e.sandbox, p.Run.ID)
	if err != nil || run.Status != agentwire.PromptInterrupted {
		t.Fatalf("p after the old outbox: %+v %v; want interrupted", run, err)
	}
	if st := e.command(t, p.Run.ID).State; st != db.AgentCommandDone {
		t.Fatalf("p's command = %s, want done", st)
	}
}

// dispatchTestLoggedIn is the harnesses of a fixture hello: every one installed and signed
// in inside the sandbox, the hello of a sandbox ready for every harness.
func dispatchTestLoggedIn() []agentwire.HarnessState {
	var out []agentwire.HarnessState
	for _, p := range agentwire.Providers() {
		out = append(out, agentwire.HarnessState{Provider: p, Installed: true, LocalLogin: true})
	}
	return out
}
