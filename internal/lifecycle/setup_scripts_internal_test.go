package lifecycle

// The setup scripts' loop (setup_scripts.go) against the node fake, which runs
// the scripts with bash on this machine, in the VM's directory. The store is in
// memory and keeps the rules of internal/db/setup_scripts.go, whose SQL has its
// own tests there. The scripts only write under the fake's home directory.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// scriptStore is the scripts of some sandboxes, in memory.
type scriptStore struct {
	Store // every other call would panic

	mu        sync.Mutex
	sandboxes map[string]*scriptSandbox
	// hook runs at the start of every call; an error is the call's.
	hook func(ctx context.Context, name string) error
	// after runs at the end of every call that succeeded.
	after func(ctx context.Context, name string)
	// dbAhead is how far the database's clock is ahead of the server's: a
	// claim's time and a script's age are the database's.
	dbAhead time.Duration
}

type scriptSandbox struct {
	sbx      db.Sandbox
	scripts  []db.SetupScript // the repositories' in order, then the create's
	texts    map[int]string
	env      map[string]string
	perCall  bool
	feature  bool
	nextID   uint32
	results  map[int]db.ScriptResult
	observed []db.CommandObservation
	looks    []time.Duration
	claims   int
}

func (s *scriptStore) enter(ctx context.Context, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.hook != nil {
		return s.hook(ctx, name)
	}
	return nil
}

func (s *scriptStore) leave(ctx context.Context, name string) {
	if s.after != nil {
		s.after(ctx, name)
	}
}

func (s *scriptStore) sandbox(id string) *scriptSandbox {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sandboxes[id]
}

func (s *scriptStore) DueSetupScripts(ctx context.Context, limit int, _ time.Duration) ([]db.DueSetup, error) {
	if err := s.enter(ctx, "DueSetupScripts"); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []db.DueSetup
	for _, id := range slices.Sorted(maps.Keys(s.sandboxes)) {
		sb := s.sandboxes[id]
		if len(out) < limit && slices.ContainsFunc(sb.scripts, func(c db.SetupScript) bool {
			return c.Status == db.SetupStatusPending || c.Status == db.SetupStatusRunning
		}) {
			out = append(out, db.DueSetup{SandboxID: id, OwnerID: sb.sbx.OwnerID})
		}
	}
	return out, nil
}

func (s *scriptStore) LookAtSetupScriptsIn(ctx context.Context, _ uuid.UUID, id string, after time.Duration) error {
	if err := s.enter(ctx, "LookAtSetupScriptsIn"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sandboxes[id].looks = append(s.sandboxes[id].looks, after)
	return nil
}

func (s *scriptStore) SandboxSetupScripts(ctx context.Context, _ uuid.UUID, id string) (db.SetupScripts, error) {
	if err := s.enter(ctx, "SandboxSetupScripts"); err != nil {
		return db.SetupScripts{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.sandboxes[id]
	if sb == nil {
		return db.SetupScripts{}, db.ErrNotFound
	}
	out := db.SetupScripts{Sandbox: sb.sbx, Scripts: slices.Clone(sb.scripts)}
	for i, sc := range out.Scripts {
		if sc.Claimed {
			out.Scripts[i].Age = max(time.Now().Add(s.dbAhead).Sub(sc.ClaimedAt), 0)
		}
	}
	out.Open = out.Next() != nil
	return out, nil
}

func (s *scriptStore) ClaimSetupScript(ctx context.Context, _ uuid.UUID, id string, c db.ScriptClaim) (db.SetupScript, error) {
	if err := s.enter(ctx, "ClaimSetupScript"); err != nil {
		return db.SetupScript{}, err
	}
	s.mu.Lock()
	sb := s.sandboxes[id]
	switch {
	case !readyState(sb.sbx.State):
		s.mu.Unlock()
		return db.SetupScript{}, db.ErrInvalidState
	case sb.sbx.NodeID == nil || *sb.sbx.NodeID != c.NodeID:
		s.mu.Unlock()
		return db.SetupScript{}, db.ErrSandboxMoved
	case sb.sbx.LifecycleGeneration != c.Generation,
		slices.ContainsFunc(sb.scripts, func(o db.SetupScript) bool { return o.Claimed && !o.Finished }):
		s.mu.Unlock()
		return db.SetupScript{}, db.ErrConflict
	}
	at := slices.IndexFunc(sb.scripts, func(o db.SetupScript) bool { return o.Position == c.Position })
	cur := &sb.scripts[at]
	if cur.Claimed || cur.Status != db.SetupStatusPending {
		s.mu.Unlock()
		return db.SetupScript{}, db.ErrConflict
	}
	sb.nextID++
	sb.claims++
	cur.Claimed, cur.ClaimedAt, cur.Status, cur.Generation = true, time.Now().Add(s.dbAhead), db.SetupStatusRunning, c.Generation
	cur.ProcessID, cur.CommandID = sb.nextID, fmt.Sprintf("cmd_%012d", sb.nextID)
	out := *cur
	s.mu.Unlock()
	s.leave(ctx, "ClaimSetupScript")
	return out, nil
}

func (s *scriptStore) SetupScriptText(ctx context.Context, _ uuid.UUID, id string, c db.SetupScript) (string, error) {
	if err := s.enter(ctx, "SetupScriptText"); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	text, ok := s.sandboxes[id].texts[c.Position]
	if !ok {
		return "", db.ErrNotFound
	}
	return text, nil
}

func (s *scriptStore) SetupScriptEnv(ctx context.Context, _ uuid.UUID, id string) (map[string]string, bool, error) {
	if err := s.enter(ctx, "SetupScriptEnv"); err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.sandboxes[id].env), s.sandboxes[id].perCall, nil
}

func (s *scriptStore) SetupScriptStarted(ctx context.Context, _ uuid.UUID, id string, c db.SetupScript) error {
	if err := s.enter(ctx, "SetupScriptStarted"); err != nil {
		return err
	}
	s.mu.Lock()
	sb := s.sandboxes[id]
	at := slices.IndexFunc(sb.scripts, func(o db.SetupScript) bool { return o.CommandID == c.CommandID && c.CommandID != "" })
	if at >= 0 && !sb.scripts[at].Finished {
		sb.scripts[at].Started = true
	}
	s.mu.Unlock()
	s.leave(ctx, "SetupScriptStarted")
	return nil
}

func (s *scriptStore) FinishSetupScript(ctx context.Context, _ uuid.UUID, id string, c db.SetupScript, r db.ScriptResult) error {
	if err := s.enter(ctx, "FinishSetupScript"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sb := s.sandboxes[id]
	at := slices.IndexFunc(sb.scripts, func(o db.SetupScript) bool { return o.Position == c.Position })
	cur := &sb.scripts[at]
	switch {
	case cur.Status != db.SetupStatusPending && cur.Status != db.SetupStatusRunning,
		c.CommandID == "" && cur.Claimed,
		c.CommandID != "" && cur.CommandID != c.CommandID:
		return db.ErrConflict
	}
	cur.Status, cur.Reason, cur.Finished = r.Status, r.Reason, cur.Claimed
	if sb.results == nil {
		sb.results = map[int]db.ScriptResult{}
	}
	sb.results[c.Position] = r
	return nil
}

func (s *scriptStore) ObserveCommand(ctx context.Context, _ uuid.UUID, id string, _ uint32, obs db.CommandObservation) (db.CommandRecord, error) {
	if err := s.enter(ctx, "ObserveCommand"); err != nil {
		return db.CommandRecord{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sandboxes[id].observed = append(s.sandboxes[id].observed, obs)
	return db.CommandRecord{}, nil
}

func (s *scriptStore) NodeHasFeature(ctx context.Context, _, _ string) (bool, error) {
	if err := s.enter(ctx, "NodeHasFeature"); err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sb := range s.sandboxes {
		return sb.feature, nil
	}
	return false, nil
}

func (s *scriptStore) SandboxRepositories(_ context.Context, _ uuid.UUID, _ string, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error) {
	out := map[uuid.UUID]db.Repository{}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sb := range s.sandboxes {
		for _, c := range sb.scripts {
			if slices.Contains(ids, c.RepositoryID) {
				out[c.RepositoryID] = db.Repository{ID: c.RepositoryID, FullName: "acme/" + c.Directory}
			}
		}
	}
	return out, nil
}

// scriptClient is the node fake as a client, with a hook around every call.
type scriptClient struct {
	nodev1.NodeClient
	n *nodefake.Node

	mu     sync.Mutex
	starts []*nodev1.StartProcessRequest
	calls  map[string]int
	onCall func(ctx context.Context, name string, do func() error) error
	fail   error // every call fails with it
	// rewrite changes what GetProcess answers.
	rewrite func(p *nodev1.Process)
}

func (c *scriptClient) call(ctx context.Context, name string, do func() error) error {
	c.mu.Lock()
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[name]++
	fail, hook := c.fail, c.onCall
	c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return status.FromContextError(err).Err()
	}
	if fail != nil {
		return fail
	}
	if hook != nil {
		return hook(ctx, name, do)
	}
	return do()
}

func (c *scriptClient) count(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[name]
}

func (c *scriptClient) GetVM(ctx context.Context, req *nodev1.GetVMRequest, _ ...grpc.CallOption) (vm *nodev1.VM, err error) {
	err = c.call(ctx, "GetVM", func() (err error) { vm, err = c.n.GetVM(ctx, req); return err })
	return vm, err
}

func (c *scriptClient) StartProcess(ctx context.Context, req *nodev1.StartProcessRequest, _ ...grpc.CallOption) (p *nodev1.Process, err error) {
	c.mu.Lock()
	c.starts = append(c.starts, req)
	c.mu.Unlock()
	err = c.call(ctx, "StartProcess", func() (err error) { p, err = c.n.StartProcess(ctx, req); return err })
	return p, err
}

func (c *scriptClient) GetProcess(ctx context.Context, req *nodev1.GetProcessRequest, _ ...grpc.CallOption) (out *nodev1.ProcessOutput, err error) {
	err = c.call(ctx, "GetProcess", func() (err error) { out, err = c.n.GetProcess(ctx, req); return err })
	if err == nil && c.rewrite != nil {
		c.rewrite(out.GetProcess())
	}
	return out, err
}

func (c *scriptClient) KillProcess(ctx context.Context, req *nodev1.KillProcessRequest, _ ...grpc.CallOption) (out *nodev1.KillProcessResponse, err error) {
	err = c.call(ctx, "KillProcess", func() (err error) { out, err = c.n.KillProcess(ctx, req); return err })
	return out, err
}

// scriptRig is one ready sandbox on one fake node, and its scripts.
type scriptRig struct {
	store  *scriptStore
	client *scriptClient
	logs   *bytes.Buffer
	home   string
	id     string
	// timeout is the workers' setup timeout; zero is the default.
	timeout time.Duration
	// guards counts the guarded steps; inGuard is set during one.
	mu      sync.Mutex
	guards  int
	inGuard bool
}

const scriptSandboxID = "bx_scripts"

// newScriptRig makes a ready sandbox with the repositories' scripts (directory:
// text) and, when create is not "", the create's script.
func newScriptRig(t *testing.T, create string, repos ...[2]string) *scriptRig {
	t.Helper()
	root := t.TempDir()
	n := nodefake.New("node-a", root)
	if _, err := n.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: scriptSandboxID, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	}); err != nil {
		t.Fatal(err)
	}
	r := &scriptRig{
		store:  &scriptStore{sandboxes: map[string]*scriptSandbox{}},
		client: &scriptClient{n: n},
		logs:   &bytes.Buffer{},
		home:   filepath.Join(root, "vms", scriptSandboxID, "home", "user"),
		id:     scriptSandboxID,
	}
	sb := &scriptSandbox{
		sbx: db.Sandbox{ID: scriptSandboxID, OwnerID: uuid.NewV7(), State: db.StateReady, NodeID: new("node-a"),
			Monitoring: true, EnvDelivery: db.EnvDeliveryApplied, EnvironmentRevision: 1},
		texts:   map[int]string{},
		env:     map[string]string{"TOKEN": "planted-variable-value", "SHORT": "1"},
		feature: true,
	}
	// The variables are in the guest, as after the start's ApplyEnvironment.
	if _, err := n.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{
		SandboxId: scriptSandboxID, Revision: 1, Env: sb.env, OpenIngress: true,
	}); err != nil {
		t.Fatal(err)
	}
	for i, repo := range repos {
		if err := os.MkdirAll(filepath.Join(r.home, repo[0]), 0o755); err != nil {
			t.Fatal(err)
		}
		sb.scripts = append(sb.scripts, db.SetupScript{Position: i, RepositoryID: uuid.NewV7(), Directory: repo[0],
			CloneStatus: db.CloneCloned, Status: db.SetupStatusPending})
		sb.texts[i] = repo[1]
	}
	if create != "" {
		sb.scripts = append(sb.scripts, db.SetupScript{Position: db.SetupScriptCreate, Status: db.SetupStatusPending})
		sb.texts[db.SetupScriptCreate] = create
	}
	r.store.sandboxes[scriptSandboxID] = sb
	return r
}

// worker is a new lifecycle process.
func (r *scriptRig) worker(t *testing.T) *Worker {
	t.Helper()
	w, err := New(Options{
		Store:        r.store,
		Dial:         func(string) (NodeClient, io.Closer, error) { return r.client, io.NopCloser(nil), nil },
		Logger:       slog.New(slog.NewTextHandler(r.logs, nil)),
		SetupTimeout: r.timeout,
	})
	if err != nil {
		t.Fatal(err)
	}
	w.scriptGuardFor = func(ctx context.Context, _ db.Sandbox) (context.Context, func(), error) {
		r.mu.Lock()
		r.guards++
		r.inGuard = true
		r.mu.Unlock()
		return ctx, func() {
			r.mu.Lock()
			r.inGuard = false
			r.mu.Unlock()
		}, nil
	}
	return w
}

// sb is the sandbox's state; a test changes it only between rounds.
func (r *scriptRig) sb() *scriptSandbox { return r.store.sandbox(r.id) }

// look is one round of a new lifecycle process with ctx.
func (r *scriptRig) look(t *testing.T, ctx context.Context) {
	t.Helper()
	if _, err := r.worker(t).setupRound(ctx); err != nil && ctx.Err() == nil {
		t.Fatal(err)
	}
}

// settle looks until no script waits or runs, for at most 10 s.
func (r *scriptRig) settle(t *testing.T) {
	t.Helper()
	w := r.worker(t)
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		st, err := r.store.SandboxSetupScripts(t.Context(), uuid.UUID{}, r.id)
		if err != nil {
			t.Fatal(err)
		}
		if st.Next() == nil {
			return
		}
		if _, err := w.setupRound(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatalf("the scripts did not end: %+v", r.sb().scripts)
}

// file reads a file under the home directory; "" when it is missing.
func (r *scriptRig) file(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.home, name))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	return string(b)
}

func (r *scriptRig) result(pos int) db.ScriptResult { return r.sb().results[pos] }

// TestSetupScriptOnce: the lifecycle process is killed at each point of S1, and
// the next process finishes the script. It begins once, with one process id.
func TestSetupScriptOnce(t *testing.T) {
	const script = "echo began >> began.log; sleep 0.2"
	for _, tc := range []struct {
		name string
		kill func(r *scriptRig, cancel context.CancelFunc)
	}{
		{"before the claim", func(r *scriptRig, cancel context.CancelFunc) {
			r.store.hook = func(ctx context.Context, name string) error {
				if name == "ClaimSetupScript" {
					cancel()
					return ctx.Err()
				}
				return nil
			}
		}},
		{"between the claim and StartProcess", func(r *scriptRig, cancel context.CancelFunc) {
			r.store.after = func(_ context.Context, name string) {
				if name == "ClaimSetupScript" {
					cancel()
				}
			}
		}},
		{"after StartProcess, before it is recorded", func(r *scriptRig, cancel context.CancelFunc) {
			r.client.onCall = func(_ context.Context, name string, do func() error) error {
				err := do()
				if name == "StartProcess" {
					cancel()
				}
				return err
			}
		}},
		{"while the script runs", func(r *scriptRig, cancel context.CancelFunc) {
			r.store.after = func(_ context.Context, name string) {
				if name == "SetupScriptStarted" {
					cancel()
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScriptRig(t, script)
			ctx, cancel := context.WithCancel(t.Context())
			tc.kill(r, cancel)
			r.look(t, ctx)
			if ctx.Err() == nil {
				t.Fatal("the kill point was not reached")
			}
			r.store.hook, r.store.after, r.client.onCall = nil, nil, nil
			r.settle(t)
			if got := strings.Count(r.file(t, "began.log"), "began"); got != 1 {
				t.Errorf("the script began %d times", got)
			}
			ids := map[uint32]bool{}
			for _, req := range r.client.starts {
				ids[req.GetProcessId()] = true
			}
			if len(ids) != 1 || r.sb().claims != 1 {
				t.Errorf("process ids %v, claims %d", ids, r.sb().claims)
			}
			if got := r.result(db.SetupScriptCreate); got.Status != db.SetupStatusDone {
				t.Errorf("result %+v", got)
			}
		})
	}
}

// TestSetupScriptOrder: the repositories' scripts in order, each in its
// directory, then the create's in the home directory. A repository without its
// clone has no script run.
func TestSetupScriptOrder(t *testing.T) {
	r := newScriptRig(t, `echo "create $PWD" >> ../order.log`,
		[2]string{"web", `echo "web $PWD" >> ../../order.log`},
		[2]string{"gone", `echo gone >> ../../order.log`},
		[2]string{"api", `echo "api $PWD" >> ../../order.log`})
	r.sb().scripts[1].CloneStatus = db.CloneFailed
	r.settle(t)
	got := strings.Split(strings.TrimSpace(r.file(t, "../order.log")), "\n")
	want := []string{"web " + filepath.Join(r.home, "web"), "api " + filepath.Join(r.home, "api"), "create " + r.home}
	if !slices.Equal(got, want) {
		t.Fatalf("ran %q, want %q", got, want)
	}
	if res := r.result(1); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonNotCloned {
		t.Fatalf("the script without its clone: %+v", res)
	}
	for _, req := range r.client.starts {
		if !strings.HasPrefix(req.GetCwd(), "/home/user") {
			t.Errorf("cwd %q", req.GetCwd())
		}
	}
}

// TestSetupScriptSecrets: the script's text is in no command, log or record;
// the end of stderr is kept without the values of variables, GitHub tokens or
// the script's lines. The control shows that the search finds them.
func TestSetupScriptSecrets(t *testing.T) {
	const script = "set -x\n: planted-traced-line\n" +
		"echo \"$TOKEN ghp_plantedtoken12345 visible-error\" >&2\n" +
		"exit 3"
	r := newScriptRig(t, script)
	r.settle(t)
	res := r.result(db.SetupScriptCreate)
	if res.Status != db.SetupStatusFailed || res.ExitCode == nil || *res.ExitCode != 3 || res.Reason != "" {
		t.Fatalf("result %+v", res)
	}
	if !strings.Contains(res.Error, "visible-error") {
		t.Fatalf("the error lost its text: %q", res.Error)
	}
	req := r.client.starts[0]
	texts := map[string]string{"error": res.Error, "command": req.GetCommand(), "logs": r.logs.String()}
	for name, text := range texts {
		for _, secret := range []string{"planted", "ghp_"} {
			if strings.Contains(text, secret) {
				t.Errorf("%s holds %q: %q", name, secret, text)
			}
		}
	}
	// The control: the guest's own log has what the search looks for.
	raw, err := r.client.n.GetProcess(t.Context(), &nodev1.GetProcessRequest{SandboxId: r.id, ProcessId: req.GetProcessId()})
	if err != nil || !strings.Contains(string(raw.GetStderr()), "planted-variable-value") ||
		!strings.Contains(string(raw.GetStderr()), "ghp_planted") || req.GetEnv()[setupScriptVar] != script {
		t.Fatalf("the control: %v %q", err, raw.GetStderr())
	}
	if req.GetCommand() != setupScriptCommand(req.GetCommandId()) || !req.GetCapture().GetEnabled() {
		t.Fatalf("command %q, capture %v", req.GetCommand(), req.GetCapture())
	}
	if len(r.sb().observed) == 0 || r.sb().observed[len(r.sb().observed)-1].Status != db.CommandExited {
		t.Fatalf("the record: %+v", r.sb().observed)
	}
}

// TestSetupScriptShell: the script is gone from the environment before it runs,
// and the first failing command ends it.
func TestSetupScriptShell(t *testing.T) {
	for _, tc := range []struct {
		script string
		exit   int32
	}{
		{`if [ -n "${` + setupScriptVar + `+x}" ]; then exit 9; fi`, 0},
		{"false\necho after > after.log", 1},
	} {
		r := newScriptRig(t, tc.script)
		r.settle(t)
		res := r.result(db.SetupScriptCreate)
		if res.ExitCode == nil || *res.ExitCode != tc.exit || r.file(t, "after.log") != "" {
			t.Errorf("%q: %+v, after %q", tc.script, res, r.file(t, "after.log"))
		}
	}
}

// TestSetupScriptSyntaxError: bash quotes the script's line after a syntax
// error; the line is not kept.
// A line shorter than the values that are cut goes by the quote alone.
func TestSetupScriptSyntaxError(t *testing.T) {
	for _, tc := range []struct{ script, secret string }{
		{"echo fine\nif then planted-syntax fi\n", "planted"},
		{"echo fine\nfi;fi\n", "fi;fi"},
	} {
		r := newScriptRig(t, tc.script)
		r.settle(t)
		res := r.result(db.SetupScriptCreate)
		if res.Status != db.SetupStatusFailed || res.ExitCode == nil || *res.ExitCode == 0 {
			t.Fatalf("result %+v", res)
		}
		if strings.Contains(res.Error, tc.secret) || !strings.Contains(res.Error, "syntax error") {
			t.Fatalf("error %q", res.Error)
		}
	}
}

// TestOutputCleanBashQuote: a line in which bash quotes the script goes, however
// short; bash's other lines stay. Some versions quote the line after a syntax
// error of eval, others don't, so this is not left to the bash at hand.
func TestOutputCleanBashQuote(t *testing.T) {
	for in, want := range map[string]string{
		"bash: eval: line 2: syntax error near unexpected token `fi'\nbash: eval: line 2: `fi;fi'\n": "bash: eval: line 2: syntax error near unexpected token `fi'",
		"bash: line 7: `x'\nafter\n": "after",
		"the line: `quoted' stays\n": "the line: `quoted' stays",
	} {
		tail := outputTail{}
		tail.add([]byte(in))
		if got := tail.clean(nil); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

// TestSetupScriptMonitoringOff: no record, no capture and no text, only the reason
// and the exit code.
func TestSetupScriptMonitoringOff(t *testing.T) {
	r := newScriptRig(t, "echo visible-error >&2; exit 4")
	r.sb().sbx.Monitoring = false
	r.settle(t)
	res := r.result(db.SetupScriptCreate)
	if res.Status != db.SetupStatusFailed || res.ExitCode == nil || *res.ExitCode != 4 || res.Error != "" {
		t.Fatalf("result %+v", res)
	}
	if len(r.sb().observed) != 0 || r.client.starts[0].GetCapture().GetEnabled() {
		t.Fatalf("recorded %d observations, capture %v", len(r.sb().observed), r.client.starts[0].GetCapture())
	}
}

// TestSetupScriptTimeout: a script over the limit is killed and failed, and the
// next one runs.
func TestSetupScriptTimeout(t *testing.T) {
	r := newScriptRig(t, "echo after >> after.log", [2]string{"web", "echo slow-error >&2; sleep 30"})
	r.timeout = 300 * time.Millisecond
	start := time.Now()
	r.settle(t)
	if res := r.result(0); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonTimedOut || !strings.Contains(res.Error, "slow-error") {
		t.Fatalf("result %+v", res)
	}
	if r.client.count("KillProcess") != 1 || r.file(t, "after.log") != "after\n" {
		t.Fatalf("kills %d, after %q", r.client.count("KillProcess"), r.file(t, "after.log"))
	}
	if time.Since(start) > 8*time.Second {
		t.Fatal("the kill took the whole script")
	}
}

// TestSetupScriptTimeoutDatabaseClock: the limit is the database's. A database
// an hour ahead of the server claims a script an hour in the server's future;
// its age past the limit still kills it.
func TestSetupScriptTimeoutDatabaseClock(t *testing.T) {
	r := newScriptRig(t, "", [2]string{"web", "echo slow-error >&2; sleep 30"})
	r.timeout = 300 * time.Millisecond
	r.store.mu.Lock()
	r.store.dbAhead = time.Hour
	r.store.mu.Unlock()
	r.settle(t)
	if res := r.result(0); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonTimedOut {
		t.Fatalf("result %+v", res)
	}
	if r.client.count("KillProcess") != 1 {
		t.Fatalf("kills %d", r.client.count("KillProcess"))
	}
}

// TestSetupScriptInterrupted: a claim of an earlier boot, or of a sandbox that
// stopped, ends without another StartProcess; a reboot of the guest while it
// runs ends it too, and it does not begin again.
func TestSetupScriptInterrupted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		started bool
		change  func(r *scriptRig)
	}{
		{"claimed, then a new boot", false, func(r *scriptRig) { r.sb().sbx.LifecycleGeneration++ }},
		{"claimed, then a stop", false, func(r *scriptRig) { r.sb().sbx.State = db.StateArchiving }},
		{"running, then a stop", true, func(r *scriptRig) { r.sb().sbx.State = db.StateArchived }},
		{"running, then the VM is gone from its node", true, func(r *scriptRig) {
			waitScriptFile(r, "began.log")
			if _, err := r.client.n.DeleteVM(context.Background(), &nodev1.DeleteVMRequest{SandboxId: r.id}); err != nil {
				panic(err)
			}
		}},
		{"running, then the guest rebooted", true, func(r *scriptRig) {
			waitScriptFile(r, "began.log")
			if _, err := r.client.n.StopVM(context.Background(), &nodev1.StopVMRequest{SandboxId: r.id}); err != nil {
				panic(err)
			}
			if _, err := r.client.n.StartVM(context.Background(), &nodev1.StartVMRequest{SandboxId: r.id}); err != nil {
				panic(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScriptRig(t, "echo began >> began.log; sleep 30")
			ctx, cancel := context.WithCancel(t.Context())
			r.store.after = func(_ context.Context, name string) {
				if !tc.started && name == "ClaimSetupScript" || tc.started && name == "SetupScriptStarted" {
					cancel()
				}
			}
			r.look(t, ctx)
			r.store.after = nil
			tc.change(r) // no round runs: setupRound waits for its looks
			starts := len(r.client.starts)
			r.settle(t)
			if res := r.result(db.SetupScriptCreate); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonInterrupted {
				t.Fatalf("result %+v", res)
			}
			if len(r.client.starts) != starts {
				t.Fatal("StartProcess was called again")
			}
			if _, err := os.Stat(r.home); err != nil {
				return // the disk went with the VM
			}
			if got := strings.Count(r.file(t, "began.log"), "began"); tc.started && got != 1 || !tc.started && got != 0 {
				t.Fatalf("began %d times", got)
			}
		})
	}
}

// waitScriptFile waits up to 5 s for a file under the home directory.
func waitScriptFile(r *scriptRig, name string) {
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(r.home, name)); err == nil {
			return
		}
	}
}

// TestSetupScriptNotOurs: a process id that the guest already has with another
// command is not ours: failed, unknown, never done.
//
// The guest answers in three ways: it hands back the other process, it refuses
// the ids, or later it shows another command at the id.
func TestSetupScriptNotOurs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		other   *nodev1.StartProcessRequest
		later   bool
		started bool
	}{
		{"the id is another process", &nodev1.StartProcessRequest{ProcessId: 1, Command: "true"}, false, false},
		{"the id is another captured command", &nodev1.StartProcessRequest{ProcessId: 1, Command: "true",
			CommandId: "cmd_other", Capture: &nodev1.Capture{Enabled: true}}, false, false},
		{"another command shows up at the id", nil, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newScriptRig(t, "echo began >> began.log; sleep 0.2")
			if tc.other != nil {
				tc.other.SandboxId = r.id
				if _, err := r.client.n.StartProcess(t.Context(), tc.other); err != nil {
					t.Fatal(err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			if tc.later {
				r.client.rewrite = func(p *nodev1.Process) { p.Command = "sleep 1" }
			}
			r.settle(t)
			if res := r.result(db.SetupScriptCreate); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonUnknown {
				t.Fatalf("result %+v", res)
			}
			if got := r.file(t, "began.log") != ""; got != tc.started {
				t.Fatalf("the script began: %v", got)
			}
			if got := r.sb().scripts[0].Started; got != tc.started {
				t.Fatalf("recorded as started: %v", got)
			}
		})
	}
}

// TestSetupScriptTooLarge: a script that does not fit in one call with the
// variables fails before anything is started.
func TestSetupScriptTooLarge(t *testing.T) {
	r := newScriptRig(t, "true")
	r.sb().env["BIG"] = strings.Repeat("x", maxCallEnvBytes-10)
	r.settle(t)
	if res := r.result(db.SetupScriptCreate); res.Status != db.SetupStatusFailed || res.Reason != db.ScriptReasonTooLarge {
		t.Fatalf("result %+v", res)
	}
	if len(r.client.starts) != 0 || r.sb().claims != 0 {
		t.Fatal("something was started")
	}
	if fitsOneCall(nil, strings.Repeat("x", maxCallVarBytes)) || !fitsOneCall(map[string]string{"A": "b"}, "true") {
		t.Fatal("fitsOneCall")
	}
}

// TestSetupScriptOldGuest: a guest agent too old for ApplyEnvironment gets the
// variables with the call.
func TestSetupScriptOldGuest(t *testing.T) {
	r := newScriptRig(t, `test "$TOKEN" = planted-variable-value`)
	r.sb().perCall = true
	r.settle(t)
	if res := r.result(db.SetupScriptCreate); res.Status != db.SetupStatusDone {
		t.Fatalf("result %+v", res)
	}
	if r.client.starts[0].GetEnv()["TOKEN"] == "" {
		t.Fatal("no variables in the call")
	}
}

// TestSetupScriptGuard: the guard is held for the start only, never while the
// script runs.
func TestSetupScriptGuard(t *testing.T) {
	r := newScriptRig(t, "sleep 0.3")
	var guardedGets int
	r.client.onCall = func(_ context.Context, name string, do func() error) error {
		r.mu.Lock()
		if name == "GetProcess" && r.inGuard {
			guardedGets++
		}
		r.mu.Unlock()
		return do()
	}
	r.settle(t)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.guards != 1 || guardedGets != 0 || r.client.count("GetProcess") == 0 {
		t.Fatalf("guards %d, guarded GetProcess %d, GetProcess %d", r.guards, guardedGets, r.client.count("GetProcess"))
	}
}

// TestSetupScriptNodeDown: a node that fails gets one call per round, however
// many of its sandboxes are due.
func TestSetupScriptNodeDown(t *testing.T) {
	r := newScriptRig(t, "true")
	for i := range 5 {
		sb := *r.sb()
		sb.sbx.ID = fmt.Sprintf("%s_%d", r.id, i)
		sb.scripts = slices.Clone(sb.scripts)
		r.store.sandboxes[sb.sbx.ID] = &sb
	}
	r.client.fail = status.Error(codes.Unavailable, "the node is gone")
	r.look(t, t.Context())
	if got := r.client.count("GetVM") + r.client.count("StartProcess"); got != 1 {
		t.Fatalf("%d calls in one round", got)
	}
	r.client.fail = nil
	r.look(t, t.Context())
	if got := r.client.count("GetVM"); got != 7 {
		t.Fatalf("the next round, with the node back: %d GetVM in all, want 1 + 6", got)
	}
}
