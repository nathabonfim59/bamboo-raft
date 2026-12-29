package lifecycle

// The pipeline of environment.go against the fake node, with the store's four
// transactions in memory. The same paths through the real store and the job queue
// are in environment_integration_test.go.

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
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
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// envStore is the row, the claim and the plan of one sandbox.
type envStore struct {
	Store // every other call would panic

	sbx      db.Sandbox
	plan     db.EnvironmentPlan // Revision is filled in
	claimed  bool
	needs    bool
	beginErr error
	records  []db.EnvironmentRecord
	aiBoots  []int64  // the generations BeginAIBoot was called with
	withheld []string // the reasons RecordAICredentialsWithheld was called with

	// due are the SSH keys that must go, until a removal is recorded; keysGone
	// is what each record said of all keys (access_internal_test.go).
	due      []string
	keysGone []bool
	// suspended is the wallet's suspension (sshingress_internal_test.go).
	suspended bool

	// setup and what follows serve setup_internal_test.go.
	setup   memSetup
	onStep  func(name string)
	watched sync.Mutex
	seen    *db.Sandbox // the row watchStart reads; nil: still starting
}

func (s *envStore) fence(generation int64, revision uint64) error {
	switch {
	case !s.claimed:
		return db.ErrJobNotLeased
	case s.sbx.LifecycleGeneration != generation,
		!db.StartingState(s.sbx.State) && !readyState(s.sbx.State),
		revision != 0 && s.sbx.EnvironmentRevision != int64(revision):
		return db.ErrConflict
	}
	return nil
}

func (s *envStore) SandboxNeedsEnvironment(context.Context, uuid.UUID, string) (bool, error) {
	return s.needs, nil
}

func (s *envStore) DecryptSandboxEnvForNode(context.Context, uuid.UUID, string) (map[string]string, error) {
	return s.plan.Env, nil
}

func (s *envStore) BeginEnvironment(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64) (db.EnvironmentPlan, error) {
	if err := cmpErr(s.beginErr, s.fence(generation, 0)); err != nil {
		return db.EnvironmentPlan{}, err
	}
	s.sbx.EnvironmentRevision++
	plan := s.respect(s.plan)
	plan.Revision = uint64(s.sbx.EnvironmentRevision)
	return plan, nil
}

func (s *envStore) RecordEnvironment(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, r db.EnvironmentRecord) (db.Sandbox, error) {
	if err := s.fence(r.LifecycleGeneration, r.Revision); err != nil {
		return db.Sandbox{}, err
	}
	s.records = append(s.records, r)
	s.sbx.EnvDelivery = r.Delivery
	if s.sbx.State == db.StateProvisioning {
		s.sbx.State = db.StateProvisioned
	}
	s.step("RecordEnvironment")
	return s.sbx, nil
}

func (s *envStore) RecordAICredentialsWithheld(_ context.Context, _ uuid.UUID, _ string, _ int64, reason string) error {
	s.withheld = append(s.withheld, reason)
	return nil
}

func (s *envStore) BeginAIBoot(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64) error {
	s.aiBoots = append(s.aiBoots, generation)
	return s.fence(generation, 0)
}

func (s *envStore) CheckOpenIngress(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, revision uint64) error {
	return s.fence(generation, revision)
}

func (s *envStore) DueSSHKeys(context.Context, uuid.UUID, string) (db.SSHKeyRemoval, error) {
	return db.SSHKeyRemoval{Fingerprints: s.due}, nil
}

func (s *envStore) DueTunnels(context.Context, uuid.UUID, string) ([]db.Tunnel, error) {
	return nil, nil
}

func (s *envStore) TunnelsEnded(context.Context, uuid.UUID, string, []db.Tunnel) error {
	return nil
}

func (s *envStore) AccountSuspended(context.Context, uuid.UUID) (bool, error) {
	return s.suspended, nil
}

func (s *envStore) SSHKeysRemoved(_ context.Context, _ uuid.UUID, _ string, _ db.SSHKeyRemoval, all bool) error {
	s.due, s.keysGone = nil, append(s.keysGone, all)
	return nil
}

func cmpErr(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// envClient is the fake node as a client. onApply, when set, stands between.
type envClient struct {
	nodev1.NodeClient
	n *nodefake.Node

	applies, opens []*nodev1.ApplyEnvironmentRequest
	onApply        func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error)
	onExec         func(req *nodev1.ExecRequest) []*nodev1.ExecEvent
	// onCall stands around every file call.
	onCall func(name string, do func() error) error
	// hang keeps a command's stream open after its events until the call ends.
	hang   bool
	starts int
	// onRemoveKeys is the answer to RemoveSSHKeys; nil is success.
	onRemoveKeys func(req *nodev1.RemoveSSHKeysRequest) error
	// noLogins makes the node one that cannot wipe logins.
	noLogins bool
	// onSetSSHIngress answers SetSSHIngress in place of the fake when it returns
	// an error; ingressCalls logs each SetSSHIngress ("set open=<bool>") and each
	// open of the hold ("open"), in order (sshingress_internal_test.go).
	onSetSSHIngress func(req *nodev1.SetSSHIngressRequest) error
	ingressCalls    []string
}

func (c *envClient) SetSSHIngress(ctx context.Context, req *nodev1.SetSSHIngressRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	c.ingressCalls = append(c.ingressCalls, fmt.Sprintf("set open=%t", req.GetOpen()))
	if c.onSetSSHIngress != nil {
		if err := c.onSetSSHIngress(req); err != nil {
			return nil, err
		}
	}
	return c.n.SetSSHIngress(ctx, req)
}

func (c *envClient) RemoveSSHKeys(_ context.Context, req *nodev1.RemoveSSHKeysRequest, _ ...grpc.CallOption) (*nodev1.RemoveSSHKeysResponse, error) {
	if c.onRemoveKeys != nil {
		if err := c.onRemoveKeys(req); err != nil {
			return nil, err
		}
	}
	return &nodev1.RemoveSSHKeysResponse{}, nil
}

func (c *envClient) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest, _ ...grpc.CallOption) (*nodev1.ApplyEnvironmentResponse, error) {
	if req.GetRevision() == 0 {
		c.opens = append(c.opens, req)
		c.ingressCalls = append(c.ingressCalls, "open")
	} else {
		c.applies = append(c.applies, req)
	}
	do := func() (*nodev1.ApplyEnvironmentResponse, error) { return c.n.ApplyEnvironment(ctx, req) }
	if c.onApply != nil {
		return c.onApply(req, do)
	}
	return do()
}

func (c *envClient) Info(ctx context.Context, req *nodev1.InfoRequest, _ ...grpc.CallOption) (*nodev1.InfoResponse, error) {
	info, err := c.n.Info(ctx, req)
	if err == nil && c.noLogins {
		info.Logins = false
	}
	return info, err
}

func (c *envClient) GetVM(ctx context.Context, req *nodev1.GetVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	return c.n.GetVM(ctx, req)
}

func (c *envClient) StopVM(ctx context.Context, req *nodev1.StopVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	return c.n.StopVM(ctx, req)
}

func (c *envClient) StartVM(ctx context.Context, req *nodev1.StartVMRequest, _ ...grpc.CallOption) (*nodev1.VM, error) {
	c.starts++
	return c.n.StartVM(ctx, req)
}

// envExecStream replays events.
type envExecStream struct {
	grpc.ClientStream
	events []*nodev1.ExecEvent
	hang   <-chan struct{}
}

func (s *envExecStream) Recv() (*nodev1.ExecEvent, error) {
	if len(s.events) == 0 {
		if s.hang != nil {
			select {
			case <-s.hang:
				return nil, status.Error(codes.Canceled, "the call was cancelled")
			case <-time.After(5 * time.Second):
				return nil, status.Error(codes.Internal, "nothing ended the call")
			}
		}
		return nil, io.EOF
	}
	ev := s.events[0]
	s.events = s.events[1:]
	return ev, nil
}

func (c *envClient) Exec(ctx context.Context, req *nodev1.ExecRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	s := &envExecStream{events: c.onExec(req)}
	if c.hang {
		s.hang = ctx.Done()
	}
	return s, nil
}

type envGuard struct{ err error }

func (g *envGuard) Err() error { return g.err }

// envRig is a booted VM of a sandbox in provisioning, held, and everything the
// pipeline needs.
type envRig struct {
	w      *Worker
	store  *envStore
	client *envClient
	guard  *envGuard
	boot   environmentBoot
	lose   func() // ends the claim, as a failed renewal does
	home   string
	logs   *bytes.Buffer
}

const envSandbox = "bx_environment"

func newEnvRig(t *testing.T, hold bool) *envRig {
	t.Helper()
	root := t.TempDir()
	r := &envRig{
		store: &envStore{
			claimed: true,
			sbx:     db.Sandbox{ID: envSandbox, OwnerID: uuid.NewV7(), State: db.StateProvisioning, NodeID: new("node-a")},
			plan: db.EnvironmentPlan{
				Env:            map[string]string{"TOKEN": "planted-value"},
				Files:          []environments.SecretFile{{Path: ".config/app/key", Contents: "planted-contents"}},
				GitCredentials: true,
			},
		},
		client: &envClient{n: nodefake.New("node-a", root)},
		guard:  &envGuard{},
		home:   filepath.Join(root, "vms", envSandbox, "home", "user"),
		logs:   &bytes.Buffer{},
	}
	var err error
	r.w, err = New(Options{
		Store:     r.store,
		Dial:      func(string) (NodeClient, io.Closer, error) { return r.client, io.NopCloser(nil), nil },
		Logger:    slog.New(slog.NewTextHandler(r.logs, nil)),
		RetryBase: time.Millisecond, MaxBackoff: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	vm, err := r.client.n.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: envSandbox, HoldIngress: hold, Resources: &nodev1.Resources{Vcpus: 1, MemoryMib: 512, DiskGib: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	leaseCtx, cancel := context.WithCancelCause(t.Context())
	r.lose = func() { cancel(ErrLeaseLost); r.store.claimed = false }
	job := db.Job{ID: uuid.NewV7(), OwnerID: r.store.sbx.OwnerID, Attempts: 1, MaxAttempts: 5}
	r.boot = environmentBoot{
		job: job, lease: &Lease{job: job, ctx: leaseCtx, cancel: cancel}, guard: r.guard,
		client: r.client, sbx: r.store.sbx, vm: vm, feature: true,
	}
	return r
}

func (r *envRig) start(t *testing.T) (bool, error) {
	t.Helper()
	cleaned, err := r.w.startEnvironment(t.Context(), r.boot.lease.Context(), r.boot)
	return cleaned.scrubbed, err
}

func (r *envRig) env(t *testing.T) nodefake.Environment {
	t.Helper()
	env, ok := r.client.n.Environment(envSandbox)
	if !ok {
		t.Fatal("the fake has no such VM")
	}
	return env
}

// inForce fails unless the planned set is in force and the ingress open.
func (r *envRig) inForce(t *testing.T) {
	t.Helper()
	env := r.env(t)
	if env.IngressHeld || env.Revision != uint64(r.store.sbx.EnvironmentRevision) || !env.GitCredentials ||
		!maps.Equal(env.Env, r.store.plan.Env) || string(env.Files[".config/app/key"].GetContents()) != "planted-contents" {
		t.Fatalf("held=%v revision=%d (stored %d) variables=%d files=%d",
			env.IngressHeld, env.Revision, r.store.sbx.EnvironmentRevision, len(env.Env), len(env.Files))
	}
}

// plant writes a file into the VM's home directory.
func (r *envRig) plant(t *testing.T, path string) string {
	t.Helper()
	full := filepath.Join(r.home, path)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte("of somebody else"), 0o600); err != nil {
		t.Fatal(err)
	}
	return full
}

func there(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func envStatus(code codes.Code) error {
	return status.Error(code, "planted-path in the node's message")
}

func TestEnvironmentStart(t *testing.T) {
	r := newEnvRig(t, true)
	heldInSetup := false
	r.store.setup.files = []db.SetupFile{{Path: "/home/user/a", Content: []byte("x")}}
	r.client.onCall = func(_ string, do func() error) error {
		heldInSetup = r.env(t).IngressHeld && r.store.sbx.State == db.StateProvisioned
		return do()
	}
	scrubbed, err := r.start(t)
	if err != nil || scrubbed {
		t.Fatalf("scrubbed=%v, %v", scrubbed, err)
	}
	r.inForce(t)
	if !heldInSetup {
		t.Error("the setup did not run between the record and the open")
	}
	if len(r.client.applies) != 1 || len(r.client.opens) != 1 {
		t.Errorf("%d applies and %d opens, want one of each", len(r.client.applies), len(r.client.opens))
	}
	if r.client.applies[0].GetOpenIngress() {
		t.Error("the set itself opened the ingress")
	}
	if r.client.applies[0].GetScrub() {
		t.Error("scrubbed without a reason")
	}
}

// TestIngressHeldUntilScrub: nobody gets in before what another environment left
// is gone, also in a VM that an old server booted open.
func TestIngressHeldUntilScrub(t *testing.T) {
	for _, held := range []bool{true, false} {
		t.Run(fmt.Sprintf("booted held=%v", held), func(t *testing.T) {
			r := newEnvRig(t, held)
			r.store.plan.Scrub = true
			r.store.plan.ScrubPaths = []string{".aws/credentials"}
			gone := []string{r.plant(t, ".aws/credentials"), r.plant(t, ".ssh/id_x"), r.plant(t, ".git-credentials")}
			kept := r.plant(t, ".ssh/authorized_keys")
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if !r.env(t).IngressHeld {
					t.Error("the ingress was open when a call arrived")
				}
				if req.GetOpenIngress() && slices.ContainsFunc(gone, there) {
					t.Error("opened before the scrub")
				}
				return do()
			}
			scrubbed, err := r.start(t)
			if err != nil || !scrubbed {
				t.Fatalf("scrubbed=%v, %v", scrubbed, err)
			}
			r.inForce(t)
			if slices.ContainsFunc(gone, there) || !there(kept) {
				t.Error("the scrub left a credential or took authorized_keys")
			}
			if want := map[bool]int{true: 0, false: 1}[held]; r.client.starts != want {
				t.Errorf("%d restarts, want %d", r.client.starts, want)
			}
		})
	}
}

// TestEnvironmentManyScrubPaths: the node takes 256 paths in one call. Every call
// has its own revision, and only after the last is anything recorded or opened.
func TestEnvironmentManyScrubPaths(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.plan.Scrub = true
	for i := range 2*maxScrubPaths + 1 {
		p := fmt.Sprintf("secrets/%04d", i)
		r.store.plan.ScrubPaths = append(r.store.plan.ScrubPaths, p)
		r.plant(t, p)
	}
	// The second call fails once: its paths are asked for again.
	calls := 0
	r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
		if calls++; calls == 2 {
			return nil, envStatus(codes.Unavailable)
		}
		if len(req.GetScrubPaths()) > maxScrubPaths {
			t.Errorf("%d paths in one call", len(req.GetScrubPaths()))
		}
		return do()
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	r.inForce(t)
	for _, p := range r.store.plan.ScrubPaths {
		if there(filepath.Join(r.home, p)) {
			t.Fatalf("%s is left", p)
		}
	}
	if len(r.client.applies) != 4 || len(r.store.records) != 1 || !r.store.records[0].Scrubbed {
		t.Fatalf("%d applies, records %+v", len(r.client.applies), r.store.records)
	}
	for i, req := range r.client.applies {
		if req.GetRevision() != uint64(i+1) {
			t.Fatalf("call %d has revision %d", i, req.GetRevision())
		}
	}
}

// TestEnvironmentApplyFailures: what each failure of the call means for the start.
func TestEnvironmentApplyFailures(t *testing.T) {
	cases := []struct {
		name  string
		codes []codes.Code // of the tries, in order; OK lets it through
		after bool         // the guest applied it, only the answer is lost
		scrub bool
		want  string // reason of an environmentError, "retry", or "" for success
		tries int
	}{
		{"cut off once", []codes.Code{codes.Unavailable}, false, false, "", 2},
		{"answer lost after it was applied", []codes.Code{codes.Unavailable}, true, false, "", 2},
		{"timeout, then cut off", []codes.Code{codes.DeadlineExceeded, codes.Unavailable}, true, false, "", 3},
		{"never an answer", []codes.Code{codes.Unavailable, codes.Unavailable, codes.Unavailable}, false, false, "retry", 3},
		{"refused once", []codes.Code{codes.Internal}, false, false, "", 2},
		{"refused each time", []codes.Code{codes.Internal, codes.InvalidArgument, codes.Internal}, false, false, reasonEnvironmentFailed, 3},
		{"scrub refused each time", []codes.Code{codes.Internal, codes.Internal, codes.Internal}, false, true, reasonScrubFailed, 3},
		{"refused, but once the link broke", []codes.Code{codes.Internal, codes.Unavailable, codes.Internal}, false, false, "retry", 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.plan.Scrub = tc.scrub
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if i := len(r.client.applies) - 1; req.GetRevision() != 0 && i < len(tc.codes) {
					if tc.after {
						if _, err := do(); err != nil {
							t.Fatal(err)
						}
					}
					return nil, envStatus(tc.codes[i])
				}
				return do()
			}
			_, err := r.start(t)
			failed, _ := errors.AsType[*environmentError](err)
			again, _ := errors.AsType[*RetryError](err)
			switch {
			case tc.want == "" && err == nil:
				r.inForce(t)
			case tc.want == "retry" && again != nil && !again.Permanent, failed != nil && failed.reason == tc.want:
				if !r.env(t).IngressHeld || len(r.client.opens) != 0 {
					t.Error("a start that failed opened the ingress")
				}
			default:
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if len(r.client.applies) != tc.tries {
				t.Errorf("%d tries, want %d", len(r.client.applies), tc.tries)
			}
			if strings.Contains(r.logs.String(), "planted") || err != nil && strings.Contains(err.Error(), "planted") {
				t.Errorf("a log or the error quotes the node or the set:\n%s", r.logs)
			}
		})
	}
}

// TestEnvironmentLateCall: a call of a dead worker that arrives after the new
// one's changes nothing.
func TestEnvironmentLateCall(t *testing.T) {
	r := newEnvRig(t, true)
	late := &nodev1.ApplyEnvironmentRequest{SandboxId: envSandbox, Revision: 1, Env: map[string]string{"TOKEN": "old"}}
	r.store.sbx.EnvironmentRevision = 1 // the dead worker began revision 1
	r.boot.sbx = r.store.sbx
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if _, err := r.client.n.ApplyEnvironment(t.Context(), late); err != nil {
		t.Fatal(err)
	}
	r.inForce(t)
}

// TestEnvironmentOpen: an open and its repeats belong to the boot's own operation.
// The calls are counted at the client: a call that is sent and has no effect is
// not good enough.
func TestEnvironmentOpen(t *testing.T) {
	cases := []struct {
		name string
		// open answers the nth open (from 1).
		open  func(t *testing.T, r *envRig, n int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error)
		opens int
		want  error // nil: in force and open; errRetry: any RetryError
		held  bool  // afterwards, when want is set
	}{
		{"the answer is lost", func(t *testing.T, _ *envRig, n int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			resp, err := do()
			if n == 1 {
				return nil, envStatus(codes.Unavailable)
			}
			return resp, err
		}, 2, nil, false},
		{"fails twice", func(_ *testing.T, _ *envRig, n int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			if n < 3 {
				return nil, envStatus(codes.DeadlineExceeded)
			}
			return do()
		}, 3, nil, false},
		{"fails every time", func(*testing.T, *envRig, int, func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			return nil, envStatus(codes.Unavailable)
		}, environmentTries, errEnvRetry, true},
		{"another worker took the job over", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.store.claimed = false // this worker has not noticed yet
			return nil, envStatus(codes.Unavailable)
		}, 1, errStartSuperseded, true},
		{"the lease was lost", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.lose()
			return nil, envStatus(codes.Unavailable)
		}, 1, errStartSuperseded, true},
		{"the guard was lost", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.guard.err = db.ErrSandboxGuardLost
			return nil, envStatus(codes.Unavailable)
		}, 1, errEnvRetry, true},
		{"a stop was accepted", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.store.sbx.State = db.StateArchiving
			return nil, envStatus(codes.Unavailable)
		}, 1, errStartSuperseded, true},
		{"a newer start began", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.store.sbx.LifecycleGeneration++
			return nil, envStatus(codes.Unavailable)
		}, 1, errStartSuperseded, true},
		{"a newer revision was begun", func(_ *testing.T, r *envRig, _ int, _ func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			r.store.sbx.EnvironmentRevision++
			return nil, envStatus(codes.Unavailable)
		}, 1, errStartSuperseded, true},
		{"the VM stopped", func(t *testing.T, r *envRig, _ int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			envReboot(t, r, false)
			return do() // FAILED_PRECONDITION
		}, 1, errBootEnded, false},
		{"it found another session, which is ready", func(t *testing.T, r *envRig, n int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			if n == 1 {
				envReboot(t, r, true)
				return nil, envStatus(codes.FailedPrecondition) // what a node that binds the call answers
			}
			return do()
		}, 2, nil, false},
		{"the guest rebooted before it", func(t *testing.T, r *envRig, n int, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
			if n == 1 {
				if _, err := r.client.n.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: envSandbox}); err != nil {
					t.Fatal(err)
				}
			}
			return do()
		}, 2, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if req.GetRevision() != 0 {
					return do()
				}
				return tc.open(t, r, len(r.client.opens), do)
			}
			_, err := r.start(t)
			_, again := errors.AsType[*RetryError](err)
			if !errors.Is(err, tc.want) && (tc.want != errEnvRetry || !again) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if len(r.client.opens) != tc.opens {
				t.Errorf("%d opens were sent, want %d", len(r.client.opens), tc.opens)
			}
			if tc.want == nil {
				r.inForce(t)
			} else if got := r.env(t).IngressHeld; got != tc.held {
				t.Errorf("held=%v afterwards, want %v", got, tc.held)
			}
		})
	}
}

// errEnvRetry stands for any [RetryError] in a table.
var errEnvRetry = errors.New("a retry")

// envReboot stops the VM, and starts it again held, as a newer start does.
func envReboot(t *testing.T, r *envRig, start bool) {
	t.Helper()
	if _, err := r.client.n.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: envSandbox}); err != nil {
		t.Fatal(err)
	}
	if start {
		if _, err := r.client.n.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: envSandbox, HoldIngress: true}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestEnvironmentOpenFitsTheLease compares the constants behind the rule of the
// file's comment: a worker whose renewal fails notices after two thirds of a lease
// at the latest. An open it sent just before must be over while its claim still
// keeps every other worker out.
func TestEnvironmentOpenFitsTheLease(t *testing.T) {
	left := DefaultLease - 2*DefaultLease/leaseRenewDivisor
	if openIngressTimeout >= left {
		t.Fatalf("an open may take %s, but a lease has only %s left when a renewal has failed", openIngressTimeout, left)
	}
}

// TestEnvironmentTriesFitTheStep: the step has room for every try with its pauses.
func TestEnvironmentTriesFitTheStep(t *testing.T) {
	w := &Worker{retryBase: DefaultRetryBase, maxBackoff: DefaultMaxBackoff}
	need := environmentTries * environmentApplyTimeout
	for try := 1; try < environmentTries; try++ {
		need += w.backoff(try)
	}
	if need > environmentStepTimeout || environmentStepTimeout >= DefaultBootTimeout {
		t.Fatalf("%s of tries in a step of %s (boot %s)", need, environmentStepTimeout, DefaultBootTimeout)
	}
}

// TestEnvironmentTooLarge: a set over the limits ends the start without a call.
func TestEnvironmentTooLarge(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.beginErr = &environments.ValidationError{Field: "env", Rule: "too large"}
	_, err := r.start(t)
	if failed, ok := errors.AsType[*environmentError](err); !ok || failed.reason != reasonEnvironmentTooLarge || len(r.client.applies) != 0 {
		t.Fatalf("%v after %d calls", err, len(r.client.applies))
	}
}

// TestBootOptions: a node with the feature gets no variable in a boot call; one
// without it gets the sandbox's own, or nothing boots.
func TestBootOptions(t *testing.T) {
	cases := []struct {
		name          string
		old, needs    bool
		feature       bool
		vars          int
		unsupportable bool
	}{
		{"the feature", false, true, true, 0, false},
		{"an old node, nothing to apply", true, false, false, 1, false},
		{"an old node, something to apply", true, true, false, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.client.n.DisablePhase4, r.store.needs = tc.old, tc.needs
			got, err := r.w.bootOptions(t.Context(), r.client, r.store.sbx)
			failed, ok := errors.AsType[*environmentError](err)
			if ok != tc.unsupportable || ok && failed.reason != reasonEnvironmentUnsupported || err != nil && !ok {
				t.Fatalf("error %v", err)
			}
			if got.feature != tc.feature || len(got.env) != tc.vars {
				t.Fatalf("feature=%v with %d variables", got.feature, len(got.env))
			}
			req := startVMRequest(envSandbox, db.Resources{}, got)
			if req.GetHoldIngress() != tc.feature || len(req.GetEnv()) != tc.vars {
				t.Fatalf("StartVM hold=%v with %d variables", req.GetHoldIngress(), len(req.GetEnv()))
			}
		})
	}
}

// TestEnvironmentOldNode: without the feature nothing is called, and the start
// records how the variables got there.
func TestEnvironmentOldNode(t *testing.T) {
	r := newEnvRig(t, false)
	r.boot.feature = false
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if len(r.client.applies)+len(r.client.opens) != 0 {
		t.Fatal("ApplyEnvironment was called on a node without it")
	}
	if len(r.store.records) != 1 || r.store.records[0].Delivery != db.EnvDeliveryVM || r.store.sbx.State != db.StateProvisioned {
		t.Fatalf("records %+v, state %s", r.store.records, r.store.sbx.State)
	}
}

// TestRestoreWithoutTheFeature: the worker that booted a fenced VM, held and without
// variables, died, and the node came back as an older build, which holds nothing.
// The next attempt must not write down that the VM has its variables: the round
// after the feature is back would then take it as complete for good.
func TestRestoreWithoutTheFeature(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.sbx.State, r.store.sbx.EnvironmentRevision = db.StateReady, 7
	r.store.sbx.EnvDelivery, r.store.sbx.EnvironmentVersionID = db.EnvDeliveryApplied, new(uuid.NewV7())
	if _, err := r.client.n.ApplyEnvironment(t.Context(), &nodev1.ApplyEnvironmentRequest{SandboxId: envSandbox, OpenIngress: true}); err != nil {
		t.Fatal(err)
	}
	r.client.n.DisablePhase4 = true
	b := r.boot
	b.sbx, b.feature, b.job.Attempts = r.store.sbx, false, 2
	if in, err := r.w.restoreEnvironment(t.Context(), b.lease.Context(), nil, b); err != nil || !in {
		t.Fatalf("in=%v, %v", in, err)
	}
	if len(r.store.records) != 0 {
		t.Errorf("recorded %q for a VM that has no variables", r.store.sbx.EnvDelivery)
	}
	r.client.n.DisablePhase4 = false
	vm, err := r.client.n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: envSandbox})
	if err != nil {
		t.Fatal(err)
	}
	if !environmentStale(r.store.sbx, vm) {
		t.Error("with the feature back nothing repairs the sandbox")
	}
}

// TestSkippedFiles: the results name the sandbox's own files and nothing from
// scrub_paths, which can be another account's.
func TestSkippedFiles(t *testing.T) {
	plan := db.EnvironmentPlan{Files: []environments.SecretFile{{Path: "a"}, {Path: "b"}, {Path: "c"}}}
	skipped := func(path string, r nodev1.SkipReason) *nodev1.SkippedFile {
		return &nodev1.SkippedFile{Path: path, Reason: r}
	}
	results, dropped := skippedFiles(plan, []*nodev1.SkippedFile{
		skipped("a", nodev1.SkipReason_SKIP_REASON_EXISTS),
		skipped("c", 99),
		skipped("a", nodev1.SkipReason_SKIP_REASON_IS_A_DIRECTORY), // from scrub_paths
		skipped("planted", nodev1.SkipReason_SKIP_REASON_IS_A_DIRECTORY),
	})
	want := []db.SetupResult{{Path: "a", Reason: "exists"}, {Path: "c", Reason: "unknown"}}
	if !slices.Equal(results, want) || dropped != 2 {
		t.Fatalf("%+v and %d dropped, want %+v and 2", results, dropped, want)
	}
}

// TestSkipReasonNames: every reason of the contract has its own name, so a new one
// fails here until it gets one. Only UNSPECIFIED and a number that the contract
// does not have are unknown.
func TestSkipReasonNames(t *testing.T) {
	values := nodev1.SkipReason_SKIP_REASON_UNSPECIFIED.Descriptor().Values()
	for i := range values.Len() {
		v := values.Get(i)
		want := "unknown"
		if v.Number() != 0 {
			want = strings.ToLower(strings.TrimPrefix(string(v.Name()), "SKIP_REASON_"))
		}
		if got := skipReason(nodev1.SkipReason(v.Number())); got != want {
			t.Errorf("%s is %q, want %q", v.Name(), got, want)
		}
	}
	for _, n := range []nodev1.SkipReason{-1, nodev1.SkipReason(values.Len()), 99} {
		if got := skipReason(n); got != "unknown" {
			t.Errorf("reason %d is %q, want unknown", n, got)
		}
	}
}

// TestEnvironmentSkipsStayPrivate runs the same through the node: the log of a
// start with a skipped scrub path has a count and no path.
func TestEnvironmentSkipsStayPrivate(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.plan.Scrub, r.store.plan.ScrubPaths = true, []string{"planted-dir"}
	r.plant(t, "planted-dir/file")
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if got := r.store.records[0].Results; len(got) != 0 {
		t.Fatalf("results %+v name somebody else's path", got)
	}
	if logs := r.logs.String(); strings.Contains(logs, "planted") || !strings.Contains(logs, "scrub_paths=1") {
		t.Fatalf("log:\n%s", logs)
	}
}

// TestEnvironmentLinkOfAnEarlierBoot: the link a stopped VM keeps on its disk is
// taken over by the next boot, and is not a file of the user's.
func TestEnvironmentLinkOfAnEarlierBoot(t *testing.T) {
	r := newEnvRig(t, true)
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	envReboot(t, r, true)
	if !there(filepath.Join(r.home, ".config/app/key")) {
		t.Fatal("the stop removed the link: the test shows nothing")
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	r.inForce(t)
	if got := r.store.records[1].Results; len(got) != 0 {
		t.Fatalf("the second boot skipped its own link: %+v", got)
	}
}

// TestEnvironmentStale: what VM reconciliation takes as a lost environment. A
// guest that loses its RAM reads revision 0 in ListVMs.
func TestEnvironmentStale(t *testing.T) {
	r := newEnvRig(t, true)
	stale := func() bool {
		t.Helper()
		resp, err := r.client.n.ListVMs(t.Context(), &nodev1.ListVMsRequest{})
		if err != nil || len(resp.GetVms()) != 1 {
			t.Fatalf("%v, %v", resp, err)
		}
		return environmentStale(r.store.sbx, resp.GetVms()[0])
	}
	if !stale() {
		t.Error("a held VM is not found")
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if stale() {
		t.Error("a VM with its environment is taken as stale")
	}
	if _, err := r.client.n.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: envSandbox}); err != nil {
		t.Fatal(err)
	}
	if env := r.env(t); env.Revision != 0 || !stale() {
		t.Errorf("after the guest lost its RAM: revision %d, stale=%v", env.Revision, stale())
	}
	r.store.sbx.EnvDelivery = db.EnvDeliveryCall
	if stale() {
		t.Error("an old guest never has a revision")
	}
	// Started by a server that knows no environments, and by one that does on a
	// node that did not.
	revision := r.store.sbx.EnvironmentRevision
	r.store.sbx.EnvDelivery, r.store.sbx.EnvironmentRevision = db.EnvDeliveryVM, 0
	r.store.sbx.EnvironmentVersionID = new(uuid.NewV7())
	if !stale() {
		t.Error("a pinned sandbox that never got its environment is not found")
	}
	r.store.sbx.EnvironmentVersionID = nil
	if stale() {
		t.Error("a sandbox from before environments is taken as stale")
	}
	r.store.sbx.NoEnv = true
	if !stale() {
		t.Error("a noEnv sandbox that never got its environment is not found")
	}
	r.store.sbx.EnvironmentRevision = revision
	if stale() {
		t.Error("a VM with its own env is taken as stale")
	}
	r.store.sbx.EnvDelivery = db.EnvDeliveryApplied
	r.client.n.CrashNode()
	if stale() {
		t.Error("a VM that is not READY is not this repair's")
	}
}

// oldGuestExec runs the scrub command as an old guest does, with a directory in
// place of /home/user and without sudo.
func oldGuestExec(t *testing.T, home string, req *nodev1.ExecRequest) []*nodev1.ExecEvent {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "/bin/bash", "--noprofile", "--norc", "-c",
		req.GetEnv()["BBRAFT_SCRIPT"], "scrub", home, req.GetEnv()[oldGuestScrubEnv])
	out, err := cmd.Output()
	code := int32(0)
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		code = int32(exit.ExitCode())
	} else if err != nil {
		t.Fatal(err)
	}
	return []*nodev1.ExecEvent{
		{Event: &nodev1.ExecEvent_Stdout{Stdout: out}},
		{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: &code}}},
	}
}

// TestStartOldGuest: a guest agent without ApplyEnvironment is scrubbed by a
// command while nobody can get in, its variables are left to the calls and its
// files are reported.
func TestStartOldGuest(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.plan.Scrub, r.store.plan.ScrubPaths = true, []string{".aws/credentials"}
	gone := []string{r.plant(t, ".aws/credentials"), r.plant(t, ".ssh/id_x")}
	r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
		if req.GetRevision() != 0 {
			return nil, status.Error(codes.Unimplemented, "the guest agent predates it")
		}
		if slices.ContainsFunc(gone, there) {
			t.Error("opened before the scrub")
		}
		return do()
	}
	execs := 0
	r.client.onExec = func(req *nodev1.ExecRequest) []*nodev1.ExecEvent {
		execs++
		if !r.env(t).IngressHeld {
			t.Error("the scrub ran with the ingress open")
		}
		if strings.Contains(req.GetCommand(), "aws") || strings.Contains(req.GetEnv()["BBRAFT_SCRIPT"], "aws") {
			t.Error("a path is in the text of the command")
		}
		return oldGuestExec(t, r.home, req)
	}
	scrubbed, err := r.start(t)
	if err != nil || !scrubbed || execs != 1 {
		t.Fatalf("scrubbed=%v after %d commands, %v", scrubbed, execs, err)
	}
	want := []db.SetupResult{{Path: ".config/app/key", Reason: resultNotSupported}}
	if rec := r.store.records[0]; rec.Delivery != db.EnvDeliveryCall || !slices.Equal(rec.Results, want) {
		t.Fatalf("record %+v", rec)
	}
	if r.env(t).IngressHeld || slices.ContainsFunc(gone, there) {
		t.Fatal("still held, or not scrubbed")
	}
}

// TestOldGuestScrubEnvironment: the scrub runs as root, so its command gets the
// script and the paths and no variable of the environment, whatever those are
// called.
func TestOldGuestScrubEnvironment(t *testing.T) {
	r := newEnvRig(t, true)
	r.store.plan.Scrub, r.store.plan.ScrubPaths = true, []string{".aws/credentials"}
	r.store.plan.Env = map[string]string{
		"LD_PRELOAD": "/home/user/planted.so", "PATH": "/home/user/planted", "BASH_ENV": "/home/user/planted.sh",
		"ENV": "/home/user/planted.sh", "SHELLOPTS": "xtrace", "BASH_FUNC_printf%%": "() { planted; }",
		"BBRAFT_SCRIPT": "planted", oldGuestScrubEnv: "planted",
	}
	r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
		if req.GetRevision() != 0 {
			return nil, status.Error(codes.Unimplemented, "the guest agent predates it")
		}
		return do()
	}
	execs := 0
	r.client.onExec = func(req *nodev1.ExecRequest) []*nodev1.ExecEvent {
		execs++
		want := map[string]string{
			"BBRAFT_SCRIPT":  oldGuestScrubScript,
			oldGuestScrubEnv: base64.StdEncoding.EncodeToString([]byte(".aws/credentials\x00")),
		}
		if !maps.Equal(req.GetEnv(), want) {
			t.Errorf("the command got the variables %q", slices.Sorted(maps.Keys(req.GetEnv())))
		}
		if req.GetCommand() != oldGuestScrubCommand {
			t.Error("the command is not the fixed one")
		}
		return oldGuestExec(t, r.home, req)
	}
	if scrubbed, err := r.start(t); err != nil || !scrubbed || execs != 1 {
		t.Fatalf("scrubbed=%v after %d commands, %v", scrubbed, execs, err)
	}
}

// TestOldGuestScrubFails: an exit status, a profile that ends the shell early and
// a command without an end are all a failed scrub.
func TestOldGuestScrubFails(t *testing.T) {
	exit := func(code int32) *nodev1.ExecEvent {
		return &nodev1.ExecEvent{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: &code}}}
	}
	marker := &nodev1.ExecEvent{Event: &nodev1.ExecEvent_Stdout{Stdout: []byte(oldGuestScrubbed + "\n")}}
	cases := map[string][]*nodev1.ExecEvent{
		"exit status":          {marker, exit(93)},
		"the script never ran": {exit(0)},
		"killed":               {marker, {Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{Signal: "SIGKILL"}}}},
		"no end":               {marker},
	}
	for name, events := range cases {
		t.Run(name, func(t *testing.T) {
			r := newEnvRig(t, true)
			r.store.plan.Scrub = true
			r.client.onApply = func(*nodev1.ApplyEnvironmentRequest, func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				return nil, status.Error(codes.Unimplemented, "the guest agent predates it")
			}
			r.client.onExec = func(*nodev1.ExecRequest) []*nodev1.ExecEvent { return events }
			_, err := r.start(t)
			if failed, ok := errors.AsType[*environmentError](err); !ok || failed.reason != reasonScrubFailed {
				t.Fatalf("got %v, want %s", err, reasonScrubFailed)
			}
			if !r.env(t).IngressHeld {
				t.Fatal("opened without a scrub")
			}
		})
	}
}

// TestOldGuestScrubNames runs the script on names that a shell could misread, and
// on paths that are not its business.
func TestOldGuestScrubNames(t *testing.T) {
	dir := t.TempDir()
	home := filepath.Join(dir, "home", "user")
	outside := filepath.Join(dir, "outside")
	write := func(path string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	link := func(target, path string) {
		t.Helper()
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
	}
	paths := []string{
		"plain", "with space", `quote"d`, "it's", "new\nline", "ends in newline\n", "-rf", "--", "$(touch pwned)", "`id`", "*", "back\\slash",
		"dir/with space/-n", "dir ends\n/key", "ü",
	}
	for _, p := range paths {
		write(filepath.Join(home, p))
	}
	for _, p := range []string{".git-credentials", ".config/gh/hosts.yml", ".ssh/id_ed25519", ".ssh/id_with space"} {
		write(filepath.Join(home, p))
	}
	link("/nowhere/at/all", filepath.Join(home, "dangling"))
	link(outside, filepath.Join(home, "escape"))
	write(filepath.Join(outside, "key"))
	kept := []string{"directory/file", "unrelated", ".ssh/authorized_keys", ".ssh/known_hosts"}
	for _, p := range kept {
		write(filepath.Join(home, p))
	}
	client := &envClient{onExec: func(req *nodev1.ExecRequest) []*nodev1.ExecEvent { return oldGuestExec(t, home, req) }}
	ask := slices.Concat(paths, []string{"dangling", "escape/key", "../../outside/key", outside + "/key", "directory", "missing", "no/such/dir", "", ".."})
	if err := scrubOldGuest(t.Context(), client, envSandbox, ask); err != nil {
		t.Fatal(err)
	}
	for _, p := range append(paths, "dangling", ".git-credentials", ".config/gh/hosts.yml", ".ssh/id_ed25519", ".ssh/id_with space") {
		if there(filepath.Join(home, p)) {
			t.Errorf("%q is left", p)
		}
	}
	for _, p := range kept {
		if !there(filepath.Join(home, p)) {
			t.Errorf("%q is gone", p)
		}
	}
	if !there(filepath.Join(outside, "key")) {
		t.Error("a file outside the home directory is gone")
	}
	if there(filepath.Join(home, "pwned")) {
		t.Error("a name was run")
	}
}
