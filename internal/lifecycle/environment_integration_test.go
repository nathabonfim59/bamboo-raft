package lifecycle_test

// Every path that starts a VM, cut short after every step. A probe stands between
// one worker and both its store and its nodes and writes down what the worker
// does. Each path has the list of those steps, and the first test of a path compares it
// with what the probe saw: a new step fails there until it is in the list, and then
// every case of the table runs for it too.
//
// PostgreSQL plus nodefakes sharing one memstore, reached through nodelink and the
// gateway. They skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The steps a probe sees. Every write to the store and every node call that
// changes something is one; reads are not, except the check before an open, which
// other things can come after.
const (
	stepCreate   = "CreateVM"
	stepStart    = "StartVM"
	stepReset    = "ResetVM"
	stepStop     = "StopVM"
	stepDelete   = "DeleteVM"
	stepApply    = "apply"
	stepOpen     = "open"
	stepMark     = "record the resume's start"
	stepSetup    = "begin the setup"
	stepBegin    = "begin the environment"
	stepRecord   = "record the environment"
	stepCheck    = "check before the open"
	stepReady    = "ready"
	stepOutcome  = "outcome event"
	stepPin      = "release the pin"
	stepStoreOK  = "mark the node's object store"
	stepEviction = "close the eviction"
	stepDone     = "finish the job"
)

// errWorkerDied is what a dead worker's calls answer. None of them does anything.
var errWorkerDied = errors.New("the worker is dead")

// startProbe is one worker's view of the world.
type startProbe struct {
	dialNode lifecycle.Dial
	kill     context.CancelFunc

	steps []string
	// at is the index of the step that hit runs at, before or after its call. Without
	// hit the worker dies there.
	at    int
	after bool
	hit   func()
	dead  bool
	// watch runs around every step.
	watch func()
	// answer, when set, stands in for the call of a step.
	answer func(step string, call func() error) error
	// badBoots counts CreateVM and StartVM requests with a variable or without a hold.
	badBoots int
	// oldNode is set when the node has no such feature: its boots are not checked.
	oldNode  bool
	handlers map[db.JobKind]lifecycle.Handler
}

func (p *startProbe) strike() {
	if p.hit != nil {
		p.hit()
		return
	}
	p.dead = true
	p.kill()
}

func (p *startProbe) do(step string, call func() error) error {
	if p.dead {
		return errWorkerDied
	}
	i := len(p.steps)
	p.steps = append(p.steps, step)
	p.watch()
	if i == p.at && !p.after {
		p.strike()
	}
	if p.dead {
		return errWorkerDied
	}
	var err error
	if p.answer != nil {
		err = p.answer(step, call)
	} else {
		err = call()
	}
	p.watch()
	if i == p.at && p.after {
		p.strike()
	}
	if p.dead {
		return errWorkerDied
	}
	return err
}

// step2 is [startProbe.do] for a call with a result.
func step2[T any](p *startProbe, step string, call func() (T, error)) (T, error) {
	var out T
	err := p.do(step, func() (err error) {
		out, err = call()
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return out, nil
}

// probeStore is the store of a probed worker.
type probeStore struct {
	*db.Store
	p *startProbe
}

func (s *probeStore) MarkResumeStarted(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID) error {
	return s.p.do(stepMark, func() error { return s.Store.MarkResumeStarted(ctx, job, worker, token) })
}

func (s *probeStore) BeginEnvironment(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64) (db.EnvironmentPlan, error) {
	return step2(s.p, stepBegin, func() (db.EnvironmentPlan, error) {
		return s.Store.BeginEnvironment(ctx, claim, owner, id, generation)
	})
}

func (s *probeStore) RecordEnvironment(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, r db.EnvironmentRecord) (db.Sandbox, error) {
	return step2(s.p, stepRecord, func() (db.Sandbox, error) {
		return s.Store.RecordEnvironment(ctx, claim, owner, id, r)
	})
}

func (s *probeStore) CheckOpenIngress(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, revision uint64) error {
	return s.p.do(stepCheck, func() error {
		return s.Store.CheckOpenIngress(ctx, claim, owner, id, generation, revision)
	})
}

func (s *probeStore) TransitionSandboxJob(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID, p db.TransitionParams) (db.Sandbox, error) {
	return step2(s.p, string(p.To), func() (db.Sandbox, error) {
		return s.Store.TransitionSandboxJob(ctx, job, worker, token, p)
	})
}

func (s *probeStore) FinalizeSandboxResume(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID, p db.FinalizeResumeParams) (db.Sandbox, error) {
	return step2(s.p, stepReady, func() (db.Sandbox, error) {
		return s.Store.FinalizeSandboxResume(ctx, job, worker, token, p)
	})
}

func (s *probeStore) RecordUnfenceEvent(ctx context.Context, job uuid.UUID, worker string, token, owner uuid.UUID, id string, e db.EventInput) error {
	return s.p.do(stepOutcome, func() error {
		return s.Store.RecordUnfenceEvent(ctx, job, worker, token, owner, id, e)
	})
}

func (s *probeStore) RecordRecoverEvent(ctx context.Context, job uuid.UUID, worker string, token, owner uuid.UUID, id string, e db.EventInput) error {
	return s.p.do(stepOutcome, func() error {
		return s.Store.RecordRecoverEvent(ctx, job, worker, token, owner, id, e)
	})
}

func (s *probeStore) ReleaseSnapshotPin(ctx context.Context, owner uuid.UUID, id string) error {
	return s.p.do(stepPin, func() error { return s.Store.ReleaseSnapshotPin(ctx, owner, id) })
}

func (s *probeStore) MarkNodeObjectStore(ctx context.Context, node string, ok bool) error {
	return s.p.do(stepStoreOK, func() error { return s.Store.MarkNodeObjectStore(ctx, node, ok) })
}

func (s *probeStore) MarkEvictionDone(ctx context.Context, node, id string) error {
	return s.p.do(stepEviction, func() error { return s.Store.MarkEvictionDone(ctx, node, id) })
}

// The end of a job. These run on a context of their own when the worker stops, so
// a killed worker must not get to them.

func (s *probeStore) CompleteJob(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID) error {
	return s.p.do(stepDone, func() error { return s.Store.CompleteJob(ctx, job, worker, token) })
}

func (s *probeStore) RetryJob(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID, backoff time.Duration, cause string) error {
	return s.p.do("retry the job", func() error { return s.Store.RetryJob(ctx, job, worker, token, backoff, cause) })
}

func (s *probeStore) FailJob(ctx context.Context, job uuid.UUID, worker string, token uuid.UUID, reason string) error {
	return s.p.do("fail the job", func() error { return s.Store.FailJob(ctx, job, worker, token, reason) })
}

// probeNode is one node as a probed worker reaches it.
type probeNode struct {
	lifecycle.NodeClient
	p *startProbe
}

func (p *startProbe) dial(nodeID string) (lifecycle.NodeClient, io.Closer, error) {
	c, closer, err := p.dialNode(nodeID)
	if err != nil {
		return nil, nil, err
	}
	return &probeNode{c, p}, closer, nil
}

func (n *probeNode) boots(hold bool, env map[string]string) {
	if !hold || len(env) != 0 {
		n.p.badBoots++
	}
}

func (n *probeNode) CreateVM(ctx context.Context, req *nodev1.CreateVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	n.boots(req.GetHoldIngress(), req.GetEnv())
	return step2(n.p, stepCreate, func() (*nodev1.VM, error) { return n.NodeClient.CreateVM(ctx, req, opts...) })
}

func (n *probeNode) StartVM(ctx context.Context, req *nodev1.StartVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	n.boots(req.GetHoldIngress(), req.GetEnv())
	return step2(n.p, stepStart, func() (*nodev1.VM, error) { return n.NodeClient.StartVM(ctx, req, opts...) })
}

func (n *probeNode) ResetVM(ctx context.Context, req *nodev1.ResetVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	return step2(n.p, stepReset, func() (*nodev1.VM, error) { return n.NodeClient.ResetVM(ctx, req, opts...) })
}

func (n *probeNode) StopVM(ctx context.Context, req *nodev1.StopVMRequest, opts ...grpc.CallOption) (*nodev1.VM, error) {
	return step2(n.p, stepStop, func() (*nodev1.VM, error) { return n.NodeClient.StopVM(ctx, req, opts...) })
}

func (n *probeNode) DeleteVM(ctx context.Context, req *nodev1.DeleteVMRequest, opts ...grpc.CallOption) (*nodev1.DeleteVMResponse, error) {
	return step2(n.p, stepDelete, func() (*nodev1.DeleteVMResponse, error) { return n.NodeClient.DeleteVM(ctx, req, opts...) })
}

func (n *probeNode) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest, opts ...grpc.CallOption) (*nodev1.ApplyEnvironmentResponse, error) {
	step := stepApply
	if req.GetRevision() == 0 {
		step = stepOpen
	}
	return step2(n.p, step, func() (*nodev1.ApplyEnvironmentResponse, error) {
		return n.NodeClient.ApplyEnvironment(ctx, req, opts...)
	})
}

// startRig is an account with two environments, "base" (the default) and "dev", on
// node-a and node-b. Each has a variable and a secret file named after it.
type startRig struct {
	*rsmEnv
	versions map[string]uuid.UUID
}

func newStartRig(t *testing.T) *startRig {
	t.Helper()
	r := &startRig{rsmEnv: newRsmEnv(t, "node-a", "node-b"), versions: map[string]uuid.UUID{}}
	base, err := r.store.DefaultEnvironment(t.Context(), r.own)
	if err != nil {
		t.Fatal(err)
	}
	dev, err := r.store.CreateEnvironment(t.Context(), r.own, "dev")
	if err != nil {
		t.Fatal(err)
	}
	for name, id := range map[string]uuid.UUID{"base": base.ID, "dev": dev.ID} {
		v, err := r.store.ChangeEnvironment(t.Context(), r.own, id, func(c *environments.Config) error {
			c.PassGithub, c.PassSecrets = true, true
			c.EnvContents = "FROM=" + name + "\n"
			c.SecretFiles = []environments.SecretFile{{Path: "." + name + "/key", Contents: "contents of " + name}}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		r.versions[name] = v.ID
	}
	return r
}

// clear forgets everything of the case before: its jobs, VMs and reservations.
func (r *startRig) clear(t *testing.T) {
	t.Helper()
	for _, sql := range []string{
		`UPDATE jobs SET state = 'cancelled' WHERE state <> 'done'`,
		`UPDATE sandboxes SET deleted_at = now() WHERE deleted_at IS NULL`,
		`UPDATE vm_evictions SET done_at = now() WHERE done_at IS NULL`,
		`UPDATE nodes SET reserved_vcpus = 0, reserved_memory_mib = 0, reserved_disk_gib = 0`,
	} {
		rsmExec(t, r.rsmEnv, sql)
	}
	for _, n := range r.nodes {
		resp, err := n.Node.ListVMs(t.Context(), &nodev1.ListVMsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, vm := range resp.GetVms() {
			if _, err := n.Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: vm.GetSandboxId()}); err != nil {
				t.Fatal(err)
			}
		}
		r.reconnect(t, n)
	}
}

// reconnect brings a node's link back if a case cut it.
func (r *startRig) reconnect(t *testing.T, n *rsmNode) {
	t.Helper()
	n.mu.Lock()
	up := n.cancel != nil
	n.mu.Unlock()
	if !up {
		n.connect(t)
	}
}

func startHome(n *rsmNode, sandboxID, path string) string {
	return filepath.Join(n.root, "vms", sandboxID, "home", "user", path)
}

// startPlanted is a file of the user's that a scrub removes, and nothing else may.
const startPlanted = ".ssh/id_x"

// booted is a ready sandbox on node-a in "base" with a key of the user's.
func (r *startRig) booted(t *testing.T) db.Sandbox {
	t.Helper()
	sbx := r.bootWithNote(t, "node-a", "a note")
	r.plantKey(t, r.nodes["node-a"], sbx.ID)
	return sbx
}

// saved is a booted sandbox after its stop, with its last generation.
func (r *startRig) saved(t *testing.T) (db.Sandbox, db.Generation) {
	t.Helper()
	sbx := r.stop(t, r.booted(t).ID)
	gen, ok, err := r.store.LatestGeneration(t.Context(), r.own, sbx.ID)
	if err != nil || !ok {
		t.Fatalf("no generation: %v", err)
	}
	return sbx, gen
}

var startSize = db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}

const startAttempts = 5

// startPath is one way to start a VM.
type startPath struct {
	// prepare makes the start's job the next one in the queue.
	prepare func(t *testing.T, r *startRig) db.Sandbox
	steps   []string

	node     string // where the VM runs afterwards
	env      string // the environment in force afterwards
	planted  bool   // the disk has startPlanted before
	scrubs   bool
	openBoot bool // the boot cannot hold the ingress (a reset)
	// inside, when set, says what an open VM's home directory lacks.
	inside func(home func(path string) string) string
}

var (
	pathProvision = startPath{
		node: "node-a", env: "dev",
		steps: []string{stepCreate, stepSetup, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepReady, stepPin, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "start", NodeID: "node-a",
				Environment: db.EnvironmentChoice{Name: "dev"}, Reserve: startSize, MaxAttempts: startAttempts,
			})
			if err != nil {
				t.Fatal(err)
			}
			return res.Sandbox
		},
	}
	pathFork = startPath{
		node: "node-b", env: "dev", planted: true, scrubs: true,
		steps: []string{stepCreate, stepSetup, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepReady, stepPin, stepStoreOK, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			source, gen := r.saved(t)
			res, err := r.store.AdmitFork(t.Context(), db.ForkAdmitParams{
				ID: ids.Sandbox(), Owner: r.own, SourceID: source.ID, MachineType: source.MachineType, Name: "fork",
				InheritEnv: true, NodeID: "node-b", Reserve: startSize, MaxAttempts: startAttempts,
				SourceGenerationID: &gen.ID, Environment: db.EnvironmentChoice{Name: "dev"},
			})
			if err != nil {
				t.Fatal(err)
			}
			if !mustProcess(t, r.w) {
				t.Fatal("fork job not claimed")
			}
			return res.Sandbox
		},
	}
	pathResume = startPath{
		node: "node-a", env: "dev", planted: true, scrubs: true,
		steps: []string{stepMark, stepStart, stepSetup, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepReady, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			sbx, _ := r.saved(t)
			acc, err := r.store.AcceptSandboxResume(t.Context(), db.ResumeParams{
				Owner: r.own, SandboxID: sbx.ID, MaxAttempts: startAttempts, Environment: db.EnvironmentChoice{Name: "dev"},
			})
			if err != nil {
				t.Fatal(err)
			}
			return acc.Sandbox
		},
	}
	pathElsewhere = startPath{
		node: "node-b", env: "dev", planted: true, scrubs: true,
		steps: []string{stepCreate, stepSetup, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepReady, stepStoreOK, stepDelete, stepEviction, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			sbx, gen := r.saved(t)
			acc, err := r.store.AcceptSandboxResumeElsewhere(t.Context(), db.ResumeElsewhereParams{
				ResumeParams: db.ResumeParams{
					Owner: r.own, SandboxID: sbx.ID, MaxAttempts: startAttempts, Environment: db.EnvironmentChoice{Name: "dev"},
				},
				ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
			})
			if err != nil {
				t.Fatal(err)
			}
			return acc.Sandbox
		},
	}
	pathUnfence = startPath{
		node: "node-a", env: "base", planted: true,
		steps: []string{stepStart, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepOutcome, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			sbx := r.booted(t)
			fenceFenced(t, r.nodes["node-a"], sbx.ID)
			r.w.ReapOnce(t.Context())
			if n := fenceJobs(t, r.rsmEnv, sbx.ID); n != 1 {
				t.Fatalf("%d unfence jobs, want 1", n)
			}
			return sbx
		},
	}
	pathReset = startPath{
		node: "node-a", env: "base", planted: true, openBoot: true,
		steps: []string{stepReset, stepBegin, stepApply, stepRecord, stepCheck, stepOpen, stepOutcome, stepDone},
		prepare: func(t *testing.T, r *startRig) db.Sandbox {
			t.Helper()
			sbx := r.booted(t)
			if _, err := r.store.AcceptRecover(t.Context(), r.own, sbx.ID, time.Now()); err != nil {
				t.Fatal(err)
			}
			return sbx
		},
	}
)

// nobodyEarly fails when someone could log in to the sandbox's VM before its
// environment is in force and what another environment left is gone.
func (r *startRig) nobodyEarly(t *testing.T, sbx db.Sandbox, p startPath) {
	t.Helper()
	for id, n := range r.nodes {
		vm, err := n.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
		if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetIngressHeld() {
			continue
		}
		if vm.GetEnvironmentRevision() == 0 && !p.openBoot {
			if lacks := r.lacks(t, n, sbx); lacks != "" {
				t.Errorf("open on %s without an environment: %s", id, lacks)
			}
		}
		if p.scrubs && startExists(startHome(n, sbx.ID, startPlanted)) {
			t.Errorf("open on %s before the scrub", id)
		}
		if p.inside != nil {
			if lacks := p.inside(func(path string) string { return startHome(n, sbx.ID, path) }); lacks != "" {
				t.Errorf("open on %s: %s", id, lacks)
			}
		}
	}
}

// lacks says why an open VM without a revision is wrong, and "" when it is not. A
// node without the feature has no revisions and holds nothing. There the VM must
// have started with all of the sandbox's variables, and the sandbox must need
// nothing that only the feature gives: no environment's variables or files, no git
// token and no scrub.
func (r *startRig) lacks(t *testing.T, n *rsmNode, sbx db.Sandbox) string {
	t.Helper()
	info, err := n.Node.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil || info.GetEnvironment() {
		return fmt.Sprintf("the node can apply one (%v)", err)
	}
	if needs, err := r.store.SandboxNeedsEnvironment(t.Context(), sbx.OwnerID, sbx.ID); err != nil || needs {
		return fmt.Sprintf("the sandbox needs the feature (%v)", err)
	}
	want, err := r.store.DecryptSandboxEnvForNode(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		return err.Error()
	}
	n.mu.Lock()
	start := n.startReq
	n.mu.Unlock()
	if start.GetSandboxId() != sbx.ID || !maps.Equal(start.GetEnv(), want) {
		return fmt.Sprintf("the VM started with %d variables, not with the sandbox's %d", len(start.GetEnv()), len(want))
	}
	return ""
}

func startExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

// attempt runs the next job through one probed worker. The probe's other fields are
// the case's.
func (r *startRig) attempt(t *testing.T, sbx db.Sandbox, p startPath, probe *startProbe) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	probe.kill, probe.dialNode = cancel, r.dial
	probe.watch = func() { r.nobodyEarly(t, sbx, p) }
	w := genWorker(t, r.lifecycleEnv, &probeStore{r.store, probe}, r.mem, lifecycle.Options{
		Dial: probe.dial, Placer: r.sched, Handlers: probe.handlers,
		Logger: slog.New(slog.NewTextHandler(r.logs, nil)),
	})
	if worked, err := w.ProcessNext(ctx); !worked || err != nil && !probe.dead {
		t.Fatalf("the attempt: worked=%v, %v", worked, err)
	}
	if probe.badBoots != 0 && !probe.oldNode {
		t.Errorf("%d boot calls with variables or without a hold", probe.badBoots)
	}
	r.nobodyEarly(t, sbx, p)
}

// settle lets a healthy server run until nothing is left to do. A dead worker's
// claim has lapsed.
func (r *startRig) settle(t *testing.T) {
	t.Helper()
	rsmExec(t, r.rsmEnv, `UPDATE jobs SET leased_until = now() - interval '1 second' WHERE state = 'running'`)
	deadline := time.Now().Add(20 * time.Second)
	for quiet := false; time.Now().Before(deadline); {
		switch {
		case mustProcess(t, r.w):
			quiet = false
		case r.count(t, `SELECT count(*) FROM jobs WHERE state IN ('queued', 'running')`) > 0:
			time.Sleep(5 * time.Millisecond) // a retry waits
		case quiet:
			return
		default:
			r.w.ReapOnce(t.Context())
			quiet = true
		}
	}
	t.Fatal("the server did not settle")
}

// started fails unless the path got where it leads.
func (r *startRig) started(t *testing.T, sbx db.Sandbox, p startPath) {
	t.Helper()
	got := r.sandbox(t, r.own, sbx.ID)
	if got.State != db.StateReady || derefString(got.NodeID) != p.node || derefString(got.DiskNodeID) != p.node {
		t.Fatalf("%s (%q) on %s, disk on %s, want ready on %s", got.State, got.ErrorReason,
			derefString(got.NodeID), derefString(got.DiskNodeID), p.node)
	}
	n := r.nodes[p.node]
	if vm := fenceVM(t, n, sbx.ID); vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("the VM is %s", vm.GetState())
	}
	env, _ := n.Node.Environment(sbx.ID)
	if env.IngressHeld {
		t.Error("the ingress is still held")
	}
	if env.Revision == 0 || env.Revision != uint64(got.EnvironmentRevision) || got.EnvDelivery != db.EnvDeliveryApplied {
		t.Errorf("revision %d in force, %d stored (%s)", env.Revision, got.EnvironmentRevision, got.EnvDelivery)
	}
	if len(env.Env) != 1 || env.Env["FROM"] != p.env || !env.GitCredentials ||
		len(env.Files) != 1 || string(env.Files["."+p.env+"/key"].GetContents()) != "contents of "+p.env {
		t.Errorf("not the set of %q: %d variables, %d files, git=%v", p.env, len(env.Env), len(env.Files), env.GitCredentials)
	}
	if kept := startExists(startHome(n, sbx.ID, startPlanted)); kept != (p.planted && !p.scrubs) {
		t.Errorf("the user's key is there: %v, scrubbed: %v", kept, p.scrubs)
	}
	if p.scrubs && startExists(startHome(n, sbx.ID, ".base/key")) {
		t.Error("a link of the other environment is left")
	}
	if want := []uuid.UUID{r.versions[p.env]}; !slices.Equal(got.Disk.Versions, want) || got.Disk.Foreign {
		t.Errorf("disk record %+v, want %v", got.Disk, want)
	}
	for id, other := range r.nodes {
		if id != p.node && other.hasVM(t, sbx.ID) {
			t.Errorf("%s has a copy too", id)
		}
	}
}

// startTable runs every case of one path.
func startTable(t *testing.T, p startPath) {
	r := newStartRig(t)
	begin := func(t *testing.T) db.Sandbox {
		t.Helper()
		r.clear(t)
		return p.prepare(t, r)
	}

	t.Run("undisturbed", func(t *testing.T) {
		sbx := begin(t)
		probe := &startProbe{at: -1}
		r.attempt(t, sbx, p, probe)
		if !slices.Equal(probe.steps, p.steps) {
			t.Fatalf("the steps of this path changed: the table has\n%q\nthe worker did\n%q", p.steps, probe.steps)
		}
		r.started(t, sbx, p)
		r.settle(t)
		r.started(t, sbx, p)
	})
	if t.Failed() {
		return
	}

	for i, step := range p.steps {
		for _, after := range []bool{false, true} {
			// A call that did its work without an answer, and one never made.
			when := map[bool]string{false: "before", true: "after"}[after]
			t.Run(fmt.Sprintf("dies/%d %s %s", i, when, step), func(t *testing.T) {
				sbx := begin(t)
				probe := &startProbe{at: i, after: after}
				r.attempt(t, sbx, p, probe)
				if !probe.dead {
					t.Fatalf("the worker lived: %q", probe.steps)
				}
				r.settle(t)
				r.started(t, sbx, p)
			})
		}

		t.Run(fmt.Sprintf("stopped/%d before %s", i, step), func(t *testing.T) {
			sbx := begin(t)
			r.attempt(t, sbx, p, &startProbe{at: i, hit: func() { r.acceptStop(t, r.own, sbx.ID, false) }})
			r.settle(t)
			r.off(t, sbx, false)
		})
		t.Run(fmt.Sprintf("expired/%d before %s", i, step), func(t *testing.T) {
			sbx := begin(t)
			r.attempt(t, sbx, p, &startProbe{at: i, hit: func() {
				now := time.Now()
				rsmExec(t, r.rsmEnv, `UPDATE sandboxes SET expires_at = $2 WHERE id = $1`, sbx.ID, now.Add(-time.Second))
				cur := r.sandbox(t, r.own, sbx.ID)
				if _, _, _, _, err := r.store.AcceptSandboxExpiryStop(t.Context(), r.own, sbx.ID, cur.Version, now, false); err != nil {
					t.Fatalf("TTL stop: %v", err)
				}
			}})
			r.settle(t)
			r.off(t, sbx, false)
		})
		t.Run(fmt.Sprintf("deleted/%d before %s", i, step), func(t *testing.T) {
			sbx := begin(t)
			r.attempt(t, sbx, p, &startProbe{at: i, hit: func() {
				if _, _, err := r.store.AcceptSandboxDeletion(t.Context(), r.own, sbx.ID, db.DeletionExplicit); err != nil {
					t.Fatalf("delete: %v", err)
				}
			}})
			r.settle(t)
			r.off(t, sbx, true)
		})
		t.Run(fmt.Sprintf("node lost/%d before %s", i, step), func(t *testing.T) {
			sbx := begin(t)
			n := r.nodes[p.node]
			r.attempt(t, sbx, p, &startProbe{at: i, hit: func() { n.disconnect(t) }})
			n.connect(t)
			r.settle(t)
			r.started(t, sbx, p)
		})
	}
}

// off fails unless the sandbox is archived with its VM off, or deleted without
// one.
func (r *startRig) off(t *testing.T, sbx db.Sandbox, deleted bool) {
	t.Helper()
	got := r.sandbox(t, r.own, sbx.ID)
	if deleted != (got.DeletedAt != nil) || !deleted && got.State != db.StateArchived {
		t.Errorf("%s (%q), deleted at %v", got.State, got.ErrorReason, got.DeletedAt)
	}
	for id, n := range r.nodes {
		vm, err := n.Node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: sbx.ID})
		switch {
		case status.Code(err) == codes.NotFound:
		case err != nil:
			t.Error(err)
		case deleted:
			t.Errorf("%s still has the deleted sandbox's VM", id)
		case vm.GetState() != nodev1.VMState_VM_STATE_STOPPED:
			t.Errorf("the VM on %s is %s", id, vm.GetState())
		}
	}
}

func TestStartTableProvision(t *testing.T) { startTable(t, pathProvision) }
func TestStartTableFork(t *testing.T)      { startTable(t, pathFork) }
func TestStartTableResume(t *testing.T)    { startTable(t, pathResume) }
func TestStartTableElsewhere(t *testing.T) { startTable(t, pathElsewhere) }
func TestStartTableUnfence(t *testing.T)   { startTable(t, pathUnfence) }
func TestStartTableReset(t *testing.T)     { startTable(t, pathReset) }

// unreachable answers every call of a step as a broken link does.
func unreachable(steps ...string) func(string, func() error) error {
	return func(step string, call func() error) error {
		if slices.Contains(steps, step) {
			return status.Error(codes.Unavailable, "the link broke")
		}
		return call()
	}
}

// TestStartNeverOpened: every open of an attempt fails. The VM that runs is not
// left held, whoever ends up doing it, also when it was the job's last attempt.
func TestStartNeverOpened(t *testing.T) {
	for name, p := range map[string]startPath{
		"provision": pathProvision, "fork": pathFork, "resume": pathResume,
		"elsewhere": pathElsewhere, "unfence": pathUnfence, "reset": pathReset,
	} {
		for _, last := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/last attempt=%v", name, last), func(t *testing.T) {
				r := newStartRig(t)
				sbx := p.prepare(t, r)
				if last {
					rsmExec(t, r.rsmEnv, `UPDATE jobs SET max_attempts = 1 WHERE state = 'queued'`)
				}
				probe := &startProbe{at: -1, answer: unreachable(stepOpen)}
				r.attempt(t, sbx, p, probe)
				if got := r.sandbox(t, r.own, sbx.ID); !p.openBoot && db.StartingState(sbx.State) && got.State != db.StateProvisioned {
					t.Fatalf("after the attempt: %s (%q)", got.State, got.ErrorReason)
				}
				if env, _ := r.nodes[p.node].Node.Environment(sbx.ID); env.IngressHeld == p.openBoot || env.Revision == 0 {
					t.Fatalf("after the attempt: held=%v revision=%d", env.IngressHeld, env.Revision)
				}
				r.settle(t)
				if last && sbx.LifecycleGeneration == 0 && db.StartingState(sbx.State) {
					// A first boot that used up its attempts ends, with its VM.
					got := r.sandbox(t, r.own, sbx.ID)
					if got.State != db.StateError || r.nodes[p.node].hasVM(t, sbx.ID) {
						t.Fatalf("%s (%q), VM there: %v", got.State, got.ErrorReason, r.nodes[p.node].hasVM(t, sbx.ID))
					}
					return
				}
				r.started(t, sbx, p)
			})
		}
	}
}

// TestStartRefused: the node answers that it cannot apply the set. A first boot
// ends in error without a VM; everything that has a disk keeps it.
func TestStartRefused(t *testing.T) {
	refuse := func(step string, call func() error) error {
		if step == stepApply {
			return status.Error(codes.Internal, "planted-path: no space left on device")
		}
		return call()
	}
	for name, tc := range map[string]struct {
		p      startPath
		state  db.SandboxState
		reason string
		vm     bool // a VM with the disk is left, stopped
	}{
		"provision": {pathProvision, db.StateError, "environment_failed", false},
		"fork":      {pathFork, db.StateError, "scrub_failed", false},
		"resume":    {pathResume, db.StateArchived, "scrub_failed", true},
		"elsewhere": {pathElsewhere, db.StateArchived, "scrub_failed", false},
		"unfence":   {pathUnfence, db.StateArchived, "environment_failed", true},
		"reset":     {pathReset, db.StateArchived, "environment_failed", true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newStartRig(t)
			sbx := tc.p.prepare(t, r)
			r.attempt(t, sbx, tc.p, &startProbe{at: -1, answer: refuse})
			r.settle(t)
			got := r.sandbox(t, r.own, sbx.ID)
			if got.State != tc.state || got.ErrorReason != tc.reason {
				t.Fatalf("%s (%q), want %s (%q)", got.State, got.ErrorReason, tc.state, tc.reason)
			}
			n := r.nodes[tc.p.node]
			if n.hasVM(t, sbx.ID) != tc.vm {
				t.Fatalf("VM there: %v, want %v", !tc.vm, tc.vm)
			}
			if tc.vm {
				if st := fenceVM(t, n, sbx.ID).GetState(); st != nodev1.VMState_VM_STATE_STOPPED {
					t.Fatalf("the VM is %s", st)
				}
				if !startExists(rsmNotePath(n, sbx.ID)) {
					t.Fatal("the user's note is gone")
				}
			}
			if c := r.count(t, `SELECT count(*) FROM sandbox_events WHERE sandbox_id = $1 AND data::text LIKE '%planted%'`, sbx.ID); c != 0 {
				t.Errorf("%d events quote the node", c)
			}
			if c := r.logs.count("planted"); c != 0 {
				t.Errorf("%d log lines quote the node", c)
			}
		})
	}
}

// TestStartMovesAfterItsVMIsGone: an attempt put the environment in force and died,
// the VM went away with its node's disk, and the node no longer reads the object
// store. The boot is placed again although its row is past provisioning.
func TestStartMovesAfterItsVMIsGone(t *testing.T) {
	r := newStartRig(t)
	sbx := pathFork.prepare(t, r)
	r.attempt(t, sbx, pathFork, &startProbe{at: slices.Index(pathFork.steps, stepRecord), after: true})
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateProvisioned {
		t.Fatalf("after the attempt: %s", got.State)
	}
	b := r.nodes["node-b"]
	if _, err := b.Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: sbx.ID}); err != nil {
		t.Fatal(err)
	}
	b.setCreateHook(refuseManifests)
	r.settle(t)
	moved := pathFork
	moved.node = "node-a"
	r.started(t, sbx, moved)
}
