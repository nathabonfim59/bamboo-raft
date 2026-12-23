package lifecycle_test

// Clones and files of a start: the steps of environment_integration_test.go for a
// start that has both, and what later starts and repairs do about them.
// PostgreSQL plus nodefakes; the tests skip unless BBRAFT_TEST_DATABASE_URL is
// set (dbtest.Open).

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The steps of a setup, in the sense of the list in environment_integration_test.go.
const (
	stepBeginClone  = "begin the clone"
	stepGit         = "git"
	stepMoveClone   = "record the rename"
	stepRename      = "rename"
	stepFinishClone = "finish the clone"
	stepForgetClone = "forget the temporary directory"
	stepRemove      = "remove a leftover"
	stepPut         = "PutFile"
	stepFiles       = "record the files"
	stepForgetSetup = "forget the setup"
)

func (s *probeStore) BeginSetup(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64) (db.StartSetup, error) {
	return step2(s.p, stepSetup, func() (db.StartSetup, error) {
		return s.Store.BeginSetup(ctx, claim, owner, id, generation)
	})
}

func (s *probeStore) BeginClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, position int, temporary string) error {
	return s.p.do(stepBeginClone, func() error {
		return s.Store.BeginClone(ctx, claim, owner, id, generation, position, temporary)
	})
}

func (s *probeStore) MoveClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, position int) error {
	return s.p.do(stepMoveClone, func() error { return s.Store.MoveClone(ctx, claim, owner, id, generation, position) })
}

func (s *probeStore) FinishClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, position int, r db.CloneResult) error {
	return s.p.do(stepFinishClone, func() error { return s.Store.FinishClone(ctx, claim, owner, id, generation, position, r) })
}

func (s *probeStore) ForgetCloneTemporaries(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, names []string) error {
	return s.p.do(stepForgetClone, func() error { return s.Store.ForgetCloneTemporaries(ctx, claim, owner, id, generation, names) })
}

func (s *probeStore) FinishSetupFiles(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, reason, text string) error {
	return s.p.do(stepFiles, func() error { return s.Store.FinishSetupFiles(ctx, claim, owner, id, generation, reason, text) })
}

func (s *probeStore) ForgetSetup(ctx context.Context, owner uuid.UUID, id string) error {
	return s.p.do(stepForgetSetup, func() error { return s.Store.ForgetSetup(ctx, owner, id) })
}

func (n *probeNode) MoveFile(ctx context.Context, req *nodev1.MoveFileRequest, opts ...grpc.CallOption) (*nodev1.MoveFileResponse, error) {
	return step2(n.p, stepRename, func() (*nodev1.MoveFileResponse, error) { return n.NodeClient.MoveFile(ctx, req, opts...) })
}

func (n *probeNode) DeleteFile(ctx context.Context, req *nodev1.DeleteFileRequest, opts ...grpc.CallOption) (*nodev1.DeleteFileResponse, error) {
	return step2(n.p, stepRemove, func() (*nodev1.DeleteFileResponse, error) { return n.NodeClient.DeleteFile(ctx, req, opts...) })
}

// probeExec replays a command that ran to its end inside one step, so that the
// worker can die before git or after it.
type probeExec struct {
	grpc.ClientStream
	events []*nodev1.ExecEvent
	end    error
}

func (s *probeExec) Recv() (*nodev1.ExecEvent, error) {
	if len(s.events) == 0 {
		return nil, s.end
	}
	ev := s.events[0]
	s.events = s.events[1:]
	return ev, nil
}

func (n *probeNode) Exec(ctx context.Context, req *nodev1.ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	if req.GetEnv()["BBRAFT_CLONE_DIR"] == "" {
		return n.NodeClient.Exec(ctx, req, opts...)
	}
	return step2(n.p, stepGit, func() (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		stream, err := n.NodeClient.Exec(ctx, req, opts...)
		if err != nil {
			return nil, err
		}
		out := &probeExec{}
		for {
			ev, err := stream.Recv()
			if err != nil {
				out.end = err
				return out, nil
			}
			out.events = append(out.events, ev)
		}
	})
}

// probePut makes the end of an upload the step: the node writes the file then.
type probePut struct {
	grpc.ClientStreamingClient[nodev1.PutFileRequest, nodev1.PutFileResponse]
	p *startProbe
}

func (s *probePut) CloseAndRecv() (*nodev1.PutFileResponse, error) {
	return step2(s.p, stepPut, s.ClientStreamingClient.CloseAndRecv)
}

func (n *probeNode) PutFile(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[nodev1.PutFileRequest, nodev1.PutFileResponse], error) {
	stream, err := n.NodeClient.PutFile(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &probePut{stream, n.p}, nil
}

// Exec runs a script in place of git.
func (n *rsmNode) Exec(req *nodev1.ExecRequest, stream grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	if req.GetEnv()["BBRAFT_CLONE_DIR"] != "" {
		n.mu.Lock()
		n.gits++
		fails := n.gitFails
		n.mu.Unlock()
		req.Command = `mkdir -p "$BBRAFT_CLONE_DIR/.git" && echo cloned > "$BBRAFT_CLONE_DIR/README"`
		if fails {
			req.Command = `mkdir -p "$BBRAFT_CLONE_DIR/.git"
				echo "fatal: Authentication failed for 'https://planted@git.example.test/acme/.github/'" >&2; exit 128`
		}
	}
	return n.Node.Exec(req, stream)
}

func (n *rsmNode) clones() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.gits
}

func (n *rsmNode) failGit(fails bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.gitFails = fails
}

// cloneFile is a file of the create, inside the repository.
const cloneFile = ".github/local.conf"

// cloneEnvironment makes the environment "github" the first time. It is named
// so that its secret file, .github/key as [startRig.started] expects it, is
// inside its repository.
func (r *startRig) cloneEnvironment(t *testing.T) {
	t.Helper()
	if _, ok := r.versions["github"]; ok {
		return
	}
	repo, err := r.store.UpsertRepository(t.Context(), db.UpsertRepositoryParams{Owner: r.own, URL: "https://git.example.test/acme/.github"})
	if err != nil {
		t.Fatal(err)
	}
	env, err := r.store.CreateEnvironment(t.Context(), r.own, "github")
	if err != nil {
		t.Fatal(err)
	}
	v, err := r.store.ChangeEnvironment(t.Context(), r.own, env.ID, func(c *environments.Config) error {
		c.PassGithub, c.PassSecrets = true, true
		c.EnvContents = "FROM=github\n"
		c.SecretFiles = []environments.SecretFile{{Path: ".github/key", Contents: "contents of github"}}
		c.Repositories = []environments.Repository{{RepositoryID: repo.ID}}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	r.versions["github"] = v.ID
}

// pathClone is a first start with a repository, a secret file inside it and a file
// of the create.
var pathClone = startPath{
	node: "node-a", env: "github",
	steps: []string{
		stepCreate, stepSetup, stepBegin, stepApply, stepRecord,
		stepBeginClone, stepGit, stepMoveClone, stepRename, stepFinishClone, stepForgetClone,
		stepBegin, stepApply, stepRecord, stepPut, stepFiles,
		stepCheck, stepOpen, stepReady, stepPin, stepDone,
	},
	inside: func(home func(string) string) string {
		for _, path := range []string{".github/.git", ".github/README", ".github/key", cloneFile} {
			if !startExists(home(path)) {
				return path + " is missing"
			}
		}
		if left, _ := filepath.Glob(home(".bbraft-clone-*")); len(left) != 0 {
			return "an unfinished clone is left"
		}
		return ""
	},
	prepare: func(t *testing.T, r *startRig) db.Sandbox {
		t.Helper()
		r.cloneEnvironment(t)
		res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
			ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "start", NodeID: "node-a",
			Environment: db.EnvironmentChoice{Name: "github"}, Reserve: startSize, MaxAttempts: startAttempts,
			Setup: db.SetupInput{Files: []db.SetupFile{{Path: "/home/user/" + cloneFile, Content: []byte("planted file")}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return res.Sandbox
	},
}

func TestStartTableClone(t *testing.T) { startTable(t, pathClone) }

// cloneStatus is the state of the sandbox's one repository.
func (r *startRig) cloneStatus(t *testing.T, sandboxID string) string {
	t.Helper()
	var out string
	if err := r.store.Pool().QueryRow(t.Context(), `
		SELECT rtrim(clone_status || ' ' || clone_reason) FROM sandbox_setup_repositories WHERE sandbox_id = $1`,
		sandboxID).Scan(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestSetupRunsOnce: whatever starts or repairs the sandbox later finds its clone
// and writes no file again. Only a repository that is gone is cloned anew.
func TestSetupRunsOnce(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	sbx := pathClone.prepare(t, r)
	r.settle(t)
	r.started(t, sbx, pathClone)
	if got := n.clones(); got != 1 || r.cloneStatus(t, sbx.ID) != "cloned" {
		t.Fatalf("%d clones, %s", got, r.cloneStatus(t, sbx.ID))
	}
	// The user works: a file of the create goes, one of the repository changes.
	if err := os.Remove(startHome(n, sbx.ID, cloneFile)); err != nil {
		t.Fatal(err)
	}
	readme := startHome(n, sbx.ID, ".github/README")
	if err := os.WriteFile(readme, []byte("mine"), 0o644); err != nil {
		t.Fatal(err)
	}
	p := pathClone
	p.inside = nil
	for _, tc := range []struct {
		name string
		do   func(t *testing.T)
	}{
		{"repair", func(t *testing.T) {
			r.rebootGuest(t, sbx)
			r.w.ReapOnce(t.Context())
			if n := r.repairJobs(t, sbx, db.JobQueued); n != 1 {
				t.Fatalf("%d repair jobs, want 1", n)
			}
		}},
		{"reset", func(t *testing.T) {
			if _, err := r.store.AcceptRecover(t.Context(), r.own, sbx.ID, time.Now()); err != nil {
				t.Fatal(err)
			}
		}},
		{"unfence", func(t *testing.T) {
			fenceFenced(t, n, sbx.ID)
			r.w.ReapOnce(t.Context())
		}},
		{"resume", func(t *testing.T) {
			r.stop(t, sbx.ID)
			r.resume(t, sbx.ID)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.do(t)
			r.settle(t)
			r.started(t, sbx, p)
			if got := n.clones(); got != 1 {
				t.Errorf("git ran %d times", got)
			}
			if startExists(startHome(n, sbx.ID, cloneFile)) {
				t.Error("a file of the create was written again")
			}
			if b, err := os.ReadFile(readme); err != nil || string(b) != "mine" {
				t.Errorf("the repository was replaced: %q %v", b, err)
			}
		})
	}
	if got := r.cloneStatus(t, sbx.ID); got != "present" {
		t.Errorf("after the resume the repository is %s", got)
	}
	t.Run("the repository is gone", func(t *testing.T) {
		r.stop(t, sbx.ID)
		if err := os.RemoveAll(startHome(n, sbx.ID, ".github")); err != nil {
			t.Fatal(err)
		}
		r.resume(t, sbx.ID)
		r.settle(t)
		r.started(t, sbx, p)
		if n.clones() != 2 || !startExists(readme) || startExists(startHome(n, sbx.ID, cloneFile)) {
			t.Errorf("%d clones, README %v, the create's file %v", n.clones(), startExists(readme), startExists(startHome(n, sbx.ID, cloneFile)))
		}
	})
}

// TestSetupCloneFailsThenWorks: a failed clone leaves a ready sandbox, an event
// with the repository and the reason, and no directory. The next start clones it
// and writes its secret file; the create's file is not tried again.
func TestSetupCloneFailsThenWorks(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	n.failGit(true)
	sbx := pathClone.prepare(t, r)
	r.settle(t)
	if got := r.sandbox(t, r.own, sbx.ID); got.State != db.StateReady {
		t.Fatalf("%s (%q), want ready", got.State, got.ErrorReason)
	}
	if got := r.cloneStatus(t, sbx.ID); got != "failed auth" {
		t.Fatalf("the clone is %q", got)
	}
	if startExists(startHome(n, sbx.ID, ".github")) {
		t.Error("the directory is there")
	}
	setup, err := r.store.SandboxSetup(t.Context(), r.own, sbx.ID)
	if err != nil || !slices.Equal(setup.Results, []db.SetupResult{{Path: ".github/key", Reason: db.FileReasonNotCloned}}) || setup.HasFiles {
		t.Errorf("setup %+v, %v", setup, err)
	}
	if got := r.count(t, `SELECT count(*) FROM sandbox_setup WHERE sandbox_id = $1 AND setup_status = 'failed'
		AND setup_reason = 'files' AND setup_error_sealed IS NOT NULL`, sbx.ID); got != 1 {
		t.Error("the file that could not be written did not fail the setup")
	}
	events, err := r.store.SandboxEvents(t.Context(), r.own, sbx.ID, 100)
	if err != nil {
		t.Fatal(err)
	}
	failures := slices.DeleteFunc(events, func(e db.SandboxEvent) bool { return e.Type != db.EventSandboxCloneFailed })
	if len(failures) != 1 || !strings.Contains(failures[0].Data, `"auth"`) || strings.Contains(failures[0].Data, "git.example.test") {
		t.Errorf("events %+v", failures)
	}
	if r.logs.count("planted") != 0 {
		t.Error("the log quotes git or a file")
	}

	n.failGit(false)
	r.stop(t, sbx.ID)
	r.resume(t, sbx.ID)
	r.settle(t)
	p := pathClone
	p.inside = nil
	r.started(t, sbx, p)
	if got := r.cloneStatus(t, sbx.ID); got != "cloned" || startExists(startHome(n, sbx.ID, cloneFile)) {
		t.Errorf("after the resume the clone is %q, the create's file is there: %v", got, startExists(startHome(n, sbx.ID, cloneFile)))
	}
}

// TestSetupLostDisk: a first start whose disk is thrown away after the clone and
// the file begins again on the new one.
func TestSetupLostDisk(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	sbx := pathClone.prepare(t, r)
	r.attempt(t, sbx, pathClone, &startProbe{at: slices.Index(pathClone.steps, stepFiles), after: true})
	if err := r.store.ForgetSetup(t.Context(), r.own, sbx.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := n.Node.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: sbx.ID}); err != nil {
		t.Fatal(err)
	}
	r.settle(t)
	r.started(t, sbx, pathClone)
	if n.clones() != 2 {
		t.Errorf("%d clones, want one on each disk", n.clones())
	}
}
