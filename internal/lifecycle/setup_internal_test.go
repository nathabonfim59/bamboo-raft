package lifecycle

// The clones and files of a start against the fake node, with the marks of
// db/setup_marks.go in memory. git is a function that writes what git would.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memSetup holds the marks of one sandbox. The zero value has nothing to do.
type memSetup struct {
	selected    []db.SetupRepository
	rows        []db.SetupRepository
	begun       bool
	elapsed     time.Duration
	temporaries []string
	files       []db.SetupFile
	filesDone   bool
	filesReason string
	filesText   string
	forgotten   int
}

// setupFence is the check of every mark.
func (s *envStore) setupFence(generation int64) error {
	if err := s.fence(generation, 0); err != nil {
		return err
	}
	if !db.StartingState(s.sbx.State) {
		return db.ErrConflict
	}
	return nil
}

func (s *envStore) BeginSetup(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64) (db.StartSetup, error) {
	if err := s.setupFence(generation); err != nil {
		return db.StartSetup{}, err
	}
	if !s.setup.begun {
		s.setup.begun, s.setup.rows = true, slices.Clone(s.setup.selected)
	}
	s.step("BeginSetup")
	return db.StartSetup{
		FilesPending: len(s.setup.files) > 0 && !s.setup.filesDone,
		Repositories: slices.Clone(s.setup.rows),
		Temporaries:  slices.Clone(s.setup.temporaries),
		Elapsed:      s.setup.elapsed,
	}, nil
}

func (s *envStore) BeginClone(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, position int, temporary string) error {
	if err := s.setupFence(generation); err != nil {
		return err
	}
	if !s.setup.rows[position].NeedsClone() {
		return db.ErrConflict
	}
	s.setup.rows[position].Status, s.setup.rows[position].Temporary = db.CloneRunning, temporary
	s.setup.temporaries = append(s.setup.temporaries, temporary)
	if s.sbx.State == db.StateProvisioned {
		s.sbx.State = db.StateCloning
	}
	s.step("BeginClone")
	return nil
}

func (s *envStore) MoveClone(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, position int) error {
	if err := s.setupFence(generation); err != nil {
		return err
	}
	if s.setup.rows[position].Status != db.CloneRunning {
		return db.ErrConflict
	}
	s.setup.rows[position].Status = db.CloneMoving
	s.step("MoveClone")
	return nil
}

func (s *envStore) FinishClone(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, position int, r db.CloneResult) error {
	if err := s.setupFence(generation); err != nil {
		return err
	}
	row := &s.setup.rows[position]
	if !row.NeedsClone() {
		return db.ErrConflict
	}
	row.Status, row.Reason, row.Temporary = r.Status, r.Reason, ""
	s.step("FinishClone")
	return nil
}

func (s *envStore) ForgetCloneTemporaries(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, names []string) error {
	if err := s.setupFence(generation); err != nil {
		return err
	}
	s.setup.temporaries = slices.DeleteFunc(s.setup.temporaries, func(n string) bool { return slices.Contains(names, n) })
	s.step("ForgetCloneTemporaries")
	return nil
}

func (s *envStore) SandboxSetupInput(context.Context, uuid.UUID, string) (db.SetupInput, error) {
	return db.SetupInput{Files: s.setup.files}, nil
}

func (s *envStore) FinishSetupFiles(_ context.Context, _ db.JobClaim, _ uuid.UUID, _ string, generation int64, reason, text string) error {
	if err := s.setupFence(generation); err != nil {
		return err
	}
	if s.setup.filesDone {
		return db.ErrConflict
	}
	s.setup.filesDone, s.setup.filesReason, s.setup.filesText = true, reason, text
	s.step("FinishSetupFiles")
	return nil
}

func (s *envStore) ForgetSetup(context.Context, uuid.UUID, string) error {
	s.setup.begun, s.setup.rows, s.setup.temporaries, s.setup.filesDone = false, nil, nil, false
	s.setup.forgotten++
	return nil
}

func (s *envStore) SandboxAny(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	s.watched.Lock()
	defer s.watched.Unlock()
	if s.seen != nil {
		return *s.seen, nil
	}
	return db.Sandbox{ID: s.sbx.ID, OwnerID: s.sbx.OwnerID, State: db.StateCloning, NodeID: s.sbx.NodeID}, nil
}

// step reports a mark that was just written.
func (s *envStore) step(name string) {
	if s.onStep != nil {
		s.onStep(name)
	}
}

// respect does what db.Store.BeginEnvironment does about repositories.
func (s *envStore) respect(plan db.EnvironmentPlan) db.EnvironmentPlan {
	files := plan.Files
	plan.Files = nil
	for _, f := range files {
		at := slices.IndexFunc(s.setup.rows, func(r db.SetupRepository) bool { return strings.HasPrefix(f.Path, r.Directory+"/") })
		if at >= 0 && s.setup.rows[at].Missing() {
			plan.LeftOut = append(plan.LeftOut, db.SetupResult{Path: f.Path, Reason: db.FileReasonNotCloned})
			continue
		}
		if at >= 0 {
			plan.InRepositories = append(plan.InRepositories, f.Path)
		}
		plan.Files = append(plan.Files, f)
	}
	return plan
}

// call runs a file call of the client with its hook around it.
func (c *envClient) call(name string, do func() error) error {
	if c.onCall == nil {
		return do()
	}
	return c.onCall(name, do)
}

func (c *envClient) StatFile(ctx context.Context, req *nodev1.StatFileRequest, _ ...grpc.CallOption) (info *nodev1.FileInfo, err error) {
	err = c.call("StatFile", func() error { info, err = c.n.StatFile(ctx, req); return err })
	return info, err
}

func (c *envClient) DeleteFile(ctx context.Context, req *nodev1.DeleteFileRequest, _ ...grpc.CallOption) (resp *nodev1.DeleteFileResponse, err error) {
	err = c.call("DeleteFile", func() error { resp, err = c.n.DeleteFile(ctx, req); return err })
	return resp, err
}

func (c *envClient) MoveFile(ctx context.Context, req *nodev1.MoveFileRequest, _ ...grpc.CallOption) (resp *nodev1.MoveFileResponse, err error) {
	err = c.call("MoveFile", func() error { resp, err = c.n.MoveFile(ctx, req); return err })
	return resp, err
}

func (c *envClient) DeleteVM(ctx context.Context, req *nodev1.DeleteVMRequest, _ ...grpc.CallOption) (resp *nodev1.DeleteVMResponse, err error) {
	err = c.call("DeleteVM", func() error { resp, err = c.n.DeleteVM(ctx, req); return err })
	return resp, err
}

// envPutStream collects an upload and hands it to the fake at its end.
type envPutStream struct {
	grpc.ClientStream
	c    *envClient
	ctx  context.Context
	sent []*nodev1.PutFileRequest
}

func (c *envClient) PutFile(ctx context.Context, _ ...grpc.CallOption) (grpc.ClientStreamingClient[nodev1.PutFileRequest, nodev1.PutFileResponse], error) {
	return &envPutStream{c: c, ctx: ctx}, nil
}

func (s *envPutStream) Send(req *nodev1.PutFileRequest) error {
	s.sent = append(s.sent, req)
	return nil
}

func (s *envPutStream) CloseAndRecv() (*nodev1.PutFileResponse, error) {
	server := &envPutServer{ctx: s.ctx, reqs: s.sent}
	err := s.c.call("PutFile", func() error { return s.c.n.PutFile(server) })
	return server.resp, err
}

type envPutServer struct {
	grpc.ServerStream
	ctx  context.Context
	reqs []*nodev1.PutFileRequest
	resp *nodev1.PutFileResponse
}

func (s *envPutServer) Context() context.Context { return s.ctx }

func (s *envPutServer) Recv() (*nodev1.PutFileRequest, error) {
	if len(s.reqs) == 0 {
		return nil, io.EOF
	}
	req := s.reqs[0]
	s.reqs = s.reqs[1:]
	return req, nil
}

func (s *envPutServer) SendAndClose(resp *nodev1.PutFileResponse) error {
	s.resp = resp
	return nil
}

// repoSecret is a secret file inside the repository web.
const repoSecret = "web/.env"

// setupRig is an envRig whose environment selects repositories.
type setupRig struct {
	*envRig
	gits []*nodev1.ExecRequest
	// git answers a clone; nil writes a repository.
	git func(req *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent
}

func gitExit(code int32, stderr string) []*nodev1.ExecEvent {
	return []*nodev1.ExecEvent{
		{Event: &nodev1.ExecEvent_Started_{Started: &nodev1.ExecEvent_Started{Pid: 1}}},
		{Event: &nodev1.ExecEvent_Stderr{Stderr: []byte(stderr)}},
		{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: &code}}},
	}
}

func writeClone(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "README"), []byte("cloned"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func newSetupRig(t *testing.T, names ...string) *setupRig {
	t.Helper()
	r := &setupRig{envRig: newEnvRig(t, true)}
	r.w.setupWatch = 2 * time.Millisecond
	for i, name := range names {
		r.store.setup.selected = append(r.store.setup.selected, db.SetupRepository{
			Position: i, RepositoryID: uuid.NewV7(), Directory: name, Status: db.ClonePending,
			URL: "https://git.example.test/acme/" + name, Branch: "main",
		})
	}
	r.store.plan.Files = append(r.store.plan.Files, environments.SecretFile{Path: repoSecret, Contents: "planted-repo-secret"})
	r.client.onExec = func(req *nodev1.ExecRequest) []*nodev1.ExecEvent {
		r.gits = append(r.gits, req)
		dir := filepath.Join(r.home, req.GetEnv()["BBRAFT_CLONE_DIR"])
		if r.git != nil {
			return r.git(req, dir)
		}
		writeClone(t, dir)
		return gitExit(0, "")
	}
	return r
}

// redeliver makes the next start a new attempt of the same job.
func (r *setupRig) redeliver(t *testing.T) {
	t.Helper()
	vm, err := r.client.n.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: envSandbox})
	if err != nil {
		t.Fatal(err)
	}
	r.boot.vm, r.boot.sbx = vm, r.store.sbx
	r.boot.job.Attempts++
}

// leftovers are the unfinished clones on the disk.
func (r *setupRig) leftovers(t *testing.T) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(r.home, cloneTemporaryPrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// cloneStates are the rows as "status reason".
func (r *setupRig) cloneStates() []string {
	var out []string
	for _, row := range r.store.setup.rows {
		out = append(out, strings.TrimSpace(string(row.Status)+" "+row.Reason))
	}
	return out
}

func (r *setupRig) lastResults() []db.SetupResult {
	return r.store.records[len(r.store.records)-1].Results
}

// TestSetupCrashes ends the worker at every step of a start and lets the next
// delivery finish it. Whatever was done, the sandbox opens once with everything
// in place: the clone, the secret file in it, the create's file.
func TestSetupCrashes(t *testing.T) {
	cases := []struct {
		at string
		// gits is how often git runs in both attempts together.
		gits int
		// opened says that the crash came after the ingress was open.
		opened bool
	}{
		{"BeginSetup", 1, false},
		{"apply 1", 1, false},
		{"RecordEnvironment 1", 1, false},
		{"BeginClone", 1, false},
		{"during git", 2, false},
		{"after git", 2, false},
		{"MoveClone", 1, false},
		{"after MoveFile", 1, false},
		{"FinishClone", 1, false},
		{"ForgetCloneTemporaries", 1, false},
		{"apply 2", 1, false},
		{"RecordEnvironment 2", 1, false},
		{"after PutFile", 1, false},
		{"FinishSetupFiles", 1, false},
		{"open", 1, true},
	}
	for _, tc := range cases {
		t.Run(tc.at, func(t *testing.T) {
			r := newSetupRig(t, "web")
			r.store.setup.files = []db.SetupFile{{Path: "/home/user/web/local.conf", Content: []byte("of the create")}}
			type crash struct{}
			crashed := false
			at := func(step string) {
				if step == tc.at && !crashed {
					crashed = true
					panic(crash{})
				}
			}
			r.store.onStep = func(step string) {
				if step == "RecordEnvironment" {
					step = fmt.Sprintf("%s %d", step, len(r.store.records))
				}
				at(step)
			}
			r.client.onCall = func(name string, do func() error) error {
				err := do()
				at("after " + name)
				return err
			}
			r.git = func(_ *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent {
				if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
					t.Fatal(err)
				}
				at("during git")
				writeClone(t, dir)
				at("after git")
				return gitExit(0, "")
			}
			r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
				if req.GetOpenIngress() {
					// Whoever gets in finds the whole set and the files.
					if env := r.env(t); env.Files[repoSecret] == nil || !r.store.setup.filesDone {
						t.Errorf("opened with %d secret files in force, files written: %v", len(env.Files), r.store.setup.filesDone)
					}
				}
				resp, err := do()
				if req.GetOpenIngress() {
					at("open")
				} else {
					at(fmt.Sprintf("apply %d", len(r.client.applies)))
				}
				return resp, err
			}
			func() {
				defer func() {
					if p := recover(); p != nil {
						if _, ok := p.(crash); !ok {
							panic(p)
						}
					}
				}()
				_, err := r.start(t)
				t.Errorf("the first attempt did not crash: %v", err)
			}()
			if held := r.env(t).IngressHeld; held == tc.opened {
				t.Fatalf("after the crash the ingress is held=%v", held)
			}
			r.redeliver(t)
			if _, err := r.start(t); err != nil {
				t.Fatalf("the second attempt: %v", err)
			}
			r.inForce(t)
			if got := r.cloneStates(); !slices.Equal(got, []string{"cloned"}) {
				t.Errorf("clones %q", got)
			}
			if len(r.gits) != tc.gits {
				t.Errorf("git ran %d times, want %d", len(r.gits), tc.gits)
			}
			if !there(filepath.Join(r.home, "web/README")) || !there(filepath.Join(r.home, repoSecret)) {
				t.Error("the clone or the secret file in it is missing")
			}
			if b, err := os.ReadFile(filepath.Join(r.home, "web/local.conf")); err != nil || string(b) != "of the create" {
				t.Errorf("the create's file: %q %v", b, err)
			}
			if left := r.leftovers(t); len(left) != 0 || len(r.store.setup.temporaries) != 0 {
				t.Errorf("left on the disk: %q, in the row: %q", left, r.store.setup.temporaries)
			}
			if got := r.lastResults(); len(got) != 0 {
				t.Errorf("results %+v", got)
			}
		})
	}
}

// TestSetupOrder: the first set goes without the files of the missing
// TestSetupGivesWorkerBack: a start gives its worker back before its first git,
// once, and a start with nothing to clone keeps it (start_giveback.go).
func TestSetupGivesWorkerBack(t *testing.T) {
	for _, tc := range []struct {
		name  string
		repos []string
		want  int
	}{{"two clones", []string{"web", "api"}, 1}, {"nothing to clone", nil, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newSetupRig(t, tc.repos...)
			handed, gitsBefore := 0, -1
			r.boot.lease.handBack = func() {
				handed++
				gitsBefore = len(r.gits)
			}
			if _, err := r.start(t); err != nil {
				t.Fatal(err)
			}
			if handed != tc.want || handed > 0 && gitsBefore != 0 {
				t.Fatalf("handed back %d times, after %d gits", handed, gitsBefore)
			}
		})
	}
}

// repository, the second with them, and everything happens while nobody is in.
func TestSetupOrder(t *testing.T) {
	r := newSetupRig(t, "web")
	r.store.setup.files = []db.SetupFile{{Path: "/tmp/a", Content: []byte("x")}}
	var order []string
	note := func(s string) {
		order = append(order, s)
		if !r.env(t).IngressHeld {
			t.Errorf("%s with the ingress open", s)
		}
	}
	r.git = func(_ *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent {
		note("git")
		writeClone(t, dir)
		return gitExit(0, "")
	}
	r.client.onCall = func(name string, do func() error) error {
		if name == "PutFile" {
			note("files")
		}
		return do()
	}
	r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
		if req.GetOpenIngress() {
			note("open")
		} else {
			note(fmt.Sprintf("apply %d", len(req.GetFiles())))
		}
		return do()
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if want := []string{"apply 1", "git", "apply 2", "files", "open"}; !slices.Equal(order, want) {
		t.Fatalf("order %q, want %q", order, want)
	}
	if first := r.store.records[0].Results; !slices.Equal(first, []db.SetupResult{{Path: repoSecret, Reason: db.FileReasonNotCloned}}) {
		t.Errorf("results of the first apply %+v", first)
	}
	if r.store.sbx.State != db.StateCloning {
		t.Errorf("state %s", r.store.sbx.State)
	}
}

// TestSetupScrubbedOnce: the first apply scrubs, and the start says so although
// the second has nothing to scrub any more.
func TestSetupScrubbedOnce(t *testing.T) {
	r := newSetupRig(t, "web")
	r.store.plan.Scrub = true
	r.store.onStep = func(step string) {
		if step == "RecordEnvironment" {
			r.store.plan.Scrub = false
		}
	}
	if scrubbed, err := r.start(t); err != nil || !scrubbed || len(r.client.applies) != 2 {
		t.Fatalf("scrubbed=%v after %d applies, %v", scrubbed, len(r.client.applies), err)
	}
}

// TestSetupNothingToClone: one apply, whether there is no repository or each is
// there, and no state cloning.
func TestSetupNothingToClone(t *testing.T) {
	for _, names := range [][]string{nil, {"web"}} {
		t.Run(fmt.Sprint(names), func(t *testing.T) {
			r := newSetupRig(t, names...)
			for _, name := range names {
				writeClone(t, filepath.Join(r.home, name))
			}
			if _, err := r.start(t); err != nil {
				t.Fatal(err)
			}
			if len(r.client.applies) != 1 || len(r.gits) != 0 || r.store.sbx.State != db.StateProvisioned || len(r.lastResults()) != 0 {
				t.Fatalf("%d applies, %d clones, state %s, results %+v", len(r.client.applies), len(r.gits), r.store.sbx.State, r.lastResults())
			}
		})
	}
}

// TestSetupTargets: what is at a repository's directory decides what is done.
func TestSetupTargets(t *testing.T) {
	cases := []struct {
		name  string
		plant func(t *testing.T, r *setupRig, dir string)
		want  string
	}{
		{"nothing", func(*testing.T, *setupRig, string) {}, "cloned"},
		{"a clone", func(t *testing.T, _ *setupRig, dir string) { writeClone(t, dir) }, "present"},
		{"a directory", func(t *testing.T, r *setupRig, _ string) { r.plant(t, "web/mine") }, "failed exists"},
		{"a file", func(t *testing.T, r *setupRig, _ string) { r.plant(t, "web") }, "failed exists"},
		{"a link to a clone", func(t *testing.T, r *setupRig, dir string) {
			writeClone(t, filepath.Join(r.home, "other"))
			if err := os.Symlink("other", dir); err != nil {
				t.Fatal(err)
			}
		}, "failed exists"},
		{"a dangling link", func(t *testing.T, _ *setupRig, dir string) {
			if err := os.Symlink("nowhere", dir); err != nil {
				t.Fatal(err)
			}
		}, "failed exists"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newSetupRig(t, "web")
			tc.plant(t, r, filepath.Join(r.home, "web"))
			if _, err := r.start(t); err != nil {
				t.Fatal(err)
			}
			if got := r.cloneStates(); !slices.Equal(got, []string{tc.want}) {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			if want := map[bool]int{true: 1}[tc.want == "cloned"]; len(r.gits) != want {
				t.Fatalf("git ran %d times", len(r.gits))
			}
			if r.env(t).IngressHeld {
				t.Error("still held")
			}
		})
	}
}

// TestSetupCloneFails: the start goes on, the next repository is cloned, nothing
// makes the directory that a later start has to clone into, and no text of git
// gets out.
func TestSetupCloneFails(t *testing.T) {
	r := newSetupRig(t, "web", "api")
	r.store.setup.files = []db.SetupFile{
		{Path: "/home/user/web/a", Content: []byte("x")},
		{Path: "/home/user/b", Content: []byte("y")},
	}
	r.git = func(req *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent {
		writeClone(t, dir)
		if strings.HasSuffix(req.GetEnv()["BBRAFT_CLONE_URL"], "/web") {
			return gitExit(128, "fatal: Authentication failed for 'https://planted-token@git.example.test/acme/web/'\n")
		}
		return gitExit(0, "")
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if got := r.cloneStates(); !slices.Equal(got, []string{"failed auth", "cloned"}) {
		t.Fatalf("clones %q", got)
	}
	if there(filepath.Join(r.home, "web")) {
		t.Error("the directory of the failed clone was made")
	}
	if got := r.lastResults(); !slices.Equal(got, []db.SetupResult{{Path: repoSecret, Reason: db.FileReasonNotCloned}}) {
		t.Errorf("results %+v", got)
	}
	if !there(filepath.Join(r.home, "b")) || r.store.setup.filesReason != reasonSetupFiles ||
		r.store.setup.filesText != "/home/user/web/a: "+fileNotCloned {
		t.Errorf("files: %q %q", r.store.setup.filesReason, r.store.setup.filesText)
	}
	if left := r.leftovers(t); len(left) != 0 {
		t.Errorf("left %q", left)
	}
	if logs := r.logs.String(); strings.Contains(logs, "planted") || !strings.Contains(logs, "reason=auth exit_code=128") {
		t.Errorf("the log quotes git, or lacks its exit code:\n%s", logs)
	}
	if r.env(t).IngressHeld {
		t.Error("a failed clone held the sandbox back")
	}
}

// TestSetupHostileRepository: no file follows a link that the repository
// brought out of its place, and the repository's own file wins.
func TestSetupHostileRepository(t *testing.T) {
	link := func(target, name string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	const inside = "web/conf/authorized_keys"
	cases := []struct {
		name   string
		clone  func(t *testing.T, dir string)
		path   string
		reason string
		files  string // of the create's file at the same path; "" when it is written
	}{
		{"to .ssh, absolute", link("/home/user/.ssh", "conf"), inside, resultLinked, fileLinked},
		{"to .ssh, relative", link("../.ssh", "conf"), inside, resultLinked, fileLinked},
		{"to /etc", link("/etc", "conf"), inside, resultLinked, fileLinked},
		{"to the home directory", link("..", "conf"), inside, resultLinked, fileLinked},
		{"a file for a directory", func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, "conf"), nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}, inside, "not_a_directory", fileInvalidPath},
		{"the file is a link", link("../.ssh/authorized_keys", "key"), "web/key", "exists", ""},
		{"the repository has the file", func(t *testing.T, dir string) {
			if err := os.WriteFile(filepath.Join(dir, "key"), []byte("of the repository"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, "web/key", "exists", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newSetupRig(t, "web")
			victim := r.plant(t, ".ssh/authorized_keys")
			r.store.plan.Files = []environments.SecretFile{
				{Path: ".config/app/key", Contents: "planted-contents"}, {Path: tc.path, Contents: "planted-repo-secret"},
			}
			r.store.setup.files = []db.SetupFile{{Path: "/home/user/" + tc.path, Content: []byte("of the create")}}
			r.git = func(_ *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent {
				writeClone(t, dir)
				tc.clone(t, dir)
				return gitExit(0, "")
			}
			if _, err := r.start(t); err != nil {
				t.Fatal(err)
			}
			if got := r.lastResults(); !slices.Equal(got, []db.SetupResult{{Path: tc.path, Reason: tc.reason}}) {
				t.Errorf("results %+v, want %s", got, tc.reason)
			}
			want := ""
			if tc.files != "" {
				want = "/home/user/" + tc.path + ": " + tc.files
			}
			if r.store.setup.filesText != want {
				t.Errorf("the create's file: %q, want %q", r.store.setup.filesText, want)
			}
			if b, err := os.ReadFile(victim); err != nil || string(b) != "of somebody else" {
				t.Errorf("a file outside the repository was changed: %q %v", b, err)
			}
			if entries, err := os.ReadDir(filepath.Dir(victim)); err != nil || len(entries) != 1 {
				t.Errorf("%d entries beside it, %v", len(entries), err)
			}
		})
	}
}

// TestSetupRepair: putting the environment of a running sandbox in force again
// clones nothing, writes no file, and leaves the directory of a failed clone
// alone.
func TestSetupRepair(t *testing.T) {
	r := newSetupRig(t, "web")
	r.store.setup.files = []db.SetupFile{{Path: "/home/user/a", Content: []byte("x")}}
	r.git = func(*nodev1.ExecRequest, string) []*nodev1.ExecEvent { return gitExit(128, "fatal: early EOF") }
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	r.store.sbx.State = db.StateReady
	if err := os.Remove(filepath.Join(r.home, "a")); err != nil {
		t.Fatal(err)
	}
	if _, err := r.client.n.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: envSandbox}); err != nil {
		t.Fatal(err)
	}
	r.redeliver(t)
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	r.inForce(t)
	if len(r.gits) != 1 || there(filepath.Join(r.home, "a")) || there(filepath.Join(r.home, "web")) {
		t.Fatalf("git ran %d times; the file is back: %v; the directory was made: %v", len(r.gits),
			there(filepath.Join(r.home, "a")), there(filepath.Join(r.home, "web")))
	}
}

// TestSetupSuperseded: a stop, a delete, a newer start or a move to another node
// ends git at once, and nothing is opened.
func TestSetupSuperseded(t *testing.T) {
	for name, change := range map[string]func(*db.Sandbox){
		"stop":         func(s *db.Sandbox) { s.State = db.StateArchiving },
		"delete":       func(s *db.Sandbox) { s.DeletedAt = new(time.Now()) },
		"newer start":  func(s *db.Sandbox) { s.LifecycleGeneration++ },
		"another node": func(s *db.Sandbox) { s.NodeID = new("node-b") },
	} {
		t.Run(name, func(t *testing.T) {
			r := newSetupRig(t, "web")
			r.client.hang = true
			r.client.onExec = func(*nodev1.ExecRequest) []*nodev1.ExecEvent {
				sbx := r.store.sbx
				change(&sbx)
				r.store.watched.Lock()
				r.store.seen = &sbx
				r.store.watched.Unlock()
				return nil
			}
			if _, err := r.start(t); !errors.Is(err, errStartSuperseded) {
				t.Fatalf("got %v", err)
			}
			if len(r.client.opens) != 0 || !r.env(t).IngressHeld {
				t.Error("opened")
			}
			if got := r.cloneStates(); !slices.Equal(got, []string{"running"}) {
				t.Errorf("recorded %q for a clone that was broken off", got)
			}
		})
	}
}

// TestSetupGuardLost: the clone ends with the guard, and the next delivery goes on
// in what is left of the time.
func TestSetupGuardLost(t *testing.T) {
	r := newSetupRig(t, "web")
	r.client.hang = true
	clone := r.client.onExec
	opCtx, end := context.WithCancel(r.boot.lease.Context())
	r.client.onExec = func(*nodev1.ExecRequest) []*nodev1.ExecEvent {
		r.guard.err = db.ErrSandboxGuardLost
		end()
		return nil
	}
	_, err := r.w.startEnvironment(t.Context(), opCtx, r.boot)
	if again, ok := errors.AsType[*RetryError](err); !ok || again.Permanent {
		t.Fatalf("got %v, want a retry", err)
	}
	r.guard.err, r.client.hang, r.client.onExec = nil, false, clone
	r.store.setup.elapsed = clonesTimeout - 90*time.Second
	r.redeliver(t)
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	if got := r.cloneStates(); !slices.Equal(got, []string{"cloned"}) {
		t.Fatalf("clones %q", got)
	}
	if limit := r.gits[0].GetTimeoutSeconds(); limit < 60 || limit > 90 {
		t.Errorf("git got %d s of the 90 s that were left", limit)
	}
}

// TestSetupCloneTime: without time left nothing is begun, and git's own timeout
// has the same reason.
func TestSetupCloneTime(t *testing.T) {
	r := newSetupRig(t, "web")
	r.store.setup.elapsed = clonesTimeout + time.Hour
	if _, err := r.start(t); err != nil || len(r.gits) != 0 || !slices.Equal(r.cloneStates(), []string{"failed timeout"}) {
		t.Fatalf("%v, %d clones, %q", err, len(r.gits), r.cloneStates())
	}
	r = newSetupRig(t, "web")
	r.git = func(*nodev1.ExecRequest, string) []*nodev1.ExecEvent {
		return []*nodev1.ExecEvent{{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{Signal: "SIGKILL", TimedOut: true}}}}
	}
	if _, err := r.start(t); err != nil || !slices.Equal(r.cloneStates(), []string{"failed timeout"}) {
		t.Fatalf("%v, %q", err, r.cloneStates())
	}
	if limit := r.gits[0].GetTimeoutSeconds(); limit != uint32(cloneTimeout.Seconds()) {
		t.Errorf("git got %d s", limit)
	}
}

// TestSetupBrokenCalls: a call that breaks while the VM answers is tried once
// more, and then it is the step that failed.
func TestSetupBrokenCalls(t *testing.T) {
	cases := []struct {
		name  string
		call  string
		lost  bool // it worked, only the answer is lost
		times int
		clone string
		files string
	}{
		{"rename, once", "MoveFile", false, 1, "cloned", ""},
		{"rename, answer lost", "MoveFile", true, 1, "cloned", ""},
		{"rename, always", "MoveFile", false, 9, "failed unknown", "/home/user/a: "},
		{"file, once", "PutFile", false, 1, "cloned", ""},
		{"file, always", "PutFile", false, 9, "cloned", "/home/user/a: " + fileNotWritten},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newSetupRig(t, "web")
			r.store.setup.files = []db.SetupFile{{Path: "/home/user/a", Content: []byte("x")}}
			left := tc.times
			r.client.onCall = func(name string, do func() error) error {
				if name != tc.call || left == 0 {
					return do()
				}
				left--
				if tc.lost {
					if err := do(); err != nil {
						t.Fatal(err)
					}
				}
				return envStatus(codes.Unavailable)
			}
			if _, err := r.start(t); err != nil {
				t.Fatal(err)
			}
			if got := r.cloneStates(); !slices.Equal(got, []string{tc.clone}) {
				t.Errorf("clones %q, want %q", got, tc.clone)
			}
			if tc.call == "PutFile" && r.store.setup.filesText != tc.files {
				t.Errorf("files %q, want %q", r.store.setup.filesText, tc.files)
			}
			if strings.Contains(r.logs.String(), "planted") || strings.Contains(r.store.setup.filesText, "planted") {
				t.Error("the node's message got out")
			}
		})
	}
}

// TestSetupRebootDuringClone: a guest that rebooted has no environment and no
// credentials, so the clone is not blamed: the round begins again.
func TestSetupRebootDuringClone(t *testing.T) {
	r := newSetupRig(t, "web")
	clone := r.client.onExec
	r.client.onExec = func(req *nodev1.ExecRequest) []*nodev1.ExecEvent {
		r.client.onExec = clone
		if _, err := r.client.n.ResetVM(t.Context(), &nodev1.ResetVMRequest{SandboxId: envSandbox}); err != nil {
			t.Fatal(err)
		}
		return nil // the stream ends without an exit
	}
	r.git = func(_ *nodev1.ExecRequest, dir string) []*nodev1.ExecEvent {
		if r.env(t).Revision == 0 {
			t.Error("git ran without the environment, so without credentials")
		}
		writeClone(t, dir)
		return gitExit(0, "")
	}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	r.inForce(t)
	if got := r.cloneStates(); !slices.Equal(got, []string{"cloned"}) || len(r.gits) != 1 {
		t.Fatalf("clones %q after %d runs of git", got, len(r.gits))
	}
}

// TestSetupForgetsALostDisk: a disk that is thrown away takes its marks along,
// before the delete.
func TestSetupForgetsALostDisk(t *testing.T) {
	r := newSetupRig(t, "web")
	r.store.setup.files = []db.SetupFile{{Path: "/home/user/a", Content: []byte("x")}}
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	deletes := 0
	r.client.onCall = func(name string, do func() error) error {
		if name == "DeleteVM" {
			if deletes++; r.store.setup.forgotten != 1 {
				t.Error("the disk was deleted before its marks")
			}
		}
		return do()
	}
	if err := r.w.deleteUnfinished(t.Context(), &db.SandboxGuard{}, r.store.sbx); err != nil {
		t.Fatal(err)
	}
	if deletes != 1 || r.store.setup.forgotten != 1 || r.store.setup.filesDone || r.store.setup.begun {
		t.Fatalf("marks after the delete: %+v", r.store.setup)
	}
}

// TestCloneCommand runs the command with a git that prints what it got: nothing of
// the user's GIT_* variables, the proxy of the environment, and every value as
// one argument.
func TestCloneCommand(t *testing.T) {
	bin := t.TempDir()
	script := "#!/bin/bash\nprintf '<%s>' \"$@\"\necho\nenv | grep -E '^(GIT_|HTTPS_PROXY|https_proxy|LC_ALL|SSH_ASKPASS)' | sort\n"
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(branch string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "/bin/bash", "--noprofile", "--norc", "-c", cloneCommand)
		cmd.Env = []string{
			"PATH=" + bin + ":/usr/bin:/bin", "HTTPS_PROXY=http://proxy.example.test:3128", "https_proxy=http://proxy.example.test:3128",
			"GIT_TRACE_CURL=1", "GIT_SSH_COMMAND=planted", "GIT_CONFIG_COUNT=1", "SSH_ASKPASS=planted",
			"BBRAFT_CLONE_URL=https://git.example.test/a/b;touch x", "BBRAFT_CLONE_BRANCH=" + branch, "BBRAFT_CLONE_DIR=.bbraft-clone-$(id) x",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return string(out)
	}
	environment := "GIT_ALLOW_PROTOCOL=https\nGIT_CONFIG_GLOBAL=/dev/null\nGIT_TERMINAL_PROMPT=0\n" +
		"HTTPS_PROXY=http://proxy.example.test:3128\nLC_ALL=C\nhttps_proxy=http://proxy.example.test:3128\n"
	for branch, arg := range map[string]string{"": "", "a b": "<--branch=a b>"} {
		want := "<-c><core.hooksPath=/dev/null><clone><--template=><--no-recurse-submodules>" + arg +
			"<--><https://git.example.test/a/b;touch x><./.bbraft-clone-$(id) x>\n" + environment
		if got := run(branch); got != want {
			t.Errorf("branch %q:\n%s\nwant\n%s", branch, got, want)
		}
	}
}

// TestCloneCommandWithGit gives the command to the git of this machine: it knows
// every option, tries the URL, and leaves no directory. It skips without git.
func TestCloneCommandWithGit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("no git")
	}
	for url, want := range map[string]string{
		"https://127.0.0.1:1/a/b": cloneNetwork, // refused
		"file:///nowhere/a/b":     cloneUnknown, // not an allowed protocol
	} {
		dir := t.TempDir()
		cmd := exec.CommandContext(t.Context(), "/bin/bash", "--noprofile", "--norc", "-c", cloneCommand)
		cmd.Dir = dir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"), "HOME=" + dir, "no_proxy=127.0.0.1",
			"BBRAFT_CLONE_URL=" + url, "BBRAFT_CLONE_BRANCH=main", "BBRAFT_CLONE_DIR=.bbraft-clone-x",
		}
		out, err := cmd.CombinedOutput()
		exit, ok := errors.AsType[*exec.ExitError](err)
		if !ok || exit.ExitCode() != 128 || cloneReason(string(out)) != want {
			t.Errorf("%s: %v, reason %s, want %s; git said %s", url, err, cloneReason(string(out)), want, out)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("%s: %d entries are left, %v", url, len(entries), err)
		}
	}
}

func TestCloneReason(t *testing.T) {
	for output, want := range map[string]string{
		"fatal: Authentication failed for 'https://git.example.test/a/b/'":                                  cloneAuth,
		"fatal: could not read Username for 'https://git.example.test': terminal prompts disabled":          cloneAuth,
		"fatal: unable to access 'https://git.example.test/a/b/': The requested URL returned error: 403":    cloneAuth,
		"remote: Repository not found.\nfatal: repository 'https://git.example.test/a/b/' not found":        cloneNotFound,
		"fatal: unable to access 'https://git.example.test/a/b/': The requested URL returned error: 404":    cloneNotFound,
		"warning: Could not find remote branch x to clone.\nfatal: Remote branch x not found in upstream o": cloneBranchNotFound,
		"fatal: unable to access 'https://git.example.test/a/b/': Could not resolve host: git.example.test": cloneNetwork,
		"error: RPC failed; curl 56\nfatal: early EOF":                                                      cloneNetwork,
		"fatal: write error: No space left on device\nfatal: early EOF":                                     cloneDiskFull,
		"something new": cloneUnknown,
		"":              cloneUnknown,
	} {
		if got := cloneReason(output); got != want {
			t.Errorf("%q is %s, want %s", output, got, want)
		}
	}
}

// TestCloneReasonNames: git quotes the URL, and what a repository is called says
// nothing about the fault.
func TestCloneReasonNames(t *testing.T) {
	for _, url := range []string{
		"https://git.example.test/acme/openssl", "https://git.example.test/tls/ssl", "https://tls.example.test/acme/gnutls",
		"https://git.example.test/acme/remote branch", "https://git.example.test/acme/early eof",
		"https://git.example.test/acme/authentication failed",
	} {
		for output, want := range map[string]string{
			"fatal: something new about '" + url + "/'":                                cloneUnknown,
			"fatal: repository '" + url + "/' not found":                               cloneNotFound,
			"fatal: Authentication failed for '" + url + "/'":                          cloneAuth,
			"fatal: unable to access '" + url + "/': SSL certificate problem: expired": cloneNetwork,
		} {
			if got := cloneReason(output); got != want {
				t.Errorf("%q is %s, want %s", output, got, want)
			}
		}
	}
	if got := cloneReason("remote: see https://git.example.test/openssl for more"); got != cloneUnknown {
		t.Errorf("a URL without quotes is read as %s", got)
	}
}

// TestOutputClean: none of the sandbox's values and no GitHub token survives, at
// no place of the output.
func TestOutputClean(t *testing.T) {
	const value = "planted+value/0123456789=="
	values := []string{value, "planted", "short", "planted-line-one\nplanted-line-two\nab", "planted+value/0123"}
	for name, text := range map[string]string{
		"plain":             "got " + value + " here",
		"in a URL":          "https://me:unknown-password@git.example.test/a",
		"a header":          "> Authorization: Basic planted-unknown\nfatal",
		"a split header":    "> Autho\x00rization: Basic planted-unknown\nfatal",
		"GitHub tokens":     "ghp_unknown1 gho_unknown2 ghu_unknown3 ghs_unknown.4-x ghr_unknown5 github_pat_unknown_6",
		"control in it":     "planted+val\x00ue/0123456789==",
		"several lines":     "planted-line-one\r\nplanted-line-two\r\n",
		"after much output": strings.Repeat("a line of progress\n", 2000) + value,
		// The long line goes, so that the half value is not cut off with the rest.
		"cut in the middle":                     strings.Repeat("x", 100) + value + "\nauthorization: " + strings.Repeat("y", setupTailBytes-25) + "\nend",
		"one line, at the edge of what is kept": strings.Repeat("x", setupTailBytes) + value + strings.Repeat("y", setupErrorBytes-13),
		"one line of values":                    strings.Repeat(value, 2000),
	} {
		t.Run(name, func(t *testing.T) {
			var tail outputTail
			for chunk := range slices.Chunk([]byte(text), 7) {
				tail.add(chunk)
			}
			got := tail.clean(values)
			for _, secret := range []string{"planted", "0123456789", "789==", "unknown", "me:"} {
				if strings.Contains(got, secret) {
					t.Errorf("%q is left: %q", secret, got)
				}
			}
			if strings.Contains(strings.ToLower(got), "authorization") || len(got) > setupErrorBytes {
				t.Errorf("%d bytes: %q", len(got), got)
			}
		})
	}
	tail := outputTail{buf: []byte("10%\r20%\nmake: *** [all] short \x1b[31m\xff")}
	if got, want := tail.clean(values), "10%\n20%\nmake: *** [all] short [31m\uFFFD"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
	tail = outputTail{buf: []byte("é" + strings.Repeat("x", setupErrorBytes-1))}
	if got := tail.clean(nil); got != strings.Repeat("x", setupErrorBytes-1) {
		t.Errorf("%d bytes after a cut inside a character", len(got))
	}
}

// TestSetupCallVariables: the variables of the clone call are the
// repository's and, for an old guest, the environment's.
func TestSetupCallVariables(t *testing.T) {
	r := newSetupRig(t, "web")
	clone := r.client.onExec
	r.client.onApply = func(req *nodev1.ApplyEnvironmentRequest, do func() (*nodev1.ApplyEnvironmentResponse, error)) (*nodev1.ApplyEnvironmentResponse, error) {
		if req.GetRevision() != 0 {
			return nil, status.Error(codes.Unimplemented, "the guest agent predates it")
		}
		return do()
	}
	r.client.onExec = clone
	if _, err := r.start(t); err != nil {
		t.Fatal(err)
	}
	env := maps.Clone(r.gits[0].GetEnv())
	if env["TOKEN"] != "planted-value" || env["BBRAFT_CLONE_URL"] != "https://git.example.test/acme/web" ||
		env["BBRAFT_CLONE_BRANCH"] != "main" || len(env) != 4 || r.gits[0].GetCommand() != cloneCommand || r.gits[0].GetCapture() != nil {
		t.Fatalf("variables %q", slices.Sorted(maps.Keys(env)))
	}
}
