package guest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const environPlanted = "planted-secret-value-0451"

// environPlainDir is the store without a tmpfs: mounted once it exists.
type environPlainDir struct{ err error }

func (m environPlainDir) Mounted(dir string) (bool, error) {
	_, err := os.Stat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	return err == nil, err
}

func (m environPlainDir) Mount(dir string) error {
	if m.err != nil {
		return m.err
	}
	return os.Mkdir(dir, 0o755)
}

type environNoFreezer struct{}

func (environNoFreezer) Freeze() error { return nil }
func (environNoFreezer) Thaw() error   { return nil }

// environVM is the disk and the RAM of one VM; boot starts an agent on it.
type environVM struct {
	t          *testing.T
	base, home string
	store      string
	log        bytes.Buffer
	svc        *Service
}

func newEnvironVM(t *testing.T) *environVM {
	base := t.TempDir()
	vm := &environVM{t: t, base: base, home: filepath.Join(base, "home"), store: filepath.Join(base, "store")}
	for _, d := range []string{vm.home, filepath.Join(base, "tmp")} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	vm.boot()
	return vm
}

// boot starts an agent, as after its restart.
func (vm *environVM) boot() {
	vm.t.Helper()
	svc, err := New(Config{
		Log: slog.New(slog.NewTextHandler(&vm.log, nil)), UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true,
		ForceFileHelper: true, HomeRoot: vm.home, TmpRoot: filepath.Join(vm.base, "tmp"),
		Freezer: environNoFreezer{}, EnvDir: vm.store, EnvMounter: environPlainDir{},
	})
	if err != nil {
		vm.t.Fatal(err)
	}
	vm.t.Cleanup(func() { svc.Shutdown(context.Background()) })
	// A race-enabled process sleeps a second when it exits; the helpers of
	// these tests are thousands.
	svc.environ.home.(*helperFiles).extraEnv = []string{"GORACE=atexit_sleep_ms=0"}
	vm.svc = svc
}

// loseRAM is a VM that stopped and started, or a copy of its disk.
func (vm *environVM) loseRAM() {
	vm.t.Helper()
	if err := os.RemoveAll(vm.store); err != nil {
		vm.t.Fatal(err)
	}
	vm.boot()
}

func (vm *environVM) apply(req *guestv1.ApplyEnvironmentRequest) *nodev1.ApplyEnvironmentResponse {
	vm.t.Helper()
	res, err := vm.svc.ApplyEnvironment(vm.t.Context(), req)
	if err != nil {
		vm.t.Fatalf("ApplyEnvironment(revision %d): %v", req.GetRevision(), err)
	}
	return res
}

func (vm *environVM) revision() uint64 {
	vm.t.Helper()
	res, err := vm.svc.Ping(vm.t.Context(), &guestv1.PingRequest{})
	if err != nil {
		vm.t.Fatal(err)
	}
	return res.GetEnvironmentRevision()
}

// sh runs a script in the home directory, as a process of the user.
func (vm *environVM) sh(script string) string {
	vm.t.Helper()
	cmd := exec.CommandContext(vm.t.Context(), "bash", "-c", script)
	cmd.Dir = vm.home
	out, err := cmd.CombinedOutput()
	if err != nil {
		vm.t.Fatalf("%s: %v\n%s", script, err, out)
	}
	return string(out)
}

// vars returns what a new command gets on top of the base environment.
func (vm *environVM) vars() []string {
	vm.t.Helper()
	vars, err := vm.svc.environ.variables()
	if err != nil {
		vm.t.Fatal(err)
	}
	return vars
}

func environFile(path, contents string) *nodev1.SecretFile {
	return &nodev1.SecretFile{Path: path, Contents: []byte(contents)}
}

func environSkips(files []*nodev1.SkippedFile) string {
	var out []string
	for _, f := range files {
		out = append(out, f.GetPath()+":"+strings.TrimPrefix(f.GetReason().String(), "SKIP_REASON_"))
	}
	return strings.Join(out, " ")
}

func TestEnvironLimits(t *testing.T) {
	vm := newEnvironVM(t)
	many := func(n int) map[string]string {
		m := map[string]string{}
		for i := range n {
			m[fmt.Sprintf("V%d", i)] = ""
		}
		return m
	}
	total := func(extra int) map[string]string {
		m := map[string]string{"LAST": strings.Repeat("x", 16-4+extra)}
		for i := range 8 {
			m[fmt.Sprintf("BIG%d", i)] = strings.Repeat("v", maxEnvVarBytes-4)
		}
		return m
	}
	files := func(n int) (out []*nodev1.SecretFile) {
		for i := range n {
			out = append(out, environFile(fmt.Sprintf("many/%d", i), ""))
		}
		return out
	}
	paths := func(n int) (out []string) {
		for i := range n {
			out = append(out, fmt.Sprintf("gone/%d", i))
		}
		return out
	}
	long := strings.Repeat(strings.Repeat("d", 203)+"/", 5) // 1020 bytes
	tests := []struct {
		name string
		req  *guestv1.ApplyEnvironmentRequest
		ok   bool
	}{
		{"1024 variables", &guestv1.ApplyEnvironmentRequest{Env: many(1024)}, true},
		{"1025 variables", &guestv1.ApplyEnvironmentRequest{Env: many(1025)}, false},
		{"largest variable", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"A": strings.Repeat("x", 128<<10-3)}}, true},
		{"variable too large", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"A": strings.Repeat("x", 128<<10-2)}}, false},
		{"1 MiB of variables", &guestv1.ApplyEnvironmentRequest{Env: total(0)}, true},
		{"1 MiB and 1", &guestv1.ApplyEnvironmentRequest{Env: total(1)}, false},
		{"good names", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"_": "", "a1_B": ""}}, true},
		{"digit first", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"1" + environPlanted: ""}}, false},
		{"name with =", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"A=" + environPlanted: ""}}, false},
		{"name with newline", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"A\n": ""}}, false},
		{"empty name", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"": environPlanted}}, false},
		{"NUL", &guestv1.ApplyEnvironmentRequest{Env: map[string]string{"A": environPlanted + "\x00"}}, false},
		{"128 files", &guestv1.ApplyEnvironmentRequest{Files: files(128)}, true},
		{"129 files", &guestv1.ApplyEnvironmentRequest{Files: files(129)}, false},
		{"2 MiB of files", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{environFile("a", strings.Repeat("x", 2<<20))}}, true},
		{"2 MiB and 1", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{environFile("a", strings.Repeat("x", 2<<20)), environFile("b", "x")}}, false},
		{"mode 0777", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{{Path: "a", Mode: 0o777}}}, true},
		{"mode 01000", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{{Path: "a", Mode: 0o1000}}}, false},
		{"a path twice", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{environFile("a", environPlanted), environFile("./b/../a", "x")}}, false},
		{"256 scrub_paths", &guestv1.ApplyEnvironmentRequest{Scrub: true, ScrubPaths: paths(256)}, true},
		{"257 scrub_paths", &guestv1.ApplyEnvironmentRequest{Scrub: true, ScrubPaths: paths(257)}, false},
		{"scrub_paths without scrub", &guestv1.ApplyEnvironmentRequest{ScrubPaths: paths(1)}, false},
		{"longest path", &guestv1.ApplyEnvironmentRequest{Files: []*nodev1.SecretFile{environFile(long+"last", "x")}}, true},
	}
	rev := uint64(0)
	for _, tt := range tests {
		tt.req.Revision = rev + 1
		res, err := vm.svc.ApplyEnvironment(t.Context(), tt.req)
		if tt.ok {
			rev++
			if err != nil || len(res.GetSkipped()) != 0 {
				t.Errorf("%s: skipped %d, %v", tt.name, len(res.GetSkipped()), err)
			}
		} else if status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), environPlanted) {
			t.Errorf("%s: %v, want INVALID_ARGUMENT without a value", tt.name, err)
		}
		if got := vm.revision(); got != rev {
			t.Fatalf("%s: revision %d, want %d", tt.name, got, rev)
		}
	}
	res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: rev + 1, Files: []*nodev1.SecretFile{environFile(long+"last1", "x")}})
	if got := environSkips(res.GetSkipped()); got != long+"last1:INVALID" {
		t.Errorf("a path of 1025 bytes: %q", got)
	}
	if _, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("revision 0: %v", err)
	}
}

func TestEnvironRevisions(t *testing.T) {
	vm := newEnvironVM(t)
	req := func(rev uint64) *guestv1.ApplyEnvironmentRequest {
		return &guestv1.ApplyEnvironmentRequest{Revision: rev, Env: map[string]string{"A": "1", "B": ""}, GitCredentials: true,
			Files: []*nodev1.SecretFile{environFile("f", "one"), environFile("g", "two"), environFile("/abs", "x")}}
	}
	first := vm.apply(req(5))
	if got := environSkips(first.GetSkipped()); got != "/abs:ABSOLUTE" || first.GetRevision() != 5 {
		t.Fatalf("revision %d, skipped %q", first.GetRevision(), got)
	}
	set, err := session.Load(vm.store)
	if err != nil || !set.Manifest.GitCredentials {
		t.Errorf("git_credentials is not in the revision: %v", err)
	}
	for _, restart := range []bool{false, true} {
		if restart {
			vm.boot()
		}
		if got := vm.revision(); got != 5 {
			t.Fatalf("restart %v: revision %d", restart, got)
		}
		// The user may edit a secret file; the request is still the same.
		vm.sh("echo edited > f")
		if res := vm.apply(req(5)); res.GetRevision() != 5 || environSkips(res.GetSkipped()) != "/abs:ABSOLUTE" {
			t.Errorf("restart %v: replay %v", restart, res)
		}
		if got := vm.sh("cat f"); got != "edited\n" {
			t.Errorf("a replay applied the file again: %q", got)
		}
		for name, change := range map[string]func(*guestv1.ApplyEnvironmentRequest){
			"value":    func(r *guestv1.ApplyEnvironmentRequest) { r.Env["A"] = "2" },
			"variable": func(r *guestv1.ApplyEnvironmentRequest) { delete(r.Env, "B") },
			"git":      func(r *guestv1.ApplyEnvironmentRequest) { r.GitCredentials = false },
			"contents": func(r *guestv1.ApplyEnvironmentRequest) { r.Files[2].Contents = nil },
			"mode":     func(r *guestv1.ApplyEnvironmentRequest) { r.Files[0].Mode = 0o600 },
			"order":    func(r *guestv1.ApplyEnvironmentRequest) { slices.Reverse(r.Files) },
			"boundary": func(r *guestv1.ApplyEnvironmentRequest) { r.Files[0].Path, r.Files[0].Contents = "fo", []byte("ne") },
		} {
			r := req(5)
			change(r)
			if _, err := vm.svc.ApplyEnvironment(t.Context(), r); status.Code(err) != codes.AlreadyExists {
				t.Errorf("restart %v, other %s: %v, want ALREADY_EXISTS", restart, name, err)
			}
		}
		scrub := req(5)
		scrub.Scrub, scrub.ScrubPaths = true, []string{"x"}
		vm.apply(scrub)
		if res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 4, Env: map[string]string{"LATE": "1"}}); res.GetRevision() != 5 {
			t.Errorf("late call: %v", res)
		}
		if got := vm.vars(); !slices.Equal(got, []string{"A=1", "B="}) {
			t.Errorf("variables %q", got)
		}
	}
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 6})
	if got := vm.vars(); len(got) != 0 {
		t.Errorf("left after an empty set: %q", got)
	}
	if got := vm.sh("ls -A"); got != ".bbraft\n" {
		t.Errorf("left in the home directory: %q", got)
	}
}

func TestEnvironPaths(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("ln -s /tmp outside; ln -s .. up; ln -s /home/user/real abs; ln -s loop loop; mkdir dir real locked; chmod 500 locked; ln -s real inside; echo f > plain; ln -s plain mylink")
	t.Cleanup(func() { os.Chmod(filepath.Join(vm.home, "locked"), 0o700) })
	name := strings.Repeat("n", 256)
	req := &guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{
		environFile("", "x"), environFile("/abs", "x"), environFile("../up", "x"), environFile("a/../../b", "x"),
		environFile("nul\x00", "x"), environFile("outside/o", "x"), environFile("up/u", "x"), environFile("loop/l", "x"),
		environFile("dir", "x"), environFile("plain", "x"), environFile("mylink", "x"), environFile("plain/p", "x"),
		environFile("locked/k", environPlanted), environFile(name, "x"),
		environFile("inside/i", "linked"), environFile("abs/j", "rebased"), environFile("./ok/../new/deep/f", "fine"),
	}}
	want := ":INVALID /abs:ABSOLUTE ../up:ESCAPES a/../../b:ESCAPES nul\x00:INVALID outside/o:ESCAPES up/u:ESCAPES " +
		"loop/l:NOT_A_DIRECTORY dir:EXISTS plain:EXISTS mylink:EXISTS plain/p:NOT_A_DIRECTORY locked/k:EXISTS " + name + ":INVALID"
	if got := environSkips(vm.apply(req).GetSkipped()); got != want {
		t.Errorf("skipped\n%q\nwant\n%q", got, want)
	}
	if got := vm.sh("cat real/i real/j new/deep/f plain; stat -c %a new new/deep"); got != "linkedrebasedfinef\n755\n755\n" {
		t.Errorf("usable files: %q", got)
	}
	// Contents of skipped files are not kept.
	if got := vm.sh("grep -rl " + environPlanted + " " + vm.store + " || true"); got != "" {
		t.Errorf("a skipped file is kept in %q", got)
	}
}

// TestEnvironSharedLink: two paths can name one link. Dropping one path keeps
// the link that the other one uses.
func TestEnvironSharedLink(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("mkdir real; ln -s real inside")
	for i, p := range []string{"inside/i", "real/i", "inside/i"} {
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: uint64(i + 1), Files: []*nodev1.SecretFile{environFile(p, p)}})
		if got := vm.sh("cat real/i; ls -A real"); got != p+"i\n" {
			t.Errorf("%s: %q", p, got)
		}
	}
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 9})
	if got := vm.sh("ls -A real"); got != "" {
		t.Errorf("left: %q", got)
	}
}

// TestEnvironUsersFile: what the user puts in the place of a link stays.
func TestEnvironUsersFile(t *testing.T) {
	vm := newEnvironVM(t)
	files := []*nodev1.SecretFile{environFile("v", "a"), environFile("w", "b")}
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: files})
	vm.sh("rm v; echo mine > v; rm w; ln -s " + vm.store + "/../elsewhere w")
	for rev := range uint64(2) {
		if got := environSkips(vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 2 + rev, Files: files}).GetSkipped()); got != "v:EXISTS w:EXISTS" {
			t.Errorf("skipped %q", got)
		}
	}
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 4})
	if got := vm.sh("cat v; test -L w && echo link"); got != "mine\nlink\n" {
		t.Errorf("the user's files: %q", got)
	}
}

// TestEnvironEarlierBoot: links made before a stop, or by the source of a
// copied disk, go although this boot did not make them.
func TestEnvironEarlierBoot(t *testing.T) {
	for _, scrub := range []bool{false, true} {
		vm := newEnvironVM(t)
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("old", "1"), environFile("d/kept", "1")}})
		vm.loseRAM()
		if got := vm.revision(); got != 0 {
			t.Fatalf("revision %d without RAM", got)
		}
		if got := vm.vars(); got != nil {
			t.Fatalf("variables without RAM: %q", got)
		}
		res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Scrub: scrub, Files: []*nodev1.SecretFile{environFile("d/kept", "2")}})
		if got := vm.sh("cat d/kept; find . -type l"); got != "2./d/kept\n" || len(res.GetSkipped()) != 0 {
			t.Errorf("scrub %v: %q, skipped %v", scrub, got, res.GetSkipped())
		}
	}
}

// TestEnvironHostileList: the user can write anything to the list of links.
func TestEnvironHostileList(t *testing.T) {
	list := func(paths ...string) string {
		var out []string
		for _, p := range paths {
			out = append(out, `"`+strings.TrimSpace(environBase64(p))+`"`)
		}
		return "[" + strings.Join(out, ",") + "]"
	}
	for name, setup := range map[string]string{
		"paths of the user": "echo '" + list("mine", "mylink", "other", "../victim", "/etc/passwd", ".", "dir") + "' > .bbraft/environment-links",
		"closed directory":  "mkdir closed; chmod 000 closed; echo '" + list("closed/f") + "' > .bbraft/environment-links",
		"garbage":           "echo '{{{' > .bbraft/environment-links",
		"directory":         "rm .bbraft/environment-links; mkdir .bbraft/environment-links",
		"fifo":              "rm .bbraft/environment-links; mkfifo .bbraft/environment-links",
		"symlink":           "rm .bbraft/environment-links; ln -s /etc/passwd .bbraft/environment-links",
		"huge":              "truncate -s 1G .bbraft/environment-links",
		"no directory":      "mv .bbraft b; ln -s /tmp .bbraft",
	} {
		for _, scrub := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, scrub %v", name, scrub), func(t *testing.T) {
				vm := newEnvironVM(t)
				vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("f", "1")}})
				victim := filepath.Join(vm.base, "victim")
				if err := os.WriteFile(victim, []byte("v"), 0o600); err != nil {
					t.Fatal(err)
				}
				// other has a target of ours, but not the one for its own path.
				vm.sh("mkdir dir; echo m > mine; ln -s mine mylink; cp -P f other; " + setup)
				t.Cleanup(func() { os.Chmod(filepath.Join(vm.home, "closed"), 0o700) })
				vm.loseRAM()
				vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 2, Scrub: scrub})
				if got := vm.sh("cat mine ../victim; ls -d mylink other dir"); got != "m\nvdir\nmylink\nother\n" {
					t.Errorf("left: %q", got)
				}
			})
		}
	}
}

func TestEnvironScrub(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("mkdir -p .ssh/id_dir .config/gh olddir locked; echo k | tee .ssh/id_ed25519 .ssh/id_ed25519.pub .git-credentials .config/gh/hosts.yml old plain >/dev/null; " +
		"echo a > .ssh/authorized_keys; echo keep > keep; ln -s keep oldlink; ln -s /tmp outside")
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"OLD": "1"}, Files: []*nodev1.SecretFile{environFile("applied", "x")}})
	vm.sh("cp -P applied moved")
	res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 2, Scrub: true,
		ScrubPaths: []string{"old", "oldlink", "missing", "missing/deep", "olddir", "/etc/passwd", "../x", "", "outside/o", "plain/x", "olddir/.."},
		Files:      []*nodev1.SecretFile{environFile("old", "new"), environFile("/abs", "x")}})
	want := "/abs:ABSOLUTE olddir:IS_A_DIRECTORY /etc/passwd:ABSOLUTE ../x:ESCAPES :INVALID outside/o:ESCAPES plain/x:NOT_A_DIRECTORY olddir/..:INVALID"
	if got := environSkips(res.GetSkipped()); got != want {
		t.Errorf("skipped\n%s\nwant\n%s", got, want)
	}
	if got := vm.sh("LC_ALL=C ls -A . .ssh .config/gh; cat .ssh/authorized_keys keep old"); got !=
		".:\n.bbraft\n.config\n.ssh\nkeep\nlocked\nmoved\nold\nolddir\noutside\nplain\n\n.config/gh:\n\n.ssh:\nauthorized_keys\nid_dir\na\nkeep\nnew" {
		t.Errorf("left: %q", got)
	}
	if got := vm.vars(); len(got) != 0 {
		t.Errorf("variables of the old set: %q", got)
	}
}

// TestEnvironScrubOutside: a credential that a symlinked parent puts outside
// the home directory fails the scrub; the symlink alone does not.
func TestEnvironScrubOutside(t *testing.T) {
	for _, tt := range []struct {
		name, setup, want string
	}{
		{"nothing there", "mkdir ../out/gh", ""},
		{"missing target", "rmdir ../out", ""},
		{"hosts.yml", "mkdir ../out/gh; echo t > ../out/gh/hosts.yml", ".config/gh/hosts.yml"},
		{"dangling link", "mkdir ../out/gh; ln -s nowhere ../out/gh/hosts.yml", ".config/gh/hosts.yml"},
		{"a directory", "mkdir -p ../out/gh/hosts.yml", ""},
		{"key", "echo k > ../out/id_rsa", ".ssh/id_rsa"},
		{"unreadable", "mkdir ../out/gh; chmod 000 ../out/gh", ".config/gh/hosts.yml"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			vm := newEnvironVM(t)
			vm.sh("mkdir ../out; ln -s " + vm.base + "/out .config; ln -s ../out .ssh; " + tt.setup)
			t.Cleanup(func() { os.Chmod(filepath.Join(vm.base, "out/gh"), 0o700) })
			before := vm.sh("ls -AR ../out 2>&1 || true")
			_, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 1, Scrub: true})
			if tt.want == "" && err != nil || tt.want != "" && (status.Code(err) != codes.Internal || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("%v, want an INTERNAL error naming %q", err, tt.want)
			}
			if after := vm.sh("ls -AR ../out 2>&1 || true"); after != before {
				t.Errorf("changed outside the home directory: %q, was %q", after, before)
			}
		})
	}
}

var environSteps = []string{"mark", "withdraw", "scrub", "wipe", "build", "link", "seal", "switch", "unlink", "prune", "finish"}

// TestEnvironInterrupted breaks an apply before every step: with an error,
// with a cancelled caller, and with an agent that dies there.
func TestEnvironInterrupted(t *testing.T) {
	old := &guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"OLD": "1"}, Files: []*nodev1.SecretFile{environFile("old", "1"), environFile("both", "1")}}
	for _, how := range []string{"error", "cancel", "crash"} {
		for i, at := range environSteps {
			for _, scrub := range []bool{false, true} {
				if how == "crash" && at == "mark" {
					continue // nothing has changed yet: the old revision stays
				}
				if !scrub && (at == "withdraw" || at == "scrub" || at == "wipe") {
					continue
				}
				t.Run(fmt.Sprintf("%s/%s/scrub=%v", how, at, scrub), func(t *testing.T) {
					vm := newEnvironVM(t)
					vm.apply(old)
					req := &guestv1.ApplyEnvironmentRequest{Revision: 2, Scrub: scrub, WipeCreatorLogins: scrub, Env: map[string]string{"NEW": "2"}, Files: []*nodev1.SecretFile{environFile("new", "2"), environFile("both", "2")}}
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					type crash struct{}
					reached := false
					vm.svc.environ.fault = func(step string) error {
						if scrub && i > 1 && slices.Index(environSteps, step) > 1 {
							if set, err := session.Load(vm.store); err == nil && set != nil && slices.Contains(set.Env, "OLD=1") {
								t.Errorf("before %s: a session sees the old set during a scrub", step)
							}
						}
						if step != at {
							return nil
						}
						reached = true
						switch how {
						case "error":
							return errors.New("injected")
						case "cancel":
							cancel()
							return nil
						}
						panic(crash{})
					}
					err := func() (err error) {
						defer func() {
							if r := recover(); r != nil {
								if _, ok := r.(crash); !ok {
									panic(r)
								}
								err = errors.New("crashed")
							}
						}()
						_, err = vm.svc.ApplyEnvironment(ctx, req)
						return err
					}()
					if !reached {
						t.Fatal("the step was not reached")
					}
					// Once the new set is in force a cancelled caller changes nothing.
					finishes := how == "cancel" && slices.Contains([]string{"unlink", "prune", "finish"}, at)
					// The switch itself still follows a cancel seen after its check.
					finishes = finishes || how == "cancel" && at == "switch"
					if (err == nil) != finishes {
						t.Fatalf("ApplyEnvironment: %v", err)
					}
					if how == "crash" {
						// What a session sees while no agent runs is one whole set or none.
						set, err := session.Load(vm.store)
						if err == nil && !slices.Equal(set.Env, []string{"OLD=1"}) && !slices.Equal(set.Env, []string{"NEW=2"}) {
							t.Errorf("a session sees %q", set.Env)
						}
					}
					for _, restart := range []bool{how == "crash", true} {
						if restart {
							vm.boot()
						}
						if finishes {
							if vm.revision() != 2 || !slices.Equal(vm.vars(), []string{"NEW=2"}) {
								t.Errorf("revision %d, variables %q", vm.revision(), vm.vars())
							}
							continue
						}
						if got := vm.revision(); got != 0 {
							t.Errorf("restart %v: revision %d", restart, got)
						}
						if got := vm.vars(); got != nil {
							t.Errorf("restart %v: a command gets %q", restart, got)
						}
						if _, err := session.Load(vm.store); !errors.Is(err, session.ErrBroken) {
							t.Errorf("restart %v: a session accepts the set: %v", restart, err)
						}
						if got := vm.sh("ls " + vm.store); got != "current\n" {
							t.Errorf("restart %v: the store holds %q", restart, got)
						}
					}
					vm.svc.environ.fault = nil
					if res := vm.apply(req); res.GetRevision() != 2 || len(res.GetSkipped()) != 0 {
						t.Errorf("the same call again: %v", res)
					}
					if got := vm.sh("cat both new; find . -type l | sort"); got != "22./both\n./new\n" {
						t.Errorf("files after the repeat: %q", got)
					}
					if got := vm.vars(); !slices.Equal(got, []string{"NEW=2"}) {
						t.Errorf("variables after the repeat: %q", got)
					}
				})
			}
		}
	}
}

func TestEnvironNoSpace(t *testing.T) {
	vm := newEnvironVM(t)
	vm.svc.environ.fault = func(step string) error {
		if step == "build" {
			return &fs.PathError{Op: "write", Path: "env", Err: syscall.ENOSPC}
		}
		return nil
	}
	req := &guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"A": environPlanted}}
	_, err := vm.svc.ApplyEnvironment(t.Context(), req)
	if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "no space") {
		t.Errorf("%v, want an error that says no space", err)
	}
	vm.svc.environ.fault = nil
	vm.apply(req)
}

// TestEnvironMount: a mount that fails fails the apply.
func TestEnvironMount(t *testing.T) {
	vm := newEnvironVM(t)
	vm.svc.environ.mounter = environPlainDir{err: errors.New("noswap refused")}
	_, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 1})
	if status.Code(err) != codes.Internal || vm.revision() != 0 {
		t.Errorf("%v, revision %d", err, vm.revision())
	}
	if _, err := os.Stat(vm.store); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a store exists without its mount: %v", err)
	}
}

func TestEnvMountInfo(t *testing.T) {
	const dir = "/run/bbraft/env"
	ours := "90 24 0:50 / /run/bbraft/env rw,nosuid,nodev,relatime shared:7 - tmpfs bbraft-env rw,size=32768k,nr_inodes=4096,mode=755,noswap\n"
	other := "24 1 0:22 / /run rw,nosuid - tmpfs tmpfs rw\n"
	for _, tt := range []struct {
		name, info  string
		mounted, ok bool
	}{
		{"none", other, false, true},
		{"ours", other + ours, true, true},
		{"covered", ours + strings.Replace(ours, "bbraft-env rw", "tmpfs rw", 1), false, false},
		{"swapped", strings.Replace(ours, ",noswap", "", 1), false, false},
		{"suid", strings.Replace(ours, ",nosuid", "", 1), false, false},
		{"devices", strings.Replace(ours, ",nodev", "", 1), false, false},
		{"disk", strings.Replace(ours, "- tmpfs", "- ext4", 1), false, false},
		{"below", strings.Replace(ours, dir, dir+"/x", 1), false, true},
	} {
		if mounted, err := envMountInfo(tt.info, dir); mounted != tt.mounted || (err == nil) != tt.ok {
			t.Errorf("%s: %v, %v", tt.name, mounted, err)
		}
	}
}

// TestEnvironSessions: while revisions change, a session gets one whole set.
func TestEnvironSessions(t *testing.T) {
	vm := newEnvironVM(t)
	req := func(rev uint64) *guestv1.ApplyEnvironmentRequest {
		env := map[string]string{}
		for i := range 50 {
			env[fmt.Sprintf("V%02d", i)] = fmt.Sprint(rev)
		}
		return &guestv1.ApplyEnvironmentRequest{Revision: rev, Env: env}
	}
	vm.apply(req(1))
	stop := make(chan struct{})
	var wg, applier sync.WaitGroup
	last := uint64(1)
	applier.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			last++
			if _, err := vm.svc.ApplyEnvironment(t.Context(), req(last)); err != nil {
				t.Errorf("revision %d: %v", last, err)
				return
			}
		}
	})
	for range 8 {
		wg.Go(func() {
			seen := map[string]bool{}
			for i := 0; i < 2000 || len(seen) < 3 && i < 100_000; i++ {
				set, err := session.Load(vm.store)
				if err != nil || set == nil || len(set.Env) != 50 {
					t.Errorf("session: %v", err)
					return
				}
				_, value, _ := strings.Cut(set.Env[0], "=")
				seen[value] = true
				for _, kv := range set.Env {
					if !strings.HasSuffix(kv, "="+value) {
						t.Errorf("a mix: %q and %q", set.Env[0], kv)
					}
				}
			}
			if len(seen) < 3 {
				t.Errorf("only %d revisions seen: the test proves nothing", len(seen))
			}
		})
	}
	wg.Wait()
	close(stop)
	applier.Wait()
}

// environRaceMaxNames bounds what TestEnvironRace's user leaves in the home
// directory, so that the test cannot run its file system out of inodes or
// space however fast the machine is.
const environRaceMaxNames = 5000

// TestEnvironRace applies while a process of the user swaps directories and
// link targets under the home directory and keeps saving its own files.
func TestEnvironRace(t *testing.T) {
	vm := newEnvironVM(t)
	outside := filepath.Join(vm.base, "outside")
	if err := os.Mkdir(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	vm.sh("mkdir a b; echo keep > ../outside/f")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	path := func(name string) string { return filepath.Join(vm.home, name) }
	wg.Go(func() { // parents
		for {
			select {
			case <-stop:
				return
			default:
			}
			os.Rename(path("a"), path("a.real"))
			os.Symlink(outside, path("a"))
			os.Remove(path("a"))
			os.Symlink("b", path("a"))
			os.Remove(path("a"))
			os.Rename(path("a.real"), path("a"))
		}
	})
	// saved holds the bodies of the user's files saved over a link and not
	// found again yet; total counts every save.
	saved := map[string]bool{}
	rounds, total := 0, 0
	wg.Go(func() { // the user replaces a link with numbered files
		for i := 0; ; i++ {
			select {
			case <-stop:
				rounds = i
				return
			default:
			}
			// Take the user's file out of the way, wherever the agent put it
			// back, and give the agent a link for another path to replace.
			// A file still at x with the body of a save is that save, found
			// again: it is not lost, and it goes, so that the rounds (hundreds
			// of thousands on a fast machine) do not fill the file system.
			if fi, err := os.Lstat(path("x")); err == nil && fi.Mode().IsRegular() {
				parked := path(fmt.Sprintf("parked-%d", i))
				if os.Rename(path("x"), parked) == nil {
					if b, err := os.ReadFile(parked); err == nil && saved[string(b)] {
						delete(saved, string(b))
						os.Remove(parked)
					}
				}
			}
			os.Symlink(envLinkTarget(vm.store, "other"), path("x"))
			body := fmt.Sprintf("user-%d", i)
			os.Remove(path("mine.tmp")) // a new file: the last one may be at x
			if err := os.WriteFile(path("mine.tmp"), []byte(body), 0o600); err != nil {
				t.Error(err)
				return
			}
			// Only over a link: the user never replaces an own file here.
			if target, err := os.Readlink(path("x")); err != nil || !strings.HasPrefix(target, vm.store) {
				continue
			}
			away := path(fmt.Sprintf("away-%d", i))
			if err := os.Rename(path("x"), away); err != nil {
				continue
			}
			if os.Link(path("mine.tmp"), path("x")) == nil {
				saved[body] = true
				total++
			}
			// What was moved away is a link, never a file of the user's.
			if fi, err := os.Lstat(away); err == nil && fi.Mode()&os.ModeSymlink != 0 {
				os.Remove(away)
			}
		}
	})
	applies := 500
	if testing.Short() {
		applies = 50
	}
	failed := 0
	for i := range applies {
		files := []*nodev1.SecretFile{environFile("a/f", "s"), environFile("a/deep/g", "s")}
		if i%3 > 0 {
			files = append(files, environFile("x", "s"))
		}
		_, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: uint64(i + 1), Scrub: i%5 == 4, Files: files})
		if err != nil {
			failed++
			t.Logf("apply %d: %v", i, err)
		}
	}
	close(stop)
	wg.Wait()
	if failed > 0 {
		t.Errorf("%d of %d applies failed", failed, applies)
	}
	if total < 10 {
		t.Errorf("only %d files saved over a link: the test proves nothing", total)
	}
	if got := vm.sh("cat ../outside/f; ls -A ../outside"); got != "keep\nf\n" {
		t.Errorf("touched outside the home directory: %q", got)
	}
	// Every file the user saved is somewhere.
	found := map[string]bool{}
	entries, err := os.ReadDir(vm.home)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d rounds of the user, %d files saved over a link (%d not found again at once), %d names left in the home directory", rounds, total, len(saved), len(entries))
	if len(entries) > environRaceMaxNames {
		t.Errorf("the user left %d names in the home directory after %d rounds, more than %d: the test fills its file system", len(entries), rounds, environRaceMaxNames)
	}
	for _, e := range entries {
		if e.Type().IsRegular() && e.Name() != "mine.tmp" {
			b, err := os.ReadFile(path(e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			found[string(b)] = true
		}
	}
	for body := range maps.Keys(saved) {
		if !found[body] {
			t.Errorf("the user's file %s is lost", body)
		}
	}
}

// TestEnvironLinkRace changes one name as fast as it can while the user puts
// files there: each of them must still exist at the end, under some name.
func TestEnvironLinkRace(t *testing.T) {
	dir := t.TempDir()
	const store = "/store"
	d, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	fd := int(d.Fd())
	stop := make(chan struct{})
	var wg sync.WaitGroup
	files := 0
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			name := fmt.Sprintf("user-%d", files)
			if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0o600); err != nil {
				t.Error(err)
				return
			}
			files++
			// Like an editor that saves: the file takes the link's place. The
			// exchange keeps what was there, so the user loses nothing itself.
			for unix.Renameat2(fd, name, fd, "x", unix.RENAME_EXCHANGE) != nil {
				select {
				case <-stop:
					return
				default:
				}
			}
			// Take it back, so that the agent gets a link again.
			os.Rename(filepath.Join(dir, "x"), filepath.Join(dir, "back-"+name))
		}
	})
	deadline := time.Now().Add(2 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		if _, err := placeEnvLink(fd, "x", envLinkTarget(store, fmt.Sprint(i)), store); err != nil && !environOnlyMoved(err) {
			t.Errorf("place: %v", err)
		}
		if i%2 == 0 {
			if err := removeEnvLink(fd, "x", envLinkTarget(store, fmt.Sprint(i))); err != nil && !environOnlyMoved(err) {
				t.Errorf("remove: %v", err)
			}
		}
	}
	close(stop)
	wg.Wait()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, e := range entries {
		if e.Type().IsRegular() {
			b, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			found[string(b)] = true
		}
	}
	lost := 0
	for i := range files {
		if !found[fmt.Sprintf("user-%d", i)] {
			lost++
		}
	}
	if files < 100 || lost > 0 {
		t.Errorf("%d of %d files lost", lost, files)
	}
}

// environOnlyMoved reports whether err says no more than that a file of the
// user's has a temporary name, because a later one took its place.
func environOnlyMoved(err error) bool {
	moved, ok := errors.AsType[*envMovedError](err)
	return ok && moved.err == nil
}

// TestEnvironPlanted looks for values where they must not be.
func TestEnvironPlanted(t *testing.T) {
	vm := newEnvironVM(t)
	req := &guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"SECRET": environPlanted}, Files: []*nodev1.SecretFile{environFile("f", environPlanted)}}
	vm.apply(req)
	if _, err := vm.svc.StartProcess(t.Context(), &guestv1.StartProcessRequest{ProcessId: 1, Command: `test -n "$SECRET" && echo has it`}); err != nil {
		t.Fatal(err)
	}
	for out := ""; out != "has it\n"; time.Sleep(10 * time.Millisecond) {
		res, err := vm.svc.GetProcess(t.Context(), &guestv1.GetProcessRequest{ProcessId: 1})
		if err != nil {
			t.Fatal(err)
		}
		if out = string(res.GetStdout()); out == "" && res.GetProcess().GetState() == nodev1.ProcessState_PROCESS_STATE_EXITED {
			t.Fatal("the process did not get the variable")
		}
	}
	errs := []error{}
	for _, at := range environSteps {
		vm.svc.environ.fault = func(step string) error {
			if step == at {
				return errors.New("injected")
			}
			return nil
		}
		req.Revision, req.Scrub, req.WipeCreatorLogins = req.Revision+1, true, true
		_, err := vm.svc.ApplyEnvironment(t.Context(), req)
		errs = append(errs, err)
	}
	vm.svc.environ.fault = nil
	vm.apply(req)
	vm.boot()
	if got := fmt.Sprint(errs); strings.Contains(got, environPlanted) {
		t.Errorf("an error quotes a value: %s", got)
	}
	if strings.Contains(vm.log.String(), environPlanted) {
		t.Error("the log quotes a value")
	}
	// grep -r follows no symlink below the directory it starts in.
	if got := vm.sh("grep -rl " + environPlanted + " . || true"); got != "" {
		t.Errorf("on the disk: %q", got)
	}
	if got := vm.sh("grep -l " + environPlanted + " " + vm.store + "/current/* 2>/dev/null | xargs -n1 basename"); got != "env\nenv.sh\n" {
		t.Errorf("in the store: %q", got)
	}
}

// TestEnvironPing: Ping answers while an apply is stuck, and a second apply
// waits for the first and gives up with its caller.
func TestEnvironPing(t *testing.T) {
	vm := newEnvironVM(t)
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"A": "1"}})
	stuck, release := make(chan struct{}), make(chan struct{})
	vm.svc.environ.fault = func(step string) error {
		if step == "link" { // where a frozen root filesystem holds the helper
			close(stuck)
			<-release
		}
		return nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 2, Env: map[string]string{"A": "2"}})
		done <- err
	}()
	<-stuck
	if got := vm.revision(); got != 0 {
		t.Errorf("revision %d while another one is applied", got)
	}
	// Commands that start meanwhile still get the whole old set.
	if got := vm.vars(); !slices.Equal(got, []string{"A=1"}) {
		t.Errorf("variables during an apply: %q", got)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := vm.svc.ApplyEnvironment(ctx, &guestv1.ApplyEnvironmentRequest{Revision: 3}); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("a waiting call: %v, want DEADLINE_EXCEEDED", err)
	}
	close(release)
	if err := <-done; err != nil || vm.revision() != 2 {
		t.Errorf("%v, revision %d", err, vm.revision())
	}
}

// TestEnvironCommands: precedence, and a command that is too large.
func TestEnvironCommands(t *testing.T) {
	vm := newEnvironVM(t)
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"LANG": "set", "CALL": "set", "SET": "a\n'b' $(id) ", "HOME": "/elsewhere"}})
	list, err := vm.svc.commandEnvList(map[string]string{"CALL": "call"})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"LANG=set", "CALL=call", "SET=a\n'b' $(id) ", "HOME=" + vm.home, "USER=user"} {
		if !slices.Contains(list, want) {
			t.Errorf("%q is missing", want)
		}
	}
	env := map[string]string{}
	for i := range 64 {
		env[fmt.Sprintf("BIG%d", i)] = strings.Repeat(environPlanted, 5000)
	}
	_, err = vm.svc.StartProcess(t.Context(), &guestv1.StartProcessRequest{ProcessId: 2, Command: "true", Env: env})
	if status.Code(err) != codes.InvalidArgument || strings.Contains(err.Error(), environPlanted) {
		t.Errorf("a command that is too large: code %v", status.Code(err))
	}
}

func environBase64(s string) string {
	out, err := exec.Command("bash", "-c", `printf %s "$1" | base64 -w0`, "bash", s).Output()
	if err != nil {
		panic(err)
	}
	return string(out)
}

// TestEnvironLongComponent: a path with an element above NAME_MAX can't be
// used, wherever it comes from, and breaks no call.
func TestEnvironLongComponent(t *testing.T) {
	p := strings.Repeat("n", 256) + "/f"
	t.Run("file", func(t *testing.T) {
		res := newEnvironVM(t).apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile(p, "x"), environFile(strings.Repeat("n", 255)+"/f", "x")}})
		if got := environSkips(res.GetSkipped()); got != p+":INVALID" {
			t.Errorf("skipped %.300q", got)
		}
	})
	t.Run("scrub path", func(t *testing.T) {
		res := newEnvironVM(t).apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Scrub: true, ScrubPaths: []string{p}})
		if got := environSkips(res.GetSkipped()); got != p+":INVALID" {
			t.Errorf("skipped %.300q", got)
		}
	})
	for _, scrub := range []bool{false, true} {
		t.Run(fmt.Sprintf("list, scrub %v", scrub), func(t *testing.T) {
			vm := newEnvironVM(t)
			vm.sh("mkdir -p .bbraft; echo '[\"" + environBase64(p) + "\"]' > .bbraft/environment-links")
			vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Scrub: scrub})
		})
	}
}

// TestEnvironSharedInOneRequest: of two paths that reach one entry the first
// gets it; the second never replaces what the same call placed.
func TestEnvironSharedInOneRequest(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("mkdir real; ln -s real inside")
	for rev := range uint64(2) {
		res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: rev + 1, Files: []*nodev1.SecretFile{environFile("real/i", "first"), environFile("inside/i", "second")}})
		if got := vm.sh("cat real/i"); got != "first" || environSkips(res.GetSkipped()) != "inside/i:EXISTS" {
			t.Errorf("real/i reads %q, skipped %q", got, environSkips(res.GetSkipped()))
		}
	}
}

// TestEnvironDotDot: ".." in a symlink's target leads up from the directory
// really reached, as for the kernel, not from the text before it.
func TestEnvironDotDot(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("mkdir -p a/b a/real/gh real; ln -s a/b x; ln -s x/../real .config; echo token > .config/gh/hosts.yml; ln -s a/b/../../.. up; ln -s /home/user/a/../real abs")
	res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Scrub: true, Files: []*nodev1.SecretFile{
		environFile(".config/f", "kernel"), environFile("up/g", "x"), environFile("abs/h", "rebased")}})
	if got := environSkips(res.GetSkipped()); got != "up/g:ESCAPES" {
		t.Errorf("skipped %q", got)
	}
	if got := vm.sh("cat a/real/f real/h; test -e .config/gh/hosts.yml && echo the credential is still there || true"); got != "kernelrebased" {
		t.Errorf("%q", got)
	}
}

// TestEnvironTargetLength: ext4 keeps a symlink below 60 bytes in its inode, so
// that it costs no block of a disk that may be full.
func TestEnvironTargetLength(t *testing.T) {
	if target := envLinkTarget(session.DefaultDir, "any"); len(target) >= 60 {
		t.Errorf("%s has %d bytes", target, len(target))
	}
}

// TestEnvironNotWithdrawn: when even withdrawing the old set fails, no command
// gets it again while the next apply works.
func TestEnvironNotWithdrawn(t *testing.T) {
	vm := newEnvironVM(t)
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"OLD": "1"}})
	t.Cleanup(func() { os.Chmod(vm.store, 0o755) })
	next := &guestv1.ApplyEnvironmentRequest{Revision: 2, Env: map[string]string{"NEW": "1"}}
	vm.svc.environ.fault = func(step string) error {
		if step != "build" {
			return nil
		}
		return errors.Join(os.Chmod(vm.store, 0o555), errors.New("injected"))
	}
	if _, err := vm.svc.ApplyEnvironment(t.Context(), next); err == nil {
		t.Fatal("the apply did not fail")
	}
	if set, err := session.Load(vm.store); err != nil || set == nil {
		t.Fatalf("the set was withdrawn, so this proves nothing: %v", err)
	}
	if err := os.Chmod(vm.store, 0o755); err != nil {
		t.Fatal(err)
	}
	vm.svc.environ.fault = func(step string) error {
		got := vm.vars()
		if slices.Contains(got, "OLD=1") {
			t.Errorf("before %s a command gets %q", step, got)
		}
		return nil
	}
	vm.apply(next)
	if got := vm.vars(); !slices.Equal(got, []string{"NEW=1"}) {
		t.Errorf("variables %q", got)
	}
}
