//go:build linux

package guest

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Directories of the user on a file system that is full or read-only. They
// need mounts, so each case runs twice: TestEnviron... in a user namespace of
// its own, without privileges and with a plain directory as the store, and
// TestRootEnviron... as root with the real store (see environ_root_test.go).

// environNamespaceEnv marks the test process that runs in its own namespaces.
const environNamespaceEnv = "BBRAFT_TEST_ENVIRON_NAMESPACE"

// environInNamespace runs the calling test again in a new user and mount
// namespace and returns true in that process only.
func environInNamespace(t *testing.T) bool {
	t.Helper()
	if os.Getenv(environNamespaceEnv) == "1" {
		return true
	}
	cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^"+t.Name()+"$", "-test.v")
	cmd.Env = append(os.Environ(), environNamespaceEnv+"=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
		UidMappings: []syscall.SysProcIDMap{{ContainerID: os.Getuid(), HostID: os.Getuid(), Size: 1}},
		GidMappings: []syscall.SysProcIDMap{{ContainerID: os.Getgid(), HostID: os.Getgid(), Size: 1}},
		AmbientCaps: []uintptr{unix.CAP_SYS_ADMIN}, // for the mounts; files stay closed to it
		Pdeathsig:   syscall.SIGKILL,
	}
	out, err := cmd.CombinedOutput()
	switch {
	case cmd.Process == nil && (errors.Is(err, os.ErrPermission) || errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EINVAL)):
		t.Skipf("no user namespaces here: %v", err)
	case err != nil:
		t.Fatalf("in the namespace: %v\n%s", err, out)
	case strings.Contains(string(out), "--- SKIP: "+t.Name()):
		t.Skipf("in the namespace:\n%s", out)
	}
	return false
}

// environMount mounts over dir until the test ends or the returned function
// is called.
func environMount(t *testing.T, source, dir, fstype string, flags uintptr, data string) (undo func()) {
	t.Helper()
	if err := unix.Mount(source, dir, fstype, flags, data); err != nil {
		if os.Getenv(environNamespaceEnv) == "1" && errors.Is(err, os.ErrPermission) {
			t.Skipf("no mounts in a user namespace here: %v", err)
		}
		t.Fatalf("mount %s: %v", dir, err)
	}
	mounted := true
	undo = func() {
		if mounted {
			mounted = false
			if err := unix.Unmount(dir, unix.MNT_DETACH); err != nil {
				t.Errorf("unmount %s: %v", dir, err)
			}
		}
	}
	t.Cleanup(undo)
	return undo
}

// environReadOnly makes dir read-only with a bind mount of itself.
func environReadOnly(t *testing.T, dir string) (undo func()) {
	t.Helper()
	undo = environMount(t, dir, dir, "", unix.MS_BIND, "")
	// A user namespace may not drop the flags the mount already has; they have
	// the same values in statfs as in mount.
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		t.Fatal(err)
	}
	const kept = unix.MS_NOSUID | unix.MS_NODEV | unix.MS_NOEXEC | unix.MS_NOATIME | unix.MS_NODIRATIME
	flags := uintptr(st.Flags) & kept
	if err := unix.Mount("", dir, "", unix.MS_REMOUNT|unix.MS_BIND|unix.MS_RDONLY|flags, ""); err != nil {
		t.Fatalf("make %s read-only: %v", dir, err)
	}
	return undo
}

// environFullTmpfs mounts a tmpfs at dir and fills it; free makes room again.
func environFullTmpfs(t *testing.T, dir string) (free func()) {
	t.Helper()
	environMount(t, "none", dir, "tmpfs", 0, "nr_inodes=16,size=64k,mode=777")
	var made []string
	for i := range 64 {
		name := filepath.Join(dir, "filler-"+string(rune('A'+i)))
		err := os.Mkdir(name, 0o755)
		if errors.Is(err, unix.ENOSPC) {
			return func() {
				for _, m := range made {
					if err := os.Remove(m); err != nil {
						t.Errorf("make room: %v", err)
					}
				}
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		made = append(made, name)
	}
	t.Fatal("the tmpfs did not fill")
	return nil
}

// environMkdir makes a directory of the sandbox user.
func environMkdir(vm *environVM, name string) string {
	vm.t.Helper()
	dir := filepath.Join(vm.home, name)
	if err := os.Mkdir(dir, 0o755); err != nil {
		vm.t.Fatal(err)
	}
	if err := os.Chown(dir, vm.svc.environ.uid, vm.svc.environ.gid); err != nil {
		vm.t.Fatal(err)
	}
	return dir
}

func TestEnvironNotWritable(t *testing.T) {
	if environInNamespace(t) {
		environNotWritable(newEnvironVM(t))
	}
}

func TestRootEnvironNotWritable(t *testing.T) { environNotWritable(newEnvironRootVM(t)) }

// environNotWritable: a path on a full or read-only file system is skipped,
// and everything else of the set is in force.
func environNotWritable(vm *environVM) {
	t := vm.t
	free := environFullTmpfs(t, environMkdir(vm, "full"))
	writable := environReadOnly(t, environMkdir(vm, "ro"))
	req := &guestv1.ApplyEnvironmentRequest{Revision: 4, Env: map[string]string{"A": "1"}, Files: []*nodev1.SecretFile{
		environFile("before", "b"), environFile("full/f", environPlanted), environFile("full/new/g", environPlanted),
		environFile("ro/f", environPlanted), environFile("ro/new/g", environPlanted), environFile("after", "a")}}
	const want = "full/f:NOT_WRITABLE full/new/g:NOT_WRITABLE ro/f:NOT_WRITABLE ro/new/g:NOT_WRITABLE"
	for _, restart := range []bool{false, true} {
		if restart {
			if vm.store != filepath.Join(vm.base, "store") {
				environRootBoot(vm)
			} else {
				vm.boot()
			}
		}
		res := vm.apply(req)
		if got := environSkips(res.GetSkipped()); got != want || res.GetRevision() != 4 || vm.revision() != 4 {
			t.Errorf("restart %v: revision %d, skipped %q", restart, res.GetRevision(), got)
		}
		if got := vm.vars(); !slices.Equal(got, []string{"A=1"}) {
			t.Errorf("restart %v: variables %q", restart, got)
		}
		if got := vm.sh("cat before after"); got != "ba" {
			t.Errorf("restart %v: the other files read %q", restart, got)
		}
	}
	// The reason is in the log, by path; the contents are nowhere.
	for _, p := range []string{"full/f", "full/new/g", "ro/f", "ro/new/g"} {
		if !strings.Contains(vm.log.String(), p) {
			t.Errorf("the log does not name %s:\n%s", p, vm.log.String())
		}
	}
	if strings.Contains(vm.log.String(), environPlanted) {
		t.Error("the log quotes a secret file")
	}
	if got := vm.sh("grep -rl " + environPlanted + " " + vm.store + " || true"); got != "" {
		t.Errorf("a skipped file is kept in %q", got)
	}

	free()
	writable()
	req.Revision = 5
	if got := environSkips(vm.apply(req).GetSkipped()); got != "" {
		t.Errorf("once there is room: skipped %q", got)
	}
	if got := vm.sh("cat full/f full/new/g ro/f ro/new/g"); got != strings.Repeat(environPlanted, 4) {
		t.Errorf("once there is room the files read %q", got)
	}
}

func TestEnvironStuckLink(t *testing.T) {
	if environInNamespace(t) {
		environStuckLink(newEnvironVM(t))
	}
}

func TestRootEnvironStuckLink(t *testing.T) { environStuckLink(newEnvironRootVM(t)) }

// environStuckLink: an old link that can't be removed keeps neither the new
// set from its place nor the other old links on the disk. A scrub, which must
// remove it, still fails.
func environStuckLink(vm *environVM) {
	t := vm.t
	dir := environMkdir(vm, "ro")
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"OLD": "1"}, Files: []*nodev1.SecretFile{
		environFile("gone1", environPlanted), environFile("ro/old", environPlanted), environFile("ro/new", environPlanted), environFile("gone2", environPlanted)}})
	writable := environReadOnly(t, dir)

	_, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 2, Scrub: true})
	if status.Code(err) != codes.Internal || vm.revision() != 0 {
		t.Errorf("a scrub that can't remove a link: %v, revision %d", err, vm.revision())
	}

	logged := vm.log.Len()
	res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 2, Env: map[string]string{"NEW": "1"}, Files: []*nodev1.SecretFile{environFile("kept", "k")}})
	if len(res.GetSkipped()) != 0 || vm.revision() != 2 {
		t.Errorf("revision %d, skipped %v", vm.revision(), res.GetSkipped())
	}
	if got := vm.vars(); !slices.Equal(got, []string{"NEW=1"}) {
		t.Errorf("variables %q", got)
	}
	if got := vm.sh("cat kept; find . -type l | sort"); got != "k./kept\n./ro/new\n./ro/old\n" {
		t.Errorf("links: %q", got)
	}
	log := vm.log.String()[logged:]
	if strings.Count(log, "ro/old") != 1 || strings.Count(log, "ro/new") != 1 || strings.Count(log, "\n") != 1 {
		t.Errorf("want one record that names both links, got:\n%s", log)
	}
	if strings.Contains(vm.log.String(), environPlanted) {
		t.Error("the log quotes a secret file")
	}

	// The list on the disk still has them, so they go once they can.
	writable()
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 3})
	if got := vm.sh("find . -type l"); got != "" {
		t.Errorf("left: %q", got)
	}
}

// TestEnvironClosedHome: variables do not need a home directory that the
// sandbox user can open.
func TestEnvironClosedHome(t *testing.T) {
	closed := func(vm *environVM, mode os.FileMode) {
		t.Helper()
		if err := os.Chmod(vm.home, mode); err != nil {
			t.Fatal(err)
		}
	}
	env := func(rev uint64) *guestv1.ApplyEnvironmentRequest {
		return &guestv1.ApplyEnvironmentRequest{Revision: rev, Env: map[string]string{"A": "1"}}
	}
	check := func(vm *environVM, rev uint64) {
		t.Helper()
		if got := vm.vars(); vm.revision() != rev || !slices.Equal(got, []string{"A=1"}) {
			t.Errorf("revision %d, variables %q", vm.revision(), got)
		}
	}
	t.Run("nothing known", func(t *testing.T) {
		vm := newEnvironVM(t)
		closed(vm, 0o111)
		t.Cleanup(func() { closed(vm, 0o755) })
		vm.apply(env(1))
		check(vm, 1)
		closed(vm, 0o755)
		vm.apply(env(2))
		check(vm, 2)
		if got := vm.sh("find . -name '" + envListName + "*' -o -name '" + envTempPrefix + "*'"); got != "" {
			t.Errorf("an apply without files left %q in the home directory", got)
		}
	})
	t.Run("links known", func(t *testing.T) {
		vm := newEnvironVM(t)
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("f", "x")}})
		closed(vm, 0o111)
		t.Cleanup(func() { closed(vm, 0o755) })
		vm.apply(env(2))
		check(vm, 2)
		closed(vm, 0o755)
		vm.sh("rm .bbraft/environment-links") // the agent still knows the link
		vm.apply(env(3))
		if got := vm.sh("find . -type l"); got != "" {
			t.Errorf("left: %q", got)
		}
	})
	t.Run("list of an earlier boot", func(t *testing.T) {
		vm := newEnvironVM(t)
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("f", "x")}})
		vm.loseRAM()
		vm.apply(env(1))
		check(vm, 1)
		if got := vm.sh("find . -type l; cat .bbraft/environment-links"); got != "[]" {
			t.Errorf("left: %q", got)
		}
	})
	t.Run("with files", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("a mode keeps root out of nothing")
		}
		vm := newEnvironVM(t)
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("old", "x")}})
		closed(vm, 0o111)
		t.Cleanup(func() { closed(vm, 0o755) })
		req := env(2)
		req.Files = []*nodev1.SecretFile{environFile("f", environPlanted), environFile("/abs", "x"), environFile("d/g", environPlanted)}
		logged := vm.log.Len()
		for range 2 {
			if got := environSkips(vm.apply(req).GetSkipped()); got != "f:EXISTS /abs:ABSOLUTE d/g:EXISTS" {
				t.Errorf("skipped %q", got)
			}
			check(vm, 2)
		}
		if log := vm.log.String()[logged:]; strings.Count(log, "\n") != 1 || !strings.Contains(log, "permission denied") {
			t.Errorf("want one record that says why, got:\n%s", log)
		}
		if _, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 3, Scrub: true}); status.Code(err) != codes.Internal {
			t.Errorf("a scrub of a closed home: %v, want INTERNAL", err)
		}
		closed(vm, 0o755)
		req.Revision = 3
		if got := environSkips(vm.apply(req).GetSkipped()); got != "/abs:ABSOLUTE" {
			t.Errorf("once the home is open: skipped %q", got)
		}
		if got := vm.sh("cat f d/g; find . -type l | sort"); got != environPlanted+environPlanted+"./d/g\n./f\n" {
			t.Errorf("once the home is open: %q", got)
		}
	})
}

// TestEnvironMovedEntry: an entry of the user's that could not get its name
// back is reported with the name it has now.
func TestEnvironMovedEntry(t *testing.T) {
	const store, temp = "/store", envTempPrefix + "TEMP"
	for _, tt := range []struct {
		name, setup string
		closed      bool
	}{
		{"the name is taken again", "echo first > " + temp + "; echo second > x", false},
		{"the directory is closed", "echo first > " + temp + "; ln -s /store/current x", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.closed && os.Geteuid() == 0 {
				t.Skip("a mode keeps root out of nothing")
			}
			dir := t.TempDir()
			cmd := exec.CommandContext(t.Context(), "bash", "-c", tt.setup)
			cmd.Dir = dir
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			d, err := os.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if tt.closed {
				if err := os.Chmod(dir, 0o555); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { os.Chmod(dir, 0o755) })
			}
			err = returnEntry(int(d.Fd()), temp, "x", store)
			if b, rerr := os.ReadFile(filepath.Join(dir, temp)); rerr != nil || string(b) != "first\n" {
				t.Fatalf("%s reads %q, %v: the case proves nothing", temp, b, rerr)
			}
			if err == nil || !strings.Contains(err.Error(), temp) {
				t.Errorf("%v, want an error that names %s", err, temp)
			}
		})
	}
}

// TestEnvironLinkReason: whatever goes wrong with a path skips the path; only
// a helper without descriptors or memory fails the call.
func TestEnvironLinkReason(t *testing.T) {
	const (
		exists   = nodev1.SkipReason_SKIP_REASON_EXISTS
		unusable = nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE
		nodir    = nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY
	)
	for err, want := range map[error]nodev1.SkipReason{
		unix.EROFS: unusable, unix.ENOSPC: unusable, unix.EDQUOT: unusable, unix.ENOTCONN: unusable, unix.EIO: unusable,
		unix.ESTALE: unusable, unix.EMLINK: unusable, unix.EUCLEAN: unusable, unix.ENOSYS: unusable, unix.EOPNOTSUPP: unusable,
		errors.New("no errno at all"): unusable,
		unix.EACCES:                   exists, unix.EPERM: exists,
		unix.ENAMETOOLONG: nodev1.SkipReason_SKIP_REASON_INVALID,
		unix.ENOENT:       nodir, unix.EINVAL: nodir, unix.ENOTDIR: nodir, unix.ELOOP: nodir,
		&envMovedError{temp: "T", err: unix.EROFS}: unusable, &envMovedError{temp: "T", err: unix.EACCES}: exists,
	} {
		err = &os.PathError{Op: "op", Path: "p", Err: err}
		reason, problem, failure := envLinkReason(0, err)
		if reason != want || failure != nil || (problem != nil) != (want == unusable) {
			t.Errorf("%v: %v, problem %v, failure %v; want %v", err, reason, problem, failure, want)
		}
	}
	for _, err := range []error{unix.EMFILE, unix.ENFILE, unix.ENOMEM} {
		if _, _, failure := envLinkReason(0, err); !errors.Is(failure, err) {
			t.Errorf("%v does not fail the call: %v", err, failure)
		}
	}
	if reason, problem, failure := envLinkReason(exists, nil); reason != exists || problem != nil || failure != nil {
		t.Errorf("without an error: %v, %v, %v", reason, problem, failure)
	}
}

// TestEnvironClosedHomeResult: only what is wrong with the home directory
// itself skips the files, by the kind of the error and not by its text.
func TestEnvironClosedHomeResult(t *testing.T) {
	link := helperRequest{Op: helperOpEnvironment, Environment: &envHomeRequest{Phase: envPhaseLink, Links: [][]byte{[]byte("a"), []byte("b")}}}
	scrub, unlink := link, link
	scrub.Environment = &envHomeRequest{Phase: envPhaseScrub}
	unlink.Environment = &envHomeRequest{Phase: envPhaseUnlink}
	home := func(err error) error {
		return &homeStartupError{logicalRootError(homeSpec, &os.PathError{Op: "open", Path: "x", Err: err})}
	}
	for _, tt := range []struct {
		name string
		req  helperRequest
		err  error
		want nodev1.SkipReason // 0: it stays an error
	}{
		{"permission", link, home(unix.EACCES), nodev1.SkipReason_SKIP_REASON_EXISTS},
		{"failing", link, home(unix.EIO), nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE},
		{"unknown", link, home(unix.EUCLEAN), nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE},
		{"missing", link, home(unix.ENOENT), nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY},
		{"a file", link, home(unix.ENOTDIR), nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY},
		{"no descriptors", link, home(unix.EMFILE), 0},
		{"no memory", link, home(unix.ENOMEM), 0},
		{"the other root", link, logicalRootError(tmpSpec, unix.EACCES), 0},
		{"same text, other kind", link, errors.New(home(unix.EACCES).Error()), 0},
		{"scrub", scrub, home(unix.EACCES), 0},
		{"unlink", unlink, home(unix.EACCES), 0},
		{"file RPC", helperRequest{Op: helperOpStat}, home(unix.EACCES), 0},
	} {
		res, ok := closedHomeResult(tt.req, tt.err)
		if ok != (tt.want != 0) || ok && (!slices.Equal(res.Reasons, []int32{int32(tt.want), int32(tt.want)}) || res.HomeError == "") {
			t.Errorf("%s: %+v, %v; want %v", tt.name, res, ok, tt.want)
		}
	}
	if helperStartupCode(home(unix.EACCES)) != codes.InvalidArgument {
		t.Error("the file RPCs no longer get INVALID_ARGUMENT for a closed home")
	}
}

// TestEnvironResultNotes: a moved entry is noted with both names, and the
// user can't make the messages grow without end.
func TestEnvironResultNotes(t *testing.T) {
	var res envHomeResult
	if err := res.moved("d/f", &envMovedError{temp: "T"}); err != nil {
		t.Errorf("an entry whose name is taken is an error: %v", err)
	}
	if err := res.moved("d/g", &envMovedError{temp: "U", err: unix.EROFS}); !errors.Is(err, unix.EROFS) {
		t.Errorf("the cause is lost: %v", err)
	}
	if want := []string{`"d/f" is now "d/T"`, `"d/g" is now "d/U"`}; !slices.Equal(res.Moved, want) {
		t.Errorf("%q, want %q", res.Moved, want)
	}
	if err := res.moved("h", unix.EIO); err != unix.EIO || len(res.Moved) != 2 {
		t.Errorf("another error: %v, %q", err, res.Moved)
	}
	for range 10 * maxEnvNotes {
		res.problem("p", unix.EIO)
	}
	if n := len(res.Problems); n != maxEnvNotes+1 || res.Problems[n-1] != "and more" {
		t.Errorf("%d notes, the last %q", n, res.Problems[n-1])
	}
}
