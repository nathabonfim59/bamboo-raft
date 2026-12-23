//go:build linux

package guest

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The real store needs root: an unswapped tmpfs, and a user who must not be
// able to change it. Run them only in a throwaway VM:
//
//	BBRAFT_TEST_FILES_ROOT=1 sudo -E go test ./internal/guest -run TestRootEnviron -v

const environRootUID = 1000

// newEnvironRootVM is an environVM whose agent is root, with the real mount,
// and whose sandbox user is uid 1000.
func newEnvironRootVM(t *testing.T) *environVM {
	t.Helper()
	if os.Getenv("BBRAFT_TEST_FILES_ROOT") != "1" {
		t.Skip("set BBRAFT_TEST_FILES_ROOT=1 and run as root in a throwaway VM")
	}
	if os.Geteuid() != 0 {
		t.Fatal("BBRAFT_TEST_FILES_ROOT=1 requires root: run it in a throwaway VM as root")
	}
	if _, err := user.LookupId(strconv.Itoa(environRootUID)); err != nil {
		t.Fatalf("no sandbox user: %v", err)
	}
	base, err := os.MkdirTemp("/tmp", "bbraft-root-environ-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(base) })
	vm := &environVM{t: t, base: base, home: filepath.Join(base, "home"), store: filepath.Join(base, "run/env")}
	if err := os.Chmod(base, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{vm.home, filepath.Join(base, "tmp")} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(d, environRootUID, environRootUID); err != nil {
			t.Fatal(err)
		}
	}
	// Registered after the removal of base, so it runs before it.
	t.Cleanup(func() { unix.Unmount(vm.store, unix.MNT_DETACH) })
	environRootBoot(vm)
	return vm
}

// environRootBoot starts an agent, as after its restart.
func environRootBoot(vm *environVM) {
	vm.t.Helper()
	svc, err := New(Config{
		Log: slog.New(slog.NewTextHandler(&vm.log, nil)), UID: environRootUID, GID: environRootUID,
		HomeRoot: vm.home, TmpRoot: filepath.Join(vm.base, "tmp"), Freezer: environNoFreezer{}, EnvDir: vm.store,
	})
	if err != nil {
		vm.t.Fatal(err)
	}
	vm.t.Cleanup(func() { svc.Shutdown(context.Background()) })
	vm.svc = svc
}

// environRootUser runs a script as the sandbox user and returns its output
// and whether it succeeded.
func environRootUser(vm *environVM, script string) (string, bool) {
	vm.t.Helper()
	cmd := exec.CommandContext(vm.t.Context(), "bash", "-c", script)
	cmd.Dir = vm.home
	cmd.Env = []string{"PATH=/usr/bin:/bin", "S=" + vm.store}
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: environRootUID, Gid: environRootUID}}
	out, err := cmd.CombinedOutput()
	return string(out), err == nil
}

func TestRootEnvironStore(t *testing.T) {
	vm := newEnvironRootVM(t)
	req := &guestv1.ApplyEnvironmentRequest{Revision: 3, Env: map[string]string{"A": "value"}, Files: []*nodev1.SecretFile{
		environFile("d/f", "secret"), {Path: "g", Contents: []byte("group"), Mode: 0o640}}}
	vm.apply(req)

	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	if mounted, err := envMountInfo(string(info), vm.store); err != nil || !mounted {
		t.Errorf("the store is not the mount it should be: %v, %v", mounted, err)
	}
	out, ok := environRootUser(vm, `cat d/f g; tr '\0' '\n' < $S/current/env; stat -L -c '%U:%a' d/f g; stat -c '%U %F' d d/f; `+
		`stat -c '%U:%a' $S $S/current/ $S/current/files $S/current/env $S/current/env.sh $S/current/manifest $S/current/digest`)
	account, err := user.LookupId(strconv.Itoa(environRootUID))
	if err != nil {
		t.Fatal(err)
	}
	want := strings.ReplaceAll("secretgroupA=value\nU:600\nU:640\nU directory\nU symbolic link\n"+
		"root:755\nroot:750\nroot:755\nroot:640\nroot:640\nroot:640\nroot:600\n", "U", account.Username)
	if !ok || out != want {
		t.Errorf("the user sees\n%s\nwant\n%s", out, want)
	}
	for _, attack := range []string{
		"touch $S/x", "rm $S/current", "ln -sfn /tmp $S/current", "mv $S/current $S/y", "touch $S/current/x", "echo >> $S/current/env",
		"echo >> $S/current/env.sh", "rm $S/current/manifest", "rm $(readlink d/f)", "touch $S/current/files/x", "cat $S/current/digest",
		"chmod 777 $S/current/files", "umount $S", "ln $(readlink d/f) $S/current/files/x",
	} {
		if out, ok := environRootUser(vm, attack); ok {
			t.Errorf("the user can: %s\n%s", attack, out)
		}
	}
	// Another user of the VM gets nothing.
	cmd := exec.Command("bash", "-c", "ls "+vm.store+"/current/")
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	if out, err := cmd.CombinedOutput(); err == nil {
		t.Errorf("uid 65534 reads the store: %s", out)
	}

	environRootBoot(vm)
	if got := vm.revision(); got != 3 {
		t.Errorf("after an agent restart the revision is %d", got)
	}
	vm.apply(req)
}

// TestRootEnvironForeignMount: what is mounted there and is not the store is
// neither used nor covered.
func TestRootEnvironForeignMount(t *testing.T) {
	vm := newEnvironRootVM(t)
	if err := os.MkdirAll(vm.store, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount("tmpfs", vm.store, "tmpfs", 0, "size=1m"); err != nil {
		t.Fatal(err)
	}
	if _, err := vm.svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: 1}); err == nil {
		t.Error("an apply used a filesystem that is not the store")
	}
	if entries, err := os.ReadDir(vm.store); err != nil || len(entries) != 0 {
		t.Errorf("written to it: %v, %v", entries, err)
	}
}

// TestRootEnvironFull: the user fills the store through a secret file of
// theirs and keeps the deleted file open.
func TestRootEnvironFull(t *testing.T) {
	vm := newEnvironRootVM(t)
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Files: []*nodev1.SecretFile{environFile("f", "x")}})
	if out, ok := environRootUser(vm, "head -c 64M /dev/zero >> f"); ok || !strings.Contains(out, "No space left") {
		t.Fatalf("the store did not fill: %s", out)
	}
	open, err := os.Open(filepath.Join(vm.home, "f"))
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	req := &guestv1.ApplyEnvironmentRequest{Revision: 2, Env: map[string]string{"A": environPlanted}, Files: []*nodev1.SecretFile{environFile("f", "y")}}
	for range 2 { // the second time the old revision is gone, but not its space
		_, err := vm.svc.ApplyEnvironment(t.Context(), req)
		if err == nil || !strings.Contains(err.Error(), "no space") || strings.Contains(err.Error(), environPlanted) {
			t.Fatalf("%v, want an error that says no space", err)
		}
		if got := vm.revision(); got != 0 {
			t.Errorf("revision %d after it", got)
		}
	}
	open.Close()
	if res := vm.apply(req); len(res.GetSkipped()) != 0 {
		t.Errorf("once there is room: %v", res)
	}
}

// TestRootEnvironFitsTwice: two of the largest revisions fit together, with
// values that grow most when they are quoted for the shell.
func TestRootEnvironFitsTwice(t *testing.T) {
	vm := newEnvironRootVM(t)
	env := map[string]string{"LAST": strings.Repeat("'", 12)}
	for i := range 8 {
		env["BIG"+strconv.Itoa(i)] = strings.Repeat("'", maxEnvVarBytes-4)
	}
	var files []*nodev1.SecretFile
	for i := range maxSecretFiles {
		files = append(files, environFile("many/"+strconv.Itoa(i), strings.Repeat("x", maxSecretFileBytes/maxSecretFiles)))
	}
	for rev := range uint64(3) {
		vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: rev + 1, Env: env, Files: files})
	}
}
