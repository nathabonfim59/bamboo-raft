package jailer

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// HelperArg is the private re-execution selector. The node command checks
// HelperMain before parsing flags or opening platform credentials.
const HelperArg = "__bbraft_jailer_v1"

// AdmitHelperArg selects the startup admission helper (Manager.Admit).
const AdmitHelperArg = "__bbraft_jailer_admit_v1"

// HelperExitCode is the only exit status of a helper that returns before
// exec, whatever the reason: setup error, a closed release gate or a nil
// error. A tool's completion proof relies on it: a clean 0 can only come from
// the exec'd program.
const HelperExitCode = 125

// init keeps the main goroutine of a selected helper on the process's first
// thread, its leader. Go runs every init there but lets the main goroutine move
// before main starts, so a lock taken in main can hold another thread. The
// kernel keeps capabilities and groups per thread, and dropCredentials refuses
// any thread but the leader. Every other invocation is left alone.
func init() {
	if len(os.Args) >= 2 && (os.Args[1] == HelperArg || os.Args[1] == AdmitHelperArg) {
		runtime.LockOSThread()
	}
}

// RunHelperIfSelected runs the selected helper and never returns when one is
// selected: a helper that reaches exec becomes the program, and every other
// outcome exits HelperExitCode. It must be the first thing the node command
// does, before flags, environment or credentials are read. Error text goes
// to the parent's status pipe only and never contains credentials.
func RunHelperIfSelected() {
	if handled, _ := HelperMain(); handled {
		// The helper reports its error on the status pipe; whatever it was,
		// a return before exec is never a clean exit.
		os.Exit(HelperExitCode)
	}
}

// HelperMain runs the same-PID setup helper when os.Args selects HelperArg.
// handled is false for every normal invocation. The helper stays on one OS
// thread, the leader (see init), until exec because Linux credentials and
// namespace operations are per-thread.
// The parent, not this helper, created the mount/PID/IPC namespaces with clone
// flags; there is no helper fork and QEMU remains the direct host child.
func HelperMain() (handled bool, err error) {
	if len(os.Args) >= 2 && os.Args[1] == AdmitHelperArg {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		return true, admitHelperMain()
	}
	if len(os.Args) < 2 || os.Args[1] != HelperArg {
		return false, nil
	}
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if len(os.Args) != 5 {
		return true, errors.New("jailer: helper expects config, release and status fds")
	}
	fds := make([]int, 3)
	for i := range fds {
		fd, err := strconv.Atoi(os.Args[i+2])
		if err != nil || fd < 3 {
			return true, fmt.Errorf("jailer: invalid helper fd %q", os.Args[i+2])
		}
		fds[i] = fd
	}
	return true, runHelper(fds[0], fds[1], fds[2])
}

func runHelper(configFD, releaseFD, statusFD int) (returnErr error) {
	status := os.NewFile(uintptr(statusFD), "exec-status")
	if status == nil {
		return errors.New("jailer: invalid status descriptor")
	}
	// EOF on this pipe is the parent's successful-exec proof. Setup errors are
	// written before exit; no setup/config/status descriptor survives exec.
	if _, err := unix.FcntlInt(uintptr(statusFD), unix.F_SETFD, unix.FD_CLOEXEC); err != nil {
		status.Close()
		return fmt.Errorf("jailer: cloexec status: %w", err)
	}
	defer func() {
		if returnErr != nil {
			message := []byte(returnErr.Error())
			if len(message) > 4096 {
				message = message[:4096]
			}
			_, _ = status.Write(message)
		}
		_ = status.Close()
	}()

	config := os.NewFile(uintptr(configFD), "helper-config")
	if config == nil {
		return errors.New("jailer: invalid config descriptor")
	}
	var cfg helperConfig
	err := json.UnmarshalRead(io.LimitReader(config, 1<<20), &cfg)
	closeErr := config.Close()
	if err != nil {
		return fmt.Errorf("jailer: decode helper config: %w", err)
	}
	if closeErr != nil {
		return fmt.Errorf("jailer: close helper config: %w", closeErr)
	}
	if cfg.Root == "" || !filepath.IsAbs(cfg.Binary) || cfg.UID == 0 || cfg.RandomRdev == 0 || cfg.NullRdev == 0 {
		return errors.New("jailer: incomplete helper config")
	}
	if cfg.Tool {
		if cfg.ControlFD != 0 || cfg.LogFD != 0 || cfg.Control.valid() || cfg.Log.valid() || cfg.KVMRdev != 0 {
			return errors.New("jailer: inconsistent tool helper config")
		}
	} else if cfg.ControlFD < 3 || cfg.LogFD < 3 || !cfg.Control.valid() || !cfg.Log.valid() || cfg.KVMRdev == 0 {
		return errors.New("jailer: incomplete helper config")
	}

	release := os.NewFile(uintptr(releaseFD), "helper-release")
	if release == nil {
		return errors.New("jailer: invalid release descriptor")
	}
	var gate [1]byte
	_, err = io.ReadFull(release, gate[:])
	release.Close()
	if err != nil {
		return fmt.Errorf("jailer: launch cancelled before setup: %w", err)
	}
	if gate[0] != 1 {
		return errors.New("jailer: invalid helper release byte")
	}

	if err := unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("jailer: private mount propagation: %w", err)
	}
	if !cfg.Tool {
		if err := attachPinned(cfg.ControlFD, filepath.Join(cfg.Root, "control"), cfg.Control); err != nil {
			return fmt.Errorf("jailer: mount control: %w", err)
		}
		if err := attachPinned(cfg.LogFD, filepath.Join(cfg.Root, "serial.log"), cfg.Log); err != nil {
			return fmt.Errorf("jailer: mount serial log: %w", err)
		}
		if err := makePrivateDevice(filepath.Join(cfg.Root, "dev", "kvm"), cfg.KVMRdev, cfg.UID); err != nil {
			return fmt.Errorf("jailer: private KVM device: %w", err)
		}
	}
	if err := makePrivateDevice(filepath.Join(cfg.Root, "dev", "urandom"), cfg.RandomRdev, cfg.UID); err != nil {
		return fmt.Errorf("jailer: private urandom device: %w", err)
	}
	// QEMU opens /dev/null to probe OFD locks; without it its image locks
	// fall back to process-associated locks that any close drops.
	if err := makePrivateDevice(filepath.Join(cfg.Root, "dev", "null"), cfg.NullRdev, cfg.UID); err != nil {
		return fmt.Errorf("jailer: private null device: %w", err)
	}
	if err := unix.Mount("proc", filepath.Join(cfg.Root, "proc"), "proc", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, ""); err != nil {
		return fmt.Errorf("jailer: mount pid-namespace proc: %w", err)
	}
	if err := unix.Mount("tmpfs", filepath.Join(cfg.Root, "tmp"), "tmpfs", unix.MS_NOSUID|unix.MS_NODEV|unix.MS_NOEXEC, "mode=1777,size=16m"); err != nil {
		return fmt.Errorf("jailer: mount private tmp: %w", err)
	}
	// Remount only the root mount read-only. Control, proc and tmp remain
	// separate writable mounts; the staged QEMU/runtime stays root-owned 0555.
	if err := unix.Mount(cfg.Root, cfg.Root, "", unix.MS_BIND|unix.MS_REC, ""); err != nil {
		return fmt.Errorf("jailer: bind jail root: %w", err)
	}
	if err := unix.Mount("", cfg.Root, "", unix.MS_BIND|unix.MS_REMOUNT|unix.MS_RDONLY|unix.MS_NOSUID, ""); err != nil {
		return fmt.Errorf("jailer: remount jail runtime readonly: %w", err)
	}
	if err := unix.Chroot(cfg.Root); err != nil {
		return fmt.Errorf("jailer: chroot: %w", err)
	}
	if err := unix.Chdir("/"); err != nil {
		return fmt.Errorf("jailer: chdir jail root: %w", err)
	}
	if cfg.Tool {
		if err := applyToolRlimits(cfg); err != nil {
			return err
		}
	}
	if err := applyLogLimit(cfg); err != nil {
		return err
	}
	if err := dropCredentials(cfg.UID); err != nil {
		return err
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("jailer: no_new_privs: %w", err)
	}
	// QEMU is staged at its host path, so its relocated data and firmware
	// directories resolve inside the chroot exactly as on the host.
	argv := append([]string{cfg.Binary}, cfg.Args...)
	env := []string{"PATH=/usr/bin:/bin", "LC_ALL=C", "HOME=/", "TMPDIR=/tmp"}
	if err := unix.Exec(cfg.Binary, argv, env); err != nil {
		return fmt.Errorf("jailer: exec QEMU: %w", err)
	}
	return nil
}

// moveMountFlags attach a detached tree given by its fd alone.
const moveMountFlags = unix.MOVE_MOUNT_F_EMPTY_PATH

// attachPinned moves a detached pinned mount (created by the parent with
// open_tree in the host namespace, already nosuid/nodev/noexec and private)
// onto target in this namespace. The tree and the mounted target must both
// be the expected pinned inode; the tree fd is closed before exec.
func attachPinned(fd int, target string, want inodeIdentity) error {
	if err := checkFDIdentity(fd, want); err != nil {
		return err
	}
	if err := unix.MoveMount(fd, "", unix.AT_FDCWD, target, moveMountFlags); err != nil {
		return fmt.Errorf("move_mount: %w", err)
	}
	if err := checkPathIdentity(target, want); err != nil {
		return err
	}
	return unix.Close(fd)
}

// checkFDIdentity requires fd to be the expected inode.
func checkFDIdentity(fd int, want inodeIdentity) error {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return fmt.Errorf("inspect pinned mount: %w", err)
	}
	if got := (inodeIdentity{Dev: st.Dev, Ino: st.Ino}); !got.equal(want) {
		return fmt.Errorf("pinned mount is inode %d:%d, want %d:%d", got.Dev, got.Ino, want.Dev, want.Ino)
	}
	return nil
}

// checkPathIdentity requires the mounted target to be the expected inode.
func checkPathIdentity(target string, want inodeIdentity) error {
	var st unix.Stat_t
	if err := unix.Lstat(target, &st); err != nil {
		return fmt.Errorf("inspect mounted %s: %w", target, err)
	}
	if got := (inodeIdentity{Dev: st.Dev, Ino: st.Ino}); !got.equal(want) {
		return fmt.Errorf("mounted %s is inode %d:%d, want %d:%d", target, got.Dev, got.Ino, want.Dev, want.Ino)
	}
	return nil
}

// makePrivateDevice creates a new jail-owned inode with the fixed host rdev.
// It never chmods or chowns a bind-mounted host device, which would mutate the
// host's /dev/kvm, /dev/urandom or /dev/null. Device-cgroup permission is still required.
func makePrivateDevice(target string, rdev uint64, uid uint32) error {
	if err := unix.Mknod(target, unix.S_IFCHR|0o600, int(rdev)); err != nil {
		return err
	}
	if err := unix.Chown(target, int(uid), int(uid)); err != nil {
		return err
	}
	return unix.Chmod(target, 0o600)
}

// dropCredentials gives up every credential of the calling thread, which must
// be the process's leader, and verifies it. The ids and the groups change on
// every thread; the capability sets change on this one, whose credentials are
// the ones exec keeps. The other threads end at exec.
func dropCredentials(uid uint32) error {
	if tid, pid := unix.Gettid(), unix.Getpid(); tid != pid {
		return fmt.Errorf("jailer: credentials dropped on thread %d, not on the leader %d", tid, pid)
	}
	if err := unix.Prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0); err != nil {
		return fmt.Errorf("jailer: clear ambient capabilities: %w", err)
	}
	for capability := uintptr(0); capability < 64; capability++ {
		if err := unix.Prctl(unix.PR_CAPBSET_DROP, capability, 0, 0, 0); err != nil && !errors.Is(err, unix.EINVAL) {
			return fmt.Errorf("jailer: drop bounding capability %d: %w", capability, err)
		}
	}
	// Not unix.Setgroups, which changes the calling thread alone.
	if err := syscall.Setgroups(nil); err != nil {
		return fmt.Errorf("jailer: clear supplementary groups: %w", err)
	}
	if err := unix.Setgid(int(uid)); err != nil {
		return fmt.Errorf("jailer: set gid: %w", err)
	}
	if err := unix.Setuid(int(uid)); err != nil {
		return fmt.Errorf("jailer: set uid: %w", err)
	}
	header := unix.CapUserHeader{Version: 0x20080522, Pid: 0}
	data := [2]unix.CapUserData{}
	if err := unix.Capset(&header, &data[0]); err != nil {
		return fmt.Errorf("jailer: clear permitted/effective/inheritable capabilities: %w", err)
	}
	if err := verifyDroppedCredentials(uid); err != nil {
		return err
	}
	return nil
}

// verifyDroppedCredentials requires the calling thread to hold no capability in
// any set, and every thread of the process to have the ids of uid and no
// supplementary groups. The other threads' capability sets are not checked:
// exec takes the credentials of the thread that calls it.
func verifyDroppedCredentials(uid uint32) error {
	raw, err := readThreadStatus()
	if err != nil {
		return fmt.Errorf("jailer: verify credentials: %w", err)
	}
	if err := checkNoCapabilities(raw); err != nil {
		return err
	}
	const tasks = "/proc/self/task"
	entries, err := os.ReadDir(tasks)
	if err != nil {
		return fmt.Errorf("jailer: verify credentials: %w", err)
	}
	self, seen := strconv.Itoa(unix.Gettid()), false
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(tasks, entry.Name(), "status"))
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, unix.ESRCH) {
			continue // the thread ended since the listing
		}
		if err != nil {
			return fmt.Errorf("jailer: verify credentials: %w", err)
		}
		if err := checkDroppedIDs(raw, uid); err != nil {
			return fmt.Errorf("%w (thread %s)", err, entry.Name())
		}
		seen = seen || entry.Name() == self
	}
	if !seen {
		return fmt.Errorf("jailer: verify credentials: thread %s is not in %s", self, tasks)
	}
	return nil
}

// readThreadStatus reads the calling thread's status. /proc/self/status is the
// leader's, whatever thread reads it.
func readThreadStatus() ([]byte, error) {
	return os.ReadFile("/proc/thread-self/status")
}

// checkNoCapabilities requires the five capability sets of a status file to be
// present and empty.
func checkNoCapabilities(status []byte) error {
	for _, key := range []string{"CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb"} {
		value, ok := statusField(status, key)
		if !ok {
			return fmt.Errorf("jailer: the status has no %s", key)
		}
		if capabilities, err := strconv.ParseUint(value, 16, 64); err != nil || capabilities != 0 {
			return fmt.Errorf("jailer: %s was not cleared (%s)", key, value)
		}
	}
	return nil
}

// checkDroppedIDs requires a status file whose four user and four group ids are
// all uid, with no supplementary group.
func checkDroppedIDs(status []byte, uid uint32) error {
	want := strconv.FormatUint(uint64(uid), 10)
	for _, key := range []string{"Uid", "Gid"} {
		value, _ := statusField(status, key)
		if ids := strings.Fields(value); len(ids) != 4 || slices.ContainsFunc(ids, func(id string) bool { return id != want }) {
			return fmt.Errorf("jailer: %s was not fully changed to %s (%s)", key, want, value)
		}
	}
	groups, ok := statusField(status, "Groups")
	if !ok {
		return errors.New("jailer: the status has no Groups")
	}
	if groups != "" {
		return fmt.Errorf("jailer: supplementary groups survived: %s", groups)
	}
	return nil
}

// statusField returns the trimmed value of one line of a status file.
func statusField(status []byte, key string) (string, bool) {
	for line := range strings.SplitSeq(string(status), "\n") {
		if name, value, ok := strings.Cut(line, ":"); ok && name == key {
			return strings.TrimSpace(value), true
		}
	}
	return "", false
}

// applyLogLimit sets the file size bound of a launch that has one
// (helperConfig.LogBytes) and stops it from dumping core. Without one it
// changes nothing.
func applyLogLimit(cfg helperConfig) error {
	if cfg.LogBytes == 0 {
		return nil
	}
	if err := unix.Setrlimit(unix.RLIMIT_FSIZE, &unix.Rlimit{Cur: cfg.LogBytes, Max: cfg.LogBytes}); err != nil {
		return fmt.Errorf("jailer: log RLIMIT_FSIZE: %w", err)
	}
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{}); err != nil {
		return fmt.Errorf("jailer: log RLIMIT_CORE: %w", err)
	}
	return nil
}

// applyToolRlimits sets a tool helper's resource limits before the
// credential drop: the tool never dumps core. Its memory bound is the
// birth-entered cgroup's memory.max (with pids.max and cpu.max), not
// RLIMIT_AS: the helper is a Go process whose own address space already
// exceeds a tool's bound, so an RLIMIT_AS there makes any later Go heap
// growth a fatal runtime error before the exec.
func applyToolRlimits(helperConfig) error {
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{}); err != nil {
		return fmt.Errorf("jailer: tool RLIMIT_CORE: %w", err)
	}
	return nil
}
