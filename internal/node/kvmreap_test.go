package node

// The safety net of the KVM tests (Phase 5, package G1): a node's Shutdown
// leaves its QEMUs running by design (a restarted node adopts them), so a test
// whose own cleanup does not delete its VMs leaves a QEMU holding its vsock
// CID, and the next test that asks for the same CID fails ("guest-cid=3:
// Address already in use"). kvmReapAtEnd ends such a QEMU when its test ends
// and fails that test: it never hides a leak, it only stops it from poisoning
// the next test.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// kvmReapAtEnd registers a cleanup that SIGKILLs every process of this test's
// uid whose argv names a path under dataDir (kvmReapArgvUses), waits for it to
// exit, and fails the test with its pid and argv. A matching process of
// another uid is reported, not killed. Register it before anything that
// starts a VM in dataDir: cleanups run last in, first out, so it then runs
// after the test's own deletions and node shutdowns.
func kvmReapAtEnd(t *testing.T, dataDir string) {
	t.Helper()
	t.Cleanup(func() {
		for _, p := range kvmReapFind(t, dataDir) {
			if p.uid != os.Getuid() {
				t.Errorf("a process of uid %d still uses the test's data dir after the test (not killed): pid %d argv %q", p.uid, p.pid, p.argv)
				continue
			}
			t.Errorf("a process still uses the test's data dir after the test; killing it: pid %d argv %q", p.pid, p.argv)
			if err := syscall.Kill(p.pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
				t.Errorf("kill %d: %v", p.pid, err)
				continue
			}
			if !kvmReapWaitGone(p.pid, 30*time.Second) {
				t.Errorf("pid %d still runs 30s after SIGKILL", p.pid)
			}
		}
	})
}

// kvmReapProc is a live process that uses a test's data dir.
type kvmReapProc struct {
	pid  int
	uid  int
	argv []string
}

// kvmReapFind lists the live (not zombie) processes, other than this one,
// whose argv uses dataDir.
func kvmReapFind(t *testing.T, dataDir string) []kvmReapProc {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Errorf("list /proc: %v", err)
		return nil
	}
	var found []kvmReapProc
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil || len(raw) == 0 {
			continue // gone, or a kernel thread
		}
		argv := strings.Split(string(bytes.TrimRight(raw, "\x00")), "\x00")
		if !kvmReapArgvUses(argv, dataDir) || kvmReapZombie(pid) {
			continue
		}
		fi, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
		if err != nil {
			continue
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			continue
		}
		found = append(found, kvmReapProc{pid: pid, uid: int(st.Uid), argv: argv})
	}
	return found
}

// kvmReapArgvUses reports whether an argument names dir or a path under it:
// a whole argument, or one value of a QEMU option list (comma-separated
// key=value fields, as in -blockdev ...,file.filename=<path>,...). Another
// test's dir that merely starts with the same characters (…/001 and …/0010)
// does not match.
func kvmReapArgvUses(argv []string, dir string) bool {
	dir = strings.TrimRight(dir, "/")
	if dir == "" {
		return false
	}
	under := func(v string) bool { return v == dir || strings.HasPrefix(v, dir+"/") }
	for _, a := range argv {
		if under(a) {
			return true
		}
		for field := range strings.SplitSeq(a, ",") {
			_, v, _ := strings.Cut(field, "=")
			if under(field) || under(v) {
				return true
			}
		}
	}
	return false
}

// kvmReapZombie reports whether pid has exited and waits for its parent:
// it holds no file (no vsock CID) any more.
func kvmReapZombie(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	_, rest, ok := strings.Cut(string(b[bytes.LastIndexByte(b, ')')+1:]), " ")
	return ok && strings.HasPrefix(rest, "Z")
}

// kvmReapWaitGone waits up to d for pid to be gone or a zombie.
func kvmReapWaitGone(pid int, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		if _, err := os.Stat(fmt.Sprintf("/proc/%d", pid)); err != nil || kvmReapZombie(pid) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestReapArgvUses: the safety net matches the data dir as a whole
// argument, a path under it, or a value of a QEMU option list, and nothing
// that only shares a prefix of characters with it.
func TestReapArgvUses(t *testing.T) {
	const dir = "/tmp/TestX123/001"
	for _, tc := range []struct {
		name string
		argv []string
		want bool
	}{
		{"whole argument", []string{"prog", dir}, true},
		{"trailing slash on the dir", []string{"prog", dir + "/"}, true},
		{"path under it", []string{"prog", dir + "/vms/bx_1/disk.qcow2"}, true},
		{"blockdev value", []string{"qemu-system-x86_64", "-blockdev",
			"driver=qcow2,node-name=root,file.driver=file,file.filename=" + dir + "/vms/bx_1/root.qcow2,file.cache.direct=off"}, true},
		{"flag value", []string{"prog", "-data=" + dir}, true},
		{"another test's dir with the same prefix", []string{"prog", dir + "0/vms/bx_1/root.qcow2",
			"file.filename=" + dir + "0/x"}, false},
		{"dir inside another path", []string{"prog", "/srv" + dir + "/x"}, false},
		{"unrelated", []string{"qemu-system-x86_64", "-name", "guest=bx_1,process=bx_1"}, false},
		{"no argv", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := kvmReapArgvUses(tc.argv, dir); got != tc.want {
				t.Errorf("kvmReapArgvUses(%q) = %v, want %v", tc.argv, got, tc.want)
			}
		})
	}
	if kvmReapArgvUses([]string{"/"}, "") {
		t.Error("an empty dir matches everything")
	}
}
