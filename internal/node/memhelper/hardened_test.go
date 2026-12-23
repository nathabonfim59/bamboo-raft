package memhelper

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestMemHelperHardened checks a running helper is hardened: memory locked
// (VmLck > 0), no core file (RLIMIT_CORE 0/0), not dumpable (/proc/<pid> is
// owned by root, which the kernel does for a non-dumpable process only, while
// the test runs as a normal user), then finishes
// a save and a load. Mutation control, without changing production code:
// the same three checks against an ordinary child (sleep 30) started the
// same way must each fail, so the checks can tell a hardened process from
// an ordinary one. The dumpable check has a positive control as well: a
// child that made itself not dumpable (nonDumpableEnv) must read as not
// dumpable, so a check that can only ever say "dumpable" (a capability drop
// that did not take, say) fails there and not on the helper. The keygen
// helper also reports its own PR_GET_DUMPABLE (testReport), which must be 0.
//
// Runs only with BBRAFT_TEST_KVM=1, as a normal user with ambient
// CAP_IPC_LOCK and a memlock limit of 167772160 (the role's lock), so that
// mlockall succeeds; skips without the variable and fails as root.
func TestMemHelperHardened(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_KVM") != "1" {
		t.Skip("needs BBRAFT_TEST_KVM=1")
	}
	if os.Geteuid() == 0 {
		// Root owns every /proc entry it can read, so the ownership check
		// would read "not dumpable" for everything or nothing: fail, don't
		// pass vacuously.
		t.Fatal("run as a normal user: the ownership check needs it (with ambient CAP_IPC_LOCK and a memlock limit, like the node's role)")
	}
	// Give this process a non-zero hard core limit so the control child
	// inherits one: the helper's 0/0 must be its own doing.
	var oldCore unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_CORE, &oldCore); err != nil {
		t.Fatal(err)
	}
	if oldCore.Max == 0 {
		t.Fatal("the hard core limit is 0 here: the control child could not tell a helper's own 0/0 from an inherited one")
	}
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{Cur: 0, Max: oldCore.Max}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Setrlimit(unix.RLIMIT_CORE, &oldCore) })

	t.Run("control", func(t *testing.T) {
		exe := memhelperScript(t, "exec sleep 30")
		srcR, srcW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer srcW.Close()
		sinkR, sinkW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer sinkR.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		pids := make(chan int, 1)
		done := make(chan error, 1)
		go func() {
			_, err := Run(ctx, Spec{Mode: ModeSave, Executable: exe, Source: srcR, Sink: sinkW, Workers: 1,
				started: func(pid int) { pids <- pid }})
			done <- err
		}()
		pid := <-pids
		memhelperWaitComm(t, pid, "sleep")
		if memhelperLocked(t, pid) {
			t.Error("control: VmLck > 0 in an ordinary process: the lock check can't tell")
		}
		if memhelperNoCore(t, pid) {
			t.Error("control: core limit 0/0 in an ordinary process: the core check can't tell")
		}
		if memhelperNotDumpable(t, pid) {
			t.Error("control: an ordinary process reads as not dumpable: the dumpable check can't tell")
		}
		cancel()
		<-done
	})

	t.Run("not dumpable control", func(t *testing.T) {
		pid := memhelperStartNonDumpable(t)
		if !memhelperNotDumpable(t, pid) {
			t.Error("control: a process that set PR_SET_DUMPABLE 0 reads as dumpable: the dumpable check can't tell")
		}
	})

	t.Run("helper", func(t *testing.T) {
		dir := t.TempDir()
		st, _, err := run(t.Context(), Spec{Executable: memhelperChildExe(t), Mode: ModeKeygen, DataDir: dir})
		if err == nil {
			err = st.err()
		}
		if err != nil {
			t.Fatalf("keygen: %v", err)
		}
		switch {
		case st.Test == nil || st.Test.Dumpable == nil:
			t.Error("the keygen helper reported no PR_GET_DUMPABLE")
		case *st.Test.Dumpable != 0:
			t.Errorf("the keygen helper reports PR_GET_DUMPABLE %d, want 0", *st.Test.Dumpable)
		}
		kg := Result{PublicKey: st.PublicKey, KeyID: st.KeyID}
		memhelperRunRoundTrip(t, dir, kg, func(pid int) {
			deadline := time.Now().Add(10 * time.Second)
			for !memhelperLocked(t, pid) {
				if time.Now().After(deadline) {
					t.Fatal("the helper's VmLck stays 0")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if !memhelperNoCore(t, pid) {
				t.Error("the helper's core limit is not 0/0")
			}
			if !memhelperNotDumpable(t, pid) {
				t.Error("the helper is dumpable")
			}
		})
	})
}

// memhelperWaitComm waits until pid runs the program comm.
func memhelperWaitComm(t *testing.T, pid int, comm string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid))
		if err == nil && strings.TrimSpace(string(b)) == comm {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("process %d never ran %s", pid, comm)
}

// memhelperLocked reports whether /proc/<pid>/status shows VmLck > 0.
func memhelperLocked(t *testing.T, pid int) bool {
	t.Helper()
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if v, ok := strings.CutPrefix(s.Text(), "VmLck:"); ok {
			kb, err := strconv.ParseUint(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(v), "kB")), 10, 64)
			if err != nil {
				t.Fatalf("VmLck %q: %v", v, err)
			}
			return kb > 0
		}
	}
	t.Fatal("no VmLck in /proc/<pid>/status")
	return false
}

// memhelperNoCore reports whether /proc/<pid>/limits shows a core limit of 0
// soft and 0 hard.
func memhelperNoCore(t *testing.T, pid int) bool {
	t.Helper()
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/limits", pid))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(b)) {
		if rest, ok := strings.CutPrefix(line, "Max core file size"); ok {
			f := strings.Fields(rest)
			return len(f) >= 2 && f[0] == "0" && f[1] == "0"
		}
	}
	t.Fatal("no core line in /proc/<pid>/limits")
	return false
}

// memhelperNotDumpable reports whether pid is not dumpable. The kernel makes
// /proc/<pid> and its entries owned by root for a process that is not
// dumpable (task_dump_owner), whatever the process's uid, and by the
// process's effective uid otherwise. The test runs as an unprivileged user
// (TestMemHelperHardened refuses root), so an owner of 0 means not dumpable
// and the user's own uid means dumpable; any other owner is an error.
func memhelperNotDumpable(t *testing.T, pid int) bool {
	t.Helper()
	fi, err := os.Stat(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatal(err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("/proc/%d/status: no owner in %T", pid, fi.Sys())
	}
	switch int(st.Uid) {
	case 0:
		return true
	case os.Geteuid():
		return false
	}
	t.Fatalf("/proc/%d/status is owned by uid %d, neither root nor this user (%d)", pid, st.Uid, os.Geteuid())
	return false
}

// memhelperStartNonDumpable starts the test binary as the positive control
// of the dumpable check (nonDumpableEnv) and returns its pid once it has set
// PR_SET_DUMPABLE 0. It runs until its stdin closes, which the test's
// cleanup does, then is reaped.
func memhelperStartNonDumpable(t *testing.T) int {
	t.Helper()
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), nonDumpableEnv+"=1")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	})
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "not dumpable" {
		_ = cmd.Process.Kill()
		t.Fatalf("the control child did not become non-dumpable: %q, %v", line, err)
	}
	return cmd.Process.Pid
}

// memhelperTestNonDumpable is the positive control child: it sets
// PR_SET_DUMPABLE 0, checks it took, says so on stdout and waits for stdin to
// close.
func memhelperTestNonDumpable() int {
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		fmt.Fprintln(os.Stderr, "nondumpable: prctl:", err)
		return 2
	}
	if d, err := unix.PrctlRetInt(unix.PR_GET_DUMPABLE, 0, 0, 0, 0); err != nil || d != 0 {
		fmt.Fprintln(os.Stderr, "nondumpable: PR_GET_DUMPABLE:", d, err)
		return 2
	}
	fmt.Println("not dumpable")
	_, _ = io.Copy(io.Discard, os.Stdin)
	return 0
}
