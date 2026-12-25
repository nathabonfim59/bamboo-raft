package jailer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// The kernel keeps credentials per thread. A helper that locked another thread
// than the leader dropped its bounding set there and then read the leader's, so
// a launch failed with "CapBnd was not cleared". These tests put the drop and
// its check on chosen threads of a re-executed test binary.

// jailerThreadProbeEnv selects jailerThreadProbe in a re-executed test binary;
// its value is one of the modes below.
const jailerThreadProbeEnv = "BBRAFT_JAILER_THREAD_PROBE"

const (
	jailerThreadMain      = "main"       // where does the main goroutine run?
	jailerThreadOffLeader = "off-leader" // drop on another thread than the leader
	// The others need root.
	jailerThreadDrop   = "drop"   // the real drop, then exec
	jailerThreadCaller = "caller" // the leader has no bounding set, the caller keeps its own
	jailerThreadGroups = "groups" // the other threads keep a supplementary group
	jailerThreadUID    = "uid"    // the other threads keep their uid
)

const (
	jailerThreadProbeUID   = 65534
	jailerThreadProbeGroup = 4242
)

// init puts the probe's main goroutine on the leader, whatever helper.go does.
// jailerThreadMain is about helper.go's own init.
func init() {
	if mode := os.Getenv(jailerThreadProbeEnv); mode != "" && mode != jailerThreadMain {
		runtime.LockOSThread()
	}
}

// jailerThreadProbe prints what the mode found. It exits 0 unless its own setup
// failed.
func jailerThreadProbe(mode string) int {
	if mode == jailerThreadMain {
		fmt.Println("main on the leader:", jailerMainKeepsLeader())
		return 0
	}
	if unix.Gettid() != unix.Getpid() {
		fmt.Fprintln(os.Stderr, "the probe is not on the leader")
		return 9
	}
	if mode == jailerThreadOffLeader {
		fmt.Println(jailerOnOtherThread(func() error { return dropCredentials(jailerThreadProbeUID) }))
		return 0
	}
	// Every thread starts with a group to lose.
	if err := syscall.Setgroups([]int{jailerThreadProbeGroup}); err != nil {
		fmt.Fprintln(os.Stderr, "setgroups:", err)
		return 9
	}
	switch mode {
	case jailerThreadDrop:
		if err := dropCredentials(jailerThreadProbeUID); err != nil {
			fmt.Println(err)
			return 0
		}
		fmt.Fprintln(os.Stderr, "exec:", unix.Exec("/bin/cat", []string{"cat", "/proc/self/status"}, nil))
		return 9
	case jailerThreadCaller:
		jailerMust(jailerDropBounding())
		fmt.Println(jailerOnOtherThread(func() error {
			jailerMust(syscall.Setgroups(nil))
			jailerMust(syscall.Setgid(jailerThreadProbeUID))
			jailerMust(syscall.Setuid(jailerThreadProbeUID))
			jailerMust(jailerClearCapabilities())
			return verifyDroppedCredentials(jailerThreadProbeUID)
		}))
		return 0
	case jailerThreadGroups:
		jailerMust(jailerDropBounding())
		jailerMust(unix.Setgroups([]int{})) // this thread alone
		jailerMust(syscall.Setgid(jailerThreadProbeUID))
		jailerMust(syscall.Setuid(jailerThreadProbeUID))
	case jailerThreadUID:
		jailerMust(jailerDropBounding())
		jailerMust(syscall.Setgroups(nil))
		jailerMust(syscall.Setgid(jailerThreadProbeUID))
		const id = jailerThreadProbeUID
		if _, _, errno := unix.RawSyscall(unix.SYS_SETRESUID, id, id, id); errno != 0 { // this thread alone
			jailerMust(errno)
		}
	default:
		fmt.Fprintln(os.Stderr, "unknown mode", mode)
		return 9
	}
	jailerMust(jailerClearCapabilities())
	fmt.Println(verifyDroppedCredentials(jailerThreadProbeUID))
	return 0
}

// jailerMust ends the probe when a step of its setup failed.
func jailerMust(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "probe setup:", err)
		os.Exit(9)
	}
}

// jailerOnOtherThread runs f on a thread that is not the caller's, which must be
// locked.
func jailerOnOtherThread(f func() error) error {
	result := make(chan error)
	go func() {
		runtime.LockOSThread()
		result <- f()
	}()
	return <-result
}

// jailerMainKeepsLeader offers the leader to other goroutines, which lock the
// thread they get and keep it, and reports whether the main goroutine is still
// on it. Only a lock from before main can keep it there.
func jailerMainKeepsLeader() bool {
	for range 64 {
		taken := make(chan bool)
		go func() {
			runtime.LockOSThread()
			taken <- unix.Gettid() == unix.Getpid()
			select {}
		}()
		if <-taken {
			break
		}
	}
	return unix.Gettid() == unix.Getpid()
}

func jailerDropBounding() error {
	for capability := range uintptr(64) {
		if err := unix.Prctl(unix.PR_CAPBSET_DROP, capability, 0, 0, 0); err != nil && !errors.Is(err, unix.EINVAL) {
			return err
		}
	}
	return nil
}

func jailerClearCapabilities() error {
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var none [2]unix.CapUserData
	return unix.Capset(&header, &none[0])
}

// jailerRunThreadProbe runs the probe and returns what it printed.
func jailerRunThreadProbe(t *testing.T, mode string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = []string{jailerThreadProbeEnv + "=" + mode, jailerRaceEnv}
	cmd.WaitDelay = 5 * time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("thread probe %s: %v (stdout %.512q, stderr %.512q)", mode, err, out, stderr.String())
	}
	return strings.TrimSpace(string(out))
}

// TestHelperMainRunsOnTheLeader: a selected helper's main goroutine cannot leave
// the leader. The case without a selector shows that the probe takes the leader
// from a main goroutine that is free to move.
func TestHelperMainRunsOnTheLeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"launch helper", []string{HelperArg}, "main on the leader: true"},
		{"admission helper", []string{AdmitHelperArg}, "main on the leader: true"},
		{"no helper", nil, "main on the leader: false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := jailerRunThreadProbe(t, jailerThreadMain, tc.args...); got != tc.want {
				t.Errorf("probe says %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDropRefusedOffTheLeader: on another thread the drop fails with its own
// error, before it changes anything.
func TestDropRefusedOffTheLeader(t *testing.T) {
	got := jailerRunThreadProbe(t, jailerThreadOffLeader)
	if !strings.HasPrefix(got, "jailer: credentials dropped on thread ") || !strings.Contains(got, ", not on the leader ") {
		t.Errorf("dropCredentials off the leader = %q, want the refusal of the thread", got)
	}
}

// TestPrivilegedHelperThreads drops real credentials in a re-executed test
// binary. It runs with BBRAFT_TEST_JAILER=1 as root, on a throwaway machine, and
// needs none of the other privileged tests' files or devices.
func TestPrivilegedHelperThreads(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_JAILER") != "1" {
		t.Skip("set BBRAFT_TEST_JAILER=1 (root throwaway VM only)")
	}
	if os.Geteuid() != 0 {
		t.Fatal("privileged jailer prerequisite: must run as root")
	}
	t.Run("drop", func(t *testing.T) {
		status := jailerRunThreadProbe(t, jailerThreadDrop)
		fields := map[string]string{}
		for line := range strings.SplitSeq(status, "\n") {
			if key, value, ok := strings.Cut(line, ":"); ok {
				fields[key] = strings.Join(strings.Fields(value), " ")
			}
		}
		for key, want := range map[string]string{
			"Name": "cat", "Uid": "65534 65534 65534 65534", "Gid": "65534 65534 65534 65534", "Groups": "",
			"CapInh": "0000000000000000", "CapPrm": "0000000000000000", "CapEff": "0000000000000000",
			"CapBnd": "0000000000000000", "CapAmb": "0000000000000000",
		} {
			if got, ok := fields[key]; !ok || got != want {
				t.Errorf("the program after exec has %s %q (present %v), want %q", key, got, ok, want)
			}
		}
		if t.Failed() {
			t.Logf("probe printed:\n%.2048s", status)
		}
	})
	for _, tc := range []struct{ mode, want string }{
		{jailerThreadCaller, "jailer: CapBnd was not cleared"},
		{jailerThreadGroups, "jailer: supplementary groups survived: 4242"},
		{jailerThreadUID, "jailer: Uid was not fully changed to 65534"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			if got := jailerRunThreadProbe(t, tc.mode); !strings.HasPrefix(got, tc.want) {
				t.Errorf("verifyDroppedCredentials = %q, want %q", got, tc.want)
			}
		})
	}
}
