package computeruse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// cuGrandchild reads the pid the fake recorded for its grandchild.
func cuGrandchild(t *testing.T, r *cuRig) int {
	t.Helper()
	var pid int
	cuWait(t, "the grandchild's pid", func() bool {
		b, err := os.ReadFile(filepath.Join(r.dir, "grandchild"))
		if err != nil {
			return false
		}
		pid, err = strconv.Atoi(strings.TrimSpace(string(b)))
		return err == nil && pid > 0
	})
	return pid
}

// cuGone reports whether pid is gone (or a zombie: dead, waiting for its
// reaper, which in a container may never come).
func cuGone(pid int) bool {
	if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
		return true
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	// The state follows the command name in parentheses.
	_, rest, ok := strings.Cut(string(b), ") ")
	return ok && strings.HasPrefix(rest, "Z")
}

// TestRunTimeoutKillsGroup: a child that outlives its timeout is killed with
// its whole process group, grandchildren included, and the call returns
// promptly with a timeout error.
func TestRunTimeoutKillsGroup(t *testing.T) {
	r := newCURig(t, true)
	start := time.Now()
	_, err := r.srv.run(t.Context(), "hang", nil, runOpts{timeout: 500 * time.Millisecond})
	if err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Fatalf("error %v, want a timeout", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("took %s", took)
	}
	pid := cuGrandchild(t, r)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	cuWait(t, "the grandchild to die", func() bool { return cuGone(pid) })
}

// TestRunCancelKillsGroup: a canceled call kills the group too.
func TestRunCancelKillsGroup(t *testing.T) {
	r := newCURig(t, true)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := r.srv.run(ctx, "hang", nil, runOpts{timeout: time.Minute})
		done <- err
	}()
	pid := cuGrandchild(t, r)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	cancel()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "canceled") {
			t.Fatalf("error %v, want canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after cancel")
	}
	cuWait(t, "the grandchild to die", func() bool { return cuGone(pid) })
}

// TestRunCleanExitKillsLeftovers: what a child leaves behind in its group is
// killed once it exits, unless the call keeps the group (xclip's server).
func TestRunCleanExitKillsLeftovers(t *testing.T) {
	r := newCURig(t, true)
	if _, err := r.srv.run(t.Context(), "leave", nil, runOpts{}); err != nil {
		t.Fatal(err)
	}
	pid := cuGrandchild(t, r)
	t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	cuWait(t, "the leftover to die", func() bool { return cuGone(pid) })

	r2 := newCURig(t, true)
	if _, err := r2.srv.run(t.Context(), "leave", nil, runOpts{keepGroup: true}); err != nil {
		t.Fatal(err)
	}
	kept := cuGrandchild(t, r2)
	t.Cleanup(func() { _ = syscall.Kill(kept, syscall.SIGKILL) })
	time.Sleep(200 * time.Millisecond)
	if cuGone(kept) {
		t.Fatal("keepGroup killed the leftover")
	}
}

// TestRunOutputLimit: output over the limit is an error, not a truncation
// passed on as complete.
func TestRunOutputLimit(t *testing.T) {
	r := newCURig(t, true)
	if _, err := r.srv.run(t.Context(), "ffmpeg", nil, runOpts{maxOut: 4}); err == nil || !strings.Contains(err.Error(), "more than 4 bytes") {
		t.Fatalf("error %v", err)
	}
}

// TestLookPathNoCwd: a bare name is looked up in the configured path only,
// never in the working directory, and a relative path is refused.
func TestLookPathNoCwd(t *testing.T) {
	r := newCURig(t, true)
	if err := os.WriteFile(filepath.Join(r.home, "evil"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := r.srv.lookPath("evil"); err == nil {
		t.Fatal("found a program outside the path")
	}
	if _, err := r.srv.lookPath("./evil"); err == nil {
		t.Fatal("accepted a relative path")
	}
}
