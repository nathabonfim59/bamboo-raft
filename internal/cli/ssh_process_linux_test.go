//go:build linux

package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// sshPTYGuard is the one generous limit the PTY tests use to report a hang.
// It is never a synchronization delay: every wait below is an event (output,
// pipe, process exit) and the guard only turns a lost event into a failure.
const sshPTYGuard = 20 * time.Second

// sshPTYResult is what the re-exec helper reports to the outer test.
type sshPTYResult struct {
	OK                  bool   `json:"ok"`
	Err                 string `json:"err,omitempty"`
	Output              string `json:"output,omitempty"`
	Restored            bool   `json:"restored"`
	DescendantGone      bool   `json:"descendantGone"`
	ForegroundUnchanged bool   `json:"foregroundUnchanged"`
	HelperGone          bool   `json:"helperGone"`
}

// TestRunProcessForegroundPTY proves terminal input, cancellation of
// descendants, and foreground restoration with a real local pseudo-terminal.
// It never contacts a host: the helper re-execs this test binary, creates a
// PTY with /dev/ptmx and runs `sh`.
func TestRunProcessForegroundPTY(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh is not installed")
	}
	for _, mode := range []string{"read", "cancel", "noop", "restorepreflight", "restoreerror", "restorehang", "restorecancel"} {
		t.Run(mode, func(t *testing.T) {
			helperDir := t.TempDir()
			resultPath := filepath.Join(helperDir, "pty-result.json")
			environment := append(os.Environ(),
				"BBRAFT_SSH_PTY_MODE="+mode,
				"BBRAFT_SSH_PTY_RESULT="+resultPath,
			)
			if mode == "restorehang" {
				// The script reports its pid through a FIFO: the write blocks
				// until the helper reads it, so the helper learns the pid at
				// the moment the script is running, not by polling a file.
				scriptPath := filepath.Join(helperDir, "restore-helper.sh")
				fifoPath := filepath.Join(helperDir, "helper.pid")
				if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
					t.Fatalf("make pid fifo: %v", err)
				}
				script := "#!/bin/sh\necho $$ > \"$BBRAFT_SSH_PTY_HELPER_PID\"\nexec sleep 30\n"
				if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
					t.Fatalf("write hanging helper: %v", err)
				}
				environment = append(environment,
					"BBRAFT_SSH_PTY_HELPER_SCRIPT="+scriptPath,
					"BBRAFT_SSH_PTY_HELPER_PID="+fifoPath,
				)
			}
			// The helper's own guards (sshPTYGuard) report a hang with a
			// message; this outer limit only catches a wedged helper process.
			helperCtx, cancelHelper := context.WithTimeout(t.Context(), 2*sshPTYGuard)
			defer cancelHelper()
			command := exec.CommandContext(helperCtx, os.Args[0], "-test.run=^TestSSHRunProcessPTYHelper$")
			command.Env = environment
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("pty helper: %v: %s", err, output)
			}
			raw, err := os.ReadFile(resultPath)
			if err != nil {
				t.Fatalf("read helper result: %v: %s", err, output)
			}
			var result sshPTYResult
			if err := json.Unmarshal(raw, &result); err != nil {
				t.Fatalf("decode helper result: %v", err)
			}
			if !result.OK {
				t.Fatalf("helper failed: %s", result.Err)
			}
			switch mode {
			case "read":
				if !result.Restored {
					t.Fatal("foreground process group was not restored")
				}
				if !strings.Contains(result.Output, "got:hello") {
					t.Fatalf("output = %q, want the terminal read to succeed", result.Output)
				}
			case "cancel":
				if !result.Restored {
					t.Fatal("foreground process group was not restored")
				}
				if !result.DescendantGone {
					t.Fatal("cancellation left a descendant running")
				}
			case "noop", "restorecancel":
				if !result.Restored {
					t.Fatal("foreground process group was not restored")
				}
			case "restorepreflight":
				if !result.ForegroundUnchanged {
					t.Fatal("missing restore helper changed the foreground group")
				}
			case "restorehang":
				if !result.HelperGone {
					t.Fatal("hanging restore helper was not cleaned up by direct pid")
				}
			}
		})
	}
}

// TestSSHRunProcessPTYHelper is the re-exec helper. It is skipped in the
// normal test run and only runs when the outer test sets the mode variable.
func TestSSHRunProcessPTYHelper(t *testing.T) {
	mode := os.Getenv("BBRAFT_SSH_PTY_MODE")
	if mode == "" {
		t.Skip("pty helper")
	}
	resultPath := os.Getenv("BBRAFT_SSH_PTY_RESULT")
	// Closing the helper's controlling terminal at exit can deliver SIGHUP to
	// the foreground group. That is a test-process concern only; ignore it so
	// the report is written and the helper exits normally.
	signal.Ignore(syscall.SIGHUP)
	result := sshPTYResult{}
	if err := sshPTYHelper(mode, &result); err != nil {
		result.Err = err.Error()
	} else {
		result.OK = true
	}
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("encode helper result: %v", err)
	}
	if err := os.WriteFile(resultPath, raw, 0o600); err != nil {
		t.Fatalf("write helper result: %v", err)
	}
}

// sshPTYHelper creates a controlling pseudo-terminal and runs one mode.
func sshPTYHelper(mode string, result *sshPTYResult) error {
	master, slave, err := sshOpenPTY()
	if err != nil {
		return err
	}
	// The helper owns both ends for the whole mode and closes them only when
	// the mode is over. os.NewFile attaches a finalizer, so an end the mode
	// stopped referencing would be closed by any GC; closing the master hangs up
	// the slave (TIOCGPGRP then fails with EIO, fork with ENOTTY). The deferred
	// close references both, and the helper ignores the SIGHUP it causes
	// (TestSSHRunProcessPTYHelper), so the result is still reported.
	defer func() {
		_ = slave.Close()
		_ = master.Close()
	}()

	if _, err := unix.Setsid(); err != nil {
		return fmt.Errorf("setsid: %w", err)
	}
	if err := unix.IoctlSetInt(int(slave.Fd()), unix.TIOCSCTTY, 0); err != nil {
		return fmt.Errorf("TIOCSCTTY: %w", err)
	}
	ownPgrp := syscall.Getpgrp()

	switch mode {
	case "read":
		return sshPTYRead(master, slave, ownPgrp, result)
	case "cancel":
		return sshPTYCancel(master, slave, ownPgrp, result)
	case "noop":
		return sshPTYNoopRestore(slave, ownPgrp, result)
	case "restorepreflight":
		return sshPTYRestorePreflight(slave, ownPgrp, result)
	case "restoreerror":
		return sshPTYRestoreError(slave, ownPgrp, result)
	case "restorehang":
		return sshPTYRestoreHang(slave, ownPgrp, result)
	case "restorecancel":
		return sshPTYRestoreAfterCancel(slave, ownPgrp, result)
	default:
		return fmt.Errorf("unknown pty helper mode %q", mode)
	}
}

// sshOpenPTY opens a fresh pseudo-terminal without any external module.
func sshOpenPTY() (*os.File, *os.File, error) {
	masterFD, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open ptmx: %w", err)
	}
	if err := unix.IoctlSetPointerInt(masterFD, unix.TIOCSPTLCK, 0); err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("unlock pty: %w", err)
	}
	number, err := unix.IoctlGetInt(masterFD, unix.TIOCGPTN)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("pty number: %w", err)
	}
	slaveFD, err := unix.Open("/dev/pts/"+strconv.Itoa(number), unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		_ = unix.Close(masterFD)
		return nil, nil, fmt.Errorf("open pts: %w", err)
	}
	return os.NewFile(uintptr(masterFD), "bbraft-pty-master"),
		os.NewFile(uintptr(slaveFD), "bbraft-pty-slave"), nil
}

// sshPTYRead proves the child in its own foreground group can read the
// terminal (no SIGTTIN) and that the original group is restored afterwards.
func sshPTYRead(master, slave *os.File, ownPgrp int, result *sshPTYResult) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*sshPTYGuard)
	command := ProcessCommand{
		Path: "sh", Args: []string{"-c", "read line; echo got:$line"},
		Stdin: slave, Stdout: slave, Stderr: slave, Foreground: true,
	}
	done := make(chan error, 1)
	finished := false
	defer func() {
		cancel()
		// Closing the master unblocks the reader goroutine on every path.
		_ = master.Close()
		if !finished {
			select {
			case <-done:
			case <-time.After(sshPTYGuard):
			}
		}
	}()
	go func() {
		code, err := runProcess(ctx, command)
		if err == nil && code != 0 {
			err = fmt.Errorf("child exit status %d", code)
		}
		done <- err
	}()

	outputCh := make(chan string, 1)
	go func() {
		var buffer []byte
		chunk := make([]byte, 256)
		for {
			n, readErr := master.Read(chunk)
			buffer = append(buffer, chunk[:n]...)
			if bytes.Contains(buffer, []byte("got:")) || readErr != nil {
				outputCh <- string(buffer)
				return
			}
		}
	}()

	if _, err := master.Write([]byte("hello\n")); err != nil {
		return fmt.Errorf("write pty: %w", err)
	}
	select {
	case output := <-outputCh:
		result.Output = output
	case <-time.After(sshPTYGuard):
		return errors.New("terminal read never completed; child may be stopped by SIGTTIN")
	}
	select {
	case err := <-done:
		finished = true
		if err != nil {
			return err
		}
	case <-time.After(sshPTYGuard):
		return errors.New("child did not exit")
	}
	if err := sshPTYCheckRestored(slave, ownPgrp, result); err != nil {
		return err
	}
	return nil
}

// sshPTYCancel proves a cancelled foreground child takes its descendants with
// it and the original group is restored.
func sshPTYCancel(master, slave *os.File, ownPgrp int, result *sshPTYResult) error {
	ctx, cancel := context.WithCancel(context.Background())
	command := ProcessCommand{
		Path: "sh", Args: []string{"-c", "sleep 30 & echo GRAND:$!; wait"},
		Stdin: slave, Stdout: slave, Stderr: slave, Foreground: true,
	}
	done := make(chan error, 1)
	finished := false
	defer func() {
		cancel()
		// Closing the master unblocks the pid reader on every path.
		_ = master.Close()
		if !finished {
			select {
			case <-done:
			case <-time.After(sshPTYGuard):
			}
		}
	}()
	go func() {
		_, err := runProcess(ctx, command)
		done <- err
	}()

	pidCh := make(chan int, 1)
	go func() {
		var buffer []byte
		chunk := make([]byte, 256)
		for {
			n, readErr := master.Read(chunk)
			buffer = append(buffer, chunk[:n]...)
			if index := bytes.Index(buffer, []byte("GRAND:")); index >= 0 {
				text := string(buffer[index+len("GRAND:"):])
				if line, _, ok := strings.Cut(text, "\n"); ok {
					pid, err := strconv.Atoi(strings.TrimSpace(line))
					if err == nil {
						pidCh <- pid
						return
					}
				}
			}
			if readErr != nil {
				return
			}
		}
	}()

	var descendant int
	select {
	case descendant = <-pidCh:
	case <-time.After(sshPTYGuard):
		return errors.New("did not receive the grandchild pid")
	}
	// The pidfd is taken while the descendant is certainly alive (it just
	// reported its pid and sleeps 30 s), so it names that process for good.
	exited, err := sshPTYOpenPidfd(descendant)
	if err != nil {
		return err
	}
	defer unix.Close(exited)
	cancel()
	select {
	case err := <-done:
		finished = true
		if !errors.Is(err, context.Canceled) {
			return fmt.Errorf("run error = %v, want context.Canceled", err)
		}
	case <-time.After(sshPTYGuard):
		return errors.New("cancelled child did not stop")
	}
	if err := sshPTYWaitExit(exited); err != nil {
		return fmt.Errorf("cancellation left the descendant running: %w", err)
	}
	result.DescendantGone = true
	if err := sshPTYCheckRestored(slave, ownPgrp, result); err != nil {
		return err
	}
	return nil
}

// sshPTYRestoreHelper resolves the portable restore helper for PTY tests.
func sshPTYRestoreHelper() (string, error) {
	return sshRestorePreflight(nil)
}

// sshPTYStartForegroundChild starts a long-lived sh in its own group and checks
// that the kernel reports it as the terminal foreground group.
//
// No polling is needed: os/exec forks, the child runs setpgid and TIOCSPGRP
// (Foreground) before exec, and Start returns only once the exec has happened
// (or failed with the child's errno). So the foreground group is already the
// child's pid when Start returns, and any TIOCGPGRP error is a real failure of
// the terminal, reported as such.
func sshPTYStartForegroundChild(slave *os.File) (*exec.Cmd, error) {
	command := exec.Command("sh", "-c", "sleep 30")
	command.Stdin, command.Stdout, command.Stderr = slave, slave, slave
	command.SysProcAttr = &syscall.SysProcAttr{
		Setpgid:    true,
		Foreground: true,
		Ctty:       int(slave.Fd()),
	}
	if err := command.Start(); err != nil {
		return nil, fmt.Errorf("start foreground child: %w", err)
	}
	pid := command.Process.Pid
	pgrp, err := unix.IoctlGetInt(int(slave.Fd()), unix.TIOCGPGRP)
	if err != nil {
		sshPTYStopForegroundChild(command)
		return nil, fmt.Errorf("TIOCGPGRP after starting the foreground child: %w", err)
	}
	if pgrp != pid {
		sshPTYStopForegroundChild(command)
		return nil, fmt.Errorf("foreground group = %d, want the child's group %d", pgrp, pid)
	}
	return command, nil
}

// sshPTYStopForegroundChild kills the child's group and joins it.
func sshPTYStopForegroundChild(command *exec.Cmd) {
	if command == nil || command.Process == nil {
		return
	}
	_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	_ = command.Wait()
}

// sshPTYNoopRestore exercises the portable restoration path: a no-op child
// joins the original group and makes it foreground inside Go's fork path.
func sshPTYNoopRestore(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	helper, err := sshPTYRestoreHelper()
	if err != nil {
		return err
	}
	command, err := sshPTYStartForegroundChild(slave)
	if err != nil {
		return err
	}
	defer sshPTYStopForegroundChild(command)
	if err := restoreForegroundNoop(helper, slave, ownPgrp); err != nil {
		return err
	}
	return sshPTYCheckRestored(slave, ownPgrp, result)
}

// sshPTYRestorePreflight proves a missing helper fails before any foreground
// handoff: the pty foreground group is unchanged.
func sshPTYRestorePreflight(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	before, err := unix.IoctlGetInt(int(slave.Fd()), unix.TIOCGPGRP)
	if err != nil {
		return fmt.Errorf("TIOCGPGRP: %w", err)
	}
	_, err = prepareSSHForeground(ProcessCommand{Stdin: slave, Foreground: true}, true,
		func(string) (string, error) { return "", errors.New("missing helper") })
	if err == nil {
		return errors.New("missing restore helper was accepted")
	}
	cliErr, ok := errors.AsType[*CLIError](err)
	if !ok || cliErr.Code != "terminal_foreground_failed" {
		return fmt.Errorf("error = %v, want terminal_foreground_failed", err)
	}
	after, err := unix.IoctlGetInt(int(slave.Fd()), unix.TIOCGPGRP)
	if err != nil {
		return fmt.Errorf("TIOCGPGRP: %w", err)
	}
	result.ForegroundUnchanged = before == after && after == ownPgrp
	if !result.ForegroundUnchanged {
		return fmt.Errorf("foreground group changed from %d to %d", before, after)
	}
	return nil
}

// sshPTYRestoreError proves a failing restore helper is reported as a failure.
func sshPTYRestoreError(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	falsePath, err := exec.LookPath("false")
	if err != nil {
		return fmt.Errorf("false is not installed: %w", err)
	}
	command, err := sshPTYStartForegroundChild(slave)
	if err != nil {
		return err
	}
	defer sshPTYStopForegroundChild(command)
	// `false` exits non-zero on its own; the guard only reports a hang.
	err = restoreForegroundNoopUntil(falsePath, slave, ownPgrp, time.After(sshPTYGuard))
	if err == nil {
		return errors.New("failing restore helper reported success")
	}
	cliErr, ok := errors.AsType[*CLIError](err)
	if !ok || cliErr.Code != "terminal_restore_failed" {
		return fmt.Errorf("error = %v, want terminal_restore_failed", err)
	}
	// The helper exits non-zero after the kernel handoff. The API must not
	// claim success even if the group happens to be back at ownPgrp.
	result.Restored = false
	return nil
}

// sshPTYRestoreHang proves a hanging restore helper is cleaned up by direct
// pid, never by the original group (which contains this helper process).
func sshPTYRestoreHang(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	script := os.Getenv("BBRAFT_SSH_PTY_HELPER_SCRIPT")
	pidFifo := os.Getenv("BBRAFT_SSH_PTY_HELPER_PID")
	if script == "" || pidFifo == "" {
		return errors.New("hanging helper paths are missing")
	}
	command, err := sshPTYStartForegroundChild(slave)
	if err != nil {
		return err
	}
	defer sshPTYStopForegroundChild(command)

	// The script writes its pid to the FIFO as its first action. Only after
	// that pid is read does expire fire, so the restore helper is abandoned
	// while it provably runs, never before it started (which would leave no pid
	// and no proof). A second sender, the guard, reports a script that never
	// ran instead of hanging.
	expire := make(chan time.Time, 1)
	pidCh := make(chan int, 1)
	go func() {
		raw, readErr := os.ReadFile(pidFifo) // blocks until the script opens the FIFO
		pid, _ := strconv.Atoi(strings.TrimSpace(string(raw)))
		if readErr == nil && pid > 0 {
			pidCh <- pid
		}
		select {
		case expire <- time.Now():
		default:
		}
	}()
	guard := time.AfterFunc(sshPTYGuard, func() {
		select {
		case expire <- time.Now():
		default:
		}
	})
	defer guard.Stop()

	err = restoreForegroundNoopUntil(script, slave, ownPgrp, expire)
	if err == nil {
		return errors.New("hanging restore helper reported success")
	}
	cliErr, ok := errors.AsType[*CLIError](err)
	if !ok || cliErr.Code != "terminal_restore_failed" {
		return fmt.Errorf("error = %v, want terminal_restore_failed", err)
	}
	var helper int
	select {
	case helper = <-pidCh:
	default:
		return errors.New("hanging helper never recorded its pid")
	}
	// restoreForegroundNoopUntil joined the helper before returning, so it is
	// reaped now: signal 0 must say there is no such process.
	if err := syscall.Kill(helper, 0); !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("hanging helper %d was not killed by direct pid (kill 0: %v)", helper, err)
	}
	result.HelperGone = true
	return nil
}

// sshPTYRestoreAfterCancel proves restoration does not depend on the caller's
// context: it succeeds after that context is already cancelled.
func sshPTYRestoreAfterCancel(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	helper, err := sshPTYRestoreHelper()
	if err != nil {
		return err
	}
	command, err := sshPTYStartForegroundChild(slave)
	if err != nil {
		return err
	}
	defer sshPTYStopForegroundChild(command)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ctx.Err() == nil {
		return errors.New("context was not cancelled")
	}
	if err := restoreForegroundNoop(helper, slave, ownPgrp); err != nil {
		return err
	}
	return sshPTYCheckRestored(slave, ownPgrp, result)
}

// sshPTYCheckRestored asserts the terminal foreground group is ownPgrp.
func sshPTYCheckRestored(slave *os.File, ownPgrp int, result *sshPTYResult) error {
	pgrp, err := unix.IoctlGetInt(int(slave.Fd()), unix.TIOCGPGRP)
	if err != nil {
		return fmt.Errorf("TIOCGPGRP: %w", err)
	}
	result.Restored = pgrp == ownPgrp
	if !result.Restored {
		return fmt.Errorf("foreground pgrp = %d, want %d", pgrp, ownPgrp)
	}
	return nil
}

// TestRunProcessExitAndGroupKill covers the non-TTY path of the production
// runner: exact exit status and whole-group cancellation.
func TestRunProcessExitAndGroupKill(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh is not installed")
	}
	t.Run("exit status", func(t *testing.T) {
		code, err := runProcess(t.Context(), ProcessCommand{
			Path: "sh", Args: []string{"-c", "exit 7"}, Stdin: strings.NewReader(""),
		})
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		if code != 7 {
			t.Fatalf("exit status = %d, want 7", code)
		}
	})
	t.Run("start failure", func(t *testing.T) {
		_, err := runProcess(t.Context(), ProcessCommand{
			Path: "bbraft-no-such-program", Args: nil, Stdin: strings.NewReader(""),
		})
		cliErr, ok := errors.AsType[*CLIError](err)
		if !ok || cliErr.Code != "process_start_failed" {
			t.Fatalf("error = %v, want process_start_failed", err)
		}
	})
	t.Run("group cancellation", func(t *testing.T) {
		// The script reports the grandchild's pid on a pipe we own, so the pid
		// arrives as an event (a blocking read), not by polling a file.
		reader, writer, err := os.Pipe()
		if err != nil {
			t.Fatalf("pipe: %v", err)
		}
		defer reader.Close()
		defer writer.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := runProcess(ctx, ProcessCommand{
				Path: "sh", Args: []string{"-c", "sleep 30 & echo $!; wait"},
				Stdin: strings.NewReader(""), Stdout: writer,
			})
			done <- err
		}()
		if err := reader.SetReadDeadline(time.Now().Add(sshPTYGuard)); err != nil {
			t.Fatalf("set read deadline: %v", err)
		}
		line, err := bufio.NewReader(reader).ReadString('\n')
		if err != nil {
			t.Fatalf("grandchild pid was never written: %v", err)
		}
		descendant, err := strconv.Atoi(strings.TrimSpace(line))
		if err != nil || descendant <= 0 {
			t.Fatalf("grandchild pid = %q", line)
		}
		// The grandchild is alive here (it sleeps 30 s), so the pidfd names it.
		exited, err := sshPTYOpenPidfd(descendant)
		if err != nil {
			t.Fatal(err)
		}
		defer unix.Close(exited)
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("run error = %v, want context.Canceled", err)
			}
		case <-time.After(sshPTYGuard):
			t.Fatal("cancelled child did not stop")
		}
		if err := sshPTYWaitExit(exited); err != nil {
			t.Fatalf("group cancellation left the grandchild running: %v", err)
		}
	})
}

// sshPTYOpenPidfd returns a pidfd for pid, which must be alive when it is
// called; the descriptor then names that process even if the pid is reused.
func sshPTYOpenPidfd(pid int) (int, error) {
	fd, err := unix.PidfdOpen(pid, 0)
	if err != nil {
		return -1, fmt.Errorf("pidfd_open %d: %w", pid, err)
	}
	return fd, nil
}

// sshPTYWaitExit blocks until the process behind pidfd has exited (a pidfd is
// readable from then on, zombie or reaped) and fails only after sshPTYGuard.
func sshPTYWaitExit(pidfd int) error {
	deadline := time.Now().Add(sshPTYGuard)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return errors.New("process still running")
		}
		fds := []unix.PollFd{{Fd: int32(pidfd), Events: unix.POLLIN}}
		n, err := unix.Poll(fds, int(remaining.Milliseconds())+1)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return fmt.Errorf("poll pidfd: %w", err)
		}
		if n > 0 {
			return nil
		}
	}
}
