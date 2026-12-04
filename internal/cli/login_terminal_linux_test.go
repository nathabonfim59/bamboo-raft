//go:build linux

package cli

import (
	"context"
	"io"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// loginEchoOn reports whether the terminal on fd echoes input.
func loginEchoOn(t *testing.T, fd int) bool {
	t.Helper()
	st, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil {
		t.Fatalf("get termios: %v", err)
	}
	return st.Lflag&unix.ECHO != 0
}

// loginWaitEcho waits until the terminal's echo is want.
func loginWaitEcho(t *testing.T, fd int, want bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for loginEchoOn(t, fd) != want {
		if time.Now().After(deadline) {
			t.Fatalf("echo never became %t", want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestStdinTerminalOnPTY drives the real terminal input on a local
// pseudo-terminal: lines are read, the key is read with echo off, and echo
// is back on afterwards, also when the read is cancelled (Ctrl-C).
func TestStdinTerminalOnPTY(t *testing.T) {
	master, slave, err := sshOpenPTY()
	if err != nil {
		t.Skipf("no pty: %v", err)
	}
	t.Cleanup(func() { _ = master.Close(); _ = slave.Close() })
	go func() { _, _ = io.Copy(io.Discard, master) }() // drain what the pty echoes
	fd := int(slave.Fd())

	term := terminalFor(slave)
	if term == nil {
		t.Fatal("terminalFor(pty) = nil")
	}
	if terminalFor(io.MultiReader()) != nil {
		t.Fatal("terminalFor(non-file) is not nil")
	}
	if !loginEchoOn(t, fd) {
		t.Fatal("pty starts without echo")
	}

	if _, err := master.WriteString("https://bbraft.example.ts.net\n"); err != nil {
		t.Fatal(err)
	}
	line, err := term.ReadLine(t.Context())
	if err != nil || line != "https://bbraft.example.ts.net" {
		t.Fatalf("ReadLine = %q, %v", line, err)
	}

	type result struct {
		s   string
		err error
	}
	done := make(chan result, 1)
	go func() {
		s, err := term.ReadSecret(t.Context())
		done <- result{s, err}
	}()
	loginWaitEcho(t, fd, false)
	if _, err := master.WriteString("bmb_pty_secret\n"); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil || r.s != "bmb_pty_secret" {
		t.Fatalf("ReadSecret = %q, %v", r.s, r.err)
	}
	if !loginEchoOn(t, fd) {
		t.Fatal("echo is off after ReadSecret")
	}

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		_, err := term.ReadSecret(ctx)
		done <- result{err: err}
	}()
	loginWaitEcho(t, fd, false)
	cancel()
	if r := <-done; r.err == nil {
		t.Fatal("cancelled ReadSecret returned no error")
	}
	if !loginEchoOn(t, fd) {
		t.Fatal("echo is off after a cancelled ReadSecret")
	}
	// Unblock the abandoned read so the goroutine ends with the test.
	_, _ = master.WriteString("\n")
}
