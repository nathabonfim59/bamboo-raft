package computeruse

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

// errNotFound is a tool program missing from the search path.
var errNotFound = errors.New("not installed")

// lookPath finds name in the server's search path (never the current
// directory). A name with a slash must be absolute and is used as is.
func (s *Server) lookPath(name string) (string, error) {
	if strings.Contains(name, "/") {
		if !filepath.IsAbs(name) {
			return "", fmt.Errorf("%s: a path must be absolute", name)
		}
		if isExecutable(name) {
			return name, nil
		}
		return "", fmt.Errorf("%s: %w", name, errNotFound)
	}
	for dir := range strings.SplitSeq(s.cfg.Path, ":") {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}
		p := filepath.Join(dir, name)
		if isExecutable(p) {
			return p, nil
		}
	}
	return "", fmt.Errorf("%s: %w", name, errNotFound)
}

func isExecutable(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0
}

// runOpts tunes one bounded child.
type runOpts struct {
	stdin   []byte
	timeout time.Duration // 0: defaultTimeout
	maxOut  int           // 0: defaultMaxOut
	// keepGroup leaves the child's process group alone after a clean exit:
	// `xclip -i` forks a child that must go on serving the selection. A
	// timeout or a cancellation still kills the whole group.
	keepGroup bool
}

const (
	defaultTimeout = 10 * time.Second
	defaultMaxOut  = 1 << 20
	maxStderr      = 4 << 10
	// waitDelay bounds how long the server waits for the pipes of a child
	// that exited (or was killed) while something else still holds them.
	waitDelay = time.Second
)

// capBuffer keeps at most max bytes and notes that more came; it never
// fails a write, so the child is never stopped by a pipe error.
type capBuffer struct {
	buf  bytes.Buffer
	max  int
	over bool
}

func (b *capBuffer) Write(p []byte) (int, error) {
	if room := b.max - b.buf.Len(); room < len(p) {
		b.over = true
		b.buf.Write(p[:max(room, 0)])
		return len(p), nil
	}
	return b.buf.Write(p)
}

// run starts name with args (argv, never a shell) in a process group of its
// own, with the server's environment and the user's home as its directory,
// and waits for it, bounded by opts.timeout. On timeout or cancellation the
// whole group is killed; after a clean exit what is left of the group is
// killed too, unless opts.keepGroup. It returns stdout; a nonzero exit is an
// error carrying the first line of stderr.
func (s *Server) run(ctx context.Context, name string, args []string, opts runOpts) ([]byte, error) {
	path, err := s.lookPath(name)
	if err != nil {
		return nil, err
	}
	timeout := cmp.Or(opts.timeout, defaultTimeout)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, args...)
	cmd.Args[0] = name
	cmd.Env = s.env
	cmd.Dir = s.cfg.Home
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return killGroup(cmd.Process.Pid) }
	cmd.WaitDelay = waitDelay
	if opts.stdin != nil {
		cmd.Stdin = bytes.NewReader(opts.stdin)
	}
	stdout := &capBuffer{max: cmp.Or(opts.maxOut, defaultMaxOut)}
	stderr := &capBuffer{max: maxStderr}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if opts.keepGroup {
		// The forked server keeps the pipes open for as long as it serves;
		// waiting for them would last until the selection changes hands.
		cmd.Stdout, cmd.Stderr = nil, nil
	}
	err = cmd.Run()
	if cmd.Process != nil && (!opts.keepGroup || err != nil) {
		_ = killGroup(cmd.Process.Pid)
	}
	if ctxErr := ctx.Err(); ctxErr != nil && err != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return nil, fmt.Errorf("%s did not finish in %s", name, timeout)
		}
		return nil, fmt.Errorf("%s was canceled", name)
	}
	if err != nil {
		if _, ok := errors.AsType[*exec.ExitError](err); ok {
			msg, _, _ := strings.Cut(strings.TrimSpace(stderr.buf.String()), "\n")
			if msg == "" {
				return nil, fmt.Errorf("%s failed (%s)", name, cmd.ProcessState)
			}
			return nil, fmt.Errorf("%s failed: %s", name, truncate(msg, 300))
		}
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	if stdout.over {
		return nil, fmt.Errorf("%s wrote more than %d bytes", name, stdout.max)
	}
	return stdout.buf.Bytes(), nil
}

// killGroup kills the process group pgid. The group's id stays reserved
// while any member lives, so this never reaches an unrelated process.
func killGroup(pgid int) error {
	if pgid <= 1 {
		return nil
	}
	err := syscall.Kill(-pgid, syscall.SIGKILL)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// startDetached starts name with args in a session of its own, with its
// standard streams on /dev/null, and does not wait: an app the agent
// launches stays on the desktop after the call and after the server. A
// goroutine reaps it.
func (s *Server) startDetached(name string, args []string) (int, error) {
	path, err := s.lookPath(name)
	if err != nil {
		return 0, err
	}
	cmd := exec.Command(path, args...)
	cmd.Args[0] = name
	cmd.Env = s.env
	cmd.Dir = s.cfg.Home
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start %s: %w", name, err)
	}
	pid := cmd.Process.Pid
	go func() { _ = cmd.Wait() }()
	return pid, nil
}

// truncate cuts s to at most n bytes on a rune boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}
