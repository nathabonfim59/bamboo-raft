package memhelper

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// waitDelay bounds how long Run waits for the child's descriptors to close
// after it was killed.
const waitDelay = 5 * time.Second

// maxHelperFatalLine bounds the helper's reported fatal line.
const maxHelperFatalLine = 200

// Run starts one helper, hands it spec and waits for its status. It returns
// a *HelperError for a failure the helper reports (or a helper that died
// without a status: CodeInternal), the context's error when ctx ended first
// (the helper's process group is killed), and another error when the helper
// could not be started.
//
// Run takes ownership of spec.Source and spec.Sink and closes them on every
// path, also when it fails before or at the start: the caller must not use
// or close them after the call. The helper gets an empty
// environment (the node's holds platform credentials), the parent's pid as
// its only argument besides HelperArg, and dies with SIGKILL when the
// thread that started it exits; so call Run from an ordinary goroutine, not
// one locked to a thread that ends.
func Run(ctx context.Context, spec Spec) (Result, error) {
	st, _, err := run(ctx, spec)
	if err != nil {
		return Result{}, err
	}
	if err := st.err(); err != nil {
		return Result{}, err
	}
	return Result{Size: st.Size, PublicKey: st.PublicKey, KeyID: st.KeyID}, nil
}

// ErrParentPIDOne is Run's error when the calling process is PID 1 of its
// pid namespace. The helper refuses a parent pid of 1: after it sets
// PR_SET_PDEATHSIG, a parent pid of 1 is how it learns that its real parent
// already died, so it could not tell the two apart. bbraft-node must run
// under an init (systemd, or in a container an init process such as
// docker run --init), never as PID 1 itself.
var ErrParentPIDOne = errors.New("memhelper: bbraft-node runs as PID 1 of its pid namespace, and the memory helper refuses a parent pid of 1; run the node under an init (in a container, an init process such as docker run --init)")

// checkParentPID refuses a parent pid the helper would refuse (child.go),
// before starting it, with the cause in plain words.
func checkParentPID(pid int) error {
	if pid <= 1 {
		return ErrParentPIDOne
	}
	return nil
}

// run is Run returning the raw status bytes as well, for tests.
func run(ctx context.Context, spec Spec) (st status, raw []byte, err error) {
	defer closeFiles(spec.Source, spec.Sink)
	switch spec.Mode {
	case ModeKeygen:
	case ModeSave, ModeLoad:
		if spec.Source == nil || spec.Sink == nil {
			return status{}, nil, fmt.Errorf("memhelper: %s needs a source and a sink", spec.Mode)
		}
	default:
		return status{}, nil, fmt.Errorf("memhelper: unknown mode %q", spec.Mode)
	}
	ppid := os.Getpid()
	if err := checkParentPID(ppid); err != nil {
		return status{}, nil, err
	}
	req, err := json.Marshal(request{
		Mode:      spec.Mode,
		DataDir:   spec.DataDir,
		SandboxID: spec.SandboxID,
		MemoryID:  spec.MemoryID,
		KeyID:     spec.KeyID,
		SealedKey: spec.SealedKey,
		Header:    spec.Header,
		Workers:   spec.Workers,
	})
	if err != nil {
		return status{}, nil, fmt.Errorf("memhelper: encode the request: %w", err)
	}
	defer clear(req)
	if len(req) > maxRequest {
		return status{}, nil, errors.New("memhelper: the request is too large")
	}

	reqR, reqW, err := os.Pipe()
	if err != nil {
		return status{}, nil, fmt.Errorf("memhelper: request pipe: %w", err)
	}
	defer closeFiles(reqR, reqW)
	stR, stW, err := os.Pipe()
	if err != nil {
		return status{}, nil, fmt.Errorf("memhelper: status pipe: %w", err)
	}
	defer closeFiles(stR, stW)

	exe := spec.Executable
	if exe == "" {
		exe = "/proc/self/exe"
	}
	cmd := exec.CommandContext(ctx, exe, HelperArg, strconv.Itoa(ppid))
	stderr := new(helperStderr)
	cmd.Stderr = stderr
	// The node's environment holds object-store and node credentials: the
	// helper gets none of it. An empty non-nil Env means no variable at all.
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{reqR, stW}
	if spec.Mode != ModeKeygen {
		cmd.ExtraFiles = append(cmd.ExtraFiles, spec.Source, spec.Sink)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL, Setpgid: true}
	cmd.Cancel = func() error {
		// The helper leads its own group; kill all of it.
		return unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
	}
	cmd.WaitDelay = waitDelay
	if err := cmd.Start(); err != nil {
		return status{}, nil, fmt.Errorf("memhelper: start the helper: %w", err)
	}
	// The child holds its own copies now: drop the parent's, so the parent
	// never keeps a plaintext end, and EOF on the status pipe means the
	// child is gone.
	closeFiles(reqR, stW, spec.Source, spec.Sink)
	if spec.started != nil {
		spec.started(cmd.Process.Pid)
	}

	// A child that died early makes this write fail (EPIPE); its status, or
	// its absence, says why.
	_, werr := reqW.Write(req)
	closeFiles(reqW)

	raw, rerr := io.ReadAll(io.LimitReader(stR, maxStatus+1))
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return status{}, nil, fmt.Errorf("memhelper: %w", context.Cause(ctx))
	}
	switch {
	case rerr != nil:
		return status{}, nil, &HelperError{Code: CodeInternal, Message: fmt.Sprintf("read the status: %v", rerr)}
	case len(raw) > maxStatus:
		return status{}, nil, &HelperError{Code: CodeInternal, Message: "the status is too large"}
	case len(bytes.TrimSpace(raw)) == 0:
		msg := errNoStatus.Error()
		if fatal := stderr.fatalLine(); fatal != "" {
			msg += ": " + fatal
		}
		if waitErr != nil {
			msg += ": " + waitErr.Error()
		} else if werr != nil {
			msg += ": write the request: " + werr.Error()
		}
		return status{}, nil, &HelperError{Code: CodeInternal, Message: msg}
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return status{}, nil, &HelperError{Code: CodeInternal, Message: "the status does not parse"}
	}
	if st.OK && waitErr != nil {
		return status{}, nil, &HelperError{Code: CodeInternal, Message: "the helper reported success but exited: " + waitErr.Error()}
	}
	if !st.OK && st.Message == "" && waitErr != nil {
		st.Message = waitErr.Error()
	}
	return st, raw, nil
}

// helperStderr selects at most one fatal line from the helper's stderr. It
// retains only the first maxHelperFatalLine bytes of the current line and the
// selected line. Write always consumes the whole input immediately, past the
// cap too, so neither the child nor exec's copy goroutine can block on it.
type helperStderr struct {
	line  [maxHelperFatalLine]byte
	n     int
	fatal string
}

// Write implements io.Writer. It consumes all of p and never blocks or fails.
func (w *helperStderr) Write(p []byte) (int, error) {
	if w.fatal != "" {
		return len(p), nil
	}
	for _, c := range p {
		if c == '\n' {
			w.endLine()
			if w.fatal != "" {
				return len(p), nil
			}
			w.n = 0
			continue
		}
		if w.n < len(w.line) {
			w.line[w.n] = c
			w.n++
		}
	}
	return len(p), nil
}

// fatalLine returns the selected line, including one still open at EOF.
func (w *helperStderr) fatalLine() string {
	w.endLine()
	return w.fatal
}

// endLine selects and sanitizes the current line when it has a fatal prefix.
func (w *helperStderr) endLine() {
	line := w.line[:w.n]
	if w.fatal != "" || !helperFatalPrefix(line) {
		return
	}
	for i, c := range line {
		if c < 0x20 || c > 0x7e {
			line[i] = '?'
		}
	}
	w.fatal = string(line)
}

// helperFatalPrefix admits only runtime-generated Go failures and sanitizer
// errors. A panic is admitted only with the runtime's own "runtime error"
// value: any other panic value could contain request data.
func helperFatalPrefix(line []byte) bool {
	if bytes.HasPrefix(line, []byte("fatal error: ")) ||
		bytes.HasPrefix(line, []byte("runtime: ")) ||
		bytes.HasPrefix(line, []byte("panic: runtime error: ")) {
		return true
	}
	rest, ok := bytes.CutPrefix(line, []byte("=="))
	if !ok {
		return false
	}
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		i++
	}
	return i > 0 && bytes.HasPrefix(rest[i:], []byte("==ERROR: "))
}

func closeFiles(files ...*os.File) {
	for _, f := range files {
		if f != nil {
			// Closing twice only returns os.ErrClosed; nothing to report.
			_ = f.Close()
		}
	}
}
