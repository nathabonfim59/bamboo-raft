package agentrunner

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// vibePromptWriteTimeout bounds the write of a prompt to the process's stdin:
// a prompt over the pipe's 64 KiB waits for a process that is slow to start
// reading.
const vibePromptWriteTimeout = 60 * time.Second

// vibeVersionTimeout bounds `vibe --version`.
const vibeVersionTimeout = 10 * time.Second

// vibeNoiseLines start the lines Vibe prints to its standard error that are
// noise (recorded: the connectors that cannot be loaded, HTTP 401 with a key of
// no account; the keyring note that every run prints). They never fail a turn
// and are left out of an error's detail.
var vibeNoiseLines = []string{
	"Couldn't load your connectors",
	"Reading API keys from the system keyring",
}

// vibeNoise reports whether a line of standard error is noise.
func vibeNoise(line string) bool {
	line = strings.TrimSpace(line)
	return slices.ContainsFunc(vibeNoiseLines, func(n string) bool { return strings.HasPrefix(line, n) })
}

var (
	// errVibeClosed is what Start returns after Close.
	errVibeClosed = errors.New("vibe: the adapter is closed")
	// errVibeTurnEnded is what Steer returns once the turn sent TurnEnded.
	errVibeTurnEnded = errors.New("vibe: the turn has ended")
	// errVibeStopped is the launch of a process refused because the turn was
	// stopped (Close, the context, Interrupt) before it began.
	errVibeStopped = errors.New("vibe: the turn was stopped")
)

// VibeOptions configures the Mistral Vibe adapter.
type VibeOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. vibe is
	// looked for under it, in .local/bin (where uv puts a tool).
	Home string

	// Binary is the path of the vibe executable. Empty looks for vibe on the
	// PATH of the turn's environment, then on the process's PATH, then in
	// <Home>/.local/bin. When set it is the only place looked at.
	Binary string

	// InstallCommand is the install helper; empty is bbraft-agents.
	InstallCommand string

	// PromptFile hands the prompt to vibe in a file (--prompt-file) instead of
	// its standard input. The file is 0600 in a 0700 directory under
	// StateDir and is removed when the turn's process ended. Standard input
	// is the default: recorded on vibe 3.2.4, a bare -p reads the prompt from
	// stdin. The option stays as the switch should a vibe stop doing so.
	PromptFile bool

	// StateDir is the agent server's state directory; empty is
	// <Home>/.bbraft/agents. Only the prompt files go there.
	StateDir string

	// AfterFunc is the clock for the signal escalations; nil is
	// time.AfterFunc. It returns the function that stops the timer.
	AfterFunc func(d time.Duration, f func()) (stop func() bool)
}

// Vibe is the [Harness] for Mistral Vibe (provider "mistral"). It runs one
// process per turn,
//
//	vibe -p --output streaming --auto-approve --trust \
//	    (--session-id UUID | --resume ID) [--model M --thinking L]
//
// in its own process group, with the prompt on its standard input (never in
// the command line), and maps its NDJSON entries to the turn's happenings.
// The first turn of a conversation starts the session under a UUIDv7 the
// adapter makes and reports; the next turns resume it. A resume that fails
// before vibe did anything starts one new session, once, and reports it.
//
// Vibe has no mid-turn primitive: [Vibe.NativeSteer] is false, and the core
// interrupts the turn and continues the session.
type Vibe struct {
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	promptFile bool
	stateDir   string
	after      func(d time.Duration, f func()) (stop func() bool)

	// promptTimeout bounds the write of a prompt to the process's stdin.
	promptTimeout time.Duration

	mu     sync.Mutex
	closed bool
	live   map[*vibeTurn]struct{}

	verMu  sync.Mutex
	verKey string
	verVal string

	// beforeLaunch, when set (tests only), runs at the start of every launch
	// of a turn's process.
	beforeLaunch func()
}

// NewVibe returns the Mistral Vibe adapter.
func NewVibe(opts VibeOptions) *Vibe {
	v := &Vibe{
		log:        opts.Log,
		home:       opts.Home,
		binary:     opts.Binary,
		promptFile: opts.PromptFile,
		stateDir:   opts.StateDir,
		after:      opts.AfterFunc,
		live:       make(map[*vibeTurn]struct{}),

		promptTimeout: vibePromptWriteTimeout,
	}
	v.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	if v.log == nil {
		v.log = slog.New(slog.DiscardHandler)
	}
	if v.home == "" {
		v.home, _ = os.UserHomeDir()
	}
	if v.stateDir == "" && v.home != "" {
		v.stateDir = filepath.Join(v.home, ".bbraft", "agents")
	}
	if v.after == nil {
		v.after = claudeAfter
	}
	// Prompt files a crash left behind: no turn is running yet.
	if v.stateDir != "" {
		os.RemoveAll(filepath.Join(v.stateDir, "vibe-prompts"))
	}
	return v
}

// Provider is the canonical name of the harness.
func (v *Vibe) Provider() agentwire.Provider { return agentwire.ProviderMistral }

// NativeSteer is false: see [Vibe].
func (v *Vibe) NativeSteer() bool { return false }

// Detect looks for the vibe binary and its version. LocalLogin is always
// false: where vibe keeps a login is not recorded (TODO(M0b)). The runner ORs in
// what its config and the environment say (localconfig.go).
func (v *Vibe) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: agentwire.ProviderMistral}
	bin, err := v.find(nil)
	if err != nil {
		return st
	}
	st.Installed = true
	st.Version = v.version(ctx, bin)
	return st
}

// find returns the vibe executable: see [VibeOptions].Binary.
func (v *Vibe) find(env []string) (string, error) {
	if v.binary != "" {
		if claudeExecutable(v.binary) {
			return v.binary, nil
		}
		return "", fs.ErrNotExist
	}
	for _, list := range []string{claudePathOf(env), os.Getenv("PATH")} {
		for _, dir := range filepath.SplitList(list) {
			if !filepath.IsAbs(dir) {
				continue
			}
			if p := filepath.Join(dir, "vibe"); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if v.home != "" {
		if p := filepath.Join(v.home, ".local", "bin", "vibe"); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// version runs `vibe --version`, caching the answer per file. The output is
// read like OpenCode's: its first word that starts with a digit.
//
// TODO(M0b): the exact output of `vibe --version` is not recorded.
func (v *Vibe) version(ctx context.Context, bin string) string {
	fi, err := os.Stat(bin)
	if err != nil {
		return ""
	}
	key := fmt.Sprintf("%s|%d|%d", bin, fi.ModTime().UnixNano(), fi.Size())
	v.verMu.Lock()
	if v.verKey == key {
		val := v.verVal
		v.verMu.Unlock()
		return val
	}
	v.verMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, vibeVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = vibeEnv(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	val := openCodeVersion(string(out))
	if val != "" {
		v.verMu.Lock()
		v.verKey, v.verVal = key, val
		v.verMu.Unlock()
	}
	return val
}

// Install runs `bbraft-agents install mistral` and streams what it prints to
// out. The helper puts vibe into the user's home, so snapshots keep it.
func (v *Vibe) Install(ctx context.Context, out io.Writer) error {
	helper, err := exec.LookPath(v.installCmd)
	if err != nil {
		return errors.New("vibe: the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", agentwire.ProviderMistral.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("vibe: the install was stopped: %w", ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("vibe: the install failed with exit status %d", ee.ExitCode())
		}
		return errors.New("vibe: the install could not run")
	}
	if !v.Detect(ctx).Installed {
		return errors.New("vibe: the install ended but vibe is not found")
	}
	return nil
}

// Close ends every running turn's process and waits for them to exit, at most
// claudeKillWait plus a second. The adapter takes no turn after. It
// implements [io.Closer], which the agent server calls when it stops.
func (v *Vibe) Close() error {
	turns := v.shutdown()
	limit := time.After(claudeKillWait + time.Second)
	for _, t := range turns {
		select {
		case <-t.finished:
		case <-limit:
			return nil
		}
	}
	return nil
}

// shutdown refuses new turns and stops the running ones; it returns them.
func (v *Vibe) shutdown() []*vibeTurn {
	v.mu.Lock()
	v.closed = true
	turns := slices.Collect(maps.Keys(v.live))
	v.mu.Unlock()
	for _, t := range turns {
		t.cancel()
	}
	return turns
}

// vibeArgs is the command line of a turn's process. The prompt is not in it:
// it is on the standard input, or in the file at promptPath.
//
// The model and the thinking level apply to a new session only (vibe's own
// words), so a resumed session gets neither.
func vibeArgs(promptPath, session string, resume bool, spec TurnSpec) []string {
	args := []string{"-p"}
	if promptPath != "" {
		args = []string{"--prompt-file", promptPath}
	}
	args = append(args, "--output", "streaming", "--auto-approve", "--trust")
	if resume {
		return append(args, "--resume", session)
	}
	args = append(args, "--session-id", session)
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	if spec.ReasoningEffort != "" {
		// TODO(M0b): the levels vibe accepts are in its help (off, low, medium,
		// high, xhigh, max, or a model's own); the mapping from our efforts is
		// not recorded, so the word goes as it is.
		args = append(args, "--thinking", spec.ReasoningEffort)
	}
	return args
}

// vibeEnv is the environment of a process: the turn's. Nothing is added: no
// variable that turns off updates or telemetry is evidenced in the M0
// recordings. TODO(M0b): find them, and the way to give a per-run base URL
// without touching ~/.vibe/config.toml ([[providers]] api_base is how M0 set
// it); until then the user's own file is used untouched and never written.
func vibeEnv(env []string) []string {
	if env == nil {
		return os.Environ()
	}
	return slices.Clone(env)
}

// vibeExitText says how a process ended, in words.
func vibeExitText(err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the vibe process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the vibe process exited with status %d", ps.ExitCode())
	}
	if err != nil {
		return "the vibe process ended unexpectedly"
	}
	return "the vibe process exited"
}

// vibeStartError says in words why a process did not start.
func vibeStartError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("vibe: could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("vibe: could not start the process: permission denied")
	default:
		return errors.New("vibe: could not start the process")
	}
}

// Start begins a turn: it starts the process and hands it the prompt. It
// returns without waiting for the turn to end.
func (v *Vibe) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) {
		return nil, errors.New("vibe: the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New("vibe: the model name is not valid")
	}
	if !claudeArgOK(spec.ReasoningEffort) {
		return nil, errors.New("vibe: the reasoning effort is not valid")
	}
	bin, err := v.find(spec.Env)
	if err != nil {
		return nil, errors.New("vibe: vibe is not installed")
	}

	t := &vibeTurn{
		v:        v,
		conv:     spec.ConversationID,
		bin:      bin,
		spec:     spec,
		prompt:   strings.ToValidUTF8(spec.Prompt, "\uFFFD"),
		session:  spec.SessionID,
		secrets:  slices.Concat(claudeSecrets(spec.Env), specTextSecrets(spec)),
		ch:       make(chan Happening, 256),
		finished: make(chan struct{}),
		doneIDs:  make(map[string]bool),
		calls:    make(map[string]bool),
		results:  make(map[string]bool),
	}
	resume := spec.SessionID != ""
	if !resume {
		// The id is ours: vibe starts the session under it, and the core keeps
		// it for the next turns.
		t.session = uuid.NewV7().String()
		t.announce = true
	}

	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil, errVibeClosed
	}
	v.live[t] = struct{}{}
	v.mu.Unlock()

	p, err := t.launch(resume)
	if err != nil {
		v.forget(t)
		close(t.finished)
		if errors.Is(err, errVibeStopped) {
			return nil, errVibeClosed
		}
		return nil, err
	}
	v.log.Debug("vibe: process started", "conversation", t.conv, "pid", p.pid, "resume", resume)

	t.mu.Lock()
	t.stopCtx = context.AfterFunc(ctx, t.cancel)
	t.mu.Unlock()
	go t.run(p)
	return t, nil
}

// forget takes a turn out of the live set.
func (v *Vibe) forget(t *vibeTurn) {
	v.mu.Lock()
	delete(v.live, t)
	v.mu.Unlock()
}

// writePromptFile writes the prompt to a 0600 file in a new 0700 directory
// under the state directory. The caller removes the directory.
func (v *Vibe) writePromptFile(prompt string) (dir, path string, err error) {
	if v.stateDir == "" {
		return "", "", errors.New("no state directory")
	}
	base := filepath.Join(v.stateDir, "vibe-prompts")
	if err := os.MkdirAll(base, 0o700); err != nil {
		return "", "", err
	}
	dir, err = os.MkdirTemp(base, "turn-")
	if err != nil {
		return "", "", err
	}
	path = filepath.Join(dir, "prompt.txt")
	if err := os.WriteFile(path, []byte(prompt), 0o600); err != nil {
		os.RemoveAll(dir)
		return "", "", err
	}
	return dir, path, nil
}

// vibeProc is one process of a turn. A turn has one, or two when a resume
// failed and a new session was started. Its fields below mu are guarded by
// the turn's mutex.
type vibeProc struct {
	t      *vibeTurn
	resume bool
	cmd    *exec.Cmd
	pid    int
	exited atomic.Bool
	stdin  *os.File // nil when the prompt is in a file
	stdout *os.File
	stderr *os.File

	// promptDir is the directory of the prompt file, removed when the
	// process was reaped; empty when the prompt is on stdin.
	promptDir string

	// done is closed once the process was reaped; errDone is closed when its
	// standard error was read to the end.
	done    chan struct{}
	errDone chan struct{}

	reaped       bool
	exit         string
	exitOK       bool
	head         []byte
	promptFailed bool
}

// vibeTurn is a turn of a [Vibe] conversation. Its happenings are made by one
// goroutine at a time (Start's, then the reader's), so they come in the order
// of the process's output.
type vibeTurn struct {
	v      *Vibe
	conv   string
	bin    string
	spec   TurnSpec
	prompt string

	secrets  []string
	ch       chan Happening
	finished chan struct{} // closed after the turn's last happening

	// Touched by the launching and reading goroutine only.
	session    string
	announce   bool   // the session is ours and not yet reported
	model      string // the model the current process runs: empty for a resumed session
	started    bool
	retried    bool
	sawEntry   bool
	complete   bool // the last assistant message was committed
	failure    string
	toolMsg    string // the message of the current group of tools; empty after a text
	toolBase   string
	toolGroups int
	doneIDs    map[string]bool
	calls      map[string]bool
	results    map[string]bool

	mu          sync.Mutex
	cur         *vibeProc
	interrupted bool
	ended       bool
	stopCtx     func() bool
}

// Happenings is the stream of the turn.
func (t *vibeTurn) Happenings() <-chan Happening { return t.ch }

// Steer is not native: it delivers nothing and the core interrupts the turn
// and continues the session with the message. After the turn ended it says so.
func (t *vibeTurn) Steer(context.Context, string, string) error {
	t.mu.Lock()
	ended := t.ended
	t.mu.Unlock()
	if ended {
		return errVibeTurnEnded
	}
	return ErrSteerUnsupported
}

// proc is the turn's current process.
func (t *vibeTurn) proc() *vibeProc {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cur
}

// Interrupt sends SIGTERM to the process (not its group: vibe stops its own
// tools, writes its export and exits with status 3). A process that is still
// there after claudeInterruptWait gets SIGTERM to its group, then SIGKILL.
func (t *vibeTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.interrupted || t.ended {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	t.mu.Unlock()
	t.signalLeader(syscall.SIGTERM)
	// Not stopped when the turn ends: the escalation goes on to the group
	// after the leader exited, for what it left behind.
	//
	// Recorded on vibe 3.2.4: on SIGTERM it exits with status 3 within a
	// second and ends the tool it runs itself, although that ran in another
	// group and session; the group escalation is for what stays behind.
	t.v.after(claudeInterruptWait, t.terminate)
	return nil
}

// cancel ends the turn when the context of Start ends, or at Close.
func (t *vibeTurn) cancel() {
	t.mu.Lock()
	t.interrupted = true
	t.mu.Unlock()
	t.terminate()
}

// terminate ends the current process's group: SIGTERM and, claudeKillWait
// later, SIGKILL; also once the leader exited, for the tools it left behind.
func (t *vibeTurn) terminate() {
	if p := t.proc(); p != nil {
		t.terminateGroup(p.pid)
	}
}

// terminateGroup sends SIGTERM to the group of pid and SIGKILL after
// claudeKillWait. The kill is not stopped when the turn ends: it is for what
// outlives it.
func (t *vibeTurn) terminateGroup(pid int) {
	syscall.Kill(-pid, syscall.SIGTERM)
	t.v.after(claudeKillWait, func() { syscall.Kill(-pid, syscall.SIGKILL) })
}

// signalLeader sends sig to the current process itself, unless it was reaped.
func (t *vibeTurn) signalLeader(sig syscall.Signal) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if p := t.cur; p != nil && !p.reaped {
		p.cmd.Process.Signal(sig) // pidfd: never a reused pid (see claudeProc.signalLeader)
	}
}

// launch starts the process of an attempt: a resume of the session, or a new
// session under t.session. It refuses when the turn was stopped.
func (t *vibeTurn) launch(resume bool) (*vibeProc, error) {
	v := t.v
	// vibe applies --model to a new session only, and its entries do not name
	// the model (TODO(M0b)): a resumed turn reports none rather than the
	// requested one it did not run with.
	t.model = ""
	if !resume {
		t.model = t.spec.Model
	}
	if h := v.beforeLaunch; h != nil {
		h()
	}
	var promptDir, promptPath string
	if v.promptFile {
		var err error
		if promptDir, promptPath, err = v.writePromptFile(t.prompt); err != nil {
			return nil, errors.New("vibe: could not write the prompt file")
		}
	}
	var open []*os.File
	closeAll := func() {
		for _, f := range open {
			f.Close()
		}
		if promptDir != "" {
			os.RemoveAll(promptDir)
		}
	}
	pipe := func() (r, w *os.File, err error) {
		r, w, err = os.Pipe()
		if err != nil {
			return nil, nil, errors.New("vibe: could not make a pipe")
		}
		open = append(open, r, w)
		return r, w, nil
	}
	var inR, inW *os.File
	if promptPath == "" {
		var err error
		if inR, inW, err = pipe(); err != nil {
			closeAll()
			return nil, err
		}
	}
	outR, outW, err := pipe()
	if err != nil {
		closeAll()
		return nil, err
	}
	errR, errW, err := pipe()
	if err != nil {
		closeAll()
		return nil, err
	}

	cmd := exec.Command(t.bin, vibeArgs(promptPath, t.session, resume, t.spec)...)
	cmd.Dir = t.spec.Cwd
	cmd.Env = vibeEnv(t.spec.Env)
	if inR != nil {
		cmd.Stdin = inR
	}
	cmd.Stdout = outW
	cmd.Stderr = errW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	t.mu.Lock()
	if t.interrupted {
		t.mu.Unlock()
		closeAll()
		return nil, errVibeStopped
	}
	err = cmd.Start()
	var p *vibeProc
	if err == nil {
		p = &vibeProc{
			t:         t,
			resume:    resume,
			cmd:       cmd,
			pid:       cmd.Process.Pid,
			stdin:     inW,
			stdout:    outR,
			stderr:    errR,
			promptDir: promptDir,
			done:      make(chan struct{}),
			errDone:   make(chan struct{}),
		}
		t.cur = p
	}
	t.mu.Unlock()

	// The child's ends are closed here whatever happened.
	for _, f := range []*os.File{inR, outW, errW} {
		if f != nil {
			f.Close()
		}
	}
	if err != nil {
		for _, f := range []*os.File{inW, outR, errR} {
			if f != nil {
				f.Close()
			}
		}
		if promptDir != "" {
			os.RemoveAll(promptDir)
		}
		return nil, vibeStartError(err)
	}
	go p.reap()
	go p.readStderr()
	if inW != nil {
		go p.writePrompt(t.prompt)
	}
	return p, nil
}

// reap waits for the process to exit and records how it ended.
func (p *vibeProc) reap() {
	err := p.cmd.Wait()
	t := p.t
	t.mu.Lock()
	p.reaped = true
	ps := p.cmd.ProcessState
	p.exit = vibeExitText(err, ps)
	p.exitOK = err == nil && ps != nil && ps.ExitCode() == 0
	signalled := t.interrupted
	t.mu.Unlock()
	if !signalled {
		// It ended by itself. What it started may live on, holding the
		// workspace and the output pipe (a descendant that keeps writing
		// would keep the turn open); a stopped process was signalled already.
		t.terminateGroup(p.pid)
	}
	if p.stdin != nil {
		p.stdin.Close()
	}
	if p.promptDir != "" {
		os.RemoveAll(p.promptDir)
	}
	// A descendant that outlives the process may hold the pipes: what is in
	// them is read to its end, and a read that gets nothing for
	// claudeDrainWait after the exit stops the reading (see exitReader).
	p.exited.Store(true)
	dl := time.Now().Add(claudeDrainWait)
	p.stdout.SetReadDeadline(dl)
	p.stderr.SetReadDeadline(dl)
	close(p.done)
}

// readStderr keeps the start of the process's standard error.
func (p *vibeProc) readStderr() {
	defer close(p.errDone)
	defer p.stderr.Close()
	buf := make([]byte, 1024)
	for {
		n, err := exitReader{p.stderr, &p.exited}.Read(buf)
		p.t.mu.Lock()
		if room := claudeStderrHead - len(p.head); room > 0 {
			p.head = append(p.head, buf[:min(n, room)]...)
		}
		p.t.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// writePrompt writes the prompt to the process's standard input and closes it.
// A process that died takes no prompt: its end tells so.
func (p *vibeProc) writePrompt(prompt string) {
	defer p.stdin.Close()
	p.stdin.SetWriteDeadline(time.Now().Add(p.t.v.promptTimeout))
	if _, err := p.stdin.WriteString(prompt); err == nil {
		return
	}
	// A process that is gone takes no prompt, and its exit says so. One that
	// is still there with a cut prompt must not run it: it is ended.
	select {
	case <-p.done:
		return
	case <-time.After(time.Second):
	}
	p.t.mu.Lock()
	p.promptFailed = true
	p.t.mu.Unlock()
	p.t.terminateGroup(p.pid)
}

// run reads the process's output until it ends and then ends the turn; a
// resume that failed before vibe did anything gets one new session.
func (t *vibeTurn) run(p *vibeProc) {
	for {
		t.read(p)
		if !t.shouldRetry(p) {
			break
		}
		np, err := t.retry()
		if err != nil {
			break
		}
		p = np
	}
	e := t.end(p)
	t.begin() // a turn that never began still gets its start
	t.finish(e)
}

// read reads the output of a process to its end and waits for the process
// (reap ends what it left behind when it ended by itself).
func (t *vibeTurn) read(p *vibeProc) {
	br := bufio.NewReaderSize(exitReader{p.stdout, &p.exited}, 64<<10)
	for {
		// A line over 64 MiB is read and dropped.
		line, err := claudeReadLine(br, claudeMaxLine)
		if len(line) > 0 {
			t.handle(line)
		}
		if err != nil {
			break
		}
	}
	p.stdout.Close()
	select {
	case <-p.done:
	case <-time.After(claudeKillWait):
		syscall.Kill(-p.pid, syscall.SIGKILL)
		<-p.done
	}
}

// shouldRetry says whether a resume that failed before vibe wrote any entry
// should start a new session.
func (t *vibeTurn) shouldRetry(p *vibeProc) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	// Any entry means the resume worked: what failed after it is not a missing
	// session, and a new one would drop the history.
	return p.resume && !t.retried && !t.interrupted && !p.exitOK && !p.promptFailed && !t.sawEntry
}

// retry starts the one new session of a turn whose resume failed. Its id is
// reported with the first entry of the new process (see announceSession), not
// before: until vibe wrote something there is no session to continue. Nothing
// was emitted by the failed attempt (it wrote no entry), so the turn's start
// is still to come, with the new session's model.
func (t *vibeTurn) retry() (*vibeProc, error) {
	t.retried = true
	t.session = uuid.NewV7().String()
	t.announce = true
	t.sawEntry = false
	t.failure = ""
	// A new session needs the whole conversation.
	t.prompt = strings.ToValidUTF8(t.spec.freshPrompt(), "\uFFFD")
	t.v.log.Warn("vibe: the session could not be resumed, starting a new one", "conversation", t.conv)
	return t.launch(false)
}

// end decides how the turn ended from how the process did.
func (t *vibeTurn) end(p *vibeProc) TurnEnded {
	t.mu.Lock()
	interrupted := t.interrupted
	exitOK := p.exitOK
	promptFailed := p.promptFailed
	t.mu.Unlock()
	e := TurnEnded{Model: t.model}
	switch {
	case promptFailed:
		e.Status = agentwire.PromptFailed
		e.Error = "the prompt could not be written to the vibe process"
	case exitOK && t.complete && t.failure == "":
		e.Status = agentwire.PromptFinished
	case interrupted:
		// Also vibe's exit status 3, which is what a SIGTERM makes it exit
		// with.
		e.Status = agentwire.PromptInterrupted
	case t.failure != "":
		e.Status = agentwire.PromptFailed
		e.Error = "vibe reported an error: " + t.failure
	default:
		e.Status = agentwire.PromptFailed
		e.Error = t.goneText(p)
	}
	return e
}

// goneText says why the process ended, with the first line of its standard
// error that is not noise when it has one.
func (t *vibeTurn) goneText(p *vibeProc) string {
	select {
	case <-p.errDone:
	case <-time.After(claudeDrainWait + time.Second):
	}
	t.mu.Lock()
	exit := p.exit
	head := string(p.head)
	t.mu.Unlock()
	if exit == "" {
		exit = "the vibe process ended"
	}
	if !t.sawEntry {
		exit += " without output"
	} else if !t.complete {
		exit += " before the turn finished"
	}
	var kept []string
	for line := range strings.SplitSeq(head, "\n") {
		if !vibeNoise(line) {
			kept = append(kept, line)
		}
	}
	if d := claudeDetail(strings.Join(kept, "\n"), t.secrets); d != "" {
		return exit + ": " + d
	}
	return exit
}

// finish sends the end of the turn and closes it.
func (t *vibeTurn) finish(e TurnEnded) {
	t.mu.Lock()
	stop := t.stopCtx
	t.stopCtx = nil
	t.ended = true
	t.mu.Unlock()
	if stop != nil {
		stop()
	}
	t.v.forget(t)
	t.ch <- e
	close(t.ch)
	close(t.finished)
}

// emit sends a happening; the core reads until the end.
func (t *vibeTurn) emit(h Happening) { t.ch <- h }

// begin sends TurnStarted at the first entry of the turn (or at its end, for a
// turn that never had one).
func (t *vibeTurn) begin() {
	if t.started {
		return
	}
	t.started = true
	t.emit(TurnStarted{Model: t.model})
}

// announceSession sends the session id when it is the adapter's own and vibe
// wrote its first entry: only then does the session exist. A turn that ended
// with no entry reports none, so the core knows it has no session and puts the
// original prompt back before a steer.
func (t *vibeTurn) announceSession() {
	if t.announce {
		t.announce = false
		t.emit(SessionLearned{ID: t.session})
	}
}

// learn sends the session id when it is new to the turn: the one vibe says it
// uses, which should be the one the adapter chose.
func (t *vibeTurn) learn(id string) {
	if id == "" || id == t.session {
		return
	}
	if !claudeArgOK(id) {
		// It would go to --resume of the next turn.
		t.v.log.Warn("vibe: ignored a session id that is not valid", "conversation", t.conv)
		return
	}
	t.session = id
	t.announce = false
	t.emit(SessionLearned{ID: id})
}

// vibeEntry is one line of the process's output. What varies stays raw.
type vibeEntry struct {
	ID               string         `json:"id"`
	SessionID        string         `json:"sessionId"`
	TurnID           string         `json:"turnId"`
	GenerationStatus string         `json:"generationStatus"`
	Type             string         `json:"type"`
	Title            string         `json:"title"`
	Role             string         `json:"role"`
	Content          jsontext.Value `json:"content"`
	Outcome          jsontext.Value `json:"outcome"`
	ToolCallID       string         `json:"toolCallId"`
	Detail           vibeDetail     `json:"detail"`
	State            vibeState      `json:"state"`
}

// vibeDetail is the detail of an effect entry: the tool and its input.
type vibeDetail struct {
	ToolName string         `json:"toolName"`
	Input    jsontext.Value `json:"input"`
}

// vibeState is the state of an effect entry.
type vibeState struct {
	Status     string         `json:"status"`
	OutputText string         `json:"outputText"`
	Output     jsontext.Value `json:"output"`
	Error      jsontext.Value `json:"error"`
	Reason     string         `json:"reason"`
}

// handle maps one line of the process's output. Lines that are not entries
// and entries of a type it does not know are ignored.
//
// The entries carry no usage (M0 shows none), so no usage is reported.
func (t *vibeTurn) handle(line []byte) {
	var en vibeEntry
	if err := json.Unmarshal(line, &en, claudeDecode()); err != nil || en.Type == "" {
		t.v.log.Debug("vibe: skipped a line that is not an entry", "conversation", t.conv, "bytes", len(line))
		return
	}
	t.sawEntry = true
	t.begin()
	t.announceSession()
	t.learn(en.SessionID)
	switch en.Type {
	case "message":
		t.message(&en)
	case "effect":
		t.effect(&en)
	}
}

// message maps an assistant message: whole, once complete. A user message is
// skipped: the core has the prompt.
func (t *vibeTurn) message(en *vibeEntry) {
	if en.Role != "assistant" {
		return
	}
	// TODO(M0b): only "completed" is recorded; the other statuses are guesses.
	switch en.GenerationStatus {
	case "", "completed":
	case "failed", "error":
		t.failure = "a message could not be generated"
		return
	default:
		return
	}
	var oc struct {
		Type string `json:"type"`
	}
	if len(en.Outcome) > 0 && en.Outcome.Kind() == '{' {
		json.Unmarshal(en.Outcome, &oc, claudeDecode())
	}
	t.complete = oc.Type == "committed"
	switch {
	case t.complete:
		t.failure = ""
	case oc.Type != "":
		// TODO(M0b): only "committed" is recorded.
		t.failure = "the message ended as " + cleanLabel(oc.Type, 40)
	}

	// An entry may come again, updated in place (first with no outcome, then
	// committed): the outcome above is read every time, the text goes out once.
	id := cmp.Or(en.ID, uuid.NewV7().String())
	if t.doneIDs[id] {
		return
	}
	var text strings.Builder
	for _, b := range claudeBlocks(en.Content) {
		if b.Type == "text" {
			text.WriteString(b.Text)
		}
	}
	if text.Len() == 0 {
		return
	}
	t.doneIDs[id] = true
	t.emit(TextDelta{MessageID: id, Text: text.String()})
	t.emit(MessageDone{MessageID: id, Text: text.String(), Model: cleanLabel(t.model, agentwire.MaxIDLen)})
	// The tools that come after this text are another group, shown after it.
	t.toolMsg = ""
}

// effect maps a tool entry: the call, and its result once it completed or
// failed.
func (t *vibeTurn) effect(en *vibeEntry) {
	call := cmp.Or(en.ToolCallID, en.ID)
	if call == "" {
		return
	}
	if !t.calls[call] {
		t.calls[call] = true
		if t.toolMsg == "" {
			// One message per group of tools between two texts: the turn's id
			// for the first group, with a number after it for the next ones.
			if t.toolBase == "" {
				t.toolBase = cmp.Or(en.TurnID, uuid.NewV7().String())
			}
			t.toolGroups++
			t.toolMsg = t.toolBase
			if t.toolGroups > 1 {
				t.toolMsg = fmt.Sprintf("%s-%d", t.toolBase, t.toolGroups)
			}
		}
		t.emit(ToolCall{
			MessageID: t.toolMsg,
			CallID:    call,
			Name:      cmp.Or(en.Detail.ToolName, en.Title),
			Input:     claudeObject(en.Detail.Input),
		})
	}
	if t.results[call] {
		return
	}
	// Recorded: "completed", and "cancelled" (with a "reason") for the tool
	// SIGTERM stopped. TODO(M0b): the other failure statuses are guesses.
	switch en.State.Status {
	case "completed":
		t.results[call] = true
		t.emit(ToolResult{CallID: call, Content: en.State.content()})
	case "failed", "error", "denied", "rejected", "cancelled", "interrupted":
		t.results[call] = true
		t.emit(ToolResult{CallID: call, Content: cmp.Or(openCodeText1(en.State.Error), en.State.content(), en.State.Reason), IsError: true})
	}
}

// content is the text of a tool's result: outputText, else the "output" field
// of the output object, else the output as text.
func (s *vibeState) content() string {
	if s.OutputText != "" {
		return s.OutputText
	}
	if len(s.Output) > 0 && s.Output.Kind() == '{' {
		var o struct {
			Output string `json:"output"`
		}
		if json.Unmarshal(s.Output, &o, claudeDecode()) == nil {
			return o.Output
		}
		return ""
	}
	return openCodeText1(s.Output)
}
