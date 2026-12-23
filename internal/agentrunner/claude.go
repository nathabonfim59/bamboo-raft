package agentrunner

import (
	"bufio"
	"cmp"
	"context"
	"encoding/base64"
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
	"syscall"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// claudeIdleTimeout is how long the process of a conversation lives on after
// its turn ended.
const claudeIdleTimeout = 10 * time.Minute

// claudeInterruptWait is how long a process gets, after SIGINT, to end the
// turn with a result; then it gets SIGTERM.
const claudeInterruptWait = 10 * time.Second

// claudeKillWait is how long a process gets, after SIGTERM, to exit; then it
// gets SIGKILL.
const claudeKillWait = 5 * time.Second

// claudePromptWriteTimeout bounds the write of a prompt to the process's
// stdin: a prompt over the pipe's 64 KiB waits for a process that is slow to
// start reading. A steer is bounded by steerTimeout.
const claudePromptWriteTimeout = 60 * time.Second

// claudeStartProbe is how long Start waits, for a process that resumes a
// session, for its first output or its exit: a resume that fails makes claude
// exit at once.
const claudeStartProbe = 3 * time.Second

// claudeResumeNotice is the first message of a turn that could not resume its
// session and started a new one.
const claudeResumeNotice = "The earlier Claude session could not be resumed, so this turn started a new session."

// claudeDrainWait is how long the output of a process that exited is read
// on: a descendant that outlives it may hold the pipe open.
const claudeDrainWait = 2 * time.Second

// claudeVersionTimeout bounds `claude --version`.
const claudeVersionTimeout = 10 * time.Second

// claudeMaxLine is the longest line of output the adapter reads; a longer
// one is skipped.
const claudeMaxLine = 64 << 20

// claudeStderrHead is how much of a process's standard error is kept, for the
// first line of it in the error of a process that died.
const claudeStderrHead = 4 << 10

// claudeDetailMax cuts the detail added to an error message.
const claudeDetailMax = 160

// claudeRedacted replaces secret or prompt text found in an error detail.
const claudeRedacted = "[redacted]"

// errClaudeTurnOver is what Steer of a turn that ended returns.
var errClaudeTurnOver = errors.New("claude: the turn is over")

// errClaudeRetired is what begin returns for a process that was retired (idle
// timeout, taint, unacted steers, Close) before the turn took it: Start then
// starts a new one.
var errClaudeRetired = errors.New("claude: the process was retired before the turn")

// errClaudeClosed is what Start returns after Close.
var errClaudeClosed = errors.New("claude: the adapter is closed")

// ClaudeOptions configures the Claude Code adapter.
type ClaudeOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. The
	// local login is looked for under it, and so is claude, in .local/bin.
	Home string

	// Binary is the path of the claude executable. Empty looks for claude
	// on the PATH of the turn's environment, then on the process's PATH,
	// then in <Home>/.local/bin. When set it is the only place looked at.
	Binary string

	// InstallCommand is the install helper; empty is bbraft-agents.
	InstallCommand string

	// IdleTimeout is how long a conversation's process lives on after its
	// turn; zero is 10 minutes.
	IdleTimeout time.Duration

	// AfterFunc is the clock for every timer of the adapter (the idle time
	// and the signal escalations); nil is time.AfterFunc. It returns the
	// function that stops the timer.
	AfterFunc func(d time.Duration, f func()) (stop func() bool)
}

// Claude is the [Harness] for Claude Code. It runs one long-lived
//
//	claude -p --input-format stream-json --output-format stream-json ...
//
// process per conversation, in its own process group, and talks to it in
// NDJSON: a prompt is a user line on its stdin, a steer is one more user line
// while the turn runs, and its stdout is mapped to the turn's happenings.
//
// The process lives on between the turns of a conversation (the same
// working directory, model, session and environment) and ends when the
// conversation was idle for IdleTimeout, when Close is called, when its
// turn's context is cancelled, or when it dies. The next turn then starts a
// new process that resumes the native session.
//
// A steer counts as consumed once Claude echoes it back (every stdin line
// carries a uuid, and --replay-user-messages makes Claude re-emit it when it
// takes the line) or a message starts after it was written. A turn that ends
// with steers not consumed lists them in [TurnEnded].Unacted, and the process
// is ended, because Claude would otherwise run the queued line as a turn of
// its own that nobody reads.
type Claude struct {
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	idle       time.Duration
	after      func(d time.Duration, f func()) (stop func() bool)

	mu     sync.Mutex
	closed bool
	procs  map[string]*claudeProc

	verMu  sync.Mutex
	verKey string
	verVal string

	// beforeBegin, when set (tests only), runs once between choosing the
	// process of a turn and handing it the prompt.
	beforeBegin func()
}

// NewClaude returns the Claude Code adapter.
func NewClaude(opts ClaudeOptions) *Claude {
	c := &Claude{
		log:    opts.Log,
		home:   opts.Home,
		binary: opts.Binary,
		after:  opts.AfterFunc,
		procs:  make(map[string]*claudeProc),
	}
	c.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	c.idle = cmp.Or(opts.IdleTimeout, claudeIdleTimeout)
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	if c.home == "" {
		c.home, _ = os.UserHomeDir()
	}
	if c.after == nil {
		c.after = claudeAfter
	}
	return c
}

// claudeAfter is the clock of an adapter without one.
func claudeAfter(d time.Duration, f func()) func() bool {
	return time.AfterFunc(d, f).Stop
}

// Provider is the canonical name of the harness.
func (c *Claude) Provider() agentwire.Provider { return agentwire.ProviderClaude }

// NativeSteer is true: a steer is a user line on the running process's stdin.
func (c *Claude) NativeSteer() bool { return true }

// Detect looks for the claude binary and its version, and for a local login
// (the credentials file exists; its content is never read).
func (c *Claude) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: agentwire.ProviderClaude}
	if c.home != "" {
		fi, err := os.Stat(filepath.Join(c.home, ".claude", ".credentials.json"))
		st.LocalLogin = err == nil && fi.Mode().IsRegular()
	}
	bin, err := c.find(nil)
	if err != nil {
		return st
	}
	st.Installed = true
	st.Version = c.version(ctx, bin)
	return st
}

// find returns the claude executable: see [ClaudeOptions].Binary.
func (c *Claude) find(env []string) (string, error) {
	if c.binary != "" {
		if claudeExecutable(c.binary) {
			return c.binary, nil
		}
		return "", fs.ErrNotExist
	}
	for _, list := range []string{claudePathOf(env), os.Getenv("PATH")} {
		for _, dir := range filepath.SplitList(list) {
			if !filepath.IsAbs(dir) {
				continue
			}
			if p := filepath.Join(dir, "claude"); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if c.home != "" {
		if p := filepath.Join(c.home, ".local", "bin", "claude"); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// claudePathOf is the PATH of an environment list; empty when it has none.
func claudePathOf(env []string) string {
	for _, kv := range slices.Backward(env) {
		if v, ok := strings.CutPrefix(kv, "PATH="); ok {
			return v
		}
	}
	return ""
}

// claudeExecutable reports whether path is a regular executable file.
func claudeExecutable(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.Mode().IsRegular() && fi.Mode().Perm()&0o111 != 0
}

// version runs `claude --version`, caching the answer per file.
func (c *Claude) version(ctx context.Context, bin string) string {
	fi, err := os.Stat(bin)
	if err != nil {
		return ""
	}
	key := fmt.Sprintf("%s|%d|%d", bin, fi.ModTime().UnixNano(), fi.Size())
	c.verMu.Lock()
	if c.verKey == key {
		v := c.verVal
		c.verMu.Unlock()
		return v
	}
	c.verMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, claudeVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = claudeEnv(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	var v string
	for _, f := range strings.Fields(string(out)) {
		if f[0] >= '0' && f[0] <= '9' {
			v = cleanLabel(f, 64)
			break
		}
	}
	if v != "" {
		c.verMu.Lock()
		c.verKey, c.verVal = key, v
		c.verMu.Unlock()
	}
	return v
}

// Install runs `bbraft-agents install claude` and streams what it prints to
// out. The helper puts claude into the user's home, so snapshots keep it.
func (c *Claude) Install(ctx context.Context, out io.Writer) error {
	helper, err := exec.LookPath(c.installCmd)
	if err != nil {
		return errors.New("claude: the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", agentwire.ProviderClaude.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("claude: the install was stopped: %w", ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("claude: the install failed with exit status %d", ee.ExitCode())
		}
		return errors.New("claude: the install could not run")
	}
	if !c.Detect(ctx).Installed {
		return errors.New("claude: the install ended but claude is not found")
	}
	return nil
}

// Close ends every process of the adapter and waits for them to exit, at
// most claudeKillWait plus a second (SIGTERM, then SIGKILL). The adapter
// takes no turn after. It implements [io.Closer], which the agent server
// calls when it stops.
func (c *Claude) Close() error {
	c.mu.Lock()
	c.closed = true
	procs := slices.Collect(maps.Values(c.procs))
	c.mu.Unlock()
	for _, p := range procs {
		p.terminate()
	}
	limit := time.After(claudeKillWait + time.Second)
	for _, p := range procs {
		select {
		case <-p.done:
		case <-limit:
			return nil
		}
	}
	return nil
}

// forget drops p from the conversation table.
func (c *Claude) forget(p *claudeProc) {
	c.mu.Lock()
	if c.procs[p.conv] == p {
		delete(c.procs, p.conv)
	}
	c.mu.Unlock()
}

// Start begins a turn: it hands the prompt to the conversation's process,
// starting one (resuming the session) when there is none that fits.
func (c *Claude) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) {
		return nil, errors.New("claude: the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New("claude: the model name is not valid")
	}
	bin, err := c.find(spec.Env)
	if err != nil {
		return nil, errors.New("claude: claude is not installed")
	}
	p, err := c.process(ctx, spec, bin)
	if err != nil {
		return nil, err
	}
	if h := c.beforeBegin; h != nil {
		c.beforeBegin = nil
		h()
	}
	var t *claudeTurn
	for attempt := 0; ; attempt++ {
		t, err = p.begin(ctx, spec, "")
		if spec.SessionID != "" && p.resumed {
			// A resume that fails shows as a process that ends without a
			// word, whether the prompt was delivered to it or not.
			if t2, err2 := c.retryWithoutResume(ctx, p, spec, bin); t2 != nil || err2 != nil {
				return t2, err2
			}
		}
		if !errors.Is(err, errClaudeRetired) || attempt > 0 {
			break
		}
		// The process was retired (it was idle too long, for one) between
		// being chosen and taking the prompt: use a new one.
		if p, err = c.process(ctx, spec, bin); err != nil {
			return nil, err
		}
	}
	if err != nil {
		return nil, err
	}
	return t, nil
}

// retryWithoutResume handles a process that was started with --resume and
// exits before printing anything (the session expired, or belongs to another
// directory): the turn goes to a new process without --resume, and its first
// message says so. It returns nil, nil when the process did not fail that way.
func (c *Claude) retryWithoutResume(ctx context.Context, p *claudeProc, spec TurnSpec, bin string) (Turn, error) {
	select {
	case <-p.first:
	case <-time.After(claudeStartProbe):
	case <-ctx.Done():
	}
	if !p.silentExit() || ctx.Err() != nil {
		return nil, nil
	}
	c.log.Debug("claude: the session could not be resumed, starting a new one", "conversation", spec.ConversationID)
	spec.SessionID, spec.Prompt = "", spec.freshPrompt()
	np, err := c.process(ctx, spec, bin)
	if err != nil {
		return nil, err
	}
	t, err := np.begin(ctx, spec, claudeResumeNotice)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// claudeArgOK reports whether s can be the value of a flag: not a flag
// itself and without control characters.
func claudeArgOK(s string) bool {
	if strings.HasPrefix(s, "-") {
		return false
	}
	return !strings.ContainsFunc(s, func(r rune) bool { return r < ' ' || r == 0x7f })
}

// process returns the conversation's live process when it fits the turn,
// else ends it and starts a new one.
func (c *Claude) process(ctx context.Context, spec TurnSpec, bin string) (*claudeProc, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errClaudeClosed
	}
	old := c.procs[spec.ConversationID]
	c.mu.Unlock()
	if old != nil {
		if old.reusable(spec) {
			return old, nil
		}
		old.terminate()
		select {
		case <-old.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(claudeKillWait + 10*time.Second):
			return nil, errors.New("claude: the previous process did not exit")
		}
		c.forget(old)
	}
	p, err := c.spawn(spec, bin)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		p.terminate()
		return nil, errClaudeClosed
	}
	c.procs[spec.ConversationID] = p
	c.mu.Unlock()
	return p, nil
}

// claudeArgs is the command line of a conversation's process.
func claudeArgs(spec TurnSpec) []string {
	args := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--include-partial-messages",
		"--replay-user-messages",
		"--permission-mode", "bypassPermissions",
	}
	if spec.SessionID != "" {
		args = append(args, "--resume", spec.SessionID)
	}
	if spec.Model != "" {
		args = append(args, "--model", spec.Model)
	}
	return args
}

// claudeEnv is the environment of a process: the turn's, plus settings
// that keep the pinned version and the traffic to the model's host.
func claudeEnv(env []string) []string {
	var out []string
	if env == nil {
		out = os.Environ()
	} else {
		out = slices.Clone(env)
	}
	for _, kv := range []string{
		"DISABLE_AUTOUPDATER=1",
		"CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1",
	} {
		name, _, _ := strings.Cut(kv, "=")
		if !slices.ContainsFunc(out, func(e string) bool { return strings.HasPrefix(e, name+"=") }) {
			out = append(out, kv)
		}
	}
	return out
}

// claudeSecrets are the values that must not show in an error: the
// environment's (when long enough to be one) and the text of a prompt.
func claudeSecrets(env []string) []string {
	var out []string
	for _, kv := range env {
		if _, v, ok := strings.Cut(kv, "="); ok && len(v) >= 8 {
			out = append(out, v)
		}
	}
	return claudeAddEscaped(out)
}

// claudeAddEscaped adds, for every value that has one, its form inside a
// JSON string (quotes, backslashes and control characters escaped): an error
// that quotes a request shows it that way.
func claudeAddEscaped(vals []string) []string {
	out := slices.Clone(vals)
	for _, v := range vals {
		if b, err := json.Marshal(v); err == nil && len(b) >= 2 {
			if e := string(b[1 : len(b)-1]); e != v {
				out = append(out, e)
			}
		}
	}
	return out
}

// claudeTextSecrets are the pieces of a prompt or message to keep out of an
// error: the whole text and each of its long lines.
func claudeTextSecrets(text string) []string {
	var out []string
	if len(text) >= 8 {
		out = append(out, text)
	}
	for line := range strings.SplitSeq(text, "\n") {
		if line = strings.TrimSpace(line); len(line) >= 8 && line != text {
			out = append(out, line)
		}
	}
	return claudeAddEscaped(out)
}

// specTextSecrets are the secrets of a turn's text: its prompt and, when it
// has one, the full handoff a new session would get (TurnSpec.FreshPrompt),
// so that no error shows a line of either.
func specTextSecrets(spec TurnSpec) []string {
	out := claudeTextSecrets(spec.Prompt)
	if spec.FreshPrompt != "" && spec.FreshPrompt != spec.Prompt {
		out = append(out, claudeTextSecrets(spec.FreshPrompt)...)
	}
	return out
}

// claudeScrub replaces every secret in s.
func claudeScrub(s string, secrets []string) string {
	for _, v := range secrets {
		s = strings.ReplaceAll(s, v, claudeRedacted)
	}
	return s
}

// claudeDetail is the first non-empty line of s with the secrets taken out,
// short and free of control characters.
func claudeDetail(s string, secrets []string) string {
	for line := range strings.SplitSeq(claudeScrub(s, secrets), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			return cleanLabel(line, claudeDetailMax)
		}
	}
	return ""
}

// claudeStartError says in words why a process did not start.
func claudeStartError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("claude: could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("claude: could not start the process: permission denied")
	default:
		return errors.New("claude: could not start the process")
	}
}

// claudeProc is one Claude Code process, the one of a conversation.
type claudeProc struct {
	c    *Claude
	conv string
	cwd  string

	// model is the --model the process was started with, envKey the sorted
	// environment: a turn that differs in either gets a new process.
	model   string
	envKey  []string
	secrets []string

	cmd    *exec.Cmd
	pid    int
	stdin  *os.File
	stdout *os.File
	stderr *os.File

	// done is closed once the process was reaped; exit then says how it
	// ended, and head holds the start of its standard error.
	done chan struct{}
	exit string

	// errDone is closed when the standard error was read to its end.
	errDone chan struct{}

	// resumed is set when the process was started with --resume. first is
	// closed at its first event, or when its output ended without one.
	resumed   bool
	first     chan struct{}
	firstOnce sync.Once

	// wmu serializes writes to stdin with the end of a turn (the result's
	// handling), so a steer is either written before the turn ends, and
	// listed if it was not consumed, or refused.
	wmu sync.Mutex

	mu       sync.Mutex
	cur      *claudeTurn
	session  string
	resolved string
	reaped   bool
	retired  bool
	idleGen  int
	idleStop func() bool
	head     []byte
	sawEvent bool
	silent   bool
}

// spawn starts a process for the turn's conversation.
func (c *Claude) spawn(spec TurnSpec, bin string) (*claudeProc, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, errors.New("claude: could not make a pipe")
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, errors.New("claude: could not make a pipe")
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, errors.New("claude: could not make a pipe")
	}
	env := claudeEnv(spec.Env)
	cmd := exec.Command(bin, claudeArgs(spec)...)
	cmd.Dir = spec.Cwd
	cmd.Env = env
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = cmd.Start()
	inR.Close()
	outW.Close()
	errW.Close()
	if err != nil {
		inW.Close()
		outR.Close()
		errR.Close()
		return nil, claudeStartError(err)
	}
	p := &claudeProc{
		c:       c,
		conv:    spec.ConversationID,
		cwd:     spec.Cwd,
		model:   spec.Model,
		envKey:  slices.Sorted(slices.Values(spec.Env)),
		secrets: claudeSecrets(spec.Env),
		cmd:     cmd,
		pid:     cmd.Process.Pid,
		stdin:   inW,
		stdout:  outR,
		stderr:  errR,
		done:    make(chan struct{}),
		errDone: make(chan struct{}),
		session: spec.SessionID,
		resumed: spec.SessionID != "",
		first:   make(chan struct{}),
	}
	c.log.Debug("claude: process started", "conversation", p.conv, "pid", p.pid, "resume", spec.SessionID != "")
	go p.reap()
	go p.readStderr()
	go p.readLoop()
	return p, nil
}

// reap waits for the process to exit and records how it ended.
func (p *claudeProc) reap() {
	err := p.cmd.Wait()
	p.mu.Lock()
	p.reaped = true
	p.exit = claudeExitText(err, p.cmd.ProcessState)
	p.mu.Unlock()
	p.stdin.Close()
	// A descendant that outlives the process may hold the pipes: read what
	// is there, then stop.
	dl := time.Now().Add(claudeDrainWait)
	p.stdout.SetReadDeadline(dl)
	p.stderr.SetReadDeadline(dl)
	close(p.done)
}

// claudeExitText says how a process ended, in words.
func claudeExitText(err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the claude process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the claude process exited with status %d", ps.ExitCode())
	}
	if err != nil {
		return "the claude process ended unexpectedly"
	}
	return "the claude process exited"
}

// readStderr keeps the start of the process's standard error.
func (p *claudeProc) readStderr() {
	defer close(p.errDone)
	defer p.stderr.Close()
	buf := make([]byte, 1024)
	for {
		n, err := p.stderr.Read(buf)
		p.mu.Lock()
		if room := claudeStderrHead - len(p.head); room > 0 {
			p.head = append(p.head, buf[:min(n, room)]...)
		}
		p.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// signalGroup sends sig to the process's group. It goes on after the leader
// was reaped: the group's other members (tools the process started) are
// still there to be ended, and a group with none answers ESRCH.
func (p *claudeProc) signalGroup(sig syscall.Signal) {
	syscall.Kill(-p.pid, sig)
}

// signalLeader sends sig to the process itself, unless it was reaped.
// Process.Signal goes through the process's pidfd: once Wait reaped it (a
// moment before reaped is set), the signal fails instead of reaching a
// process that reused the pid.
func (p *claudeProc) signalLeader(sig syscall.Signal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.reaped {
		p.cmd.Process.Signal(sig)
	}
}

// terminate retires the process and ends it: SIGTERM to its group, then
// SIGKILL after claudeKillWait, also once the leader exited.
func (p *claudeProc) terminate() {
	p.mu.Lock()
	p.retired = true
	p.stopIdleLocked()
	p.mu.Unlock()
	p.killGroup()
}

// killGroup sends SIGTERM to the process's group and, claudeKillWait later,
// SIGKILL.
func (p *claudeProc) killGroup() {
	p.signalGroup(syscall.SIGTERM)
	p.c.after(claudeKillWait, func() { p.signalGroup(syscall.SIGKILL) })
}

// reusable reports whether the process can take the turn: alive, idle, and
// started for the same session, directory, model and environment.
func (p *claudeProc) reusable(spec TurnSpec) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.reaped && !p.retired && p.cur == nil &&
		p.session == spec.SessionID && p.cwd == spec.Cwd && p.model == spec.Model &&
		slices.Equal(p.envKey, slices.Sorted(slices.Values(spec.Env)))
}

// current is the turn in progress, or nil.
func (p *claudeProc) current() *claudeTurn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur
}

// modelNow is the model Claude reported in its last init.
func (p *claudeProc) modelNow() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.resolved
}

// sessionNow is the native session id the process knows.
func (p *claudeProc) sessionNow() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.session
}

// stopIdleLocked cancels the idle timer; p.mu is held.
func (p *claudeProc) stopIdleLocked() {
	p.idleGen++
	if p.idleStop != nil {
		p.idleStop()
		p.idleStop = nil
	}
}

// startIdleLocked arms the idle timer; p.mu is held.
func (p *claudeProc) startIdleLocked() {
	p.stopIdleLocked()
	gen := p.idleGen
	p.idleStop = p.c.after(p.c.idle, func() { p.idleExpired(gen) })
}

// idleExpired ends the process when it stayed idle since the timer of
// generation gen was armed.
func (p *claudeProc) idleExpired(gen int) {
	// The check and the retirement are one step under the lock: a turn that
	// begins after it finds the process retired, and one that began before
	// it is current.
	p.mu.Lock()
	if gen != p.idleGen || p.cur != nil || p.reaped || p.retired {
		p.mu.Unlock()
		return
	}
	p.retired = true
	p.mu.Unlock()
	p.c.log.Debug("claude: ending an idle process", "conversation", p.conv, "pid", p.pid)
	p.killGroup()
}

// goneText says why the process ended, with the first line of its standard
// error when it has one.
func (p *claudeProc) goneText(extra []string) string {
	select {
	case <-p.errDone:
	case <-time.After(claudeDrainWait + time.Second):
	}
	p.mu.Lock()
	exit := p.exit
	head := string(p.head)
	p.mu.Unlock()
	if exit == "" {
		exit = "the claude process ended"
	}
	if d := claudeDetail(head, append(slices.Clone(p.secrets), extra...)); d != "" {
		return exit + ": " + d
	}
	return exit
}

// write writes one line to the process's stdin within ctx and the bound. The
// caller holds wmu.
func (p *claudeProc) write(ctx context.Context, line []byte, bound time.Duration) error {
	deadline := time.Now().Add(bound)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	p.stdin.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { p.stdin.SetWriteDeadline(time.Unix(1, 0)) })
	n, err := p.stdin.Write(line)
	stop()
	if err == nil {
		return nil
	}
	if n > 0 {
		// Half a line breaks the stream for good.
		p.terminate()
	}
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("claude: the message was not delivered: %w", cerr)
	}
	return errors.New("claude: the message could not be written to the process")
}

// claudeInput is a user line for the process's stdin.
type claudeInput struct {
	Type            string         `json:"type"`
	UUID            string         `json:"uuid"`
	SessionID       string         `json:"session_id"`
	Message         claudeInputMsg `json:"message"`
	ParentToolUseID *string        `json:"parent_tool_use_id"`
}

// claudeInputMsg is the message of a user line.
type claudeInputMsg struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// claudeUserLine builds the user line for text under a uuid, newline
// included.
func claudeUserLine(id, text string) ([]byte, error) {
	b, err := json.Marshal(claudeInput{
		Type: "user",
		UUID: id,
		Message: claudeInputMsg{
			Role:    "user",
			Content: strings.ToValidUTF8(text, "\uFFFD"),
		},
	})
	if err != nil {
		return nil, errors.New("claude: the message cannot be encoded")
	}
	return append(b, '\n'), nil
}

// begin makes the turn of spec and hands its prompt to the process.
func (p *claudeProc) begin(ctx context.Context, spec TurnSpec, notice string) (*claudeTurn, error) {
	t := &claudeTurn{
		p:        p,
		ch:       make(chan Happening, 256),
		reqModel: spec.Model,
		notice:   notice,
		secrets:  slices.Concat(p.secrets, specTextSecrets(spec)),
		texts:    make(map[string][]string),
		calls:    make(map[string]bool),
		results:  make(map[string]bool),
	}
	line, err := claudeUserLine(uuid.NewV7().String(), spec.Prompt)
	if err != nil {
		return nil, err
	}
	p.wmu.Lock()
	defer p.wmu.Unlock()
	p.mu.Lock()
	if p.reaped || p.retired {
		p.mu.Unlock()
		return nil, errClaudeRetired
	}
	p.stopIdleLocked()
	p.cur = t
	p.mu.Unlock()

	stop := context.AfterFunc(ctx, t.cancel)
	t.mu.Lock()
	t.stopCtx = stop
	t.mu.Unlock()

	if err := p.write(ctx, line, claudePromptWriteTimeout); err != nil {
		stop()
		p.mu.Lock()
		p.cur = nil
		p.mu.Unlock()
		p.terminate()
		if ctx.Err() != nil {
			return nil, err
		}
		// Say why, if the process is already gone.
		select {
		case <-p.done:
			return nil, errors.New("claude: the prompt was not delivered: " + p.goneText(t.secrets))
		case <-time.After(time.Second):
		}
		return nil, errors.New("claude: the prompt was not delivered")
	}
	return t, nil
}

// readLoop reads the process's output until it ends, then ends the turn
// that was in progress.
func (p *claudeProc) readLoop() {
	br := bufio.NewReaderSize(p.stdout, 64<<10)
	for {
		line, err := claudeReadLine(br, claudeMaxLine)
		if len(line) > 0 {
			p.handle(line)
		}
		if err != nil {
			break
		}
	}
	p.stdout.Close()
	select {
	case <-p.done:
	case <-time.After(claudeKillWait):
		p.signalGroup(syscall.SIGKILL)
		<-p.done
	}
	p.mu.Lock()
	t := p.cur
	p.retired = true
	p.silent = !p.sawEvent
	p.stopIdleLocked()
	p.mu.Unlock()
	p.c.forget(p)
	if t != nil {
		t.processGone()
	}
	p.firstOnce.Do(func() { close(p.first) })
}

// silentExit reports whether the process ended without printing an event.
func (p *claudeProc) silentExit() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.silent
}

// claudeReadLine reads one line of at most limit bytes. A longer line is read
// and dropped (nil line, nil error).
func claudeReadLine(br *bufio.Reader, limit int) ([]byte, error) {
	var buf []byte
	skipped := false
	for {
		frag, more, err := br.ReadLine()
		if err != nil {
			return nil, err
		}
		switch {
		case skipped:
		case len(buf)+len(frag) > limit:
			skipped = true
			buf = nil
		default:
			buf = append(buf, frag...)
		}
		if !more {
			return buf, nil
		}
	}
}

// claudeDecode are the options for reading the process's output: lenient
// about what Claude Code may emit that the strict JSON rules refuse.
func claudeDecode() json.Options {
	return json.JoinOptions(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
}

// claudeEvent is one line of the process's output, with the fields the
// adapter reads. What varies by event stays raw.
type claudeEvent struct {
	Type        string         `json:"type"`
	Subtype     string         `json:"subtype"`
	SessionID   string         `json:"session_id"`
	Model       string         `json:"model"`
	UUID        string         `json:"uuid"`
	IsReplay    bool           `json:"isReplay"`
	IsError     bool           `json:"is_error"`
	Parent      jsontext.Value `json:"parent_tool_use_id"`
	Event       jsontext.Value `json:"event"`
	Message     jsontext.Value `json:"message"`
	Result      jsontext.Value `json:"result"`
	Errors      jsontext.Value `json:"errors"`
	ModelUsage  jsontext.Value `json:"modelUsage"`
	Error       jsontext.Value `json:"error"`
	ErrorStatus jsontext.Value `json:"error_status"`
	Attempt     jsontext.Value `json:"attempt"`
	RetryDelay  jsontext.Value `json:"retry_delay_ms"`
	Compact     jsontext.Value `json:"compact_metadata"`
	RateLimit   jsontext.Value `json:"rate_limit_info"`
}

// claudeMessage is the message of an assistant or user event.
type claudeMessage struct {
	ID      string         `json:"id"`
	Model   string         `json:"model"`
	Content jsontext.Value `json:"content"`
}

// claudeStream is the event of a stream_event line.
type claudeStream struct {
	Type    string        `json:"type"`
	Message claudeMessage `json:"message"`
	Delta   claudeDelta   `json:"delta"`
}

// claudeDelta is the delta of a content_block_delta.
type claudeDelta struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// claudeBlock is a content block of a message: text, tool_use, tool_result
// or image.
type claudeBlock struct {
	Type      string         `json:"type"`
	Text      string         `json:"text"`
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Input     jsontext.Value `json:"input"`
	ToolUseID string         `json:"tool_use_id"`
	Content   jsontext.Value `json:"content"`
	IsError   bool           `json:"is_error"`
	Source    claudeSource   `json:"source"`
}

// claudeSource is the source of an image block.
type claudeSource struct {
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

// claudeModelUsage is an entry of a result's modelUsage.
type claudeModelUsage struct {
	InputTokens  float64 `json:"inputTokens"`
	OutputTokens float64 `json:"outputTokens"`
}

// claudeUsageData is the data of a UsageLimit made from an api_retry.
type claudeUsageData struct {
	Kind         string `json:"kind,omitzero"`
	Status       int64  `json:"status,omitzero"`
	Attempt      int64  `json:"attempt,omitzero"`
	RetryDelayMS int64  `json:"retryDelayMs,omitzero"`
}

// claudeString is v as a string, or "" when it is none.
func claudeString(v jsontext.Value) string {
	var s string
	if len(v) == 0 || json.Unmarshal(v, &s, claudeDecode()) != nil {
		return ""
	}
	return s
}

// claudeInt is v as an integer, or 0 when it is none.
func claudeInt(v jsontext.Value) int64 {
	var n float64
	if len(v) == 0 || json.Unmarshal(v, &n, claudeDecode()) != nil {
		return 0
	}
	return int64(n)
}

// claudeObject is v when it is a JSON object, else nil.
func claudeObject(v jsontext.Value) jsontext.Value {
	if len(v) > 0 && v.Kind() == '{' {
		return slices.Clone(v)
	}
	return nil
}

// claudeBlocks decodes the content array of a message, skipping blocks that
// do not decode.
func claudeBlocks(v jsontext.Value) []claudeBlock {
	var raw []jsontext.Value
	if len(v) == 0 || json.Unmarshal(v, &raw, claudeDecode()) != nil {
		return nil
	}
	out := make([]claudeBlock, 0, len(raw))
	for _, r := range raw {
		var b claudeBlock
		if json.Unmarshal(r, &b, claudeDecode()) == nil {
			out = append(out, b)
		}
	}
	return out
}

// claudeContent is the text and the images of a message's or tool result's
// content, a string or a list of blocks.
func claudeContent(v jsontext.Value) (string, []Image) {
	if s := claudeString(v); s != "" {
		return s, nil
	}
	var texts []string
	var images []Image
	for _, b := range claudeBlocks(v) {
		switch b.Type {
		case "text":
			texts = append(texts, b.Text)
		case "image":
			if data, err := base64.StdEncoding.DecodeString(b.Source.Data); err == nil && len(data) > 0 {
				images = append(images, Image{MediaType: b.Source.MediaType, Data: data})
			}
		}
	}
	return strings.Join(texts, "\n"), images
}

// claudeUsageModel is the model of a result's modelUsage that did the most
// work.
func claudeUsageModel(v jsontext.Value) string {
	var m map[string]jsontext.Value
	if len(v) == 0 || json.Unmarshal(v, &m, claudeDecode()) != nil {
		return ""
	}
	best, bestN := "", float64(-1)
	for _, name := range slices.Sorted(maps.Keys(m)) {
		var u claudeModelUsage
		json.Unmarshal(m[name], &u, claudeDecode())
		if n := u.InputTokens + u.OutputTokens; n > bestN {
			best, bestN = name, n
		}
	}
	return cleanLabel(best, agentwire.MaxIDLen)
}

// handle maps one line of the process's output.
func (p *claudeProc) handle(line []byte) {
	var ev claudeEvent
	if err := json.Unmarshal(line, &ev, claudeDecode()); err != nil {
		p.c.log.Debug("claude: skipped a line that is not an event", "conversation", p.conv, "bytes", len(line))
		return
	}
	p.mu.Lock()
	p.sawEvent = ev.Type != "" || p.sawEvent
	if ev.Type == "system" && ev.Subtype == "init" {
		if ev.SessionID != "" {
			p.session = ev.SessionID
		}
		if ev.Model != "" {
			p.resolved = ev.Model
		}
	}
	p.mu.Unlock()
	if ev.Type != "" {
		p.firstOnce.Do(func() { close(p.first) })
	}
	t := p.current()
	if t == nil {
		p.betweenTurns(&ev)
		return
	}
	if ev.Type != "user" {
		t.begin(ev.Model)
	}
	switch ev.Type {
	case "system":
		t.system(&ev)
	case "stream_event":
		t.streamEvent(&ev)
	case "assistant":
		t.assistant(&ev)
	case "user":
		t.user(&ev)
	case "rate_limit_event":
		t.rateLimit(&ev)
	case "result":
		t.result(&ev)
	}
}

// betweenTurns handles an event that arrives while no turn is current. One
// that is part of a conversation (a message, a stream event, a tool result, a
// result) is the work of a turn nobody reads, such as a queued line Claude
// took as a turn of its own: it would end the next turn with its result, so
// the process is tainted, retired and never used again. Startup and status
// events (system, rate limits) taint nothing.
//
// TODO(M0, home network): whether benign events of those types trail every
// result in a recording; if they do, the rule needs to know them.
func (p *claudeProc) betweenTurns(ev *claudeEvent) {
	switch ev.Type {
	case "assistant", "stream_event", "user", "result":
	default:
		return
	}
	p.mu.Lock()
	first := !p.retired
	p.mu.Unlock()
	if first {
		p.c.log.Warn("claude: an event came between turns; the process is retired", "conversation", p.conv, "pid", p.pid, "type", ev.Type)
	}
	p.terminate()
}

// claudeSteer is a steer written to the process. It counts as consumed when
// Claude echoed its line back and a message of the main conversation started
// after the echo.
type claudeSteer struct {
	id       string
	uuid     string
	text     string
	echoed   bool
	consumed bool
}

// claudeTurn is a turn of a [Claude] conversation. Its happenings are made
// by the process's reader alone, so they come in the order of its output.
type claudeTurn struct {
	p        *claudeProc
	ch       chan Happening
	reqModel string
	secrets  []string

	// notice, when not empty, is sent as the first message of the turn.
	notice string

	// Touched by the reader only.
	started bool
	learned string
	msgID   string
	lastMsg string
	texts   map[string][]string
	calls   map[string]bool
	results map[string]bool

	// pendingID is the message whose text was not sent yet (with its
	// model): one MessageDone goes out per message, when it is over.
	pendingID    string
	pendingModel string

	mu          sync.Mutex
	ended       bool
	interrupted bool
	steers      []*claudeSteer
	stopCtx     func() bool
	timers      []func() bool
}

// Happenings is the stream of the turn.
func (t *claudeTurn) Happenings() <-chan Happening { return t.ch }

// Steer writes the message as one more user line while the turn runs.
func (t *claudeTurn) Steer(ctx context.Context, id, message string) error {
	p := t.p
	p.wmu.Lock()
	defer p.wmu.Unlock()
	rec := &claudeSteer{id: id, uuid: uuid.NewV7().String(), text: message}
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return errClaudeTurnOver
	}
	t.steers = append(t.steers, rec)
	t.secrets = append(t.secrets, claudeTextSecrets(message)...)
	t.mu.Unlock()
	line, err := claudeUserLine(rec.uuid, message)
	if err == nil {
		err = p.write(ctx, line, steerTimeout)
	}
	if err != nil {
		t.mu.Lock()
		t.steers = slices.DeleteFunc(t.steers, func(s *claudeSteer) bool { return s == rec })
		t.mu.Unlock()
		return err
	}
	return nil
}

// Interrupt sends SIGINT to the process: Claude ends the turn with an error
// result and lives on. A process that has not ended the turn after
// claudeInterruptWait gets SIGTERM, then SIGKILL.
func (t *claudeTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.ended || t.interrupted {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	t.mu.Unlock()
	p := t.p
	// To the process alone: it stops its own tool tree, while a SIGINT to the
	// group would also kill the servers it started for the user.
	p.signalLeader(syscall.SIGINT)
	stop := p.c.after(claudeInterruptWait, func() {
		if !t.isEnded() {
			p.terminate()
		}
	})
	t.mu.Lock()
	if t.ended {
		// The turn ended while the timer was being armed.
		t.mu.Unlock()
		stop()
		return nil
	}
	t.timers = append(t.timers, stop)
	t.mu.Unlock()
	return nil
}

// cancel ends the turn when the context of Start ends.
func (t *claudeTurn) cancel() {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.interrupted = true
	t.mu.Unlock()
	t.p.terminate()
}

// isEnded reports whether the turn's end was decided.
func (t *claudeTurn) isEnded() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ended
}

// emit sends a happening; the core reads until the end.
func (t *claudeTurn) emit(h Happening) { t.ch <- h }

// begin sends TurnStarted at the first event of the turn, then the session.
func (t *claudeTurn) begin(model string) {
	if t.started {
		return
	}
	t.started = true
	t.emit(TurnStarted{Model: cmp.Or(model, t.p.modelNow(), t.reqModel)})
	t.learn(t.p.sessionNow())
	if t.notice != "" {
		t.emit(MessageDone{MessageID: uuid.NewV7().String(), Text: t.notice})
	}
}

// learn sends the session id when it is new to the turn.
func (t *claudeTurn) learn(id string) {
	if id == "" || id == t.learned {
		return
	}
	if !claudeArgOK(id) {
		// It would go to --resume of the next process.
		t.p.c.log.Warn("claude: ignored a session id that is not valid", "conversation", t.p.conv)
		return
	}
	t.learned = id
	t.emit(SessionLearned{ID: id})
}

// newMainMessage notes that message id of the main conversation began: the
// steers whose line Claude echoed before it are in its context, so they were
// acted on. A message of a sub-agent does not count, nor does one that began
// before the echo.
func (t *claudeTurn) newMainMessage(id string) {
	if id == "" || id == t.lastMsg {
		return
	}
	t.flushDone()
	t.lastMsg = id
	t.mu.Lock()
	for _, s := range t.steers {
		if s.echoed {
			s.consumed = true
		}
	}
	t.mu.Unlock()
}

// messageID is the id of the message being streamed.
func (t *claudeTurn) messageID() string {
	if t.msgID == "" {
		t.msgID = uuid.NewV7().String()
	}
	return t.msgID
}

// system maps a system event.
func (t *claudeTurn) system(ev *claudeEvent) {
	switch ev.Subtype {
	case "init":
		t.learn(ev.SessionID)
	case "api_retry":
		kind := claudeString(ev.Error)
		status := claudeInt(ev.ErrorStatus)
		if kind != "rate_limit" && kind != "billing_error" && status != 429 {
			return
		}
		data, err := json.Marshal(claudeUsageData{
			Kind:         cleanLabel(kind, 64),
			Status:       status,
			Attempt:      claudeInt(ev.Attempt),
			RetryDelayMS: claudeInt(ev.RetryDelay),
		})
		if err != nil {
			data = nil
		}
		t.emit(UsageLimit{Data: data})
	case "compact_boundary":
		// TODO(M0): confirm the name and the shape of what Claude Code
		// emits when it compacts; this is what its documentation says.
		t.emit(Compaction{Data: claudeObject(ev.Compact)})
	}
}

// rateLimit maps a rate_limit_event: only a refused request is a limit hit.
func (t *claudeTurn) rateLimit(ev *claudeEvent) {
	// TODO(M0): confirm the shape of rate_limit_event in a recording.
	var info struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(ev.RateLimit, &info, claudeDecode()) != nil || info.Status != "rejected" {
		return
	}
	t.emit(UsageLimit{Data: claudeObject(ev.RateLimit)})
}

// isSub reports whether the event belongs to a sub-agent's conversation.
func (ev *claudeEvent) isSub() bool {
	return len(ev.Parent) > 0 && string(ev.Parent) != "null"
}

// streamEvent maps a stream_event: the start of a message and its text.
func (t *claudeTurn) streamEvent(ev *claudeEvent) {
	if ev.isSub() {
		return
	}
	var se claudeStream
	if json.Unmarshal(ev.Event, &se, claudeDecode()) != nil {
		return
	}
	switch se.Type {
	case "message_start":
		t.msgID = se.Message.ID
		t.newMainMessage(se.Message.ID)
	case "content_block_delta":
		if se.Delta.Type == "text_delta" && se.Delta.Text != "" {
			t.emit(TextDelta{MessageID: t.messageID(), Text: se.Delta.Text})
		}
	}
}

// assistant maps an assistant event. Claude emits a message as one event per
// content block, so the text of a message is kept across its events: a
// MessageDone always carries all of it.
func (t *claudeTurn) assistant(ev *claudeEvent) {
	if ev.isSub() {
		// A sub-agent's work is not the conversation's: its tool calls and
		// text are not events of the response.
		return
	}
	var m claudeMessage
	if json.Unmarshal(ev.Message, &m, claudeDecode()) != nil {
		return
	}
	id := cmp.Or(m.ID, t.msgID, t.messageID())
	t.newMainMessage(id)
	added := false
	for _, b := range claudeBlocks(m.Content) {
		if b.Type == "text" && b.Text != "" && !slices.Contains(t.texts[id], b.Text) {
			t.texts[id] = append(t.texts[id], b.Text)
			added = true
		}
	}
	if added {
		// The core takes one MessageDone per message and drops what follows
		// it, so the text is sent when the message is over: see flushDone.
		t.pendingID = id
		t.pendingModel = cleanLabel(m.Model, agentwire.MaxIDLen)
	}
	for _, b := range claudeBlocks(m.Content) {
		if b.Type != "tool_use" || b.ID == "" || t.calls[b.ID] {
			continue
		}
		t.flushDone()
		t.calls[b.ID] = true
		t.emit(ToolCall{MessageID: id, CallID: b.ID, Name: b.Name, Input: b.Input})
	}
}

// flushDone sends the whole text of the message whose text is pending.
func (t *claudeTurn) flushDone() {
	if t.pendingID == "" {
		return
	}
	id := t.pendingID
	t.pendingID = ""
	t.emit(MessageDone{MessageID: id, Text: strings.Join(t.texts[id], ""), Model: t.pendingModel})
}

// user maps a user event: the results of tool calls, and the echo of the
// lines we wrote.
func (t *claudeTurn) user(ev *claudeEvent) {
	if ev.isSub() {
		return
	}
	var m claudeMessage
	if json.Unmarshal(ev.Message, &m, claudeDecode()) != nil {
		return
	}
	results := false
	for _, b := range claudeBlocks(m.Content) {
		if b.Type != "tool_result" || b.ToolUseID == "" {
			continue
		}
		results = true
		if t.results[b.ToolUseID] {
			continue
		}
		t.results[b.ToolUseID] = true
		text, images := claudeContent(b.Content)
		t.emit(ToolResult{CallID: b.ToolUseID, Content: text, IsError: b.IsError, Images: images})
	}
	if results {
		return
	}
	text, _ := claudeContent(m.Content)
	t.echo(ev.UUID, text)
}

// echo notes that Claude took the user line with this uuid (or, when it
// echoes none, this text): the steer it was is in Claude's hands, and counts
// as consumed once a message starts after it.
func (t *claudeTurn) echo(id, text string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.steers {
		if !s.echoed && (id != "" && s.uuid == id || id == "" && s.text == text) {
			s.echoed = true
			return
		}
	}
}

// result maps the result: the end of the turn.
func (t *claudeTurn) result(ev *claudeEvent) {
	p := t.p
	// Writers are held off while the end is decided, so a steer is either
	// listed below or refused.
	p.wmu.Lock()
	t.mu.Lock()
	t.ended = true
	interrupted := t.interrupted
	unacted := t.unactedLocked()
	t.mu.Unlock()
	p.wmu.Unlock()

	t.flushDone()
	t.learn(ev.SessionID)
	e := TurnEnded{Model: claudeUsageModel(ev.ModelUsage), Unacted: unacted}
	if e.Model == "" {
		e.Model = p.modelNow()
	}
	switch {
	case !ev.IsError && (ev.Subtype == "success" || ev.Subtype == ""):
		e.Status = agentwire.PromptFinished
	case interrupted:
		e.Status = agentwire.PromptInterrupted
	default:
		e.Status = agentwire.PromptFailed
		e.Error = t.failure(ev)
	}
	if len(unacted) > 0 {
		// Claude may hold those lines as turns of its own: the process is
		// retired and the continuation resumes the session in a new one.
		// TODO(M0, home network): whether such a queued line already ran
		// (side effects) before the SIGTERM lands.
		p.terminate()
	}
	t.finish(e)
}

// unactedLocked lists the steers not consumed; t.mu is held.
func (t *claudeTurn) unactedLocked() []string {
	var out []string
	for _, s := range t.steers {
		if !s.consumed {
			out = append(out, s.id)
		}
	}
	return out
}

// failure is the one-line error of a result that is an error.
func (t *claudeTurn) failure(ev *claudeEvent) string {
	var msg string
	switch ev.Subtype {
	case "error_max_turns":
		msg = "claude stopped at its turn limit"
	case "error_max_budget_usd":
		msg = "claude stopped at its spending limit"
	case "error_during_execution":
		msg = "claude stopped with an error while working"
	default:
		msg = "claude ended the turn with an error"
	}
	text := claudeString(ev.Result)
	if text == "" {
		var errs []string
		if json.Unmarshal(ev.Errors, &errs, claudeDecode()) == nil && len(errs) > 0 {
			text = errs[0]
		}
	}
	t.mu.Lock()
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()
	if d := claudeDetail(text, secrets); d != "" {
		msg += ": " + d
	}
	return msg
}

// processGone ends the turn of a process that exited before its result.
func (t *claudeTurn) processGone() {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.ended = true
	interrupted := t.interrupted
	unacted := t.unactedLocked()
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()
	e := TurnEnded{Model: t.p.modelNow(), Unacted: unacted}
	if interrupted {
		e.Status = agentwire.PromptInterrupted
	} else {
		e.Status = agentwire.PromptFailed
		e.Error = t.p.goneText(secrets)
	}
	// A turn that never began still gets its start.
	t.begin("")
	t.flushDone()
	t.finish(e)
}

// finish sends the end of the turn and closes it; the process, when it
// lives on, starts its idle time.
func (t *claudeTurn) finish(e TurnEnded) {
	p := t.p
	t.mu.Lock()
	stop := t.stopCtx
	timers := t.timers
	t.stopCtx, t.timers = nil, nil
	t.mu.Unlock()
	if stop != nil {
		stop()
	}
	for _, s := range timers {
		s()
	}
	p.mu.Lock()
	if p.cur == t {
		p.cur = nil
	}
	if !p.retired && !p.reaped {
		p.startIdleLocked()
	}
	p.mu.Unlock()
	t.emit(e)
	close(t.ch)
}
