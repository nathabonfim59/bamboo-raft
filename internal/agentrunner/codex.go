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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// codexIdleTimeout is how long the app server of a conversation lives on
// after its turn ended.
const codexIdleTimeout = 10 * time.Minute

// codexInterruptWait is how long a turn gets, after turn/interrupt, to end;
// then the process group gets SIGINT. It is the grace the Claude adapter
// gives (claudeInterruptWait).
const codexInterruptWait = claudeInterruptWait

// codexKillWait is the time between the steps of the signal escalation:
// SIGINT, SIGTERM, SIGKILL.
const codexKillWait = claudeKillWait

// codexRequestTimeout bounds a request of the handshake or of the turn's
// start (initialize, thread/start, thread/resume, turn/start), the write of
// its line included: a prompt over the pipe's 64 KiB waits for a process that
// is slow to read.
const codexRequestTimeout = 60 * time.Second

// codexReplyWriteTimeout bounds the answer to a request of the app server
// and the write of turn/interrupt.
const codexReplyWriteTimeout = 5 * time.Second

// codexResumeNotice is the first message of a turn whose thread could not be
// resumed, so that it started a new one.
const codexResumeNotice = "The earlier Codex thread could not be resumed, so this turn started a new thread."

// codexVersionTimeout bounds `codex --version`.
const codexVersionTimeout = 10 * time.Second

// codexClientName is the clientInfo of the initialize request. Codex shows it
// in its user agent and as the thread's originator.
const codexClientName = "bbraft"

// codexErrNoMethod is the JSON-RPC code of the answer to a request of the
// app server this client does not serve.
const codexErrNoMethod = -32601

var (
	// errCodexTurnOver is what Steer of a turn that ended returns.
	errCodexTurnOver = errors.New("codex: the turn is over")
	// errCodexRetired is what begin returns for a process that was retired
	// before the turn took it: Start then starts a new one.
	errCodexRetired = errors.New("codex: the process was retired before the turn")
	// errCodexClosed is what Start returns after Close.
	errCodexClosed = errors.New("codex: the adapter is closed")
	// errCodexGone is what a request gets when the process's output ended.
	errCodexGone = errors.New("codex: the process ended")
)

// CodexOptions configures the Codex adapter.
type CodexOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. The local
	// login is looked for under it (.codex/auth.json), and so is codex, in
	// .local/bin (where the npm global install of the install helper puts
	// it).
	Home string

	// Binary is the path of the codex executable. Empty looks for codex on
	// the PATH of the turn's environment, then on the process's PATH, then in
	// <Home>/.local/bin. When set it is the only place looked at.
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

// Codex is the [Harness] for the OpenAI Codex CLI. It runs one long-lived
//
//	codex app-server
//
// process per conversation, in its own process group, and speaks JSON-RPC
// with it, one message per line on stdin and stdout (the protocol of Codex
// 0.178.0 as M0 recorded it): initialize and initialized once, then
// thread/start (or thread/resume with the conversation's thread id), then per
// turn turn/start, turn/steer while it runs and turn/interrupt to stop it.
// The prompt and the steers travel only in those JSON bodies, never in the
// command line. The thread id is the native session.
//
// The process lives on between the turns of a conversation (the same
// working directory, thread, environment, model and reasoning effort: a
// model or effort given to turn/start stays in force for the turns after it,
// so a turn that asks for others gets a new process) and ends when the
// conversation was idle
// for IdleTimeout, when Close is called, when its turn's context is
// cancelled, or when it dies. The next turn then starts a new process that
// resumes the thread.
//
// The adapter writes no configuration: Codex reads the user's
// ~/.codex/config.toml (where the agent server's config merge names the
// provider's base URL and key variable) and the turn's environment.
type Codex struct {
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	idle       time.Duration
	after      func(d time.Duration, f func()) (stop func() bool)

	mu     sync.Mutex
	closed bool
	procs  map[string]*codexProc

	verMu  sync.Mutex
	verKey string
	verVal string
}

// NewCodex returns the Codex adapter.
func NewCodex(opts CodexOptions) *Codex {
	c := &Codex{
		log:    opts.Log,
		home:   opts.Home,
		binary: opts.Binary,
		after:  opts.AfterFunc,
		procs:  make(map[string]*codexProc),
	}
	c.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	c.idle = cmp.Or(opts.IdleTimeout, codexIdleTimeout)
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

// Provider is the canonical name of the harness.
func (c *Codex) Provider() agentwire.Provider { return agentwire.ProviderCodex }

// NativeSteer is true: a steer is a turn/steer request to the running turn.
// M0 recorded Codex taking one while text streams and while a tool runs.
func (c *Codex) NativeSteer() bool { return true }

// Detect looks for the codex binary and its version, and for a local login
// (the auth file exists; its content is never read).
func (c *Codex) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: agentwire.ProviderCodex}
	if c.home != "" {
		fi, err := os.Stat(filepath.Join(c.home, ".codex", "auth.json"))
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

// find returns the codex executable: see [CodexOptions].Binary.
func (c *Codex) find(env []string) (string, error) {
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
			if p := filepath.Join(dir, "codex"); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if c.home != "" {
		// The npm global bin of images/agents/codex.sh (npm --prefix
		// $HOME/.local); M0 ran codex from there.
		if p := filepath.Join(c.home, ".local", "bin", "codex"); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// version runs `codex --version`, caching the answer per file. The first
// word that starts with a digit (after an optional "v") is the version.
func (c *Codex) version(ctx context.Context, bin string) string {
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

	ctx, cancel := context.WithTimeout(ctx, codexVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = codexEnv(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	v := openCodeVersion(string(out))
	if v != "" {
		c.verMu.Lock()
		c.verKey, c.verVal = key, v
		c.verMu.Unlock()
	}
	return v
}

// Install runs `bbraft-agents install codex` and streams what it prints to
// out. The helper puts codex into the user's home, so snapshots keep it.
func (c *Codex) Install(ctx context.Context, out io.Writer) error {
	helper, err := exec.LookPath(c.installCmd)
	if err != nil {
		return errors.New("codex: the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", agentwire.ProviderCodex.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("codex: the install was stopped: %w", ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("codex: the install failed with exit status %d", ee.ExitCode())
		}
		return errors.New("codex: the install could not run")
	}
	if !c.Detect(ctx).Installed {
		return errors.New("codex: the install ended but codex is not found")
	}
	return nil
}

// Close ends every process of the adapter and waits for them to exit, at
// most codexKillWait plus a second (SIGTERM, then SIGKILL). The adapter takes
// no turn after. It implements [io.Closer], which the agent server calls
// when it stops.
func (c *Codex) Close() error {
	c.mu.Lock()
	c.closed = true
	procs := slices.Collect(maps.Values(c.procs))
	c.mu.Unlock()
	for _, p := range procs {
		p.terminate()
	}
	limit := time.After(codexKillWait + time.Second)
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
func (c *Codex) forget(p *codexProc) {
	c.mu.Lock()
	if c.procs[p.conv] == p {
		delete(c.procs, p.conv)
	}
	c.mu.Unlock()
}

// Start begins a turn: it hands the prompt to the conversation's app server
// (turn/start), starting one when there is none that fits, and opening or
// resuming the thread first when the process has none. It returns once Codex
// answered turn/start.
func (c *Codex) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) {
		return nil, errors.New("codex: the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New("codex: the model name is not valid")
	}
	if !claudeArgOK(spec.ReasoningEffort) {
		return nil, errors.New("codex: the reasoning effort is not valid")
	}
	bin, err := c.find(spec.Env)
	if err != nil {
		return nil, errors.New("codex: codex is not installed")
	}
	for attempt := 0; ; attempt++ {
		p, err := c.process(ctx, spec, bin)
		if err != nil {
			return nil, err
		}
		t, err := p.begin(ctx, spec)
		if errors.Is(err, errCodexRetired) && attempt == 0 {
			// Retired (idle too long, for one) between being chosen and
			// taking the turn: use a new one.
			continue
		}
		if err != nil {
			return nil, err
		}
		return t, nil
	}
}

// process returns the conversation's live process when it fits the turn,
// else ends it and starts (and initializes) a new one.
func (c *Codex) process(ctx context.Context, spec TurnSpec, bin string) (*codexProc, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, errCodexClosed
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
		case <-time.After(codexKillWait + 10*time.Second):
			return nil, errors.New("codex: the previous process did not exit")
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
		return nil, errCodexClosed
	}
	c.procs[spec.ConversationID] = p
	c.mu.Unlock()
	if err := p.initialize(ctx); err != nil {
		p.terminate()
		c.forget(p)
		return nil, err
	}
	return p, nil
}

// codexArgs is the command line of a conversation's process. Nothing of the
// turn is in it: only fixed literals. Analytics are off by default for the
// app server (its help: "Analytics are disabled by default for app-server"),
// so no switch is added. The update check at start is off through codex's
// config override (-c, before the subcommand), so that the pinned version
// runs and the user's ~/.codex/config.toml is not written.
func codexArgs() []string {
	return []string{"-c", codexNoUpdateCheck, "app-server"}
}

// codexNoUpdateCheck is the config override that turns off codex's update
// check at start.
const codexNoUpdateCheck = "check_for_update_on_startup=false"

// codexEnv is the environment of a process: the turn's. Nothing is added.
//
// TODO(M0b): M0 set the provider's base URL in ~/.codex/config.toml
// (model_provider and [model_providers.<name>] base_url and env_key) with
// CODEX_HOME at its default; no per-run override (`-c key=value`, a
// CODEX_HOME of our own, OPENAI_BASE_URL) is recorded working, so the adapter
// passes none and leaves the user's config untouched. The config merge of
// the agent server names the base URL and the key variable there.
func codexEnv(env []string) []string {
	if env == nil {
		return os.Environ()
	}
	return slices.Clone(env)
}

// codexExitText says how a process ended, in words.
func codexExitText(err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the codex process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the codex process exited with status %d", ps.ExitCode())
	}
	if err != nil {
		return "the codex process ended unexpectedly"
	}
	return "the codex process exited"
}

// codexStartError says in words why a process did not start.
func codexStartError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("codex: could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("codex: could not start the process: permission denied")
	default:
		return errors.New("codex: could not start the process")
	}
}

// codexRPCError is the error of a JSON-RPC answer. Its message may quote
// what was sent, so it never reaches an error as it is.
type codexRPCError struct {
	Code    int64  `json:"code"`
	Message string `json:"message"`
}

func (e *codexRPCError) Error() string {
	return "codex: the request was refused with code " + strconv.FormatInt(e.Code, 10)
}

// codexReply is the answer to a request.
type codexReply struct {
	result jsontext.Value
	err    *codexRPCError
}

// codexProc is one app server, the one of a conversation.
type codexProc struct {
	c    *Codex
	conv string
	cwd  string

	// envKey is the sorted environment: a turn that differs gets a new
	// process.
	envKey  []string
	secrets []string

	cmd    *exec.Cmd
	pid    int
	stdin  *os.File
	stdout *os.File
	stderr *os.File

	// done is closed once the process was reaped; gone once its output was
	// read to the end (every pending request then fails).
	done chan struct{}
	gone chan struct{}

	// errDone is closed when the standard error was read to its end.
	errDone chan struct{}

	// wmu serializes the writes to stdin.
	wmu sync.Mutex

	mu      sync.Mutex
	nextID  int64
	pending map[int64]codexPending
	cur     *codexTurn
	thread  string
	// model is the model in force on the thread: the one thread/start or
	// thread/resume answered with, or the last one turn/start asked for.
	model string
	// sentModel and sentEffort are what the last turn/start asked for
	// (empty: nothing); started is set once one was sent.
	sentModel  string
	sentEffort string
	started    bool
	exit       string
	head       []byte
	reaped     bool
	retired    bool
	idleGen    int
	idleStop   func() bool
}

// spawn starts a process for the turn's conversation.
func (c *Codex) spawn(spec TurnSpec, bin string) (*codexProc, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, errors.New("codex: could not make a pipe")
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, errors.New("codex: could not make a pipe")
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, errors.New("codex: could not make a pipe")
	}
	cmd := exec.Command(bin, codexArgs()...)
	cmd.Dir = spec.Cwd
	cmd.Env = codexEnv(spec.Env)
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW
	// Its own process group, so the escalation reaches the tools it runs.
	// The group is not the whole tree: a tool's child may sit in a session
	// of its own (M1-K saw OpenCode's PTY children do that; M0's Codex
	// recordings show a commandExecution's processId but not its session),
	// so the agent server unit's cgroup is the backstop.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = cmd.Start()
	inR.Close()
	outW.Close()
	errW.Close()
	if err != nil {
		inW.Close()
		outR.Close()
		errR.Close()
		return nil, codexStartError(err)
	}
	p := &codexProc{
		c:       c,
		conv:    spec.ConversationID,
		cwd:     spec.Cwd,
		envKey:  slices.Sorted(slices.Values(spec.Env)),
		secrets: claudeSecrets(spec.Env),
		cmd:     cmd,
		pid:     cmd.Process.Pid,
		stdin:   inW,
		stdout:  outR,
		stderr:  errR,
		done:    make(chan struct{}),
		gone:    make(chan struct{}),
		errDone: make(chan struct{}),
		pending: make(map[int64]codexPending),
	}
	c.log.Debug("codex: process started", "conversation", p.conv, "pid", p.pid, "resume", spec.SessionID != "")
	go p.reap()
	go p.readStderr()
	go p.readLoop()
	return p, nil
}

// reap waits for the process to exit and records how it ended.
func (p *codexProc) reap() {
	err := p.cmd.Wait()
	p.mu.Lock()
	p.reaped = true
	p.exit = codexExitText(err, p.cmd.ProcessState)
	p.mu.Unlock()
	p.stdin.Close()
	// A descendant that outlives the process may hold the pipes: read what
	// is there, then stop.
	dl := time.Now().Add(claudeDrainWait)
	p.stdout.SetReadDeadline(dl)
	p.stderr.SetReadDeadline(dl)
	close(p.done)
}

// readStderr keeps the start of the process's standard error.
func (p *codexProc) readStderr() {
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
func (p *codexProc) signalGroup(sig syscall.Signal) {
	syscall.Kill(-p.pid, sig)
}

// terminate retires the process and ends it: SIGTERM to its group, then
// SIGKILL after codexKillWait, also once the leader exited.
func (p *codexProc) terminate() {
	p.retire()
	p.killGroup()
}

// retire marks the process as one that takes no more turns.
func (p *codexProc) retire() {
	p.mu.Lock()
	p.retired = true
	p.stopIdleLocked()
	p.mu.Unlock()
}

// killGroup sends SIGTERM to the process's group and, codexKillWait later,
// SIGKILL.
func (p *codexProc) killGroup() {
	p.signalGroup(syscall.SIGTERM)
	p.c.after(codexKillWait, func() { p.signalGroup(syscall.SIGKILL) })
}

// escalate ends a process whose turn did not stop after turn/interrupt:
// SIGINT to its group, then SIGTERM and SIGKILL, codexKillWait apart. The
// steps go on after the leader was reaped.
func (p *codexProc) escalate() {
	p.retire()
	p.signalGroup(syscall.SIGINT)
	p.c.after(codexKillWait, p.killGroup)
}

// reusable reports whether the process can take the turn: alive, idle, on
// the turn's thread and directory, with the same environment, and with the
// model and effort the turn asks for in force (Codex keeps those of a
// turn/start for the turns after it: "for this turn and subsequent turns").
func (p *codexProc) reusable(spec TurnSpec) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.reaped && !p.retired && p.cur == nil &&
		p.thread != "" && p.thread == spec.SessionID && p.cwd == spec.Cwd &&
		p.started && p.sentModel == spec.Model && p.sentEffort == spec.ReasoningEffort &&
		slices.Equal(p.envKey, slices.Sorted(slices.Values(spec.Env)))
}

// current is the turn in progress, or nil.
func (p *codexProc) current() *codexTurn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur
}

// threadNow is the thread the process has open, and its model.
func (p *codexProc) threadNow() (string, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.thread, p.model
}

// stopIdleLocked cancels the idle timer; p.mu is held.
func (p *codexProc) stopIdleLocked() {
	p.idleGen++
	if p.idleStop != nil {
		p.idleStop()
		p.idleStop = nil
	}
}

// startIdleLocked arms the idle timer; p.mu is held.
func (p *codexProc) startIdleLocked() {
	p.stopIdleLocked()
	gen := p.idleGen
	p.idleStop = p.c.after(p.c.idle, func() { p.idleExpired(gen) })
}

// idleExpired ends the process when it stayed idle since the timer of
// generation gen was armed.
func (p *codexProc) idleExpired(gen int) {
	p.mu.Lock()
	if gen != p.idleGen || p.cur != nil || p.reaped || p.retired {
		p.mu.Unlock()
		return
	}
	p.retired = true
	p.mu.Unlock()
	p.c.log.Debug("codex: ending an idle process", "conversation", p.conv, "pid", p.pid)
	p.killGroup()
}

// goneText says why the process ended, with the first line of its standard
// error when it has one.
func (p *codexProc) goneText(extra []string) string {
	select {
	case <-p.errDone:
	case <-time.After(claudeDrainWait + time.Second):
	}
	select {
	case <-p.done:
	case <-time.After(time.Second):
	}
	p.mu.Lock()
	exit := p.exit
	head := string(p.head)
	p.mu.Unlock()
	if exit == "" {
		exit = "the codex process ended"
	}
	if d := claudeDetail(head, append(slices.Clone(p.secrets), extra...)); d != "" {
		return exit + ": " + d
	}
	return exit
}

// write writes one line to the process's stdin within ctx and the bound.
func (p *codexProc) write(ctx context.Context, line []byte, bound time.Duration) error {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	deadline := time.Now().Add(bound)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	p.stdin.SetWriteDeadline(deadline)
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		p.stdin.SetWriteDeadline(time.Unix(1, 0))
		close(fired)
	})
	n, err := p.stdin.Write(line)
	if !stop() {
		// The callback runs or ran: wait for it while wmu is held, so it
		// cannot set a deadline in the past for the next write.
		<-fired
	}
	if err == nil {
		return nil
	}
	if n > 0 {
		// Half a line breaks the stream for good.
		p.terminate()
	}
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("codex: the message was not delivered: %w", cerr)
	}
	return errors.New("codex: the message could not be written to the process")
}

// codexRequest is a JSON-RPC request or notification for the app server.
type codexRequest struct {
	ID     int64  `json:"id,omitzero"`
	Method string `json:"method"`
	Params any    `json:"params"`
}

// codexAnswer is the answer to a request of the app server.
type codexAnswer struct {
	ID    jsontext.Value `json:"id"`
	Error codexRPCError  `json:"error"`
}

// codexLine encodes a message, newline included.
func codexLine(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, errors.New("codex: the message cannot be encoded")
	}
	return append(b, '\n'), nil
}

// codexPending is a request waiting for its answer. then, when set, runs on
// the reader with the answer before any later line is read.
type codexPending struct {
	ch   chan codexReply
	then func(codexReply)
}

// errCodexNoAnswer wraps the error of a request that was written but not
// answered (in time, or before the process ended): Codex may have taken it.
var errCodexNoAnswer = errors.New("codex: the request was sent but not answered")

// call sends a request and waits for its answer, within ctx and the bound.
// An answer that is an error is a *codexRPCError.
func (p *codexProc) call(ctx context.Context, method string, params any, bound time.Duration) (jsontext.Value, error) {
	return p.callThen(ctx, method, params, bound, nil)
}

// callThen is call, with then run by the reader on the answer (see
// codexPending). An error after the request was written wraps
// errCodexNoAnswer, unless it is the answer's own.
func (p *codexProc) callThen(ctx context.Context, method string, params any, bound time.Duration, then func(codexReply)) (jsontext.Value, error) {
	p.mu.Lock()
	p.nextID++
	id := p.nextID
	ch := make(chan codexReply, 1)
	p.pending[id] = codexPending{ch: ch, then: then}
	p.mu.Unlock()
	drop := func() {
		p.mu.Lock()
		delete(p.pending, id)
		p.mu.Unlock()
	}
	select {
	case <-p.gone:
		drop()
		return nil, errCodexGone
	default:
	}
	line, err := codexLine(codexRequest{ID: id, Method: method, Params: params})
	if err == nil {
		err = p.write(ctx, line, bound)
	}
	if err != nil {
		drop()
		return nil, err
	}
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		return r.result, nil
	case <-p.gone:
		drop()
		return nil, fmt.Errorf("%w: %w", errCodexNoAnswer, errCodexGone)
	case <-ctx.Done():
		drop()
		return nil, fmt.Errorf("%w: %s: %w", errCodexNoAnswer, method, ctx.Err())
	case <-timer.C:
		drop()
		return nil, fmt.Errorf("%w: %s in time", errCodexNoAnswer, method)
	}
}

// send writes a request whose answer nobody waits for (it is dropped when
// it comes).
func (p *codexProc) send(ctx context.Context, method string, params any) error {
	p.mu.Lock()
	p.nextID++
	id := p.nextID
	p.mu.Unlock()
	line, err := codexLine(codexRequest{ID: id, Method: method, Params: params})
	if err != nil {
		return err
	}
	return p.write(ctx, line, codexReplyWriteTimeout)
}

// notify writes a notification.
func (p *codexProc) notify(ctx context.Context, method string, params any) error {
	line, err := codexLine(codexRequest{Method: method, Params: params})
	if err != nil {
		return err
	}
	return p.write(ctx, line, codexRequestTimeout)
}

// codexClientInfo is the clientInfo of initialize.
type codexClientInfo struct {
	Name    string `json:"name"`
	Title   string `json:"title"`
	Version string `json:"version"`
}

// initialize makes the handshake: initialize, then initialized.
func (p *codexProc) initialize(ctx context.Context) error {
	info := codexClientInfo{Name: codexClientName, Title: codexClientName, Version: "0.0.0"}
	_, err := p.call(ctx, "initialize", map[string]any{"clientInfo": info}, codexRequestTimeout)
	if err == nil {
		err = p.notify(ctx, "initialized", map[string]any{})
	}
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("codex: the app server did not start: %w", ctx.Err())
	}
	if errors.Is(err, errCodexGone) {
		return errors.New("codex: the app server did not start: " + p.goneText(nil))
	}
	return errors.New("codex: the app server did not answer its initialize request")
}

// codexThreadParams are the params of thread/start and thread/resume, as M0
// sent them (approvals never asked, no sandbox inside the sandbox).
type codexThreadParams struct {
	ThreadID       string `json:"threadId,omitempty"`
	Cwd            string `json:"cwd"`
	ApprovalPolicy string `json:"approvalPolicy"`
	Sandbox        string `json:"sandbox"`
	Model          string `json:"model,omitempty"`
}

// codexInput is one item of a turn's or a steer's input.
type codexInput struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// codexTurnStartParams are the params of turn/start.
//
// TODO(M0b): Speed (a service tier) is not mapped: serviceTier's values are
// not in a recording.
type codexTurnStartParams struct {
	ThreadID            string       `json:"threadId"`
	Input               []codexInput `json:"input"`
	Model               string       `json:"model,omitempty"`
	Effort              string       `json:"effort,omitempty"`
	ClientUserMessageID string       `json:"clientUserMessageId,omitempty"`
}

// codexSteerParams are the params of turn/steer.
type codexSteerParams struct {
	ThreadID            string       `json:"threadId"`
	Input               []codexInput `json:"input"`
	ExpectedTurnID      string       `json:"expectedTurnId"`
	ClientUserMessageID string       `json:"clientUserMessageId,omitempty"`
}

// codexInterruptParams are the params of turn/interrupt.
type codexInterruptParams struct {
	ThreadID string `json:"threadId"`
	TurnID   string `json:"turnId"`
}

// codexThreadResult is the answer to thread/start and thread/resume.
type codexThreadResult struct {
	Thread struct {
		ID string `json:"id"`
	} `json:"thread"`
	Model string `json:"model"`
}

// codexTurnResult is the answer to turn/start.
type codexTurnResult struct {
	Turn struct {
		ID string `json:"id"`
	} `json:"turn"`
}

// codexText is text as Codex takes it: valid UTF-8.
func codexText(s string) []codexInput {
	return []codexInput{{Type: "text", Text: strings.ToValidUTF8(s, "\uFFFD")}}
}

// openThread starts or resumes the process's thread. A resume that Codex
// refuses (an unknown thread, for one) starts a new thread once; notice is
// then true.
func (p *codexProc) openThread(ctx context.Context, spec TurnSpec) (notice bool, err error) {
	params := codexThreadParams{
		Cwd:            spec.Cwd,
		ApprovalPolicy: "never",
		Sandbox:        "danger-full-access",
		Model:          spec.Model,
	}
	method := "thread/start"
	if spec.SessionID != "" {
		method = "thread/resume"
		params.ThreadID = spec.SessionID
	}
	res, err := p.call(ctx, method, params, codexRequestTimeout)
	if _, refused := errors.AsType[*codexRPCError](err); refused && method == "thread/resume" {
		p.c.log.Debug("codex: the thread could not be resumed, starting a new one", "conversation", p.conv)
		notice = true
		params.ThreadID = ""
		res, err = p.call(ctx, "thread/start", params, codexRequestTimeout)
	}
	if err != nil {
		return false, err
	}
	var r codexThreadResult
	if json.Unmarshal(res, &r, claudeDecode()) != nil || r.Thread.ID == "" || !claudeArgOK(r.Thread.ID) {
		return false, errors.New("codex: the app server answered without a thread")
	}
	p.mu.Lock()
	p.thread = r.Thread.ID
	p.model = cmp.Or(cleanLabel(r.Model, agentwire.MaxIDLen), cleanLabel(spec.Model, agentwire.MaxIDLen))
	p.mu.Unlock()
	return notice, nil
}

// begin makes the turn of spec: it opens the thread when the process has
// none, then sends turn/start and waits for its answer.
func (p *codexProc) begin(ctx context.Context, spec TurnSpec) (*codexTurn, error) {
	t := &codexTurn{
		p:              p,
		ch:             make(chan Happening, 256),
		learned:        spec.SessionID,
		promptClientID: uuid.NewV7().String(),
		secrets:        slices.Concat(p.secrets, specTextSecrets(spec)),
		msgs:           make(map[string]*codexMsg),
		calls:          make(map[string]bool),
		results:        make(map[string]bool),
		limits:         make(map[string]bool),
	}
	p.mu.Lock()
	if p.reaped || p.retired {
		p.mu.Unlock()
		return nil, errCodexRetired
	}
	if p.cur != nil {
		p.mu.Unlock()
		return nil, errors.New("codex: the conversation has a turn in progress")
	}
	p.stopIdleLocked()
	p.cur = t
	thread := p.thread
	p.mu.Unlock()

	stop := context.AfterFunc(ctx, t.cancel)
	t.mu.Lock()
	t.stopCtx = stop
	t.mu.Unlock()

	fail := func(err error) (*codexTurn, error) {
		stop()
		p.mu.Lock()
		if p.cur == t {
			p.cur = nil
		}
		p.mu.Unlock()
		p.terminate()
		switch {
		case ctx.Err() != nil:
			return nil, fmt.Errorf("codex: the prompt was not delivered: %w", ctx.Err())
		case errors.Is(err, errCodexGone):
			return nil, errors.New("codex: the prompt was not delivered: " + p.goneText(t.secrets))
		case errors.Is(err, errCodexRetired):
			return nil, err
		}
		if re, ok := errors.AsType[*codexRPCError](err); ok {
			return nil, errors.New("codex: the prompt was refused: " + cmp.Or(claudeDetail(re.Message, t.secrets), "an error"))
		}
		return nil, fmt.Errorf("codex: the prompt was not delivered: %w", err)
	}

	prompt := spec.Prompt
	if thread == "" {
		notice, err := p.openThread(ctx, spec)
		if err != nil {
			return fail(err)
		}
		if notice {
			prompt = spec.freshPrompt() // a new thread needs the whole conversation
			t.mu.Lock()
			t.notice = codexResumeNotice
			t.mu.Unlock()
		}
		thread, _ = p.threadNow()
	}
	p.mu.Lock()
	// What turn/start asks for stays in force on the thread from now on,
	// whatever its answer.
	p.started, p.sentModel, p.sentEffort = true, spec.Model, spec.ReasoningEffort
	if spec.Model != "" {
		p.model = cleanLabel(spec.Model, agentwire.MaxIDLen)
	}
	p.mu.Unlock()
	res, err := p.callThen(ctx, "turn/start", codexTurnStartParams{
		ThreadID:            thread,
		Input:               codexText(prompt),
		Model:               spec.Model,
		Effort:              spec.ReasoningEffort,
		ClientUserMessageID: t.promptClientID,
	}, codexRequestTimeout, t.started)
	if err != nil {
		// A turn that already ended (the process died) has said so.
		if t.isEnded() {
			return t, nil
		}
		return fail(err)
	}
	var r codexTurnResult
	if json.Unmarshal(res, &r, claudeDecode()) != nil || r.Turn.ID == "" {
		return fail(errors.New("the app server answered without a turn"))
	}
	return t, nil
}

// readLoop reads the process's output until it ends, then fails the
// requests waiting for an answer and ends the turn that was in progress.
func (p *codexProc) readLoop() {
	br := bufio.NewReaderSize(p.stdout, 64<<10)
	for {
		// A line over 64 MiB is read and dropped.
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
	case <-time.After(codexKillWait):
		p.signalGroup(syscall.SIGKILL)
		<-p.done
	}
	p.mu.Lock()
	t := p.cur
	wasRetired := p.retired
	p.retired = true
	p.stopIdleLocked()
	clear(p.pending)
	p.mu.Unlock()
	if !wasRetired {
		// It ended by itself. What it started may live on: the npm codex is
		// a node wrapper whose child is the native app server, and tools run
		// under that; left alone they would outlive it while the next turn
		// resumes the thread in a new server. A retired process was signalled
		// already.
		p.killGroup()
	}
	close(p.gone)
	p.c.forget(p)
	if t != nil {
		t.processGone()
	}
}

// codexMessage is one line of the app server: an answer (id and result or
// error), a request (id and method) or a notification (method).
type codexMessage struct {
	ID     jsontext.Value `json:"id"`
	Method string         `json:"method"`
	Params jsontext.Value `json:"params"`
	Result jsontext.Value `json:"result"`
	Error  *codexRPCError `json:"error"`
}

// handle routes one line of the process's output.
func (p *codexProc) handle(line []byte) {
	var m codexMessage
	if err := json.Unmarshal(line, &m, claudeDecode()); err != nil {
		p.c.log.Debug("codex: skipped a line that is not a message", "conversation", p.conv, "bytes", len(line))
		return
	}
	switch {
	case m.Method == "" && len(m.ID) > 0:
		p.answer(&m)
	case m.Method != "" && len(m.ID) > 0:
		p.serverRequest(&m)
	case m.Method != "":
		p.notification(&m)
	}
}

// answer hands the answer to the request waiting for it.
func (p *codexProc) answer(m *codexMessage) {
	var id int64
	if json.Unmarshal(m.ID, &id) != nil {
		return
	}
	p.mu.Lock()
	pd, ok := p.pending[id]
	delete(p.pending, id)
	p.mu.Unlock()
	if !ok {
		return
	}
	r := codexReply{result: slices.Clone(m.Result)}
	if m.Error != nil {
		r.err = m.Error
	}
	if pd.then != nil {
		pd.then(r)
	}
	pd.ch <- r
}

// serverRequest answers a request of the app server (an approval, for
// one) with "method not found": the threads run with approvals off, so none
// is expected, and an unanswered one would hold the turn.
func (p *codexProc) serverRequest(m *codexMessage) {
	p.c.log.Debug("codex: refused a request of the app server", "conversation", p.conv, "method", cleanLabel(m.Method, 80))
	line, err := codexLine(codexAnswer{ID: slices.Clone(m.ID), Error: codexRPCError{Code: codexErrNoMethod, Message: "not supported by this client"}})
	if err != nil {
		return
	}
	// Not from the reader itself: a process that does not read its stdin
	// must not stop the reading of its stdout.
	go p.write(context.Background(), line, codexReplyWriteTimeout)
}

// codexParams are the fields of a notification's params the adapter reads.
type codexParams struct {
	ThreadID   string         `json:"threadId"`
	TurnID     string         `json:"turnId"`
	Turn       codexTurnInfo  `json:"turn"`
	Item       jsontext.Value `json:"item"`
	ItemID     string         `json:"itemId"`
	Delta      string         `json:"delta"`
	Error      *codexTurnErr  `json:"error"`
	WillRetry  bool           `json:"willRetry"`
	RateLimits jsontext.Value `json:"rateLimits"`
}

// codexTurnInfo is the turn of turn/started and turn/completed.
type codexTurnInfo struct {
	ID     string        `json:"id"`
	Status string        `json:"status"`
	Error  *codexTurnErr `json:"error"`
}

// codexTurnErr is a TurnError: what failed, and Codex's kind of error.
type codexTurnErr struct {
	Message string         `json:"message"`
	Info    jsontext.Value `json:"codexErrorInfo"`
}

// codexItem is a ThreadItem, with the fields of the kinds the adapter maps.
type codexItem struct {
	Type             string         `json:"type"`
	ID               string         `json:"id"`
	Text             string         `json:"text"`
	Content          jsontext.Value `json:"content"`
	ClientID         *string        `json:"clientId"`
	Command          string         `json:"command"`
	Cwd              string         `json:"cwd"`
	AggregatedOutput *string        `json:"aggregatedOutput"`
	ExitCode         *int64         `json:"exitCode"`
	Status           string         `json:"status"`
	Changes          []codexChange  `json:"changes"`
}

// codexDecodeItem decodes an item. One whose fields do not have the shapes
// the adapter reads (a kind it does not map, for one) is skipped alone, not
// the notification's other fields.
func codexDecodeItem(v jsontext.Value) (*codexItem, bool) {
	var it codexItem
	if len(v) == 0 || json.Unmarshal(v, &it, claudeDecode()) != nil {
		var head struct {
			Type string `json:"type"`
			ID   string `json:"id"`
		}
		if len(v) == 0 || json.Unmarshal(v, &head, claudeDecode()) != nil {
			return nil, false
		}
		it = codexItem{Type: head.Type, ID: head.ID}
		if head.Type == "agentMessage" || head.Type == "commandExecution" || head.Type == "fileChange" || head.Type == "userMessage" {
			// A kind the adapter maps, in a shape it does not know: skip it
			// rather than guess.
			return nil, false
		}
	}
	return &it, true
}

// codexChange is one file of a fileChange item.
type codexChange struct {
	Path string `json:"path"`
	Kind struct {
		Type string `json:"type"`
	} `json:"kind"`
	Diff string `json:"diff"`
}

// notification maps a notification to the turn in progress. Unknown methods
// are ignored.
func (p *codexProc) notification(m *codexMessage) {
	var ps codexParams
	if len(m.Params) > 0 && json.Unmarshal(m.Params, &ps, claudeDecode()) != nil {
		p.c.log.Debug("codex: skipped a notification that does not decode", "conversation", p.conv, "method", cleanLabel(m.Method, 80))
		return
	}
	thread, _ := p.threadNow()
	if ps.ThreadID != "" && thread != "" && ps.ThreadID != thread {
		// Another thread's (a sub-agent's): not the conversation's.
		return
	}
	t := p.current()
	if t == nil {
		p.betweenTurns(m.Method)
		return
	}
	turnID := cmp.Or(ps.TurnID, ps.Turn.ID)
	switch t.ownsTurn(turnID) {
	case codexTurnEarly:
		// Before the answer to turn/start names the turn: kept, and seen
		// again once it did (codexTurn.started).
		if len(t.early) < codexEarlyMax {
			t.early = append(t.early, m)
		}
		return
	case codexTurnOther:
		return
	}
	switch m.Method {
	case "turn/started":
		t.begin()
	case "item/started":
		t.begin()
		if it, ok := codexDecodeItem(ps.Item); ok {
			t.itemStarted(it, turnID)
		}
	case "item/agentMessage/delta":
		t.begin()
		t.delta(ps.ItemID, ps.Delta)
	case "item/completed":
		t.begin()
		if it, ok := codexDecodeItem(ps.Item); ok {
			t.itemCompleted(it)
		}
	case "thread/compacted":
		t.compacted(false)
	case "account/rateLimits/updated":
		t.rateLimits(ps.RateLimits)
	case "error":
		t.errorNote(ps.Error, ps.WillRetry)
	case "turn/completed":
		t.begin()
		t.completed(&ps.Turn)
	}
}

// betweenTurns handles a notification that arrives while no turn is
// current. Work of a turn (one starting, an item, text) is a turn nobody
// reads, such as a steer Codex took as a turn of its own after ours ended:
// the process is retired and never used again. Status notifications retire
// nothing.
func (p *codexProc) betweenTurns(method string) {
	switch method {
	case "turn/started", "item/started", "item/agentMessage/delta":
	default:
		return
	}
	p.mu.Lock()
	first := !p.retired
	p.mu.Unlock()
	if first {
		p.c.log.Warn("codex: a turn's work came between turns; the process is retired", "conversation", p.conv, "pid", p.pid, "method", method)
	}
	p.terminate()
}

// codexSteer is a steer sent to a turn (or being sent). It counts as
// consumed once Codex echoed it as a userMessage item of the turn and
// another item started after the echo.
type codexSteer struct {
	id       string
	clientID string
	text     string
	echoed   bool
	consumed bool
}

// codexMsg is an agentMessage item of the turn.
type codexMsg struct {
	text strings.Builder
	done bool
}

// codexTurn is a turn of a [Codex] conversation. Its happenings are made by
// the process's reader alone, so they come in the order of its output.
type codexTurn struct {
	p  *codexProc
	ch chan Happening

	// promptClientID is the clientUserMessageId of the turn's turn/start.
	promptClientID string

	// Touched by the reader only.
	begun       bool
	learned     string
	promptSeen  bool
	early       []*codexMessage
	compItems   int
	compLegacy  int
	msgID       string
	msgs        map[string]*codexMsg
	open        []string
	calls       map[string]bool
	results     map[string]bool
	limits      map[string]bool
	lastErr     string
	toolsMsgFor string

	mu          sync.Mutex
	turnID      string
	notice      string
	ended       bool
	interrupted bool
	secrets     []string
	steers      []*codexSteer
	stopCtx     func() bool
	timers      []func() bool
}

// Happenings is the stream of the turn.
func (t *codexTurn) Happenings() <-chan Happening { return t.ch }

// codexEarlyMax bounds the notifications kept before turn/start's answer.
const codexEarlyMax = 1024

// codexOwner says whose a notification is.
type codexOwner int

const (
	codexTurnMine  codexOwner = iota // this turn's, or of no turn
	codexTurnOther                   // another turn's
	codexTurnEarly                   // names a turn before this turn's id is known
)

// ownsTurn says whose a notification naming turnID is. The turn's id is the
// one the answer to turn/start gives, and only that: a turn/started that
// comes before the answer names no turn of ours yet.
func (t *codexTurn) ownsTurn(turnID string) codexOwner {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case turnID == "":
		return codexTurnMine
	case t.turnID == "":
		return codexTurnEarly
	case turnID == t.turnID:
		return codexTurnMine
	}
	return codexTurnOther
}

// started takes the answer to turn/start, on the reader before any later
// line: the turn's id is the answer's, and the notifications kept before it
// are handled now, those of another turn dropped.
func (t *codexTurn) started(r codexReply) {
	var res codexTurnResult
	if r.err != nil || json.Unmarshal(r.result, &res, claudeDecode()) != nil || res.Turn.ID == "" {
		t.early = nil
		return
	}
	t.mu.Lock()
	t.turnID = res.Turn.ID
	t.mu.Unlock()
	early := t.early
	t.early = nil
	for _, m := range early {
		t.p.notification(m)
	}
}

// Steer sends turn/steer to the running turn and returns once Codex
// accepted it.
func (t *codexTurn) Steer(ctx context.Context, id, message string) error {
	p := t.p
	rec := &codexSteer{id: id, clientID: uuid.NewV7().String(), text: strings.ToValidUTF8(message, "\uFFFD")}
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return errCodexTurnOver
	}
	// Listed before it is sent: a turn that ends while the request is out
	// lists it in Unacted.
	t.steers = append(t.steers, rec)
	t.secrets = append(t.secrets, claudeTextSecrets(message)...)
	turnID := t.turnID
	t.mu.Unlock()
	thread, _ := p.threadNow()
	_, err := p.call(ctx, "turn/steer", codexSteerParams{
		ThreadID:            thread,
		Input:               codexText(message),
		ExpectedTurnID:      turnID,
		ClientUserMessageID: rec.clientID,
	}, steerTimeout)
	if err == nil {
		return nil
	}
	if !errors.Is(err, errCodexNoAnswer) {
		// Refused, or never written: Codex does not have it.
		t.mu.Lock()
		if !t.ended {
			t.steers = slices.DeleteFunc(t.steers, func(s *codexSteer) bool { return s == rec })
		}
		t.mu.Unlock()
	}
	// Written but not answered: Codex may have taken it, so its record stays
	// and the turn lists it in Unacted unless its echo comes (the core runs a
	// listed steer even when this call failed).
	if _, refused := errors.AsType[*codexRPCError](err); refused {
		return errors.New("codex: the harness refused the message")
	}
	if errors.Is(err, errCodexGone) {
		return errors.New("codex: the message was not delivered: the process ended")
	}
	if errors.Is(err, errCodexNoAnswer) {
		if cerr := ctx.Err(); cerr != nil {
			return fmt.Errorf("codex: the message was sent but not answered: %w", cerr)
		}
		return errors.New("codex: the message was sent but not answered")
	}
	return err
}

// Interrupt sends turn/interrupt. A turn that has not ended after
// codexInterruptWait gets its process group ended: SIGINT, then SIGTERM and
// SIGKILL.
func (t *codexTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.ended || t.interrupted {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	turnID := t.turnID
	t.mu.Unlock()
	p := t.p
	thread, _ := p.threadNow()
	go func() {
		// Not waited for: Interrupt returns at once, and a write that does
		// not get through is covered by the escalation.
		if err := p.send(context.Background(), "turn/interrupt", codexInterruptParams{ThreadID: thread, TurnID: turnID}); err != nil {
			p.c.log.Debug("codex: turn/interrupt was not delivered", "conversation", p.conv)
		}
	}()
	stop := p.c.after(codexInterruptWait, func() {
		if !t.isEnded() {
			p.escalate()
		}
	})
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		stop()
		return nil
	}
	t.timers = append(t.timers, stop)
	t.mu.Unlock()
	return nil
}

// cancel ends the turn when the context of Start ends.
func (t *codexTurn) cancel() {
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
func (t *codexTurn) isEnded() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ended
}

// emit sends a happening; the core reads until the end.
func (t *codexTurn) emit(h Happening) { t.ch <- h }

// begin sends TurnStarted at the first notification of the turn, then the
// thread id, then the notice of a thread that could not be resumed.
func (t *codexTurn) begin() {
	if t.begun {
		return
	}
	t.begun = true
	thread, model := t.p.threadNow()
	t.emit(TurnStarted{Model: model})
	if thread != "" && thread != t.learned {
		t.learned = thread
		t.emit(SessionLearned{ID: thread})
	}
	t.mu.Lock()
	notice := t.notice
	t.mu.Unlock()
	if notice != "" {
		t.emit(MessageDone{MessageID: uuid.NewV7().String(), Text: notice})
	}
}

// itemStarted maps the start of an item.
func (t *codexTurn) itemStarted(it *codexItem, turnID string) {
	if it.Type == "userMessage" {
		t.echo(it, turnID)
		return
	}
	// Any other item that starts after a steer's echo is Codex working
	// with the steer in its context.
	t.mu.Lock()
	for _, s := range t.steers {
		if s.echoed {
			s.consumed = true
		}
	}
	t.mu.Unlock()
	switch it.Type {
	case "agentMessage":
		t.message(it.ID)
	case "commandExecution", "fileChange":
		t.call(it)
	}
}

// echo notes a userMessage item: the prompt's, a steer's, or neither.
//
// The M0 recordings show, per turn, one at the start with the prompt, then
// one per accepted steer, with the steer's text and the turnId the steer
// named (its expectedTurnId), after the answer to turn/steer, and clientId
// null: M0 sent no clientUserMessageId. The adapter sends one with
// turn/start and with every turn/steer, and an item whose clientId is set
// is matched by it alone. TODO(M0b): confirm in a recording that Codex
// echoes clientUserMessageId as the item's clientId.
//
// An item without a clientId is matched as M0 shows: the turn's first is
// the prompt's; a later one is the echo of the oldest steer of this turn,
// sent before it and not echoed yet, whose text is the item's. So a user
// message that only repeats a text never matches a steer sent after it (the
// steer is not listed yet), nor one of another turn (ownsTurn), and a steer
// whose echo never came does not hold back the steers after it. A steer
// that is never matched stays unacted (listed in Unacted, the safe side).
func (t *codexTurn) echo(it *codexItem, turnID string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if turnID != "" && turnID != t.turnID {
		return
	}
	if it.ClientID != nil && *it.ClientID != "" {
		id := *it.ClientID
		if id == t.promptClientID {
			t.promptSeen = true
			return
		}
		for _, s := range t.steers {
			if s.clientID == id {
				s.echoed = true
				return
			}
		}
		return
	}
	if !t.promptSeen {
		t.promptSeen = true
		return
	}
	var content []codexInput
	if json.Unmarshal(it.Content, &content, claudeDecode()) != nil {
		return
	}
	var texts []string
	for _, c := range content {
		if c.Type == "text" {
			texts = append(texts, c.Text)
		}
	}
	text := strings.Join(texts, "\n")
	for _, s := range t.steers {
		if !s.echoed && s.text == text {
			s.echoed = true
			return
		}
	}
}

// message notes that agentMessage id began. A message that streamed and
// never completed is closed first: in the steer-stream recording Codex
// abandons the message it was streaming when a steer comes (one delta, no
// item/completed) and starts a new one, so what it streamed is that
// message's whole text.
func (t *codexTurn) message(id string) {
	if id == "" {
		return
	}
	t.flushOpen()
	t.msgID = id
	if t.msgs[id] == nil {
		t.msgs[id] = &codexMsg{}
		t.open = append(t.open, id)
	}
}

// delta appends text to a message.
func (t *codexTurn) delta(id, text string) {
	if id == "" || text == "" {
		return
	}
	m := t.msgs[id]
	if m == nil {
		t.message(id)
		m = t.msgs[id]
	}
	if m.done {
		return
	}
	m.text.WriteString(text)
	t.emit(TextDelta{MessageID: id, Text: text})
}

// done sends the whole text of message id, once.
func (t *codexTurn) done(id, text string) {
	m := t.msgs[id]
	if m == nil {
		m = &codexMsg{}
		t.msgs[id] = m
	}
	if m.done {
		return
	}
	m.done = true
	t.open = slices.DeleteFunc(t.open, func(o string) bool { return o == id })
	_, model := t.p.threadNow()
	t.emit(MessageDone{MessageID: id, Text: cmp.Or(text, m.text.String()), Model: model})
}

// flushOpen closes the messages that streamed text and never completed.
func (t *codexTurn) flushOpen() {
	for _, id := range slices.Clone(t.open) {
		if m := t.msgs[id]; m != nil && !m.done && m.text.Len() > 0 {
			t.done(id, "")
		}
	}
}

// toolsMessage is the message a tool call belongs to: the last message of
// the turn, or, for calls that came before any message, the turn itself
// (Codex's turn ids are UUIDs, unique in the sandbox; no text is ever sent
// under it).
func (t *codexTurn) toolsMessage() string {
	if t.msgID != "" {
		return t.msgID
	}
	if t.toolsMsgFor == "" {
		t.mu.Lock()
		id := t.turnID
		t.mu.Unlock()
		t.toolsMsgFor = cmp.Or(id, uuid.NewV7().String())
	}
	return t.toolsMsgFor
}

// codexCallInput is the input of a commandExecution's tool call.
type codexCallInput struct {
	Command string             `json:"command,omitempty"`
	Cwd     string             `json:"cwd,omitempty"`
	Changes []codexChangeInput `json:"changes,omitempty"`
}

// codexChangeInput is a file of a fileChange's tool call.
type codexChangeInput struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
}

// call sends the tool call of a commandExecution or fileChange item, once.
func (t *codexTurn) call(it *codexItem) {
	if it.ID == "" || t.calls[it.ID] {
		return
	}
	t.flushOpen()
	t.calls[it.ID] = true
	in := codexCallInput{Command: it.Command, Cwd: it.Cwd}
	if it.Type == "fileChange" {
		in = codexCallInput{}
		for _, c := range it.Changes {
			in.Changes = append(in.Changes, codexChangeInput{Path: c.Path, Kind: c.Kind.Type})
		}
	}
	input, err := json.Marshal(in)
	if err != nil {
		input = nil
	}
	t.emit(ToolCall{MessageID: t.toolsMessage(), CallID: it.ID, Name: it.Type, Input: input})
}

// itemCompleted maps the end of an item: a message's whole text, a tool's
// result.
func (t *codexTurn) itemCompleted(it *codexItem) {
	switch it.Type {
	case "agentMessage":
		if it.ID != "" {
			t.done(it.ID, it.Text)
		}
	case "contextCompaction":
		t.compacted(true)
	case "commandExecution", "fileChange":
		if it.ID == "" || t.results[it.ID] {
			return
		}
		t.call(it)
		t.results[it.ID] = true
		t.emit(ToolResult{CallID: it.ID, Content: codexResultText(it), IsError: codexFailed(it)})
	}
}

// compacted maps a compaction: a contextCompaction item, or the
// thread/compacted notification the schema marks deprecated ("Use
// ContextCompaction item type instead"). Codex may send both for one
// compaction, so they are paired: a Compaction goes out for each of either
// kind beyond those of the other kind already counted.
func (t *codexTurn) compacted(item bool) {
	if item {
		t.compItems++
		if t.compItems <= t.compLegacy {
			return
		}
	} else {
		t.compLegacy++
		if t.compLegacy <= t.compItems {
			return
		}
	}
	t.emit(Compaction{})
}

// codexFailed reports whether a tool item failed.
func codexFailed(it *codexItem) bool {
	switch it.Status {
	case "failed", "declined":
		return true
	}
	return it.ExitCode != nil && *it.ExitCode != 0
}

// codexResultText is the content of a tool item's result: a command's
// output (M0's recordings carry none: aggregatedOutput is null), or its exit
// status when it printed nothing; the files of a change with their diffs.
func codexResultText(it *codexItem) string {
	if it.Type == "fileChange" {
		var b strings.Builder
		for _, c := range it.Changes {
			fmt.Fprintf(&b, "%s %s\n", c.Kind.Type, c.Path)
			if c.Diff != "" {
				b.WriteString(c.Diff)
				if !strings.HasSuffix(c.Diff, "\n") {
					b.WriteByte('\n')
				}
			}
		}
		if b.Len() == 0 && it.Status != "" {
			return it.Status
		}
		return b.String()
	}
	if it.AggregatedOutput != nil && *it.AggregatedOutput != "" {
		return *it.AggregatedOutput
	}
	if it.ExitCode != nil {
		return fmt.Sprintf("exit code %d", *it.ExitCode)
	}
	return it.Status
}

// codexLimitKinds are the error kinds (codexErrorInfo) of a usage limit.
var codexLimitKinds = []string{
	"usageLimitExceeded", "rateLimitExceeded", "sessionBudgetExceeded",
	"apiKeySpendLimitExceeded", "projectSpendLimitExceeded",
	"organizationSpendLimitExceeded", "gatewaySpendLimitExceeded",
}

// codexLimitData is the data of a UsageLimit.
type codexLimitData struct {
	Kind string `json:"kind"`
}

// limit sends a UsageLimit of kind, once per turn.
func (t *codexTurn) limit(kind string) {
	kind = cleanLabel(kind, 64)
	if kind == "" || t.limits[kind] {
		return
	}
	t.limits[kind] = true
	data, err := json.Marshal(codexLimitData{Kind: kind})
	if err != nil {
		data = nil
	}
	t.emit(UsageLimit{Data: data})
}

// rateLimits maps account/rateLimits/updated: a limit that was reached
// (rateLimitReachedType set; M0 recorded it null on every update).
func (t *codexTurn) rateLimits(v jsontext.Value) {
	var rl struct {
		Reached string `json:"rateLimitReachedType"`
	}
	if len(v) == 0 || json.Unmarshal(v, &rl, claudeDecode()) != nil || rl.Reached == "" {
		return
	}
	t.limit(rl.Reached)
}

// errorNote maps an error notification: a usage limit becomes a UsageLimit;
// one Codex does not retry is the turn's error, if it fails.
func (t *codexTurn) errorNote(e *codexTurnErr, willRetry bool) {
	if e == nil {
		return
	}
	if kind := claudeString(e.Info); slices.Contains(codexLimitKinds, kind) {
		t.limit(kind)
	}
	if !willRetry && e.Message != "" {
		t.lastErr = e.Message
	}
}

// completed maps turn/completed: the end of the turn.
func (t *codexTurn) completed(ti *codexTurnInfo) {
	p := t.p
	t.mu.Lock()
	t.ended = true
	interrupted := t.interrupted
	unacted := t.unactedLocked()
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()

	t.flushOpen()
	_, model := p.threadNow()
	e := TurnEnded{Model: model, Unacted: unacted}
	switch {
	case ti.Status == "completed":
		e.Status = agentwire.PromptFinished
	case ti.Status == "interrupted" || interrupted:
		e.Status = agentwire.PromptInterrupted
	default:
		e.Status = agentwire.PromptFailed
		msg := t.lastErr
		if ti.Error != nil && ti.Error.Message != "" {
			msg = ti.Error.Message
		}
		e.Error = "codex ended the turn with an error"
		if ti.Status != "failed" {
			e.Error = "codex ended the turn with status " + cmp.Or(cleanLabel(ti.Status, 32), "unknown")
		}
		if d := claudeDetail(msg, secrets); d != "" {
			e.Error += ": " + d
		}
	}
	if len(unacted) > 0 {
		// Codex may hold those messages and run them as a turn of its own
		// that nobody reads: the process is retired, and the continuation
		// resumes the thread in a new one.
		// TODO(M0b): record what Codex does with a steer accepted just
		// before turn/completed.
		p.terminate()
	}
	t.finish(e)
}

// unactedLocked lists the steers not consumed; t.mu is held.
func (t *codexTurn) unactedLocked() []string {
	var out []string
	for _, s := range t.steers {
		if !s.consumed {
			out = append(out, s.id)
		}
	}
	return out
}

// processGone ends the turn of a process that exited before turn/completed.
func (t *codexTurn) processGone() {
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
	_, model := t.p.threadNow()
	e := TurnEnded{Model: model, Unacted: unacted}
	if interrupted {
		e.Status = agentwire.PromptInterrupted
	} else {
		e.Status = agentwire.PromptFailed
		e.Error = t.p.goneText(secrets)
	}
	// A turn that never began still gets its start.
	t.begin()
	t.flushOpen()
	t.finish(e)
}

// finish sends the end of the turn and closes it; the process, when it
// lives on, starts its idle time.
func (t *codexTurn) finish(e TurnEnded) {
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
