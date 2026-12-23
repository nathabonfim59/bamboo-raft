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
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// This file is the rpc engine of pi and Prime Agent. The two speak the same
// protocol (M0 recorded pi 1.10.0 and Prime 0.10.8): one JSON object per
// line on stdin (commands: get_state, prompt, steer) and on stdout (answers
// with "type":"response" and the command's id, then events: agent_start,
// turn_start, message_start/update/end, tool_execution_start/end, turn_end,
// agent_end). What differs is the piKind table below:
//
//   - pi ends a run with agent_settled (after agent_end); Prime has no such
//     event and ends it with agent_end.
//   - pi answers a steer with disposition "queued" and sends queue_update;
//     Prime answers with success only. Both echo the steer as a user message
//     when they act on it (Prime does so as the start of a next turn of the
//     same run).
//   - pi takes a steer while a tool runs (M0 recorded it). Prime's M0 run
//     had no tool to run, so nothing is recorded; the adapter holds a Prime
//     steer until the tool ended, as a guess (TODO(M0b)).
//   - the resume flag (--session ID for pi, --resume ID for Prime, which
//     without an id opens its agents view and is never passed bare).
//   - Prime is told not to send telemetry.

// piIdleTimeout is how long the rpc process of a conversation lives on after
// its turn ended.
const piIdleTimeout = 10 * time.Minute

// piInterruptWait is how long a turn gets, after SIGINT to the process, to
// end; then the process group gets SIGINT, SIGTERM and SIGKILL.
const piInterruptWait = claudeInterruptWait

// piKillWait is the time between the steps of the signal escalation.
const piKillWait = claudeKillWait

// piRequestTimeout bounds get_state and prompt (the write included).
const piRequestTimeout = 60 * time.Second

// piSettleWait is how long a pi run gets, after agent_end, to send
// agent_settled before the turn ends without it.
const piSettleWait = 3 * time.Second

// piVersionTimeout bounds `--version`.
const piVersionTimeout = 10 * time.Second

var (
	errPiTurnOver = errors.New("the turn is over")
	errPiRetired  = errors.New("the process was retired before the turn")
	errPiClosed   = errors.New("the adapter is closed")
	errPiGone     = errors.New("the process ended")
	errPiNoAnswer = errors.New("the request was sent but not answered")
)

// piKind is what differs between the harnesses of this engine.
type piKind struct {
	provider agentwire.Provider
	// name is the harness in error texts and the log.
	name string
	// binary is the executable's name.
	binary string
	// loginFile is the file (under the home directory) whose presence means
	// a local login.
	loginFile string
	// resumeFlag takes the session id of a resumed session.
	resumeFlag string
	// endEvent is the event that ends a run.
	endEvent string
	// steerInTool is whether the harness takes a steer while a tool runs.
	// pi does (recorded). For Prime it is a guess: false makes the adapter
	// hold a steer until the tools ended. TODO(M0b): record a Prime steer
	// while a tool runs; if it takes it, set this and drop the hold.
	steerInTool bool
	// splitModel passes a model "vendor/id" as --provider vendor --model id
	// (Prime, as its help shows them separate). pi's --model takes
	// provider/id whole, and an id may hold a "/".
	splitModel bool
	// interruptGroup sends the first SIGINT of an interrupt to the process
	// group, not to the leader only. Prime is started by a launcher
	// (~/.local/bin/prime-agent, per its install log); if that is a shell
	// script that does not exec the program, SIGINT to the leader never
	// reaches it. TODO(M0b): read the launcher; if it execs, drop this.
	interruptGroup bool
	// env is added to the process's environment.
	env []string
}

var (
	piPi = piKind{
		provider:    agentwire.ProviderPi,
		name:        "pi",
		binary:      "pi",
		loginFile:   filepath.Join(".pi", "agent", "auth.json"),
		resumeFlag:  "--session",
		endEvent:    "agent_settled",
		steerInTool: true,
		// The pinned version runs: pi's version check is off (pi update
		// only runs as a command, which the agent server never runs).
		env: []string{"PI_SKIP_VERSION_CHECK=1"},
	}
	piPrime = piKind{
		provider:   agentwire.ProviderPrimeAgent,
		name:       "prime",
		binary:     "prime-agent",
		loginFile:  filepath.Join(".prime", "agent", "auth.json"),
		resumeFlag: "--resume",
		endEvent:   "agent_end",
		splitModel: true,
		// The first SIGINT goes to the group: see piKind.interruptGroup.
		interruptGroup: true,
		// PRIME_AGENT_TELEMETRY and DO_NOT_TRACK are the switches Prime's
		// own notice names.
		env: []string{"PRIME_AGENT_TELEMETRY=0", "DO_NOT_TRACK=1"},
	}
)

// PiOptions configures the pi adapter.
type PiOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. The local
	// login is looked for under it, and so is the executable, in .local/bin
	// (where the install helper puts it).
	Home string

	// Binary is the path of the executable. Empty looks for it on the PATH
	// of the turn's environment, then on the process's PATH, then in
	// <Home>/.local/bin. When set it is the only place looked at.
	Binary string

	// InstallCommand is the install helper; empty is bbraft-agents.
	InstallCommand string

	// IdleTimeout is how long a conversation's process lives on after its
	// turn; zero is 10 minutes.
	IdleTimeout time.Duration

	// AfterFunc is the clock for every timer of the adapter; nil is
	// time.AfterFunc. It returns the function that stops the timer.
	AfterFunc func(d time.Duration, f func()) (stop func() bool)
}

// piHarness is the engine's adapter: one long-lived rpc process per
// conversation.
type piHarness struct {
	kind       piKind
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	idle       time.Duration
	after      func(d time.Duration, f func()) (stop func() bool)

	mu     sync.Mutex
	closed bool
	procs  map[string]*piProc

	verMu  sync.Mutex
	verKey string
	verVal string
}

func newPiHarness(kind piKind, opts PiOptions) *piHarness {
	h := &piHarness{
		kind:   kind,
		log:    opts.Log,
		home:   opts.Home,
		binary: opts.Binary,
		after:  opts.AfterFunc,
		procs:  make(map[string]*piProc),
	}
	h.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	h.idle = cmp.Or(opts.IdleTimeout, piIdleTimeout)
	if h.log == nil {
		h.log = slog.New(slog.DiscardHandler)
	}
	if h.home == "" {
		h.home, _ = os.UserHomeDir()
	}
	if h.after == nil {
		h.after = claudeAfter
	}
	return h
}

// Provider is the canonical name of the harness.
func (h *piHarness) Provider() agentwire.Provider { return h.kind.provider }

// NativeSteer is true: a steer is a steer command to the running process.
func (h *piHarness) NativeSteer() bool { return true }

// Detect looks for the executable and its version, and for a local login
// (the auth file exists; its content is never read).
func (h *piHarness) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: h.kind.provider}
	if h.home != "" {
		fi, err := os.Stat(filepath.Join(h.home, h.kind.loginFile))
		st.LocalLogin = err == nil && fi.Mode().IsRegular()
	}
	bin, err := h.find(nil)
	if err != nil {
		return st
	}
	st.Installed = true
	st.Version = h.version(ctx, bin)
	return st
}

// find returns the executable: see [PiOptions].Binary.
func (h *piHarness) find(env []string) (string, error) {
	if h.binary != "" {
		if claudeExecutable(h.binary) {
			return h.binary, nil
		}
		return "", fs.ErrNotExist
	}
	for _, list := range []string{claudePathOf(env), os.Getenv("PATH")} {
		for _, dir := range filepath.SplitList(list) {
			if !filepath.IsAbs(dir) {
				continue
			}
			if p := filepath.Join(dir, h.kind.binary); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if h.home != "" {
		// Where images/agents/{pi,prime}.sh put it (M0's install logs).
		if p := filepath.Join(h.home, ".local", "bin", h.kind.binary); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// version runs `<binary> --version`, caching the answer per file.
func (h *piHarness) version(ctx context.Context, bin string) string {
	fi, err := os.Stat(bin)
	if err != nil {
		return ""
	}
	key := fmt.Sprintf("%s|%d|%d", bin, fi.ModTime().UnixNano(), fi.Size())
	h.verMu.Lock()
	if h.verKey == key {
		v := h.verVal
		h.verMu.Unlock()
		return v
	}
	h.verMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, piVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = h.env(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	v := openCodeVersion(string(out))
	if v != "" {
		h.verMu.Lock()
		h.verKey, h.verVal = key, v
		h.verMu.Unlock()
	}
	return v
}

// Install runs `bbraft-agents install <name>` and streams what it prints to
// out. The helper puts the harness into the user's home, so snapshots keep
// it.
func (h *piHarness) Install(ctx context.Context, out io.Writer) error {
	name := h.kind.name
	helper, err := exec.LookPath(h.installCmd)
	if err != nil {
		return errors.New(name + ": the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", h.kind.provider.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%s: the install was stopped: %w", name, ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("%s: the install failed with exit status %d", name, ee.ExitCode())
		}
		return errors.New(name + ": the install could not run")
	}
	if !h.Detect(ctx).Installed {
		return errors.New(name + ": the install ended but " + name + " is not found")
	}
	return nil
}

// Close ends every process of the adapter and waits for them to exit, at
// most piKillWait plus a second. The adapter takes no turn after. It
// implements [io.Closer], which the agent server calls when it stops.
func (h *piHarness) Close() error {
	h.mu.Lock()
	h.closed = true
	procs := slices.Collect(maps.Values(h.procs))
	h.mu.Unlock()
	for _, p := range procs {
		p.terminate()
	}
	limit := time.After(piKillWait + time.Second)
	for _, p := range procs {
		select {
		case <-p.done:
		case <-limit:
			return nil
		}
	}
	return nil
}

func (h *piHarness) forget(p *piProc) {
	h.mu.Lock()
	if h.procs[p.conv] == p {
		delete(h.procs, p.conv)
	}
	h.mu.Unlock()
}

// env is the environment of a process: the turn's, plus the kind's.
//
// TODO(M0b): both read the user's models.json (~/.pi/agent, ~/.prime/agent)
// where the agent server's config merge names the provider's base URL and
// key variable; M0 recorded no per-run override that leaves that file alone
// (pi's --agent-dir and PI_CODING_AGENT_DIR would hide the user's config
// and login), so none is passed.
func (h *piHarness) env(env []string) []string {
	var out []string
	if env == nil {
		out = os.Environ()
	} else {
		out = slices.Clone(env)
	}
	return append(out, h.kind.env...)
}

// args is the command line of a conversation's process. Nothing of the
// turn but the model, the effort and the session id is in it; the prompt is
// only ever a line on stdin. For Prime a model "vendor/id" is passed as
// --provider vendor --model id; for pi it is passed whole (--model takes
// provider/id).
func (h *piHarness) args(spec TurnSpec, resume bool) []string {
	args := []string{"--mode", "rpc"}
	if spec.Model != "" {
		if prov, model, ok := strings.Cut(spec.Model, "/"); ok && h.kind.splitModel && prov != "" && model != "" {
			args = append(args, "--provider", prov, "--model", model)
		} else {
			args = append(args, "--model", spec.Model)
		}
	}
	if spec.ReasoningEffort != "" {
		args = append(args, "--thinking", spec.ReasoningEffort)
	}
	if resume && spec.SessionID != "" {
		args = append(args, h.kind.resumeFlag, spec.SessionID)
	}
	return args
}

// Start begins a turn: it hands the prompt to the conversation's process
// (a prompt command), starting one when there is none that fits. It returns
// once the process answered the command.
func (h *piHarness) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	name := h.kind.name
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) {
		return nil, errors.New(name + ": the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New(name + ": the model name is not valid")
	}
	if !claudeArgOK(spec.ReasoningEffort) {
		return nil, errors.New(name + ": the reasoning effort is not valid")
	}
	bin, err := h.find(spec.Env)
	if err != nil {
		return nil, errors.New(name + ": " + name + " is not installed")
	}
	for attempt := 0; ; attempt++ {
		p, notice, err := h.process(ctx, spec, bin)
		if err != nil {
			return nil, err
		}
		t, err := p.begin(ctx, spec, notice)
		if errors.Is(err, errPiRetired) && attempt == 0 {
			continue
		}
		if err != nil {
			return nil, err
		}
		return t, nil
	}
}

// process returns the conversation's live process when it fits the turn,
// else ends it and starts a new one. notice is set when the turn's session
// could not be resumed and a new one started.
func (h *piHarness) process(ctx context.Context, spec TurnSpec, bin string) (p *piProc, notice bool, err error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, false, h.err(errPiClosed)
	}
	old := h.procs[spec.ConversationID]
	h.mu.Unlock()
	if old != nil {
		if old.reusable(spec) {
			return old, false, nil
		}
		if err := h.end(ctx, old); err != nil {
			return nil, false, err
		}
	}
	p, err = h.spawnInit(ctx, spec, bin, spec.SessionID != "")
	if spec.SessionID == "" {
		return p, false, err
	}
	// A resume that the process refused (it exits, or opens another
	// session) starts a new session once.
	if err == nil && p.sessionNow() == spec.SessionID {
		return p, false, nil
	}
	if ctx.Err() != nil {
		if p != nil {
			h.end(context.Background(), p)
		}
		return nil, false, h.err(ctx.Err())
	}
	if p != nil {
		if err := h.end(ctx, p); err != nil {
			return nil, false, err
		}
	}
	h.log.Debug(h.kind.name+": the session could not be resumed, starting a new one", "conversation", spec.ConversationID)
	p, err = h.spawnInit(ctx, spec, bin, false)
	return p, err == nil, err
}

// err prefixes an error with the harness's name.
func (h *piHarness) err(err error) error {
	return fmt.Errorf("%s: %w", h.kind.name, err)
}

// end terminates p and waits for it to exit.
func (h *piHarness) end(ctx context.Context, p *piProc) error {
	p.terminate()
	select {
	case <-p.done:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(piKillWait + 10*time.Second):
		return errors.New(h.kind.name + ": the previous process did not exit")
	}
	h.forget(p)
	return nil
}

// spawnInit starts a process, registers it and reads its state (the session
// id and model). A process whose state cannot be read is ended.
func (h *piHarness) spawnInit(ctx context.Context, spec TurnSpec, bin string, resume bool) (*piProc, error) {
	p, err := h.spawn(spec, bin, resume)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		p.terminate()
		return nil, h.err(errPiClosed)
	}
	h.procs[spec.ConversationID] = p
	h.mu.Unlock()
	if err := p.initialize(ctx, spec); err != nil {
		p.terminate()
		h.forget(p)
		return nil, err
	}
	return p, nil
}

// piExitText says how a process ended, in words.
func piExitText(name string, err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the " + name + " process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the %s process exited with status %d", name, ps.ExitCode())
	}
	if err != nil {
		return "the " + name + " process ended unexpectedly"
	}
	return "the " + name + " process exited"
}

// piStartError says in words why a process did not start.
func piStartError(name string, err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New(name + ": could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New(name + ": could not start the process: permission denied")
	default:
		return errors.New(name + ": could not start the process")
	}
}

// piProc is one rpc process, the one of a conversation.
type piProc struct {
	h    *piHarness
	conv string
	cwd  string

	// model and effort are what the process was started with, envKey the
	// sorted environment: a turn that differs in any gets a new process.
	model   string
	effort  string
	envKey  []string
	secrets []string

	cmd    *exec.Cmd
	pid    int
	stdin  *os.File
	stdout *os.File
	stderr *os.File

	done    chan struct{} // closed once the process was reaped
	gone    chan struct{} // closed once its output was read to the end
	errDone chan struct{}

	wmu sync.Mutex // serializes the writes to stdin

	mu      sync.Mutex
	nextID  int64
	pending map[string]chan piReply
	// refusal holds what runs in the reader when the answer to a command is
	// a refusal, before the reader goes on to the next line.
	refusal map[string]func()
	cur     *piTurn
	session string
	modelID string
	exit    string
	head    []byte
	reaped  bool
	retired bool
	idleGen int
	idleOff func() bool
}

// spawn starts a process for the turn's conversation.
func (h *piHarness) spawn(spec TurnSpec, bin string, resume bool) (*piProc, error) {
	name := h.kind.name
	var pipes []*os.File
	closeAll := func() {
		for _, f := range pipes {
			f.Close()
		}
	}
	mk := func() (r, w *os.File, err error) {
		r, w, err = os.Pipe()
		if err == nil {
			pipes = append(pipes, r, w)
		}
		return
	}
	inR, inW, err := mk()
	if err != nil {
		return nil, errors.New(name + ": could not make a pipe")
	}
	outR, outW, err := mk()
	if err != nil {
		closeAll()
		return nil, errors.New(name + ": could not make a pipe")
	}
	errR, errW, err := mk()
	if err != nil {
		closeAll()
		return nil, errors.New(name + ": could not make a pipe")
	}
	cmd := exec.Command(bin, h.args(spec, resume)...)
	cmd.Dir = spec.Cwd
	cmd.Env = h.env(spec.Env)
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW
	// Its own process group, so the escalation reaches the tools it runs.
	// The unit's cgroup is the backstop for a tool in a session of its own.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = cmd.Start()
	inR.Close()
	outW.Close()
	errW.Close()
	if err != nil {
		inW.Close()
		outR.Close()
		errR.Close()
		return nil, piStartError(name, err)
	}
	p := &piProc{
		h:       h,
		conv:    spec.ConversationID,
		cwd:     spec.Cwd,
		model:   spec.Model,
		effort:  spec.ReasoningEffort,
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
		pending: make(map[string]chan piReply),
		refusal: make(map[string]func()),
	}
	h.log.Debug(name+": process started", "conversation", p.conv, "pid", p.pid, "resume", resume)
	go p.reap()
	go p.readStderr()
	go p.readLoop()
	return p, nil
}

// reap waits for the process to exit and records how it ended.
func (p *piProc) reap() {
	err := p.cmd.Wait()
	p.mu.Lock()
	p.reaped = true
	p.exit = piExitText(p.h.kind.name, err, p.cmd.ProcessState)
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
func (p *piProc) readStderr() {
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

// signalGroup sends sig to the process's group, also after the leader was
// reaped: the group's other members are still there to be ended.
func (p *piProc) signalGroup(sig syscall.Signal) { syscall.Kill(-p.pid, sig) }

// terminate retires the process and ends it: SIGTERM to its group, then
// SIGKILL after piKillWait.
func (p *piProc) terminate() {
	p.retire()
	p.killGroup()
}

func (p *piProc) retire() {
	p.mu.Lock()
	p.retired = true
	p.stopIdleLocked()
	p.mu.Unlock()
}

func (p *piProc) killGroup() {
	p.signalGroup(syscall.SIGTERM)
	p.h.after(piKillWait, func() { p.signalGroup(syscall.SIGKILL) })
}

// escalate ends a process whose turn did not stop after the first SIGINT:
// SIGINT to its group, then SIGTERM and SIGKILL, piKillWait apart.
func (p *piProc) escalate() {
	p.retire()
	p.signalGroup(syscall.SIGINT)
	p.h.after(piKillWait, p.killGroup)
}

// reusable reports whether the process can take the turn: alive, idle, on
// the turn's session and directory, with the same environment, model and
// effort (they are flags of the process).
func (p *piProc) reusable(spec TurnSpec) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.reaped && !p.retired && p.cur == nil &&
		p.session != "" && p.session == spec.SessionID && p.cwd == spec.Cwd &&
		p.model == spec.Model && p.effort == spec.ReasoningEffort &&
		slices.Equal(p.envKey, slices.Sorted(slices.Values(spec.Env)))
}

func (p *piProc) current() *piTurn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur
}

func (p *piProc) sessionNow() (id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.session
}

func (p *piProc) modelNow() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.modelID
}

func (p *piProc) stopIdleLocked() {
	p.idleGen++
	if p.idleOff != nil {
		p.idleOff()
		p.idleOff = nil
	}
}

func (p *piProc) startIdleLocked() {
	p.stopIdleLocked()
	gen := p.idleGen
	p.idleOff = p.h.after(p.h.idle, func() { p.idleExpired(gen) })
}

func (p *piProc) idleExpired(gen int) {
	p.mu.Lock()
	if gen != p.idleGen || p.cur != nil || p.reaped || p.retired {
		p.mu.Unlock()
		return
	}
	p.retired = true
	p.mu.Unlock()
	p.h.log.Debug(p.h.kind.name+": ending an idle process", "conversation", p.conv, "pid", p.pid)
	p.killGroup()
}

// goneText says why the process ended, with the first line of its standard
// error when it has one.
func (p *piProc) goneText(extra []string) string {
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
		exit = "the " + p.h.kind.name + " process ended"
	}
	if d := claudeDetail(head, append(slices.Clone(p.secrets), extra...)); d != "" {
		return exit + ": " + d
	}
	return exit
}

// write writes one line to the process's stdin within ctx and the bound.
func (p *piProc) write(ctx context.Context, line []byte, bound time.Duration) error {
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
		return fmt.Errorf("%s: the message was not delivered: %w", p.h.kind.name, cerr)
	}
	return errors.New(p.h.kind.name + ": the message could not be written to the process")
}

// piCommand is a command for the process.
type piCommand struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Message string `json:"message,omitzero"`
}

// piReply is the answer to a command.
type piReply struct {
	ok   bool
	data jsontext.Value
	text string
}

// piRefused is the error of an answer with success false.
type piRefused struct{ text string }

func (e *piRefused) Error() string { return "the command was refused" }

// call sends a command and waits for its answer, within ctx and the bound.
// An error after the command was written wraps errPiNoAnswer, unless it is
// the answer's own (*piRefused).
func (p *piProc) call(ctx context.Context, typ, message string, bound time.Duration, onRefused ...func()) (jsontext.Value, error) {
	p.mu.Lock()
	p.nextID++
	id := "bb-" + strconv.FormatInt(p.nextID, 10)
	ch := make(chan piReply, 1)
	p.pending[id] = ch
	if len(onRefused) > 0 {
		p.refusal[id] = onRefused[0]
	}
	p.mu.Unlock()
	drop := func() {
		p.mu.Lock()
		delete(p.pending, id)
		delete(p.refusal, id)
		p.mu.Unlock()
	}
	select {
	case <-p.gone:
		drop()
		return nil, errPiGone
	default:
	}
	line, err := json.Marshal(piCommand{Type: typ, ID: id, Message: strings.ToValidUTF8(message, "\uFFFD")})
	if err != nil {
		drop()
		return nil, errors.New(p.h.kind.name + ": the command cannot be encoded")
	}
	if err := p.write(ctx, append(line, '\n'), bound); err != nil {
		drop()
		return nil, err
	}
	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case r := <-ch:
		if !r.ok {
			return nil, &piRefused{text: r.text}
		}
		return r.data, nil
	case <-p.gone:
		drop()
		return nil, fmt.Errorf("%w: %w", errPiNoAnswer, errPiGone)
	case <-ctx.Done():
		drop()
		return nil, fmt.Errorf("%w: %s: %w", errPiNoAnswer, typ, ctx.Err())
	case <-timer.C:
		drop()
		return nil, fmt.Errorf("%w: %s in time", errPiNoAnswer, typ)
	}
}

// piState is the data of the answer to get_state.
type piState struct {
	SessionID string `json:"sessionId"`
	Model     struct {
		ID string `json:"id"`
	} `json:"model"`
}

// initialize reads the process's state: its session id and model.
func (p *piProc) initialize(ctx context.Context, spec TurnSpec) error {
	name := p.h.kind.name
	data, err := p.call(ctx, "get_state", "", piRequestTimeout)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("%s: the process did not start: %w", name, ctx.Err())
		}
		if errors.Is(err, errPiGone) {
			return errors.New(name + ": the process did not start: " + p.goneText(nil))
		}
		return errors.New(name + ": the process did not answer its first command")
	}
	var st piState
	if json.Unmarshal(data, &st, claudeDecode()) != nil || st.SessionID == "" || !claudeArgOK(st.SessionID) {
		return errors.New(name + ": the process answered without a session")
	}
	p.mu.Lock()
	p.session = st.SessionID
	p.modelID = cmp.Or(cleanLabel(st.Model.ID, agentwire.MaxIDLen), cleanLabel(spec.Model, agentwire.MaxIDLen))
	p.mu.Unlock()
	return nil
}

// resumeNotice is the first message of a turn whose session could not be
// resumed, so that it started a new one.
func (h *piHarness) resumeNotice() string {
	return "The earlier " + h.kind.name + " session could not be resumed, so this turn started a new session."
}

// begin makes the turn of spec: it sends the prompt and waits for its
// answer.
func (p *piProc) begin(ctx context.Context, spec TurnSpec, notice bool) (*piTurn, error) {
	name := p.h.kind.name
	t := &piTurn{
		p:       p,
		ch:      make(chan Happening, 256),
		learned: spec.SessionID,
		secrets: slices.Concat(p.secrets, specTextSecrets(spec)),
		calls:   make(map[string]bool),
		results: make(map[string]bool),
		tools:   make(map[string]bool),
	}
	if notice {
		t.notice = p.h.resumeNotice()
	}
	p.mu.Lock()
	if p.reaped || p.retired {
		p.mu.Unlock()
		return nil, errPiRetired
	}
	if p.cur != nil {
		p.mu.Unlock()
		return nil, errors.New(name + ": the conversation has a turn in progress")
	}
	p.stopIdleLocked()
	p.cur = t
	p.mu.Unlock()

	stop := context.AfterFunc(ctx, t.cancel)
	t.mu.Lock()
	t.stopCtx = stop
	t.mu.Unlock()

	prompt := spec.Prompt
	if notice {
		prompt = spec.freshPrompt() // a new session needs the whole conversation
	}
	_, err := p.call(ctx, "prompt", prompt, piRequestTimeout)
	if err == nil {
		return t, nil
	}
	// A turn that already ended (the process died) has said so.
	if t.isEnded() {
		return t, nil
	}
	stop()
	p.mu.Lock()
	if p.cur == t {
		p.cur = nil
	}
	p.mu.Unlock()
	p.terminate()
	switch {
	case ctx.Err() != nil:
		return nil, fmt.Errorf("%s: the prompt was not delivered: %w", name, ctx.Err())
	case errors.Is(err, errPiGone):
		return nil, errors.New(name + ": the prompt was not delivered: " + p.goneText(t.secrets))
	}
	if re, ok := errors.AsType[*piRefused](err); ok {
		return nil, errors.New(name + ": the prompt was refused: " + cmp.Or(claudeDetail(re.text, t.secrets), "an error"))
	}
	return nil, fmt.Errorf("%s: the prompt was not delivered: %w", name, err)
}

// readLoop reads the process's output until it ends, then fails the
// commands waiting for an answer and ends the turn that was in progress.
func (p *piProc) readLoop() {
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
	case <-time.After(piKillWait):
		p.signalGroup(syscall.SIGKILL)
		<-p.done
	}
	p.mu.Lock()
	t := p.cur
	wasRetired := p.retired
	p.retired = true
	p.stopIdleLocked()
	clear(p.pending)
	clear(p.refusal)
	p.mu.Unlock()
	if !wasRetired {
		// It ended by itself. What it started may live on (tools of a
		// run): end the group.
		p.killGroup()
	}
	close(p.gone)
	p.h.forget(p)
	if t != nil {
		t.processGone()
	}
}

// piEvent is one line of the process's output, with the fields the adapter
// reads.
type piEvent struct {
	Type    string         `json:"type"`
	ID      string         `json:"id"`
	Success *bool          `json:"success"`
	Error   jsontext.Value `json:"error"`
	Data    jsontext.Value `json:"data"`
	Message jsontext.Value `json:"message"`
	Aborted bool           `json:"aborted"`

	Update *piUpdate `json:"assistantMessageEvent"`

	ToolCallID string         `json:"toolCallId"`
	ToolName   string         `json:"toolName"`
	Args       jsontext.Value `json:"args"`
	Result     jsontext.Value `json:"result"`
	IsError    bool           `json:"isError"`
}

// piUpdate is the assistantMessageEvent of a message_update.
type piUpdate struct {
	Type     string `json:"type"`
	Delta    string `json:"delta"`
	ToolCall *struct {
		ID        string         `json:"id"`
		Name      string         `json:"name"`
		Arguments jsontext.Value `json:"arguments"`
	} `json:"toolCall"`
}

// piMessage is a message of message_start and message_end.
type piMessage struct {
	Role         string         `json:"role"`
	Content      jsontext.Value `json:"content"`
	Model        string         `json:"model"`
	StopReason   string         `json:"stopReason"`
	ErrorMessage string         `json:"errorMessage"`
}

// piPart is a part of a message's or a result's content.
type piPart struct {
	Type      string         `json:"type"`
	Text      string         `json:"text"`
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments jsontext.Value `json:"arguments"`
	Data      string         `json:"data"`
	MimeType  string         `json:"mimeType"`
}

// piParts decodes a content: an array of parts, or a plain string.
func piParts(v jsontext.Value) []piPart {
	if s := claudeString(v); s != "" {
		return []piPart{{Type: "text", Text: s}}
	}
	var parts []piPart
	if len(v) == 0 || json.Unmarshal(v, &parts, claudeDecode()) != nil {
		return nil
	}
	return parts
}

// piText joins the text parts.
func piText(parts []piPart) string {
	var texts []string
	for _, c := range parts {
		if c.Type == "text" {
			texts = append(texts, c.Text)
		}
	}
	return strings.Join(texts, "")
}

// handle routes one line of the process's output.
func (p *piProc) handle(line []byte) {
	var ev piEvent
	if err := json.Unmarshal(line, &ev, claudeDecode()); err != nil {
		p.h.log.Debug(p.h.kind.name+": skipped a line that is not an event", "conversation", p.conv, "bytes", len(line))
		return
	}
	if ev.Type == "response" {
		p.answer(&ev)
		return
	}
	t := p.current()
	if t == nil {
		p.betweenTurns(ev.Type)
		return
	}
	t.event(&ev)
}

// answer hands the answer to the command waiting for it.
func (p *piProc) answer(ev *piEvent) {
	p.mu.Lock()
	ch, ok := p.pending[ev.ID]
	onRefused := p.refusal[ev.ID]
	delete(p.pending, ev.ID)
	delete(p.refusal, ev.ID)
	p.mu.Unlock()
	if !ok {
		return
	}
	r := piReply{ok: ev.Success != nil && *ev.Success, data: slices.Clone(ev.Data)}
	if !r.ok {
		r.text = claudeString(ev.Error)
		if onRefused != nil {
			onRefused()
		}
	}
	ch <- r
}

// betweenTurns handles an event that arrives while no turn is current. Work
// (a run starting, a message) is a run nobody reads, such as a steer the
// process took as a run of its own after ours ended: the process is retired
// and never used again.
func (p *piProc) betweenTurns(typ string) {
	switch typ {
	case "agent_start", "turn_start", "message_start":
	default:
		return
	}
	p.mu.Lock()
	first := !p.retired
	p.mu.Unlock()
	if first {
		p.h.log.Warn(p.h.kind.name+": a run's work came between turns; the process is retired", "conversation", p.conv, "pid", p.pid, "event", typ)
	}
	p.terminate()
}

// piSteer is a steer sent to a turn (or being sent, or held). It counts as
// consumed once the process echoed it as a user message and then started an
// assistant message.
type piSteer struct {
	id       string
	text     string
	held     bool // not sent: the harness takes no steer while a tool runs
	echoed   bool
	consumed bool
}

// piMsg is an assistant message of the turn.
type piMsg struct {
	id   string
	text strings.Builder
	done bool
}

// piTurn is a turn of a conversation. Its happenings are made by the
// process's reader alone (and by Steer's callers for nothing), so they come
// in the order of its output.
type piTurn struct {
	p  *piProc
	ch chan Happening

	// rmu serializes the handling of events with the end by timeout: the
	// fields below it are touched under it.
	rmu sync.Mutex

	// Touched under rmu.
	begun      bool
	learned    string
	promptSeen bool
	msg        *piMsg
	calls      map[string]bool
	results    map[string]bool
	lastErr    string
	aborted    bool

	mu          sync.Mutex
	notice      string
	ended       bool
	interrupted bool
	secrets     []string
	steers      []*piSteer
	tools       map[string]bool // tool calls executing now
	stopCtx     func() bool
	timers      []func() bool
}

// Happenings is the stream of the turn.
func (t *piTurn) Happenings() <-chan Happening { return t.ch }

func (t *piTurn) isEnded() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ended
}

func (t *piTurn) emit(h Happening) { t.ch <- h }

// begin sends TurnStarted at the first event of the turn, then the session
// id, then the notice of a session that could not be resumed.
func (t *piTurn) begin() {
	if t.begun {
		return
	}
	t.begun = true
	session, model := t.p.sessionNow(), t.p.modelNow()
	t.emit(TurnStarted{Model: model})
	if session != "" && session != t.learned {
		t.learned = session
		t.emit(SessionLearned{ID: session})
	}
	t.mu.Lock()
	notice := t.notice
	t.mu.Unlock()
	if notice != "" {
		t.emit(MessageDone{MessageID: uuid.NewV7().String(), Text: notice})
	}
}

// settleTimeout ends the turn of a run whose agent_end was not followed by
// agent_settled.
func (t *piTurn) settleTimeout() {
	t.rmu.Lock()
	defer t.rmu.Unlock()
	if !t.isEnded() {
		t.completed()
	}
}

// event maps one event to happenings. Unknown types are ignored.
func (t *piTurn) event(ev *piEvent) {
	t.rmu.Lock()
	defer t.rmu.Unlock()
	switch ev.Type {
	case "agent_start", "turn_start", "turn_end":
		t.begin()
	case "message_start":
		t.begin()
		var m piMessage
		if json.Unmarshal(ev.Message, &m, claudeDecode()) != nil {
			return
		}
		switch m.Role {
		case "assistant":
			t.assistantStart()
		case "user":
			t.echo(piText(piParts(m.Content)))
		}
	case "message_update":
		t.begin()
		if ev.Update == nil {
			return
		}
		switch ev.Update.Type {
		case "text_delta":
			t.delta(ev.Update.Delta)
		case "toolcall_end":
			if tc := ev.Update.ToolCall; tc != nil {
				t.call(tc.ID, tc.Name, tc.Arguments)
			}
		}
	case "message_end":
		t.begin()
		var m piMessage
		if json.Unmarshal(ev.Message, &m, claudeDecode()) != nil {
			return
		}
		if m.Role == "assistant" {
			t.assistantEnd(&m)
		}
	case "tool_execution_start":
		t.begin()
		t.call(ev.ToolCallID, ev.ToolName, ev.Args)
		t.mu.Lock()
		t.tools[ev.ToolCallID] = true
		t.mu.Unlock()
	case "tool_execution_end":
		t.begin()
		t.toolEnd(ev)
	case "agent_end":
		t.begin()
		if t.p.h.kind.endEvent == "agent_end" {
			t.completed()
			return
		}
		// A harness that settles after agent_end may never do: the turn
		// ends without it after piSettleWait. TODO(M0b): whether Prime's
		// subagents put nested agent_end lines on stdout (Prime ends on
		// agent_end, so one would end the turn early).
		stop := t.p.h.after(piSettleWait, t.settleTimeout)
		t.mu.Lock()
		if t.ended {
			t.mu.Unlock()
			stop()
			return
		}
		t.timers = append(t.timers, stop)
		t.mu.Unlock()
	case "agent_settled":
		t.begin()
		t.aborted = t.aborted || ev.Aborted
		if t.p.h.kind.endEvent == "agent_settled" {
			t.completed()
		}
	}
}

// assistantStart notes that an assistant message began. One that streamed
// and never ended is closed first.
func (t *piTurn) assistantStart() {
	t.flush()
	t.msg = &piMsg{id: uuid.NewV7().String()}
	// Any message that starts after a steer's echo is the harness working
	// with the steer in its context.
	t.mu.Lock()
	for _, s := range t.steers {
		if s.echoed {
			s.consumed = true
		}
	}
	t.mu.Unlock()
}

// delta appends text to the open message.
func (t *piTurn) delta(text string) {
	if text == "" {
		return
	}
	if t.msg == nil || t.msg.done {
		t.msg = &piMsg{id: uuid.NewV7().String()}
	}
	t.msg.text.WriteString(text)
	t.emit(TextDelta{MessageID: t.msg.id, Text: text})
}

// flush closes a message that streamed text and never ended.
func (t *piTurn) flush() {
	if m := t.msg; m != nil && !m.done && m.text.Len() > 0 {
		m.done = true
		t.emit(MessageDone{MessageID: m.id, Text: m.text.String(), Model: t.p.modelNow()})
	}
}

// messageID is the id of the message a tool call belongs to.
func (t *piTurn) messageID() string {
	if t.msg == nil {
		t.msg = &piMsg{id: uuid.NewV7().String()}
	}
	return t.msg.id
}

// assistantEnd maps message_end of an assistant message: its whole text and
// any tool call that was not seen as an update.
func (t *piTurn) assistantEnd(m *piMessage) {
	parts := piParts(m.Content)
	if t.msg == nil {
		t.msg = &piMsg{id: uuid.NewV7().String()}
	}
	msg := t.msg
	if !msg.done {
		msg.done = true
		if text := cmp.Or(piText(parts), msg.text.String()); text != "" {
			t.emit(MessageDone{MessageID: msg.id, Text: text, Model: cmp.Or(cleanLabel(m.Model, agentwire.MaxIDLen), t.p.modelNow())})
		}
	}
	for _, c := range parts {
		if c.Type == "toolCall" {
			t.call(c.ID, c.Name, c.Arguments)
		}
	}
	switch m.StopReason {
	case "error":
		t.lastErr = cmp.Or(m.ErrorMessage, "the model call failed")
	case "aborted":
		t.aborted = true
	default:
		t.lastErr = ""
	}
}

// call sends the tool call id, once.
func (t *piTurn) call(id, name string, args jsontext.Value) {
	if id == "" || t.calls[id] {
		return
	}
	t.calls[id] = true
	if len(args) == 0 || !args.IsValid() {
		args = nil
	}
	t.emit(ToolCall{MessageID: t.messageID(), CallID: id, Name: cleanLabel(name, 128), Input: slices.Clone(args)})
}

// toolEnd maps tool_execution_end: the result of a tool call. A steer held
// while the tool ran is sent when no tool runs any more.
func (t *piTurn) toolEnd(ev *piEvent) {
	t.mu.Lock()
	delete(t.tools, ev.ToolCallID)
	idle := len(t.tools) == 0
	t.mu.Unlock()
	if ev.ToolCallID != "" && !t.results[ev.ToolCallID] {
		t.call(ev.ToolCallID, ev.ToolName, ev.Args)
		t.results[ev.ToolCallID] = true
		var res struct {
			Content jsontext.Value `json:"content"`
		}
		var text string
		var images []Image
		if len(ev.Result) > 0 && json.Unmarshal(ev.Result, &res, claudeDecode()) == nil {
			parts := piParts(res.Content)
			text = piText(parts)
			for _, c := range parts {
				if c.Type != "image" {
					continue
				}
				if b, err := base64.StdEncoding.DecodeString(c.Data); err == nil && len(b) > 0 {
					images = append(images, Image{MediaType: cleanLabel(c.MimeType, 128), Data: b})
				}
			}
		}
		t.emit(ToolResult{CallID: ev.ToolCallID, Content: text, IsError: ev.IsError, Images: images})
	}
	if idle {
		t.sendHeld()
	}
}

// sendHeld sends the steers that were held while a tool ran, in order, from
// one goroutine. Not from the reader itself: a process that does not read
// its stdin must not stop the reading of its stdout. A steer is skipped once
// the turn was interrupted or ended (checked right before each write); a
// refused, lost or skipped one stays unconsumed, so the turn lists it in
// Unacted.
func (t *piTurn) sendHeld() {
	t.mu.Lock()
	var send []*piSteer
	for _, s := range t.steers {
		if s.held {
			send = append(send, s)
		}
	}
	t.mu.Unlock()
	if len(send) == 0 {
		return
	}
	go func() {
		for _, s := range send {
			t.mu.Lock()
			skip := t.ended || t.interrupted
			if !skip {
				s.held = false
			}
			t.mu.Unlock()
			if skip {
				return
			}
			if _, err := t.p.call(context.Background(), "steer", s.text, steerTimeout); err != nil {
				t.p.h.log.Debug(t.p.h.kind.name+": a held steer was not taken", "conversation", t.p.conv)
			}
		}
	}()
}

// echo notes a user message: the prompt's (the turn's first), or the echo of
// the oldest steer, sent before it and not echoed yet, whose text it is.
// M0 recorded no message id on the echo, so the text is what matches; a
// steer that is never matched stays unacted (the safe side).
func (t *piTurn) echo(text string) {
	if !t.promptSeen {
		t.promptSeen = true
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, s := range t.steers {
		if !s.echoed && !s.held && s.text == text {
			s.echoed = true
			return
		}
	}
}

// Steer sends a steer command to the running turn and returns once the
// process accepted it. A harness that takes no steer while a tool runs gets
// it when the tool ended; the turn lists it in Unacted if the turn ends
// before that or before its echo.
func (t *piTurn) Steer(ctx context.Context, id, message string) error {
	name := t.p.h.kind.name
	rec := &piSteer{id: id, text: strings.ToValidUTF8(message, "\uFFFD")}
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return fmt.Errorf("%s: %w", name, errPiTurnOver)
	}
	// Listed before it is sent: a turn that ends while the command is out
	// lists it in Unacted.
	t.steers = append(t.steers, rec)
	t.secrets = append(t.secrets, claudeTextSecrets(message)...)
	if !t.p.h.kind.steerInTool && len(t.tools) > 0 {
		rec.held = true
		t.mu.Unlock()
		return nil
	}
	t.mu.Unlock()
	// A refusal drops the record in the reader, before it reads the next
	// line: a run that ends right after must not list a steer the harness
	// refused.
	drop := func() {
		t.mu.Lock()
		t.steers = slices.DeleteFunc(t.steers, func(s *piSteer) bool { return s == rec })
		t.mu.Unlock()
	}
	_, err := t.p.call(ctx, "steer", message, steerTimeout, drop)
	if err == nil {
		return nil
	}
	if !errors.Is(err, errPiNoAnswer) {
		// Refused, or never written: the process does not have it.
		drop()
	}
	// Written but not answered: the process may have taken it, so its record
	// stays and the turn lists it in Unacted unless its echo comes.
	if _, refused := errors.AsType[*piRefused](err); refused {
		return errors.New(name + ": the harness refused the message")
	}
	if errors.Is(err, errPiGone) {
		return errors.New(name + ": the message was not delivered: the process ended")
	}
	if errors.Is(err, errPiNoAnswer) {
		if cerr := ctx.Err(); cerr != nil {
			return fmt.Errorf("%s: the message was sent but not answered: %w", name, cerr)
		}
		return errors.New(name + ": the message was sent but not answered")
	}
	return err
}

// Interrupt sends SIGINT to the process (not to its group, unless the kind
// says so: its tools are not asked to stop with it), unless it was reaped; a turn that has not ended after
// piInterruptWait gets the process group ended: SIGINT, then SIGTERM and
// SIGKILL.
//
// TODO(M0b): M0 recorded no rpc "abort" or "clear_queue" command; try them
// before the signal, and whether the process survives SIGINT with its turn
// ended (the adapter handles both: the turn ends interrupted, or the
// process exits).
func (t *piTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.ended || t.interrupted {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	t.mu.Unlock()
	p := t.p
	p.mu.Lock()
	reaped := p.reaped
	p.mu.Unlock()
	if !reaped {
		if p.h.kind.interruptGroup {
			syscall.Kill(-p.pid, syscall.SIGINT)
		} else {
			p.cmd.Process.Signal(syscall.SIGINT) // pidfd: never a reused pid (see claudeProc.signalLeader)
		}
	}
	stop := p.h.after(piInterruptWait, func() {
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
func (t *piTurn) cancel() {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.interrupted = true
	t.mu.Unlock()
	t.p.terminate()
}

// unactedLocked lists the steers not consumed; t.mu is held.
func (t *piTurn) unactedLocked() []string {
	var out []string
	for _, s := range t.steers {
		if !s.consumed {
			out = append(out, s.id)
		}
	}
	return out
}

// completed maps the end of the run.
func (t *piTurn) completed() {
	p := t.p
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	t.ended = true
	interrupted := t.interrupted || t.aborted
	unacted := t.unactedLocked()
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()

	t.flush()
	e := TurnEnded{Model: p.modelNow(), Unacted: unacted}
	switch {
	case interrupted:
		e.Status = agentwire.PromptInterrupted
	case t.lastErr != "":
		e.Status = agentwire.PromptFailed
		e.Error = p.h.kind.name + " ended the turn with an error"
		if d := claudeDetail(t.lastErr, secrets); d != "" {
			e.Error += ": " + d
		}
	default:
		e.Status = agentwire.PromptFinished
	}
	if len(unacted) > 0 {
		// The process may hold those messages and run them as a run of its
		// own that nobody reads: it is retired, and the continuation resumes
		// the session in a new one.
		p.terminate()
	}
	t.finish(e)
}

// processGone ends the turn of a process that exited before the run ended.
func (t *piTurn) processGone() {
	t.rmu.Lock()
	defer t.rmu.Unlock()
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
	t.begin()
	t.flush()
	t.finish(e)
}

// finish sends the end of the turn and closes it; the process, when it
// lives on, starts its idle time.
func (t *piTurn) finish(e TurnEnded) {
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
