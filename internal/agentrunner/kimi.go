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

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// kimiIdleTimeout is how long the process of a conversation lives on after
// its turn ended.
const kimiIdleTimeout = 10 * time.Minute

// kimiInterruptWait is how long a turn gets, after session/cancel, to end;
// then the process group gets SIGINT.
const kimiInterruptWait = claudeInterruptWait

// kimiKillWait is the time between the steps of the signal escalation:
// SIGINT, SIGTERM, SIGKILL.
const kimiKillWait = claudeKillWait

// kimiRequestTimeout bounds a request of the handshake and of the session's
// setup, and the write of a prompt (a prompt over the pipe's 64 KiB waits for
// a process that is slow to read).
const kimiRequestTimeout = 60 * time.Second

// kimiReplyWriteTimeout bounds the answer to a request of the agent and the
// write of session/cancel.
const kimiReplyWriteTimeout = 5 * time.Second

// kimiVersionTimeout bounds `kimi --version`.
const kimiVersionTimeout = 10 * time.Second

// kimiResumeNotice is the first message of a turn whose session could not be
// loaded, so that it started a new one.
const kimiResumeNotice = "The earlier Kimi session could not be loaded, so this turn started a new session."

// kimiErrNoMethod is the JSON-RPC code of the answer to a request of the
// agent this client does not serve.
const kimiErrNoMethod = -32601

// kimiErrInternal is the JSON-RPC code of an internal error.
const kimiErrInternal = -32603

// kimiMaxSessionID bounds the length of a session id.
const kimiMaxSessionID = 256

var (
	// errKimiTurnOver is what Steer of a turn that ended returns.
	errKimiTurnOver = errors.New("kimi: the turn is over")
	// errKimiRetired is what begin returns for a process that was retired
	// before the turn took it: Start then starts a new one.
	errKimiRetired = errors.New("kimi: the process was retired before the turn")
	// errKimiClosed is what Start returns after Close.
	errKimiClosed = errors.New("kimi: the adapter is closed")
	// errKimiGone is what a request gets when the process's output ended.
	errKimiGone = errors.New("kimi: the process ended")
	// errKimiNoAnswer wraps the error of a request that was written but not
	// answered (in time, or before the process ended).
	errKimiNoAnswer = errors.New("kimi: the request was sent but not answered")
)

// KimiOptions configures the Kimi adapter.
type KimiOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. kimi is
	// looked for under it, in .kimi-code/bin (where its installer puts it).
	Home string

	// Binary is the path of the kimi executable. Empty looks for kimi on the
	// PATH of the turn's environment, then on the process's PATH, then in
	// <Home>/.kimi-code/bin. When set it is the only place looked at.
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

	// DesktopUnit is the image's desktop unit file; empty is
	// [DesktopUnitFile]. While it exists every session gets the computer-use
	// MCP server in its mcpServers.
	DesktopUnit string
}

// Kimi is the [Harness] for Kimi Code. It runs one long-lived
//
//	kimi acp
//
// process per conversation, in its own process group, and speaks the Agent
// Client Protocol (version 1) with it, one JSON-RPC message per line on stdin
// and stdout (as M0b recorded it on kimi 2.10.1): initialize once, then
// session/new (or session/load of the conversation's session id), then per
// turn session/prompt, whose answer ends the turn, and session/cancel (a
// notification) to stop it. The prompt travels only in that JSON body, never
// in the command line. The ACP session id is the native session.
//
// ACP has no mid-turn message: [Kimi.NativeSteer] is false and the core
// interrupts the turn and continues the session.
//
// The agent asks permission for a tool with session/request_permission. The
// adapter allows it at once, the way the other harnesses run with permissions
// skipped (the sandbox is the boundary): the option of kind allow_always, else
// allow_once, and each one is shown as a tool call named "kimi.permission"
// with its result. A request with no allow option is answered cancelled. Every
// other request of the agent (fs/*, terminal/*) is answered with an error.
//
// The process lives on between the turns of a conversation (the same session,
// working directory, environment, model and reasoning effort) and ends when
// the conversation was idle for IdleTimeout, when Close is called, when its
// turn's context is cancelled, or when it dies. The next turn then starts a
// new process that loads the session.
//
// The adapter writes no configuration: kimi reads the user's
// ~/.kimi-code/config.toml (where the agent server's config merge names the
// provider, its base URL and the protocol) and the turn's environment. On an
// image with the desktop, session/new and session/load name the computer-use
// MCP server (stdio, `bbraft-guest mcp computer`) in mcpServers; the config
// merge also writes it to ~/.kimi-code/mcp.json for kimi run by hand.
type Kimi struct {
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	idle       time.Duration
	after      func(d time.Duration, f func()) (stop func() bool)
	desktop    string // the desktop unit file

	mu     sync.Mutex
	closed bool
	procs  map[string]*kimiProc

	verMu  sync.Mutex
	verKey string
	verVal string

	// beforeCancel and afterCancel, when set (tests only), run around the
	// write of session/cancel, in its goroutine.
	beforeCancel func()
	afterCancel  func()
}

// NewKimi returns the Kimi adapter.
func NewKimi(opts KimiOptions) *Kimi {
	k := &Kimi{
		log:    opts.Log,
		home:   opts.Home,
		binary: opts.Binary,
		after:  opts.AfterFunc,
		procs:  make(map[string]*kimiProc),
	}
	k.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	k.idle = cmp.Or(opts.IdleTimeout, kimiIdleTimeout)
	k.desktop = cmp.Or(opts.DesktopUnit, DesktopUnitFile)
	if k.log == nil {
		k.log = slog.New(slog.DiscardHandler)
	}
	if k.home == "" {
		k.home, _ = os.UserHomeDir()
	}
	if k.after == nil {
		k.after = claudeAfter
	}
	return k
}

// Provider is the canonical name of the harness.
func (k *Kimi) Provider() agentwire.Provider { return agentwire.ProviderKimi }

// NativeSteer is false: ACP has no message to a running turn.
func (k *Kimi) NativeSteer() bool { return false }

// Detect looks for the kimi binary and its version. LocalLogin is always
// false: where kimi keeps a login is not recorded (TODO(M0b)). The runner ORs in
// what its config and the environment say (localconfig.go).
func (k *Kimi) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: agentwire.ProviderKimi}
	bin, err := k.find(nil)
	if err != nil {
		return st
	}
	st.Installed = true
	st.Version = k.version(ctx, bin)
	return st
}

// find returns the kimi executable: see [KimiOptions].Binary.
func (k *Kimi) find(env []string) (string, error) {
	if k.binary != "" {
		if claudeExecutable(k.binary) {
			return k.binary, nil
		}
		return "", fs.ErrNotExist
	}
	for _, list := range []string{claudePathOf(env), os.Getenv("PATH")} {
		for _, dir := range filepath.SplitList(list) {
			if !filepath.IsAbs(dir) {
				continue
			}
			if p := filepath.Join(dir, "kimi"); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if k.home != "" {
		// Where the curl installer puts it (the M0 install log).
		if p := filepath.Join(k.home, ".kimi-code", "bin", "kimi"); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// version runs `kimi --version`, caching the answer per file. The first word
// that starts with a digit (after an optional "v") is the version.
//
// TODO(M0b): the output of `kimi --version` is not recorded (its help lists
// -V, --version).
func (k *Kimi) version(ctx context.Context, bin string) string {
	fi, err := os.Stat(bin)
	if err != nil {
		return ""
	}
	key := fmt.Sprintf("%s|%d|%d", bin, fi.ModTime().UnixNano(), fi.Size())
	k.verMu.Lock()
	if k.verKey == key {
		v := k.verVal
		k.verMu.Unlock()
		return v
	}
	k.verMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, kimiVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = kimiEnv(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	v := openCodeVersion(string(out))
	if v != "" {
		k.verMu.Lock()
		k.verKey, k.verVal = key, v
		k.verMu.Unlock()
	}
	return v
}

// Install runs `bbraft-agents install kimi` and streams what it prints to
// out. The helper puts kimi into the user's home, so snapshots keep it.
func (k *Kimi) Install(ctx context.Context, out io.Writer) error {
	helper, err := exec.LookPath(k.installCmd)
	if err != nil {
		return errors.New("kimi: the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", agentwire.ProviderKimi.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("kimi: the install was stopped: %w", ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("kimi: the install failed with exit status %d", ee.ExitCode())
		}
		return errors.New("kimi: the install could not run")
	}
	if !k.Detect(ctx).Installed {
		return errors.New("kimi: the install ended but kimi is not found")
	}
	return nil
}

// Close ends every process of the adapter and waits for them to exit, at
// most twice kimiKillWait plus a second (the whole escalation). A process with a turn in progress gets
// SIGTERM to its group; an idle one gets its standard input closed (kimi then
// exits by itself), and SIGTERM and SIGKILL kimiKillWait later. The adapter
// takes no turn after. It implements [io.Closer], which the agent server
// calls when it stops.
func (k *Kimi) Close() error {
	k.mu.Lock()
	k.closed = true
	procs := slices.Collect(maps.Values(k.procs))
	k.mu.Unlock()
	for _, p := range procs {
		p.shutdown()
	}
	limit := time.After(2*kimiKillWait + time.Second)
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
func (k *Kimi) forget(p *kimiProc) {
	k.mu.Lock()
	if k.procs[p.conv] == p {
		delete(k.procs, p.conv)
	}
	k.mu.Unlock()
}

// Start begins a turn: it hands the prompt to the conversation's process
// (session/prompt), starting one when there is none that fits, and opening
// or loading the session first when the process has none. It returns once the
// prompt was written.
func (k *Kimi) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) || len(spec.SessionID) > kimiMaxSessionID {
		return nil, errors.New("kimi: the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New("kimi: the model name is not valid")
	}
	if !claudeArgOK(spec.ReasoningEffort) {
		return nil, errors.New("kimi: the reasoning effort is not valid")
	}
	bin, err := k.find(spec.Env)
	if err != nil {
		return nil, errors.New("kimi: kimi is not installed")
	}
	for attempt := 0; ; attempt++ {
		p, err := k.process(ctx, spec, bin)
		if err != nil {
			return nil, err
		}
		t, err := p.begin(ctx, spec)
		if errors.Is(err, errKimiRetired) && attempt == 0 {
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
func (k *Kimi) process(ctx context.Context, spec TurnSpec, bin string) (*kimiProc, error) {
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return nil, errKimiClosed
	}
	old := k.procs[spec.ConversationID]
	k.mu.Unlock()
	if old != nil {
		if old.reusable(spec) {
			return old, nil
		}
		// Idle (the core runs one turn at a time): closed like at Close.
		old.shutdown()
		select {
		case <-old.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2*kimiKillWait + 10*time.Second):
			return nil, errors.New("kimi: the previous process did not exit")
		}
		k.forget(old)
	}
	p, err := k.spawn(spec, bin)
	if err != nil {
		return nil, err
	}
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		p.terminate()
		return nil, errKimiClosed
	}
	k.procs[spec.ConversationID] = p
	k.mu.Unlock()
	if err := p.initialize(ctx); err != nil {
		p.terminate()
		k.forget(p)
		return nil, err
	}
	return p, nil
}

// kimiArgs is the command line of a conversation's process. Nothing of the
// turn is in it.
func kimiArgs() []string { return []string{"acp"} }

// kimiEnv is the environment of a process: the turn's. Nothing is added.
//
// TODO(M0b): M0 set the provider's base URL and key in
// ~/.kimi-code/config.toml ([providers.<name>] base_url and api_key,
// [models.<name>] protocol); no per-run override (a variable, a config path)
// is recorded working, so the adapter passes none and leaves the user's
// config untouched. The config merge of the agent server writes it.
//
// kimiNoUpdate is added last (over any value the environment gives) so that
// the pinned version runs.
func kimiEnv(env []string) []string {
	var out []string
	if env == nil {
		out = os.Environ()
	} else {
		out = slices.Clone(env)
	}
	return append(out, kimiNoUpdate...)
}

// kimiNoUpdate are the variables (NAME=value) that turn off kimi's update
// check. Both names are the only candidates in the 2.10.1 binary; which one
// isAutoUpdateDisabledByEnv reads was not seen, so both are set.
var kimiNoUpdate = []string{"KIMI_CODE_NO_AUTO_UPDATE=1", "KIMI_CLI_NO_AUTO_UPDATE=1"}

// kimiExitText says how a process ended, in words.
func kimiExitText(err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the kimi process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the kimi process exited with status %d", ps.ExitCode())
	}
	if err != nil {
		return "the kimi process ended unexpectedly"
	}
	return "the kimi process exited"
}

// kimiStartError says in words why a process did not start.
func kimiStartError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("kimi: could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("kimi: could not start the process: permission denied")
	default:
		return errors.New("kimi: could not start the process")
	}
}

// kimiRPCError is the error of a JSON-RPC answer. Its message may quote what
// was sent, so it never reaches an error as it is.
type kimiRPCError struct {
	Code    int64  `json:"code"`
	Message string `json:"message"`
}

func (e *kimiRPCError) Error() string {
	return "kimi: the request was refused with code " + strconv.FormatInt(e.Code, 10)
}

// kimiReply is the answer to a request.
type kimiReply struct {
	result jsontext.Value
	err    *kimiRPCError
}

// kimiPending is a request waiting for its answer. then, when set, runs on
// the reader with the answer before any later line is read; ch, when set,
// gets the answer.
type kimiPending struct {
	ch   chan kimiReply
	then func(kimiReply)
}

// kimiProc is one `kimi acp` process, the one of a conversation.
type kimiProc struct {
	k    *Kimi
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
	pending map[int64]kimiPending
	cur     *kimiTurn
	// live is set while the current turn's prompt is out: only then do the
	// session's updates belong to the turn. Before it (session/load replays
	// the history as updates) and after the prompt's answer (a late
	// usage_update) they are dropped.
	live bool
	// session is the ACP session id once session/new or session/load
	// answered.
	session string
	// model is the model in force, as the session's configOptions say.
	model string
	// modelOffered lists the values of the model option.
	modelOffered []string
	// sentModel and sentEffort are what the turn that opened the session
	// asked for (empty: nothing); started is set once the session is open.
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
func (k *Kimi) spawn(spec TurnSpec, bin string) (*kimiProc, error) {
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, errors.New("kimi: could not make a pipe")
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, errors.New("kimi: could not make a pipe")
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, errors.New("kimi: could not make a pipe")
	}
	cmd := exec.Command(bin, kimiArgs()...)
	cmd.Dir = spec.Cwd
	cmd.Env = kimiEnv(spec.Env)
	cmd.Stdin = inR
	cmd.Stdout = outW
	cmd.Stderr = errW
	// Its own process group, so the escalation reaches what it runs. The
	// group is not the whole tree (a tool's child may sit in a session of its
	// own: kimi's Bash tool did in the M0b recording), so kimi's own cancel
	// and the agent server unit's cgroup are the backstops.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	err = cmd.Start()
	inR.Close()
	outW.Close()
	errW.Close()
	if err != nil {
		inW.Close()
		outR.Close()
		errR.Close()
		return nil, kimiStartError(err)
	}
	p := &kimiProc{
		k:       k,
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
		pending: make(map[int64]kimiPending),
	}
	k.log.Debug("kimi: process started", "conversation", p.conv, "pid", p.pid, "load", spec.SessionID != "")
	go p.reap()
	go p.readStderr()
	go p.readLoop()
	return p, nil
}

// reap waits for the process to exit and records how it ended.
func (p *kimiProc) reap() {
	err := p.cmd.Wait()
	p.mu.Lock()
	p.reaped = true
	p.exit = kimiExitText(err, p.cmd.ProcessState)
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
func (p *kimiProc) readStderr() {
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
// was reaped: the group's other members are still there to be ended, and a
// group with none answers ESRCH.
func (p *kimiProc) signalGroup(sig syscall.Signal) {
	syscall.Kill(-p.pid, sig)
}

// terminate retires the process and ends it: SIGTERM to its group, then
// SIGKILL after kimiKillWait, also once the leader exited.
func (p *kimiProc) terminate() {
	p.retire()
	p.killGroup()
}

// shutdown ends the process for Close: see [Kimi.Close].
func (p *kimiProc) shutdown() {
	if t := p.current(); t != nil {
		t.cancel()
		return
	}
	p.retire()
	p.closeInput()
}

// closeInput ends an idle, retired process the way kimi exits by itself:
// its standard input is closed (it then exits with status 0, as M0b recorded,
// and saves what it keeps). SIGTERM follows kimiKillWait later, SIGKILL
// kimiKillWait after that.
func (p *kimiProc) closeInput() {
	p.stdin.Close()
	p.k.after(kimiKillWait, p.killGroup)
}

// retire marks the process as one that takes no more turns.
func (p *kimiProc) retire() {
	p.mu.Lock()
	p.retired = true
	p.stopIdleLocked()
	p.mu.Unlock()
}

// killGroup sends SIGTERM to the process's group and, kimiKillWait later,
// SIGKILL.
func (p *kimiProc) killGroup() {
	p.signalGroup(syscall.SIGTERM)
	p.k.after(kimiKillWait, func() { p.signalGroup(syscall.SIGKILL) })
}

// escalate ends a process whose turn did not stop after session/cancel:
// SIGINT to its group, then SIGTERM and SIGKILL, kimiKillWait apart. The
// steps go on after the leader was reaped.
func (p *kimiProc) escalate() {
	p.retire()
	p.signalGroup(syscall.SIGINT)
	p.k.after(kimiKillWait, p.killGroup)
}

// reusable reports whether the process can take the turn: alive, idle, on the
// turn's session and directory, with the same environment, and with the model
// and effort the turn asks for in force.
func (p *kimiProc) reusable(spec TurnSpec) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.reaped && !p.retired && p.cur == nil &&
		p.session != "" && p.session == spec.SessionID && p.cwd == spec.Cwd &&
		p.started && p.sentModel == spec.Model && p.sentEffort == spec.ReasoningEffort &&
		slices.Equal(p.envKey, slices.Sorted(slices.Values(spec.Env)))
}

// current is the turn in progress, or nil.
func (p *kimiProc) current() *kimiTurn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur
}

// liveTurn is the turn the session's updates belong to now, or nil.
func (p *kimiProc) liveTurn() *kimiTurn {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.live {
		return nil
	}
	return p.cur
}

// sessionNow is the session the process has open, and its model.
func (p *kimiProc) sessionNow() (string, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.session, p.model
}

// stopIdleLocked cancels the idle timer; p.mu is held.
func (p *kimiProc) stopIdleLocked() {
	p.idleGen++
	if p.idleStop != nil {
		p.idleStop()
		p.idleStop = nil
	}
}

// startIdleLocked arms the idle timer; p.mu is held.
func (p *kimiProc) startIdleLocked() {
	p.stopIdleLocked()
	gen := p.idleGen
	p.idleStop = p.k.after(p.k.idle, func() { p.idleExpired(gen) })
}

// idleExpired ends the process when it stayed idle since the timer of
// generation gen was armed.
func (p *kimiProc) idleExpired(gen int) {
	p.mu.Lock()
	if gen != p.idleGen || p.cur != nil || p.reaped || p.retired {
		p.mu.Unlock()
		return
	}
	p.retired = true
	p.mu.Unlock()
	p.k.log.Debug("kimi: ending an idle process", "conversation", p.conv, "pid", p.pid)
	p.closeInput()
}

// goneText says why the process ended, with the first line of its standard
// error when it has one.
func (p *kimiProc) goneText(extra []string) string {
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
		exit = "the kimi process ended"
	}
	if d := claudeDetail(head, append(slices.Clone(p.secrets), extra...)); d != "" {
		return exit + ": " + d
	}
	return exit
}

// write writes one line to the process's stdin within ctx and the bound.
func (p *kimiProc) write(ctx context.Context, line []byte, bound time.Duration) error {
	return p.writeUnless(ctx, line, bound, nil)
}

// writeUnless is write, except that it writes nothing (and returns nil) when
// skip, called with the write lock held, says so. Every write takes the same
// lock, so a line that must not reach the process after some event (a
// session/cancel after the turn it is for ended) is checked at the last
// moment, with no gap between the check and the write.
func (p *kimiProc) writeUnless(ctx context.Context, line []byte, bound time.Duration, skip func() bool) error {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	if skip != nil && skip() {
		return nil
	}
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
		return fmt.Errorf("kimi: the message was not delivered: %w", cerr)
	}
	return errors.New("kimi: the message could not be written to the process")
}

// kimiRequest is a JSON-RPC request or notification for the agent.
type kimiRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id,omitzero"`
	Method  string `json:"method"`
	Params  any    `json:"params"`
}

// kimiResult is the answer to a request of the agent.
type kimiResult struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	Result  any            `json:"result"`
}

// kimiErrorAnswer is the error answer to a request of the agent.
type kimiErrorAnswer struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	Error   kimiRPCError   `json:"error"`
}

// kimiLine encodes a message, newline included.
func kimiLine(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, errors.New("kimi: the message cannot be encoded")
	}
	return append(b, '\n'), nil
}

// register makes the request id of a method waiting for its answer.
func (p *kimiProc) register(ch chan kimiReply, then func(kimiReply)) int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextID++
	p.pending[p.nextID] = kimiPending{ch: ch, then: then}
	return p.nextID
}

// drop forgets a request.
func (p *kimiProc) drop(id int64) {
	p.mu.Lock()
	delete(p.pending, id)
	p.mu.Unlock()
}

// call sends a request and waits for its answer, within ctx and the bound.
// An answer that is an error is a *kimiRPCError. An error after the request
// was written wraps errKimiNoAnswer.
func (p *kimiProc) call(ctx context.Context, method string, params any, bound time.Duration) (jsontext.Value, error) {
	ch := make(chan kimiReply, 1)
	id := p.register(ch, nil)
	select {
	case <-p.gone:
		p.drop(id)
		return nil, errKimiGone
	default:
	}
	line, err := kimiLine(kimiRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err == nil {
		err = p.write(ctx, line, bound)
	}
	if err != nil {
		p.drop(id)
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
		p.drop(id)
		return nil, fmt.Errorf("%w: %w", errKimiNoAnswer, errKimiGone)
	case <-ctx.Done():
		p.drop(id)
		return nil, fmt.Errorf("%w: %s: %w", errKimiNoAnswer, method, ctx.Err())
	case <-timer.C:
		p.drop(id)
		return nil, fmt.Errorf("%w: %s in time", errKimiNoAnswer, method)
	}
}

// notifyUnless is notify with the check of writeUnless.
func (p *kimiProc) notifyUnless(ctx context.Context, method string, params any, bound time.Duration, skip func() bool) error {
	line, err := kimiLine(kimiRequest{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	return p.writeUnless(ctx, line, bound, skip)
}

// initialize makes the handshake: protocol version 1, with no client
// capabilities (the agent then asks nothing of fs/* or terminal/*).
func (p *kimiProc) initialize(ctx context.Context) error {
	_, err := p.call(ctx, "initialize", map[string]any{
		"protocolVersion": 1,
		"clientCapabilities": map[string]any{
			"fs":       map[string]any{"readTextFile": false, "writeTextFile": false},
			"terminal": false,
		},
	}, kimiRequestTimeout)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("kimi: the process did not start: %w", ctx.Err())
	}
	if errors.Is(err, errKimiGone) {
		return errors.New("kimi: the process did not start: " + p.goneText(nil))
	}
	return errors.New("kimi: the process did not answer its initialize request")
}

// kimiSessionParams are the params of session/new and session/load.
type kimiSessionParams struct {
	SessionID  string `json:"sessionId,omitempty"`
	Cwd        string `json:"cwd"`
	MCPServers []any  `json:"mcpServers"`
}

// kimiConfigOption is one option of a session's configOptions.
type kimiConfigOption struct {
	ID           string `json:"id"`
	Category     string `json:"category"`
	CurrentValue string `json:"currentValue"`
	Options      []struct {
		Value string `json:"value"`
	} `json:"options"`
}

// kimiSessionResult is the answer to session/new and session/load.
type kimiSessionResult struct {
	SessionID     string           `json:"sessionId"`
	ConfigOptions []jsontext.Value `json:"configOptions"`
}

// takeModel notes the model option of a session's configOptions.
func (p *kimiProc) takeModel(opts []jsontext.Value) {
	for _, raw := range opts {
		var o kimiConfigOption
		if json.Unmarshal(raw, &o, claudeDecode()) != nil {
			continue
		}
		if o.ID != "model" && o.Category != "model" {
			continue
		}
		p.mu.Lock()
		p.model = cleanLabel(o.CurrentValue, agentwire.MaxIDLen)
		p.modelOffered = p.modelOffered[:0]
		for _, v := range o.Options {
			p.modelOffered = append(p.modelOffered, v.Value)
		}
		p.mu.Unlock()
		return
	}
}

// openSession opens the process's session: session/load of the known id on a
// fresh process, else session/new. A load that kimi refuses (an unknown
// session, for one) starts a new session once; notice is then true. The
// session is the process's only once its request was answered.
func (p *kimiProc) openSession(ctx context.Context, spec TurnSpec) (notice bool, err error) {
	params := kimiSessionParams{Cwd: spec.Cwd, MCPServers: []any{}}
	if hasDesktop(p.k.desktop) {
		params.MCPServers = append(params.MCPServers, KimiACPServer())
	}
	method := "session/new"
	if spec.SessionID != "" {
		method = "session/load"
		params.SessionID = spec.SessionID
	}
	res, err := p.call(ctx, method, params, kimiRequestTimeout)
	if re, refused := errors.AsType[*kimiRPCError](err); refused && method == "session/load" && re.Code == kimiErrInternal {
		// A passing error, as far as the code says: the session is still
		// there, and a new one would make the core drop its history.
		//
		// TODO(M0b): record the codes kimi answers a load with for a session
		// that does not exist, one that is locked, and an authentication that
		// is missing; only -32603 is treated as passing until then, and every
		// other refusal starts a new session.
		p.k.log.Debug("kimi: the session load failed, trying once more", "conversation", p.conv)
		res, err = p.call(ctx, method, params, kimiRequestTimeout)
	}
	if _, refused := errors.AsType[*kimiRPCError](err); refused && method == "session/load" {
		p.k.log.Debug("kimi: the session could not be loaded, starting a new one", "conversation", p.conv)
		notice = true
		params.SessionID = ""
		method = "session/new"
		res, err = p.call(ctx, method, params, kimiRequestTimeout)
	}
	if err != nil {
		return false, err
	}
	var r kimiSessionResult
	if json.Unmarshal(res, &r, claudeDecode()) != nil {
		return false, errors.New("kimi: the agent answered without a session")
	}
	id := spec.SessionID
	if method == "session/new" {
		id = r.SessionID
	}
	if id == "" || !claudeArgOK(id) || len(id) > kimiMaxSessionID {
		return false, errors.New("kimi: the agent answered without a session")
	}
	p.takeModel(r.ConfigOptions)
	p.mu.Lock()
	p.session = id
	p.mu.Unlock()
	return notice, nil
}

// selectModel asks for the turn's model when the session's model option
// offers it. A model that is not offered, or that kimi refuses, leaves the
// session's own: TurnStarted names the model in force.
//
// TODO(M0b): session/set_config_option is the ACP method for a config option;
// M0b did not call it, and the values the real model option offers (the mock
// recording has "mock") are not known to match the names the user gives.
func (p *kimiProc) selectModel(ctx context.Context, model string) {
	p.mu.Lock()
	session, cur := p.session, p.model
	offered := slices.Contains(p.modelOffered, model)
	p.mu.Unlock()
	if model == "" || model == cur {
		return
	}
	if !offered {
		p.k.log.Debug("kimi: the model is not one the session offers", "conversation", p.conv)
		return
	}
	res, err := p.call(ctx, "session/set_config_option", map[string]any{
		"sessionId": session, "configId": "model", "value": model,
	}, kimiRequestTimeout)
	if err != nil {
		p.k.log.Debug("kimi: the model could not be set", "conversation", p.conv)
		return
	}
	var r kimiSessionResult
	if json.Unmarshal(res, &r, claudeDecode()) == nil && len(r.ConfigOptions) > 0 {
		p.takeModel(r.ConfigOptions)
		return
	}
	p.mu.Lock()
	p.model = cleanLabel(model, agentwire.MaxIDLen)
	p.mu.Unlock()
}

// kimiPromptBlock is one block of a prompt.
type kimiPromptBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// kimiPromptParams are the params of session/prompt.
type kimiPromptParams struct {
	SessionID string            `json:"sessionId"`
	Prompt    []kimiPromptBlock `json:"prompt"`
}

// begin makes the turn of spec: it opens the session when the process has
// none, then writes session/prompt. It returns once the prompt was written.
func (p *kimiProc) begin(ctx context.Context, spec TurnSpec) (*kimiTurn, error) {
	t := &kimiTurn{
		p:       p,
		ch:      make(chan Happening, 256),
		learned: spec.SessionID,
		secrets: slices.Concat(p.secrets, specTextSecrets(spec)),
		calls:   make(map[string]*kimiCall),
	}
	p.mu.Lock()
	if p.reaped || p.retired {
		p.mu.Unlock()
		return nil, errKimiRetired
	}
	if p.cur != nil {
		p.mu.Unlock()
		return nil, errors.New("kimi: the conversation has a turn in progress")
	}
	p.stopIdleLocked()
	p.cur = t
	opened := p.started
	p.mu.Unlock()

	stop := context.AfterFunc(ctx, t.cancel)
	t.mu.Lock()
	t.stopCtx = stop
	t.mu.Unlock()

	fail := func(err error) (*kimiTurn, error) {
		stop()
		p.mu.Lock()
		if p.cur == t {
			p.cur = nil
		}
		p.live = false
		p.mu.Unlock()
		p.terminate()
		switch {
		case ctx.Err() != nil:
			return nil, fmt.Errorf("kimi: the prompt was not delivered: %w", ctx.Err())
		case errors.Is(err, errKimiGone):
			return nil, errors.New("kimi: the prompt was not delivered: " + p.goneText(t.secrets))
		case errors.Is(err, errKimiRetired):
			return nil, err
		}
		if re, ok := errors.AsType[*kimiRPCError](err); ok {
			return nil, errors.New("kimi: the prompt was refused: " + cmp.Or(claudeDetail(re.Message, t.secrets), "an error"))
		}
		return nil, fmt.Errorf("kimi: the prompt was not delivered: %w", err)
	}

	prompt := spec.Prompt
	if !opened {
		// No turn is live yet: what session/load replays is dropped.
		notice, err := p.openSession(ctx, spec)
		if err != nil {
			return fail(err)
		}
		if notice {
			prompt = spec.freshPrompt() // a new session needs the whole conversation
			t.mu.Lock()
			t.notice = kimiResumeNotice
			t.mu.Unlock()
		}
		p.selectModel(ctx, spec.Model)
		p.mu.Lock()
		// What the session was opened for stays in force: a turn that asks
		// for others gets a new process.
		p.started, p.sentModel, p.sentEffort = true, spec.Model, spec.ReasoningEffort
		p.mu.Unlock()
	}

	session, _ := p.sessionNow()
	text := strings.ToValidUTF8(prompt, "\uFFFD")
	p.mu.Lock()
	p.live = true
	p.mu.Unlock()
	id := p.register(nil, t.answered)
	line, err := kimiLine(kimiRequest{JSONRPC: "2.0", ID: id, Method: "session/prompt", Params: kimiPromptParams{
		SessionID: session,
		Prompt:    []kimiPromptBlock{{Type: "text", Text: text}},
	}})
	if err == nil {
		err = p.write(ctx, line, kimiRequestTimeout)
	}
	if err != nil {
		p.drop(id)
		return fail(err)
	}
	return t, nil
}

// readLoop reads the process's output until it ends, then fails the requests
// waiting for an answer and ends the turn that was in progress.
func (p *kimiProc) readLoop() {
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
	case <-time.After(kimiKillWait):
		p.signalGroup(syscall.SIGKILL)
		<-p.done
	}
	p.mu.Lock()
	t := p.cur
	wasRetired := p.retired
	p.retired = true
	p.live = false
	p.stopIdleLocked()
	clear(p.pending)
	p.mu.Unlock()
	if !wasRetired {
		// It ended by itself. What it started may live on, holding the
		// workspace while the next turn loads the session in a new process; a
		// retired process was signalled already.
		p.killGroup()
	}
	close(p.gone)
	p.k.forget(p)
	if t != nil {
		t.processGone()
	}
}

// kimiMessage is one line of the agent: an answer (id and result or error),
// a request (id and method) or a notification (method).
type kimiMessage struct {
	ID     jsontext.Value `json:"id"`
	Method string         `json:"method"`
	Params jsontext.Value `json:"params"`
	Result jsontext.Value `json:"result"`
	Error  *kimiRPCError  `json:"error"`
}

// handle routes one line of the process's output.
func (p *kimiProc) handle(line []byte) {
	var m kimiMessage
	if err := json.Unmarshal(line, &m, claudeDecode()); err != nil {
		p.k.log.Debug("kimi: skipped a line that is not a message", "conversation", p.conv, "bytes", len(line))
		return
	}
	switch {
	case m.Method == "" && len(m.ID) > 0:
		p.answer(&m)
	case m.Method != "" && len(m.ID) > 0:
		p.serverRequest(&m)
	case m.Method == "session/update":
		p.update(&m)
	}
}

// answer hands the answer to the request waiting for it.
func (p *kimiProc) answer(m *kimiMessage) {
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
	r := kimiReply{result: slices.Clone(m.Result)}
	if m.Error != nil {
		r.err = m.Error
	}
	if pd.then != nil {
		pd.then(r)
	}
	if pd.ch != nil {
		pd.ch <- r
	}
}

// reply writes the answer to a request of the agent. Not from the reader
// itself: a process that does not read its stdin must not stop the reading of
// its stdout.
func (p *kimiProc) reply(v any) {
	line, err := kimiLine(v)
	if err != nil {
		return
	}
	go p.write(context.Background(), line, kimiReplyWriteTimeout)
}

// serverRequest answers a request of the agent at once: a permission with
// the allow option, anything else with "method not found".
func (p *kimiProc) serverRequest(m *kimiMessage) {
	id := slices.Clone(m.ID)
	if m.Method != "session/request_permission" {
		p.k.log.Debug("kimi: refused a request of the agent", "conversation", p.conv, "method", cleanLabel(m.Method, 80))
		p.reply(kimiErrorAnswer{JSONRPC: "2.0", ID: id, Error: kimiRPCError{Code: kimiErrNoMethod, Message: "not supported by this client"}})
		return
	}
	var ps kimiPermissionParams
	if len(m.Params) > 0 {
		json.Unmarshal(m.Params, &ps, claudeDecode())
	}
	optionID, kind := kimiAllowOption(ps.Options)
	outcome := map[string]any{"outcome": "cancelled"}
	if optionID != "" {
		outcome = map[string]any{"outcome": "selected", "optionId": optionID}
	}
	p.reply(kimiResult{JSONRPC: "2.0", ID: id, Result: map[string]any{"outcome": outcome}})
	if t := p.liveTurn(); t != nil {
		t.permission(ps.ToolCall.Title, kind, optionID != "")
	}
}

// kimiPermOption is an option of a permission request.
type kimiPermOption struct {
	OptionID string `json:"optionId"`
	Kind     string `json:"kind"`
}

// kimiPermissionParams are the params of session/request_permission.
type kimiPermissionParams struct {
	Options  []kimiPermOption `json:"options"`
	ToolCall struct {
		Title string `json:"title"`
	} `json:"toolCall"`
}

// kimiAllowOption picks the option that allows: allow_always, else
// allow_once; empty when there is none.
func kimiAllowOption(opts []kimiPermOption) (optionID, kind string) {
	for _, want := range []string{"allow_always", "allow_once"} {
		for _, o := range opts {
			if o.Kind == want && o.OptionID != "" {
				return o.OptionID, want
			}
		}
	}
	return "", ""
}

// kimiUpdateParams are the params of session/update.
type kimiUpdateParams struct {
	SessionID string     `json:"sessionId"`
	Update    kimiUpdate `json:"update"`
}

// kimiUpdate is the update of a session/update, with the fields the adapter
// reads. content is an object for a message chunk and a list for a tool.
type kimiUpdate struct {
	SessionUpdate string         `json:"sessionUpdate"`
	Content       jsontext.Value `json:"content"`
	ToolCallID    string         `json:"toolCallId"`
	Title         string         `json:"title"`
	Kind          string         `json:"kind"`
	Status        string         `json:"status"`
	RawInput      jsontext.Value `json:"rawInput"`
	RawOutput     jsontext.Value `json:"rawOutput"`
}

// update maps a session/update to the live turn. Updates that belong to no
// live turn (a session/load's replay of the history, a usage_update after the
// prompt's answer) and kinds it does not know are dropped.
func (p *kimiProc) update(m *kimiMessage) {
	var ps kimiUpdateParams
	if len(m.Params) == 0 || json.Unmarshal(m.Params, &ps, claudeDecode()) != nil {
		p.k.log.Debug("kimi: skipped an update that does not decode", "conversation", p.conv)
		return
	}
	session, _ := p.sessionNow()
	if ps.SessionID != "" && session != "" && ps.SessionID != session {
		return
	}
	u := &ps.Update
	t := p.liveTurn()
	if t == nil {
		switch u.SessionUpdate {
		case "agent_message_chunk", "tool_call", "tool_call_update":
			p.k.log.Debug("kimi: dropped an update that belongs to no turn", "conversation", p.conv, "kind", u.SessionUpdate)
		}
		return
	}
	switch u.SessionUpdate {
	case "agent_message_chunk":
		t.begin()
		t.chunk(kimiChunkText(u.Content))
	case "tool_call":
		t.begin()
		t.toolCall(u)
	case "tool_call_update":
		if t.calls[u.ToolCallID] == nil {
			// A call this turn never saw (a late update of an earlier turn,
			// for one): not made up from the update.
			p.k.log.Debug("kimi: dropped an update of a tool call this turn does not know", "conversation", p.conv)
			return
		}
		t.begin()
		t.toolCall(u)
	}
}

// kimiChunkText is the text of a message chunk's content.
func kimiChunkText(v jsontext.Value) string {
	var c struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if len(v) == 0 || v.Kind() != '{' || json.Unmarshal(v, &c, claudeDecode()) != nil || c.Type != "text" {
		return ""
	}
	return c.Text
}

// kimiToolText is the text of a tool update's content list: its text blocks,
// and the path of a diff.
func kimiToolText(v jsontext.Value) string {
	if len(v) == 0 || v.Kind() != '[' {
		return ""
	}
	var blocks []struct {
		Type    string         `json:"type"`
		Path    string         `json:"path"`
		Content jsontext.Value `json:"content"`
	}
	if json.Unmarshal(v, &blocks, claudeDecode()) != nil {
		return ""
	}
	var parts []string
	for _, b := range blocks {
		switch b.Type {
		case "content":
			if s := kimiChunkText(b.Content); s != "" {
				parts = append(parts, s)
			}
		case "diff":
			if b.Path != "" {
				parts = append(parts, "edited "+b.Path)
			}
		}
	}
	return strings.Join(parts, "\n")
}

// kimiCall is a tool call of the turn.
type kimiCall struct {
	id      string
	name    string
	input   jsontext.Value
	emitted bool
	result  bool
}

// kimiTurn is a turn of a [Kimi] conversation. Its happenings are made by the
// process's reader alone, so they come in the order of its output.
type kimiTurn struct {
	p  *kimiProc
	ch chan Happening

	// Touched by the reader only.
	begun   bool
	learned string
	msgID   string
	msgText strings.Builder
	toolMsg string
	calls   map[string]*kimiCall
	order   []string
	limited bool

	mu          sync.Mutex
	notice      string
	ended       bool
	interrupted bool
	secrets     []string
	stopCtx     func() bool
	timers      []func() bool
}

// Happenings is the stream of the turn.
func (t *kimiTurn) Happenings() <-chan Happening { return t.ch }

// Steer is not native: it delivers nothing and the core interrupts the turn
// and continues the session with the message. After the turn ended it says so.
func (t *kimiTurn) Steer(context.Context, string, string) error {
	if t.isEnded() {
		return errKimiTurnOver
	}
	return ErrSteerUnsupported
}

// kimiCancelParams are the params of session/cancel.
type kimiCancelParams struct {
	SessionID string `json:"sessionId"`
}

// Interrupt sends session/cancel. A turn that has not ended after
// kimiInterruptWait gets its process group ended: SIGINT, then SIGTERM and
// SIGKILL, and the process is retired.
func (t *kimiTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.ended || t.interrupted {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	t.mu.Unlock()
	p := t.p
	session, _ := p.sessionNow()
	go func() {
		// Not waited for: Interrupt returns at once, and a write that does
		// not get through is covered by the escalation.
		if h := p.k.beforeCancel; h != nil {
			h()
		}
		// Not written once the turn ended: the next turn may be on this
		// process already, and kimi would cancel that one.
		if err := p.notifyUnless(context.Background(), "session/cancel", kimiCancelParams{SessionID: session}, kimiReplyWriteTimeout, t.isEnded); err != nil {
			p.k.log.Debug("kimi: session/cancel was not delivered", "conversation", p.conv)
		}
		if h := p.k.afterCancel; h != nil {
			h()
		}
	}()
	stop := p.k.after(kimiInterruptWait, func() {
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

// cancel ends the turn when the context of Start ends, or at Close.
func (t *kimiTurn) cancel() {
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
func (t *kimiTurn) isEnded() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.ended
}

// emit sends a happening; the core reads until the end.
func (t *kimiTurn) emit(h Happening) { t.ch <- h }

// beginQuiet sends TurnStarted for a turn that ended with nothing to show for
// the session (cancelled at once, failed, or the process died before any
// update): the session id is not reported, so the core does not take a session
// for one that may hold nothing.
//
// TODO(M0b): whether kimi keeps the user message of a prompt cancelled before
// its first step is not recorded; revisit when it is.
func (t *kimiTurn) beginQuiet() {
	if t.begun {
		return
	}
	t.begun = true
	_, model := t.p.sessionNow()
	t.emit(TurnStarted{Model: model})
}

// begin sends TurnStarted at the first session/update of the turn (or at its
// end_turn), then the session id when it is new, then the notice of a session
// that could not be loaded: the session is real once it worked.
func (t *kimiTurn) begin() {
	if t.begun {
		return
	}
	t.begun = true
	session, model := t.p.sessionNow()
	t.emit(TurnStarted{Model: model})
	if session != "" && session != t.learned {
		t.learned = session
		t.emit(SessionLearned{ID: session})
	}
	t.mu.Lock()
	notice := t.notice
	t.mu.Unlock()
	if notice != "" {
		t.emit(MessageDone{MessageID: newID(), Text: notice})
	}
}

// chunk appends text to the message being written, starting one when there is
// none.
func (t *kimiTurn) chunk(text string) {
	if text == "" {
		return
	}
	if t.msgID == "" {
		t.msgID = newID()
		t.toolMsg = ""
	}
	t.msgText.WriteString(text)
	t.emit(TextDelta{MessageID: t.msgID, Text: text})
}

// flushMessage sends the whole text of the message being written.
func (t *kimiTurn) flushMessage() {
	if t.msgID == "" {
		return
	}
	_, model := t.p.sessionNow()
	t.emit(MessageDone{MessageID: t.msgID, Text: t.msgText.String(), Model: model})
	t.msgID = ""
	t.msgText.Reset()
}

// toolsMessage is the message the tool calls since the last text belong to.
func (t *kimiTurn) toolsMessage() string {
	if t.toolMsg == "" {
		t.toolMsg = newID()
	}
	return t.toolMsg
}

// kimiPermNote is the input of the tool call that shows a permission.
type kimiPermNote struct {
	Tool     string `json:"tool"`
	Decision string `json:"decision"`
}

// permission shows a permission the adapter answered: a tool call named
// kimi.permission with its result.
func (t *kimiTurn) permission(title, kind string, allowed bool) {
	t.begin()
	t.flushMessage()
	// Unique in the conversation: the core keys tool events by call id.
	id := "permission-" + newID()
	input, err := json.Marshal(kimiPermNote{Tool: cleanLabel(title, 80), Decision: cmp.Or(kind, "cancelled")})
	if err != nil {
		input = nil
	}
	t.emit(ToolCall{MessageID: t.toolsMessage(), CallID: id, Name: "kimi.permission", Input: input})
	text := "allowed (" + kind + ")"
	if !allowed {
		text = "no option allowed it: the request was cancelled"
	}
	t.emit(ToolResult{CallID: id, Content: text, IsError: !allowed})
}

// toolCall maps a tool_call or tool_call_update. The call goes out once its
// input is known (kimi's rawInput, or the JSON its first in_progress update
// carries as text), or at the latest with its result or the end of the turn;
// the result goes out once.
func (t *kimiTurn) toolCall(u *kimiUpdate) {
	if u.ToolCallID == "" {
		return
	}
	c := t.calls[u.ToolCallID]
	if c == nil {
		t.flushMessage()
		c = &kimiCall{id: u.ToolCallID, name: cleanLabel(cmp.Or(u.Title, u.Kind, "tool"), agentwire.MaxIDLen)}
		t.calls[c.id] = c
		t.order = append(t.order, c.id)
	}
	if !c.emitted && c.input == nil {
		if in := claudeObject(u.RawInput); in != nil {
			c.input = in
		} else if u.Status == "in_progress" {
			hint := jsontext.Value(kimiToolText(u.Content))
			if hint.IsValid() && hint.Kind() == '{' {
				c.input = hint
			}
		}
	}
	terminal := u.Status == "completed" || u.Status == "failed"
	if c.input != nil || terminal {
		t.emitCall(c)
	}
	if !terminal || c.result {
		return
	}
	c.result = true
	content := kimiToolText(u.Content)
	if content == "" && len(u.RawOutput) > 0 {
		if s := claudeString(u.RawOutput); s != "" {
			content = s
		} else if u.RawOutput.Kind() != 'n' {
			content = string(u.RawOutput)
		}
	}
	t.emit(ToolResult{CallID: c.id, Content: content, IsError: u.Status == "failed"})
}

// emitCall sends the tool call, once.
func (t *kimiTurn) emitCall(c *kimiCall) {
	if c.emitted {
		return
	}
	c.emitted = true
	t.emit(ToolCall{MessageID: t.toolsMessage(), CallID: c.id, Name: c.name, Input: c.input})
}

// kimiLimitData is the data of a UsageLimit.
type kimiLimitData struct {
	Kind string `json:"kind"`
}

// limit sends a UsageLimit, once per turn.
func (t *kimiTurn) limit(kind string) {
	if t.limited {
		return
	}
	t.limited = true
	data, err := json.Marshal(kimiLimitData{Kind: kind})
	if err != nil {
		data = nil
	}
	t.emit(UsageLimit{Data: data})
}

// kimiLimitError reports whether the error of a prompt's answer says a usage
// or rate limit was reached: the HTTP code 429, or limit words in its message.
//
// TODO(M0b): no limit was recorded; kimi's own code and text for it are not
// known, so this is a guess that errs on the side of a plain failure.
func kimiLimitError(e *kimiRPCError) bool {
	if e.Code == 429 {
		return true
	}
	msg := strings.ToLower(e.Message)
	return slices.ContainsFunc([]string{"rate limit", "usage limit", "quota"}, func(w string) bool { return strings.Contains(msg, w) })
}

// answered takes the answer to session/prompt, on the reader before any later
// line: the end of the turn.
//
// stopReason end_turn is finished. cancelled is interrupted when the adapter
// asked for it, else failed. max_tokens, max_turn_requests and refusal are
// failed, each with its own words; any other value is failed and named.
func (t *kimiTurn) answered(r kimiReply) {
	t.mu.Lock()
	interrupted := t.interrupted
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()

	e := TurnEnded{}
	switch {
	case r.err != nil:
		if kimiLimitError(r.err) {
			t.limit("rate_limit")
		}
		e.Status = agentwire.PromptFailed
		e.Error = "kimi refused the prompt"
		if interrupted {
			e.Status, e.Error = agentwire.PromptInterrupted, ""
		} else if d := claudeDetail(r.err.Message, secrets); d != "" {
			e.Error += ": " + d
		}
	default:
		var res struct {
			StopReason string `json:"stopReason"`
		}
		if json.Unmarshal(r.result, &res, claudeDecode()) != nil {
			res.StopReason = ""
		}
		switch res.StopReason {
		case "end_turn":
			e.Status = agentwire.PromptFinished
		case "cancelled":
			if interrupted {
				e.Status = agentwire.PromptInterrupted
			} else {
				e.Status, e.Error = agentwire.PromptFailed, "kimi cancelled the turn"
			}
		case "max_tokens":
			e.Status, e.Error = agentwire.PromptFailed, "kimi stopped: the model reached its output limit"
		case "max_turn_requests":
			e.Status, e.Error = agentwire.PromptFailed, "kimi stopped: the turn reached its limit of model requests"
		case "refusal":
			e.Status, e.Error = agentwire.PromptFailed, "kimi stopped: the model refused to continue"
		default:
			e.Status = agentwire.PromptFailed
			e.Error = "kimi ended the turn with stop reason " + cmp.Or(cleanLabel(res.StopReason, 32), "unknown")
		}
	}
	if e.Status == agentwire.PromptFinished {
		t.begin()
	} else {
		t.beginQuiet()
	}
	t.flushEnd()
	_, e.Model = t.p.sessionNow()
	t.finish(e)
}

// flushEnd closes what is open at the end of a turn: the message being
// written, and tool calls that never got an input.
func (t *kimiTurn) flushEnd() {
	t.flushMessage()
	for _, id := range t.order {
		t.emitCall(t.calls[id])
	}
}

// processGone ends the turn of a process that exited before the prompt's
// answer.
func (t *kimiTurn) processGone() {
	t.mu.Lock()
	if t.ended {
		t.mu.Unlock()
		return
	}
	interrupted := t.interrupted
	secrets := slices.Clone(t.secrets)
	t.mu.Unlock()
	e := TurnEnded{}
	if interrupted {
		e.Status = agentwire.PromptInterrupted
	} else {
		e.Status = agentwire.PromptFailed
		e.Error = t.p.goneText(secrets)
	}
	// A turn that never began still gets its start, with no session.
	t.beginQuiet()
	t.flushEnd()
	_, e.Model = t.p.sessionNow()
	t.finish(e)
}

// finish sends the end of the turn and closes it; the process, when it lives
// on, starts its idle time.
func (t *kimiTurn) finish(e TurnEnded) {
	p := t.p
	t.mu.Lock()
	t.ended = true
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
		p.live = false
	}
	if !p.retired && !p.reaped {
		p.startIdleLocked()
	}
	p.mu.Unlock()
	t.emit(e)
	close(t.ch)
}
