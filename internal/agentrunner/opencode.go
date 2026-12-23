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

// openCodePromptWriteTimeout bounds the write of a prompt to the process's
// stdin: a prompt over the pipe's 64 KiB waits for a process that is slow to
// start reading.
const openCodePromptWriteTimeout = 60 * time.Second

// openCodeVersionTimeout bounds `opencode --version`.
const openCodeVersionTimeout = 10 * time.Second

// errOpenCodeClosed is what Start returns after Close.
var errOpenCodeClosed = errors.New("opencode: the adapter is closed")

// OpenCodeOptions configures the OpenCode adapter.
type OpenCodeOptions struct {
	// Log receives the adapter's log; nil discards it. Never any prompt or
	// message text, environment value or command line.
	Log *slog.Logger

	// Home is the user's home directory; empty is os.UserHomeDir. The local
	// login is looked for under it, and so is opencode, in .opencode/bin.
	Home string

	// Binary is the path of the opencode executable. Empty looks for opencode
	// on the PATH of the turn's environment, then on the process's PATH, then
	// in <Home>/.opencode/bin. When set it is the only place looked at.
	Binary string

	// InstallCommand is the install helper; empty is bbraft-agents.
	InstallCommand string

	// AfterFunc is the clock for the signal escalations; nil is
	// time.AfterFunc. It returns the function that stops the timer.
	AfterFunc func(d time.Duration, f func()) (stop func() bool)
}

// OpenCode is the [Harness] for OpenCode. It runs one process per turn,
//
//	opencode run --format json --standalone --auto [--session ID] [--model M]
//
// in its own process group, with the prompt on its standard input (never in
// the command line), and maps its NDJSON output to the turn's happenings. The
// conversation continues through the native session id the first turn learns
// from the events.
//
// OpenCode has no mid-turn primitive the adapter relies on: [OpenCode.NativeSteer]
// is false, and the core interrupts the turn and continues the session.
type OpenCode struct {
	log        *slog.Logger
	home       string
	binary     string
	installCmd string
	after      func(d time.Duration, f func()) (stop func() bool)

	// promptTimeout bounds the write of a prompt to the process's stdin.
	promptTimeout time.Duration

	mu     sync.Mutex
	closed bool
	live   map[*openCodeTurn]struct{}

	verMu  sync.Mutex
	verKey string
	verVal string

	// beforeRegister, when set (tests only), runs between the start of a
	// turn's process (with its pid) and its registration for Close.
	beforeRegister func(pid int)
}

// NewOpenCode returns the OpenCode adapter.
func NewOpenCode(opts OpenCodeOptions) *OpenCode {
	o := &OpenCode{
		log:    opts.Log,
		home:   opts.Home,
		binary: opts.Binary,
		after:  opts.AfterFunc,
		live:   make(map[*openCodeTurn]struct{}),

		promptTimeout: openCodePromptWriteTimeout,
	}
	o.installCmd = cmp.Or(opts.InstallCommand, "bbraft-agents")
	if o.log == nil {
		o.log = slog.New(slog.DiscardHandler)
	}
	if o.home == "" {
		o.home, _ = os.UserHomeDir()
	}
	if o.after == nil {
		o.after = claudeAfter
	}
	return o
}

// Provider is the canonical name of the harness.
func (o *OpenCode) Provider() agentwire.Provider { return agentwire.ProviderOpenCode }

// NativeSteer is false: see [OpenCode].
func (o *OpenCode) NativeSteer() bool { return false }

// Detect looks for the opencode binary and its version, and for a local
// login (the credentials file exists; its content is never read).
func (o *OpenCode) Detect(ctx context.Context) agentwire.HarnessState {
	st := agentwire.HarnessState{Provider: agentwire.ProviderOpenCode}
	if o.home != "" {
		// TODO(M0b): confirm that OpenCode 2.x keeps its logins in this file.
		fi, err := os.Stat(filepath.Join(o.home, ".local", "share", "opencode", "auth.json"))
		st.LocalLogin = err == nil && fi.Mode().IsRegular()
	}
	bin, err := o.find(nil)
	if err != nil {
		return st
	}
	st.Installed = true
	st.Version = o.version(ctx, bin)
	return st
}

// find returns the opencode executable: see [OpenCodeOptions].Binary.
func (o *OpenCode) find(env []string) (string, error) {
	if o.binary != "" {
		if claudeExecutable(o.binary) {
			return o.binary, nil
		}
		return "", fs.ErrNotExist
	}
	for _, list := range []string{claudePathOf(env), os.Getenv("PATH")} {
		for _, dir := range filepath.SplitList(list) {
			if !filepath.IsAbs(dir) {
				continue
			}
			if p := filepath.Join(dir, "opencode"); claudeExecutable(p) {
				return p, nil
			}
		}
	}
	if o.home != "" {
		if p := filepath.Join(o.home, ".opencode", "bin", "opencode"); claudeExecutable(p) {
			return p, nil
		}
	}
	return "", fs.ErrNotExist
}

// version runs `opencode --version`, caching the answer per file.
func (o *OpenCode) version(ctx context.Context, bin string) string {
	fi, err := os.Stat(bin)
	if err != nil {
		return ""
	}
	key := fmt.Sprintf("%s|%d|%d", bin, fi.ModTime().UnixNano(), fi.Size())
	o.verMu.Lock()
	if o.verKey == key {
		v := o.verVal
		o.verMu.Unlock()
		return v
	}
	o.verMu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, openCodeVersionTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "--version")
	cmd.Env = openCodeEnv(nil)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if err != nil {
		return ""
	}
	v := openCodeVersion(string(out))
	if v != "" {
		o.verMu.Lock()
		o.verKey, o.verVal = key, v
		o.verMu.Unlock()
	}
	return v
}

// openCodeVersion is the version in the output of `opencode --version`: its
// first word that starts with a digit, after an optional "v" ("2.5.1",
// "v2.5.1", "opencode 2.5.1"). images/agents/opencode.sh reads it the same
// way.
func openCodeVersion(out string) string {
	for _, f := range strings.Fields(out) {
		f = strings.TrimLeft(f, "vV")
		if f != "" && f[0] >= '0' && f[0] <= '9' {
			return cleanLabel(f, 64)
		}
	}
	return ""
}

// Install runs `bbraft-agents install opencode` and streams what it prints to
// out. The helper puts opencode into the user's home, so snapshots keep it.
func (o *OpenCode) Install(ctx context.Context, out io.Writer) error {
	helper, err := exec.LookPath(o.installCmd)
	if err != nil {
		return errors.New("opencode: the install helper is not installed")
	}
	cmd := exec.CommandContext(ctx, helper, "install", agentwire.ProviderOpenCode.InstallerName())
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("opencode: the install was stopped: %w", ctx.Err())
		}
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			return fmt.Errorf("opencode: the install failed with exit status %d", ee.ExitCode())
		}
		return errors.New("opencode: the install could not run")
	}
	if !o.Detect(ctx).Installed {
		return errors.New("opencode: the install ended but opencode is not found")
	}
	return nil
}

// Close ends every running turn's process and waits for them to exit, at most
// claudeKillWait plus a second. The adapter takes no turn after. It
// implements [io.Closer], which the agent server calls when it stops.
func (o *OpenCode) Close() error {
	o.mu.Lock()
	o.closed = true
	turns := slices.Collect(maps.Keys(o.live))
	o.mu.Unlock()
	for _, t := range turns {
		t.cancel()
	}
	limit := time.After(claudeKillWait + time.Second)
	for _, t := range turns {
		select {
		case <-t.done:
		case <-limit:
			return nil
		}
	}
	return nil
}

// openCodeArgs is the command line of a turn's process. The prompt is not in
// it.
func openCodeArgs(spec TurnSpec) []string {
	args := []string{"run", "--format", "json", "--standalone", "--auto"}
	if spec.SessionID != "" {
		args = append(args, "--session", spec.SessionID)
	}
	if spec.Model != "" {
		// provider/model, as OpenCode reads it. TODO(M0b): ReasoningEffort
		// would be the "#variant" suffix; the variant names are not recorded.
		args = append(args, "--model", spec.Model)
	}
	return args
}

// openCodeEnv is the environment of a process: the turn's, with opencode's
// auto-update off (OPENCODE_DISABLE_AUTOUPDATE=1, over any value the
// environment gives) so that the pinned version runs. No variable that turns
// off telemetry or sharing is evidenced in the M0 recordings. TODO(M0b): find
// them (and OPENCODE_CONFIG, for a per-run config that carries a provider's
// base URL) in a recording; until then the user's own opencode.json is used
// untouched and never written.
func openCodeEnv(env []string) []string {
	var out []string
	if env == nil {
		out = os.Environ()
	} else {
		out = slices.Clone(env)
	}
	return append(out, openCodeNoUpdate)
}

// openCodeNoUpdate turns off opencode's auto-update.
const openCodeNoUpdate = "OPENCODE_DISABLE_AUTOUPDATE=1"

// openCodeExitText says how a process ended, in words.
func openCodeExitText(err error, ps *os.ProcessState) string {
	if ps != nil {
		if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return "the opencode process was stopped by signal " + ws.Signal().String()
		}
		return fmt.Sprintf("the opencode process exited with status %d", ps.ExitCode())
	}
	if err != nil {
		return "the opencode process ended unexpectedly"
	}
	return "the opencode process exited"
}

// openCodeStartError says in words why a process did not start.
func openCodeStartError(err error) error {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return errors.New("opencode: could not start the process: a file or directory is missing")
	case errors.Is(err, fs.ErrPermission):
		return errors.New("opencode: could not start the process: permission denied")
	default:
		return errors.New("opencode: could not start the process")
	}
}

// Start begins a turn: it starts the process and hands it the prompt on its
// standard input. It returns without waiting for the turn to end.
func (o *OpenCode) Start(ctx context.Context, spec TurnSpec) (Turn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !claudeArgOK(spec.SessionID) {
		return nil, errors.New("opencode: the session id is not valid")
	}
	if !claudeArgOK(spec.Model) {
		return nil, errors.New("opencode: the model name is not valid")
	}
	bin, err := o.find(spec.Env)
	if err != nil {
		return nil, errors.New("opencode: opencode is not installed")
	}

	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil, errOpenCodeClosed
	}
	o.mu.Unlock()

	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, errors.New("opencode: could not make a pipe")
	}
	outR, outW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		return nil, errors.New("opencode: could not make a pipe")
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		inR.Close()
		inW.Close()
		outR.Close()
		outW.Close()
		return nil, errors.New("opencode: could not make a pipe")
	}
	cmd := exec.Command(bin, openCodeArgs(spec)...)
	cmd.Dir = spec.Cwd
	cmd.Env = openCodeEnv(spec.Env)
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
		return nil, openCodeStartError(err)
	}

	t := &openCodeTurn{
		o:        o,
		conv:     spec.ConversationID,
		reqModel: spec.Model,
		session:  spec.SessionID,
		secrets:  slices.Concat(claudeSecrets(spec.Env), specTextSecrets(spec)),
		cmd:      cmd,
		pid:      cmd.Process.Pid,
		stdin:    inW,
		stdout:   outR,
		stderr:   errR,
		ch:       make(chan Happening, 256),
		done:     make(chan struct{}),
		errDone:  make(chan struct{}),
		texts:    make(map[string][]openCodeText),
		doneIDs:  make(map[string]bool),
		calls:    make(map[string]bool),
		results:  make(map[string]bool),
	}
	if h := o.beforeRegister; h != nil {
		h(t.pid)
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		// Closed since the check above: the process never ran a turn. End it,
		// reap it and close its pipes.
		syscall.Kill(-t.pid, syscall.SIGKILL)
		cmd.Wait()
		inW.Close()
		outR.Close()
		errR.Close()
		return nil, errOpenCodeClosed
	}
	o.live[t] = struct{}{}
	o.mu.Unlock()
	o.log.Debug("opencode: process started", "conversation", t.conv, "pid", t.pid, "session", spec.SessionID != "")

	t.stopCtx = context.AfterFunc(ctx, t.cancel)
	go t.reap()
	go t.readStderr()
	go t.writePrompt(strings.ToValidUTF8(spec.Prompt, "\uFFFD"))
	go t.run()
	return t, nil
}

// openCodeText is one text part of a message.
type openCodeText struct {
	part string
	text string
}

// openCodeTurn is a turn of an [OpenCode] conversation: one process. Its
// happenings are made by the process's reader alone, so they come in the order
// of its output.
type openCodeTurn struct {
	o        *OpenCode
	conv     string
	reqModel string
	secrets  []string

	cmd    *exec.Cmd
	pid    int
	exited atomic.Bool
	stdin  *os.File
	stdout *os.File
	stderr *os.File
	ch     chan Happening

	// done is closed once the process was reaped; exit then says how it
	// ended. errDone is closed when its standard error was read to the end.
	done    chan struct{}
	errDone chan struct{}

	// Touched by the reader only.
	started    bool
	session    string
	sawEvent   bool
	lastReason string
	failure    string
	msgID      string
	texts      map[string][]openCodeText
	doneIDs    map[string]bool
	pendingID  string
	calls      map[string]bool
	results    map[string]bool

	mu           sync.Mutex
	reaped       bool
	exit         string
	exitOK       bool
	head         []byte
	interrupted  bool
	promptFailed bool
	stopCtx      func() bool
}

// Happenings is the stream of the turn.
func (t *openCodeTurn) Happenings() <-chan Happening { return t.ch }

// Steer is not native: it delivers nothing and the core interrupts the turn
// and continues the session with the message.
func (t *openCodeTurn) Steer(context.Context, string, string) error {
	return ErrSteerUnsupported
}

// Interrupt sends SIGINT to the process (not its group: it stops its own
// tools, and the servers it started for the user live on). A process that is
// still there after claudeInterruptWait gets SIGTERM, then SIGKILL.
func (t *openCodeTurn) Interrupt(ctx context.Context) error {
	t.mu.Lock()
	if t.interrupted || t.reaped {
		t.mu.Unlock()
		return nil
	}
	t.interrupted = true
	t.mu.Unlock()
	t.signalLeader(syscall.SIGINT)
	// Not stopped when the turn ends: the escalation goes on to the group
	// after the leader exited, for what it left behind.
	//
	// TODO(M0b): does OpenCode's pty helper setsid the shell children it
	// starts for tools? Those are not in this group, so they would outlive
	// the escalation, and may or may not die of SIGINT.
	t.o.after(claudeInterruptWait, t.terminate)
	return nil
}

// cancel ends the turn when the context of Start ends, or at Close.
func (t *openCodeTurn) cancel() {
	t.mu.Lock()
	t.interrupted = true
	t.mu.Unlock()
	t.terminate()
}

// terminate sends SIGTERM to the process's group and, claudeKillWait later,
// SIGKILL: also once the leader exited, for the tools it left behind.
func (t *openCodeTurn) terminate() {
	t.signalGroup(syscall.SIGTERM)
	// Not stopped when the turn ends: the SIGKILL is for what outlives it.
	t.o.after(claudeKillWait, func() { t.signalGroup(syscall.SIGKILL) })
}

// signalGroup sends sig to the process's group; a group with no member
// answers ESRCH.
func (t *openCodeTurn) signalGroup(sig syscall.Signal) {
	syscall.Kill(-t.pid, sig)
}

// signalLeader sends sig to the process itself, unless it was reaped.
func (t *openCodeTurn) signalLeader(sig syscall.Signal) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.reaped {
		t.cmd.Process.Signal(sig) // pidfd: never a reused pid (see claudeProc.signalLeader)
	}
}

// reap waits for the process to exit and records how it ended.
func (t *openCodeTurn) reap() {
	err := t.cmd.Wait()
	t.mu.Lock()
	t.reaped = true
	ps := t.cmd.ProcessState
	t.exit = openCodeExitText(err, ps)
	t.exitOK = err == nil && ps != nil && ps.ExitCode() == 0
	t.mu.Unlock()
	t.stdin.Close()
	// A descendant that outlives the process may hold the pipes: what is in
	// them is read to its end, and a read that gets nothing for
	// claudeDrainWait after the exit stops the reading (see exitReader).
	t.exited.Store(true)
	dl := time.Now().Add(claudeDrainWait)
	t.stdout.SetReadDeadline(dl)
	t.stderr.SetReadDeadline(dl)
	close(t.done)
}

// exitReader reads a pipe of the process. Once the process exited, every read
// gets claudeDrainWait to produce something, so the pipe is read to its end
// when a descendant holds it open but writes, and the reading stops when it
// does not.
type exitReader struct {
	f      *os.File
	exited *atomic.Bool
}

func (r exitReader) Read(p []byte) (int, error) {
	if r.exited.Load() {
		r.f.SetReadDeadline(time.Now().Add(claudeDrainWait))
	}
	return r.f.Read(p)
}

// readStderr keeps the start of the process's standard error.
func (t *openCodeTurn) readStderr() {
	defer close(t.errDone)
	defer t.stderr.Close()
	buf := make([]byte, 1024)
	for {
		n, err := exitReader{t.stderr, &t.exited}.Read(buf)
		t.mu.Lock()
		if room := claudeStderrHead - len(t.head); room > 0 {
			t.head = append(t.head, buf[:min(n, room)]...)
		}
		t.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// writePrompt writes the prompt to the process's standard input and closes it.
// A process that died takes no prompt: its end tells so.
//
// TODO(M0b): the help text of `opencode run` shows no stdin, and no way to
// give the message other than argv (which the contract forbids) or --file
// (an attachment). Confirm in a recording that a message on stdin with no
// message argument is read as the prompt; M0 fed it to stdin in run-stdin.
func (t *openCodeTurn) writePrompt(prompt string) {
	defer t.stdin.Close()
	t.stdin.SetWriteDeadline(time.Now().Add(t.o.promptTimeout))
	if _, err := t.stdin.WriteString(prompt); err == nil {
		return
	}
	// A process that is gone takes no prompt, and its exit says so. One that
	// is still there with a cut prompt must not run it: it is ended.
	select {
	case <-t.done:
		return
	case <-time.After(time.Second):
	}
	t.mu.Lock()
	t.promptFailed = true
	t.mu.Unlock()
	t.terminate()
}

// run reads the process's output until it ends, then ends the turn.
func (t *openCodeTurn) run() {
	br := bufio.NewReaderSize(exitReader{t.stdout, &t.exited}, 64<<10)
	for {
		line, err := claudeReadLine(br, claudeMaxLine)
		if len(line) > 0 {
			t.handle(line)
		}
		if err != nil {
			break
		}
	}
	t.stdout.Close()
	select {
	case <-t.done:
	case <-time.After(claudeKillWait):
		t.signalGroup(syscall.SIGKILL)
		<-t.done
	}
	e := t.end()
	t.begin() // a turn that never began still gets its start
	t.flushDone()
	t.finish(e)
}

// end decides how the turn ended from how the process did.
func (t *openCodeTurn) end() TurnEnded {
	t.mu.Lock()
	interrupted := t.interrupted
	exitOK := t.exitOK
	promptFailed := t.promptFailed
	t.mu.Unlock()
	e := TurnEnded{Model: t.reqModel}
	complete := t.lastReason != "" && t.lastReason != "tool-calls" && t.lastReason != "tool_calls"
	switch {
	case promptFailed:
		e.Status = agentwire.PromptFailed
		e.Error = "the prompt could not be written to the opencode process"
	case exitOK && complete && t.failure == "":
		e.Status = agentwire.PromptFinished
	case interrupted:
		e.Status = agentwire.PromptInterrupted
	case t.failure != "":
		e.Status = agentwire.PromptFailed
		e.Error = "opencode reported an error: " + t.failure
	default:
		e.Status = agentwire.PromptFailed
		e.Error = t.goneText()
	}
	return e
}

// goneText says why the process ended, with the first line of its standard
// error when it has one.
func (t *openCodeTurn) goneText() string {
	select {
	case <-t.errDone:
	case <-time.After(claudeDrainWait + time.Second):
	}
	t.mu.Lock()
	exit := t.exit
	head := string(t.head)
	t.mu.Unlock()
	if exit == "" {
		exit = "the opencode process ended"
	}
	if !t.sawEvent {
		exit += " without output"
	} else if t.lastReason == "" || t.lastReason == "tool-calls" || t.lastReason == "tool_calls" {
		exit += " before the turn finished"
	}
	if d := claudeDetail(head, t.secrets); d != "" {
		return exit + ": " + d
	}
	return exit
}

// finish sends the end of the turn and closes it.
func (t *openCodeTurn) finish(e TurnEnded) {
	t.mu.Lock()
	stop := t.stopCtx
	t.stopCtx = nil
	t.mu.Unlock()
	if stop != nil {
		stop()
	}
	t.o.mu.Lock()
	delete(t.o.live, t)
	t.o.mu.Unlock()
	t.ch <- e
	close(t.ch)
}

// emit sends a happening; the core reads until the end.
func (t *openCodeTurn) emit(h Happening) { t.ch <- h }

// begin sends TurnStarted at the first event of the turn.
func (t *openCodeTurn) begin() {
	if t.started {
		return
	}
	t.started = true
	t.emit(TurnStarted{Model: t.reqModel})
}

// learn sends the session id when it is new to the turn: the one actually
// used, which differs from the requested when that did not exist.
func (t *openCodeTurn) learn(id string) {
	if id == "" || id == t.session {
		return
	}
	if !claudeArgOK(id) {
		// It would go to --session of the next turn.
		t.o.log.Warn("opencode: ignored a session id that is not valid", "conversation", t.conv)
		return
	}
	t.session = id
	t.emit(SessionLearned{ID: id})
}

// openCodeEvent is one line of the process's output. A part stays raw until
// its type is known.
type openCodeEvent struct {
	Type      string         `json:"type"`
	SessionID string         `json:"sessionID"`
	Part      jsontext.Value `json:"part"`
	Error     jsontext.Value `json:"error"`
}

// openCodePart is the part of a text, tool or step event.
type openCodePart struct {
	ID        string        `json:"id"`
	MessageID string        `json:"messageID"`
	Type      string        `json:"type"`
	Text      string        `json:"text"`
	Tool      string        `json:"tool"`
	CallID    string        `json:"callID"`
	Reason    string        `json:"reason"`
	State     openCodeState `json:"state"`
}

// openCodeState is the state of a tool part.
type openCodeState struct {
	Status string         `json:"status"`
	Input  jsontext.Value `json:"input"`
	Output jsontext.Value `json:"output"`
	Error  jsontext.Value `json:"error"`
}

// handle maps one line of the process's output. Lines that are not events and
// events of a type it does not know are ignored.
func (t *openCodeTurn) handle(line []byte) {
	var ev openCodeEvent
	if err := json.Unmarshal(line, &ev, claudeDecode()); err != nil || ev.Type == "" {
		t.o.log.Debug("opencode: skipped a line that is not an event", "conversation", t.conv, "bytes", len(line))
		return
	}
	t.sawEvent = true
	t.begin()
	t.learn(ev.SessionID)
	// Both spellings appear in one stream ("step_start" at the top, "step-start"
	// in the part).
	switch strings.ReplaceAll(ev.Type, "-", "_") {
	case "step_start":
		t.flushDone()
		var p openCodePart
		if json.Unmarshal(ev.Part, &p, claudeDecode()) == nil && p.MessageID != "" {
			t.msgID = p.MessageID
		}
	case "text":
		t.text(&ev)
	case "tool_use", "tool":
		t.tool(&ev)
	case "step_finish":
		t.flushDone()
		var p openCodePart
		if json.Unmarshal(ev.Part, &p, claudeDecode()) == nil {
			t.lastReason = p.Reason
		}
	case "error":
		// TODO(M0b): hand-written shape ({"type":"error","error":{"name":..,
		// "data":{"message":..}}}); confirm in a recording of a failing turn.
		t.failure = t.errorDetail(ev.Error)
	}
}

// messageID is the id of the message the current events belong to.
func (t *openCodeTurn) messageID(p *openCodePart) string {
	if p.MessageID != "" {
		t.msgID = p.MessageID
	}
	if t.msgID == "" {
		t.msgID = uuid.NewV7().String()
	}
	return t.msgID
}

// text maps a text part. OpenCode emits a text part whole, once it is
// complete, so each new text is one delta; the message's whole text goes out
// once, as its MessageDone, when the message is over (see flushDone): the
// core drops whatever follows a message's done. A part that comes again with
// the same id sends only what it added when it extends the old text, and
// nothing when it replaces it (the done carries the whole text).
func (t *openCodeTurn) text(ev *openCodeEvent) {
	var p openCodePart
	if json.Unmarshal(ev.Part, &p, claudeDecode()) != nil || p.Text == "" {
		return
	}
	id := t.messageID(&p)
	if t.doneIDs[id] {
		return
	}
	if t.pendingID != "" && t.pendingID != id {
		t.flushDone()
	}
	t.pendingID = id
	parts := t.texts[id]
	i := slices.IndexFunc(parts, func(x openCodeText) bool { return p.ID != "" && x.part == p.ID })
	switch {
	case i < 0:
		t.texts[id] = append(parts, openCodeText{part: p.ID, text: p.Text})
		t.emit(TextDelta{MessageID: id, Text: p.Text})
	case parts[i].text == p.Text:
	default:
		if added, ok := strings.CutPrefix(p.Text, parts[i].text); ok {
			t.emit(TextDelta{MessageID: id, Text: added})
		}
		parts[i].text = p.Text
	}
}

// flushDone sends the whole text of the message whose text is pending.
func (t *openCodeTurn) flushDone() {
	id := t.pendingID
	if id == "" {
		return
	}
	t.pendingID = ""
	t.doneIDs[id] = true
	var all strings.Builder
	for _, x := range t.texts[id] {
		all.WriteString(x.text)
	}
	t.emit(MessageDone{MessageID: id, Text: all.String(), Model: cleanLabel(t.reqModel, agentwire.MaxIDLen)})
}

// tool maps a tool part: the call, and its result once it completed or failed.
func (t *openCodeTurn) tool(ev *openCodeEvent) {
	var p openCodePart
	if json.Unmarshal(ev.Part, &p, claudeDecode()) != nil {
		return
	}
	// The part's id is the call's; partID names the part itself.
	call := cmp.Or(p.CallID, p.ID)
	if call == "" {
		return
	}
	if !t.calls[call] {
		t.calls[call] = true
		t.emit(ToolCall{MessageID: t.messageID(&p), CallID: call, Name: p.Tool, Input: claudeObject(p.State.Input)})
	}
	if t.results[call] {
		return
	}
	switch p.State.Status {
	case "completed":
		t.results[call] = true
		t.emit(ToolResult{CallID: call, Content: openCodeText1(p.State.Output)})
	case "error":
		// TODO(M0b): hand-written; confirm the field that carries the error.
		t.results[call] = true
		t.emit(ToolResult{CallID: call, Content: cmp.Or(openCodeText1(p.State.Error), openCodeText1(p.State.Output)), IsError: true})
	}
}

// openCodeText1 is v as text: a string as it is, anything else as its JSON.
func openCodeText1(v jsontext.Value) string {
	if len(v) == 0 || string(v) == "null" {
		return ""
	}
	if s := claudeString(v); s != "" || v.Kind() == '"' {
		return s
	}
	return string(v)
}

// errorDetail is the one-line detail of an error event, without secrets.
func (t *openCodeTurn) errorDetail(v jsontext.Value) string {
	var e struct {
		Name    string `json:"name"`
		Message string `json:"message"`
		Data    struct {
			Message string `json:"message"`
		} `json:"data"`
	}
	text := claudeString(v)
	if text == "" && json.Unmarshal(v, &e, claudeDecode()) == nil {
		text = cmp.Or(e.Data.Message, e.Message, e.Name)
	}
	return cmp.Or(claudeDetail(text, t.secrets), "an error")
}
