package agentrunner

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// The tests of the Kimi adapter run the test binary as the fake `kimi acp`
// (kimi_fake_test.go) on the M0b recordings under testdata/kimi
// (m0b-stdin__kimi-*, copied as they are) and on hand-written scripts
// (*.jsonl, each with a first-line comment). Every test runs with PATH and
// HOME set to empty temporary directories (TestMain), so no real kimi can be
// found.

// Facts of the recordings.
const (
	kimiRecSession  = "session_cdf1c678-44e3-4a94-a920-fc19c0ad1e89"
	kimiRecText     = "plain mock answer"
	kimiLoadedText  = "the prompt came on standard input"
	kimiHandSession = "session_k1"
)

// kimiRig is an adapter whose kimi is the fake, with a clock the test drives.
type kimiRig struct {
	t    *testing.T
	k    *Kimi
	clk  *claudeClock
	logs *coreLogBuffer
	dir  string
	log  string
}

func newKimiRig(t *testing.T) *kimiRig {
	t.Helper()
	dir := t.TempDir()
	r := &kimiRig{t: t, dir: dir, log: filepath.Join(dir, "fake.log")}
	r.restart()
	return r
}

// restart replaces the adapter with a new one (the agent server restarted),
// keeping the fake's log.
func (r *kimiRig) restart() {
	r.t.Helper()
	exe, err := os.Executable()
	if err != nil {
		r.t.Fatal(err)
	}
	if r.k != nil {
		r.k.Close()
	}
	r.clk, r.logs = newClaudeClock(r.t), &coreLogBuffer{}
	k := NewKimi(KimiOptions{
		Log:       slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:      r.dir,
		Binary:    exe,
		AfterFunc: r.clk.after,
		// No desktop: sessions get no MCP server.
		DesktopUnit: filepath.Join(r.dir, "no-desktop.service"),
	})
	r.k = k
	r.t.Cleanup(func() { k.Close() })
}

// spec is a turn of conversation "conv-1" that replays the fixtures (one per
// process, in order).
func (r *kimiRig) spec(prompt string, scripts ...string) TurnSpec {
	var abs []string
	for _, s := range scripts {
		p, err := filepath.Abs(filepath.Join("testdata", "kimi", s))
		if err != nil {
			r.t.Fatal(err)
		}
		abs = append(abs, p)
	}
	return TurnSpec{
		ConversationID: "conv-1",
		Prompt:         prompt,
		Cwd:            r.dir,
		Env: []string{
			"BBRAFT_FAKE_KIMI=1",
			"BBRAFT_FAKE_KIMI_SCRIPT=" + strings.Join(abs, ","),
			"BBRAFT_FAKE_KIMI_LOG=" + r.log,
			"BBRAFT_FAKE_KIMI_GATE=" + filepath.Join(r.dir, "gate"),
			"MOONSHOT_API_KEY=" + claudeTestKey,
		},
	}
}

func (r *kimiRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.k.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *kimiRig) logLines(kind string) []string {
	r.t.Helper()
	data, err := os.ReadFile(r.log)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		r.t.Fatal(err)
	}
	var out []string
	for line := range strings.SplitSeq(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, kind+" "); ok {
			out = append(out, rest)
		}
	}
	return out
}

// kimiSent is a message the adapter wrote to the process.
type kimiSent struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      *int64         `json:"id"`
	Method  string         `json:"method"`
	Params  map[string]any `json:"params"`
}

// sent decodes what the fake read on its stdin, in order.
func (r *kimiRig) sent() []kimiSent {
	r.t.Helper()
	var out []kimiSent
	for _, l := range r.logLines("stdin") {
		var m kimiSent
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			r.t.Fatalf("stdin line %q: %v", cutText(l, 200), err)
		}
		out = append(out, m)
	}
	return out
}

// methods are the methods of what the adapter wrote, with their ids; an
// answer to a request of the agent is "answer".
func (r *kimiRig) methods() []string {
	var out []string
	for _, m := range r.sent() {
		switch {
		case m.Method == "":
			out = append(out, "answer")
		case m.ID == nil:
			out = append(out, m.Method)
		default:
			out = append(out, fmt.Sprintf("%s %d", m.Method, *m.ID))
		}
	}
	return out
}

// find is the first sent message of method.
func (r *kimiRig) find(method string) kimiSent {
	r.t.Helper()
	for _, m := range r.sent() {
		if m.Method == method {
			return m
		}
	}
	r.t.Fatalf("no %s was sent; sent %q", method, r.methods())
	return kimiSent{}
}

// noSecrets checks that the log holds none of the texts.
func (r *kimiRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// proc is the live process of the conversation, or nil.
func (r *kimiRig) proc() *kimiProc {
	r.k.mu.Lock()
	defer r.k.mu.Unlock()
	return r.k.procs["conv-1"]
}

// childPid is the pid of the one child the fake started.
func (r *kimiRig) childPid() int {
	r.t.Helper()
	logged := r.logLines("child")
	if len(logged) != 1 {
		r.t.Fatalf("child log = %q", logged)
	}
	var pid int
	if _, err := fmt.Sscan(logged[0], &pid); err != nil || pid <= 0 {
		r.t.Fatalf("child pid %q", logged[0])
	}
	r.t.Cleanup(func() { syscall.Kill(pid, syscall.SIGKILL) })
	return pid
}

// kimiSums are the one-line forms of the happenings, with the message ids
// (fresh UUIDs) named m1, m2 ... in order of appearance.
func kimiSums(hs []Happening) []string {
	ids := map[string]string{}
	name := func(id string) string {
		if _, ok := ids[id]; !ok {
			ids[id] = fmt.Sprintf("m%d", len(ids)+1)
		}
		return ids[id]
	}
	// The call ids of the permission notes are fresh too: permission-1, ...
	perms := map[string]string{}
	call := func(id string) string {
		if !strings.HasPrefix(id, "permission-") {
			return id
		}
		if _, ok := perms[id]; !ok {
			perms[id] = fmt.Sprintf("permission-%d", len(perms)+1)
		}
		return perms[id]
	}
	out := make([]string, len(hs))
	for i, h := range hs {
		switch h := h.(type) {
		case TextDelta:
			out[i] = fmt.Sprintf("delta %s %q", name(h.MessageID), h.Text)
		case MessageDone:
			out[i] = fmt.Sprintf("done %s %q %s", name(h.MessageID), h.Text, h.Model)
		case ToolCall:
			out[i] = fmt.Sprintf("call %s %s %s %s", name(h.MessageID), call(h.CallID), h.Name, h.Input)
		case ToolResult:
			h.CallID = call(h.CallID)
			out[i] = claudeSum(h)
		default:
			out[i] = claudeSum(h)
		}
	}
	return out
}

func kimiWantSums(t *testing.T, got []Happening, want ...string) {
	t.Helper()
	if s := kimiSums(got); !slices.Equal(s, want) {
		t.Fatalf("happenings:\n%s\nwant:\n%s", strings.Join(s, "\n"), strings.Join(want, "\n"))
	}
}

// kimiEnded is the TurnEnded line of a finished turn of the fake's model.
const kimiEnded = `ended finished model=mock err="" unacted=[]`

// TestKimiFullTurn maps the recording of a real kimi turn: the process is
// `kimi acp`, the requests are the ones M0b sent, and the prompt is only in
// session/prompt's body. What the recording prints after the answer (a
// usage_update, a second turn's tool and permission request) waits in the fake
// for a second prompt that never comes, and shows nowhere.
func TestKimiFullTurn(t *testing.T) {
	r := newKimiRig(t)
	hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, "m0b-stdin__kimi-acp-stdout")))
	kimiWantSums(t, hs,
		"started mock",
		"session "+kimiRecSession,
		`delta m1 "plain "`,
		`delta m1 "mock a"`,
		`delta m1 "nswer"`,
		fmt.Sprintf("done m1 %q mock", kimiRecText),
		kimiEnded,
	)
	if args := r.logLines("args"); !slices.Equal(args, []string{"acp"}) {
		t.Fatalf("args = %q", args)
	}
	cwd := r.logLines("cwd")
	if len(cwd) != 1 || !samePath(t, "cwd="+cwd[0], "cwd="+r.dir) {
		t.Fatalf("cwd = %q, want %q", cwd, r.dir)
	}
	if got, want := r.methods(), []string{"initialize 1", "session/new 2", "session/prompt 3"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	hello := r.find("initialize")
	if hello.JSONRPC != "2.0" || hello.Params["protocolVersion"] != float64(1) {
		t.Fatalf("initialize = %+v", hello)
	}
	sn := r.find("session/new")
	if servers, ok := sn.Params["mcpServers"].([]any); !ok || len(servers) != 0 || !samePath(t, fmt.Sprint(sn.Params["cwd"]), r.dir) {
		t.Fatalf("session/new params = %v", sn.Params)
	}
	pr := r.find("session/prompt")
	blocks, _ := pr.Params["prompt"].([]any)
	if pr.Params["sessionId"] != kimiRecSession || len(blocks) != 1 {
		t.Fatalf("session/prompt params = %v", pr.Params)
	}
	if b, _ := blocks[0].(map[string]any); b["type"] != "text" || b["text"] != claudeTestPrompt {
		t.Fatalf("session/prompt block = %v", blocks[0])
	}
	for _, l := range r.logLines("stdin") {
		if strings.Contains(l, claudeTestPrompt) && !strings.Contains(l, `"method":"session/prompt"`) {
			t.Fatalf("the prompt is outside session/prompt: %q", l)
		}
	}
	if r.proc() == nil {
		t.Fatal("the process did not live on after the turn")
	}
	r.noSecrets()
}

// TestKimiRecordedRequests checks that the requests of the adapter are those
// M0b's probe sent, method by method.
func TestKimiRecordedRequests(t *testing.T) {
	methodsOf := func(name string) []string {
		data, err := os.ReadFile(filepath.Join("testdata", "kimi", name))
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for line := range strings.SplitSeq(string(data), "\n") {
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			var m kimiSent
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if m.Method != "" {
				out = append(out, m.Method)
			}
		}
		return out
	}
	r := newKimiRig(t)
	claudeDrain(t, r.start(r.spec("go", "m0b-stdin__kimi-acp-stdout")))
	var got []string
	for _, m := range r.sent() {
		if m.Method != "" {
			got = append(got, m.Method)
		}
	}
	if want := methodsOf("m0b-stdin__kimi-acp-stdin")[:3]; !slices.Equal(got, want) {
		t.Fatalf("methods = %q, the probe sent %q", got, want)
	}

	r = newKimiRig(t)
	spec := r.spec("go", "m0b-stdin__kimi-load-acp-stdout")
	spec.SessionID = kimiRecSession
	claudeDrain(t, r.start(spec))
	got = nil
	for _, m := range r.sent() {
		if m.Method != "" {
			got = append(got, m.Method)
		}
	}
	if want := methodsOf("m0b-stdin__kimi-load-acp-stdin"); !slices.Equal(got, want) {
		t.Fatalf("methods = %q, the probe sent %q", got, want)
	}
}

// TestKimiPromptNotInArgv keeps the prompt, the model, the effort and the
// session out of the command line, whatever the turn carries.
func TestKimiPromptNotInArgv(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec(claudeTestPrompt, "model_unoffered.jsonl")
	spec.Model, spec.ReasoningEffort = "canary-model", "high"
	claudeDrain(t, r.start(spec))
	for _, a := range r.logLines("args") {
		if a != "acp" {
			t.Fatalf("args = %q", a)
		}
	}
	if slices.Contains(r.methods(), "session/set_config_option 3") {
		t.Fatal("a model the session does not offer was set")
	}
}

// TestKimiLargePrompt hands a 200 KiB prompt over whole.
func TestKimiLargePrompt(t *testing.T) {
	r := newKimiRig(t)
	big := claudeTestPrompt + strings.Repeat("x", 200<<10)
	claudeDrain(t, r.start(r.spec(big, "model_unoffered.jsonl")))
	blocks, _ := r.find("session/prompt").Params["prompt"].([]any)
	if len(blocks) != 1 {
		t.Fatalf("prompt = %v", blocks)
	}
	if b, _ := blocks[0].(map[string]any); b["text"] != big {
		t.Fatal("the 200 KiB prompt did not arrive whole")
	}
}

// TestKimiSessionLearnedAfterNew reports the session only once session/new
// answered: a process that dies before it fails Start and learns nothing, and
// one that dies after it reports the session with the failed turn.
func TestKimiSessionLearnedAfterNew(t *testing.T) {
	r := newKimiRig(t)
	_, err := r.k.Start(t.Context(), r.spec(claudeTestPrompt, "new_dies.jsonl"))
	if err == nil || err.Error() != "kimi: the prompt was not delivered: the kimi process exited with status 4" {
		t.Fatalf("Start = %v", err)
	}
	claudeWaitFor(t, "the dead process to be forgotten", func() bool { return r.proc() == nil })

	r = newKimiRig(t)
	hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, "die_early.jsonl")))
	// The session was made, but nothing came of it: it is not reported (the
	// core then keeps the prompt as one that has no session yet).
	kimiWantSums(t, hs,
		"started mock",
		`ended failed model=mock err="the kimi process exited with status 4" unacted=[]`,
	)
}

// TestKimiSessionLearnedWhenReal reports the session only once a turn
// produced something: a session/update or an end_turn. A first turn cancelled
// at once, or one whose process died first, reports none.
//
// TODO(M0b): whether kimi keeps the user message of a prompt cancelled before
// its first step is not recorded; this follows vibe.go's rule until it is.
func TestKimiSessionLearnedWhenReal(t *testing.T) {
	r := newKimiRig(t)
	tr := r.start(r.spec("go", "cancel_at_once.jsonl"))
	claudeWaitFor(t, "the prompt to be written", func() bool { return slices.Contains(r.methods(), "session/prompt 3") })
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	kimiWantSums(t, claudeDrain(t, tr),
		"started mock",
		`ended interrupted model=mock err="" unacted=[]`,
	)

	r = newKimiRig(t)
	kimiWantSums(t, claudeDrain(t, r.start(r.spec("go", "empty_end.jsonl"))),
		"started mock",
		"session "+kimiHandSession,
		kimiEnded,
	)
}

// TestKimiSecondTurnReusesProcess keeps the process and the session between
// turns, and does not report the session again.
func TestKimiSecondTurnReusesProcess(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("first", "usage_late.jsonl")
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		"session "+kimiHandSession,
		`delta m1 "One"`,
		`done m1 "One" mock`,
		kimiEnded,
	)
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	if !r.clk.pending(kimiIdleTimeout) {
		t.Fatal("the idle time did not start")
	}
	// Updates came after the first answer, written at once (a tool update
	// and text, which map to happenings, and a usage_update): they belong to
	// no turn and are dropped before this one starts.
	claudeWaitFor(t, "the late updates to be dropped", func() bool {
		return strings.Count(r.logs.String(), "dropped an update that belongs to no turn") >= 2
	})
	spec.SessionID, spec.Prompt = kimiHandSession, "second"
	// In this turn an update of a tool call it never saw, and a usage_update,
	// come: neither makes a happening, starts, breaks or ends the turn.
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		`delta m1 "Two"`,
		`done m1 "Two" mock`,
		kimiEnded,
	)
	if r.proc() != p {
		t.Fatal("the second turn did not reuse the process")
	}
	if got, want := r.methods(), []string{"initialize 1", "session/new 2", "session/prompt 3", "session/prompt 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("%d processes started, want 1", n)
	}
}

// TestKimiLoadsSessionOnFreshProcess loads the known session (no
// session/new) and does not emit the history that session/load replays.
func TestKimiLoadsSessionOnFreshProcess(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("go", "load_replay.jsonl")
	spec.SessionID = kimiHandSession
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		`delta m1 "Fresh"`,
		`done m1 "Fresh" mock`,
		kimiEnded,
	)
	if got, want := r.methods(), []string{"initialize 1", "session/load 2", "session/prompt 3"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	ld := r.find("session/load")
	if servers, ok := ld.Params["mcpServers"].([]any); ld.Params["sessionId"] != kimiHandSession || !ok || len(servers) != 0 {
		t.Fatalf("session/load params = %v", ld.Params)
	}
	if r.find("session/prompt").Params["sessionId"] != kimiHandSession {
		t.Fatal("the prompt is for another session")
	}
}

// TestKimiLoadRecording runs the recorded session/load: history of both
// turns replayed before the answer, then the prompt.
func TestKimiLoadRecording(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("go", "m0b-stdin__kimi-load-acp-stdout")
	spec.SessionID = kimiRecSession
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		fmt.Sprintf("delta m1 %q", kimiLoadedText),
		fmt.Sprintf("done m1 %q mock", kimiLoadedText),
		kimiEnded,
	)
}

// TestKimiLoadFailsStartsNewSession starts a new session, once, when kimi
// refuses session/load, reports its id and says so in the turn's first
// message; the error's own text is not shown.
func TestKimiLoadFailsStartsNewSession(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("go", "load_fail.jsonl")
	spec.SessionID = "session_gone"
	spec.FreshPrompt = handoffFreshMark
	defer func() { handoffSentFresh(t, r.logLines("stdin")) }() // the new session gets the whole conversation
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		"session session_k2",
		fmt.Sprintf("done m1 %q ", kimiResumeNotice),
		`delta m2 "Fresh"`,
		`done m2 "Fresh" mock`,
		kimiEnded,
	)
	if got, want := r.methods(), []string{"initialize 1", "session/load 2", "session/new 3", "session/prompt 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if r.find("session/prompt").Params["sessionId"] != "session_k2" {
		t.Fatal("the prompt is for the old session")
	}
}

// TestKimiPermission answers a permission request at once with the allow
// option (allow_once when there is no allow_always; cancelled when there is
// no allow option) and shows each as a tool call with its result.
func TestKimiPermission(t *testing.T) {
	r := newKimiRig(t)
	hs := claudeDrain(t, r.start(r.spec("go", "permission.jsonl")))
	kimiWantSums(t, hs,
		"started mock",
		"session "+kimiHandSession,
		`call m1 permission-1 kimi.permission {"tool":"Bash","decision":"allow_once"}`,
		`result permission-1 "allowed (allow_once)" err=false images=0`,
		`call m1 permission-2 kimi.permission {"tool":"Write","decision":"cancelled"}`,
		`result permission-2 "no option allowed it: the request was cancelled" err=true images=0`,
		`call m1 t1 Bash {"command":"ls"}`,
		`result t1 "a.txt" err=false images=0`,
		`delta m2 "Done"`,
		`done m2 "Done" mock`,
		kimiEnded,
	)
	var answers []string
	for _, l := range r.logLines("stdin") {
		if !strings.Contains(l, `"method"`) {
			answers = append(answers, l)
		}
	}
	if len(answers) != 2 || !strings.Contains(answers[0], `"id":0`) || !strings.Contains(answers[0], `"optionId":"approve_once"`) ||
		!strings.Contains(answers[0], `"outcome":"selected"`) ||
		!strings.Contains(answers[1], `"id":7`) || !strings.Contains(answers[1], `"outcome":"cancelled"`) {
		t.Fatalf("answers = %q", answers)
	}
}

// TestKimiInterrupt runs the recorded shape of a cancelled turn: the Bash
// tool asks permission (answered with allow_always, the option the request
// offers), session/cancel is sent, and the prompt's answer "cancelled" ends
// the turn interrupted; the process lives on.
func TestKimiInterrupt(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("one", "two_turns.jsonl")
	claudeDrain(t, r.start(spec))

	spec.SessionID, spec.Prompt = kimiHandSession, "sleep"
	tr := r.start(spec)
	var hs []Happening
	for {
		h := claudeNext(t, tr)
		hs = append(hs, h)
		if res, ok := h.(ToolResult); ok && strings.HasPrefix(res.CallID, "permission-") {
			break
		}
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	hs = append(hs, claudeDrain(t, tr)...)
	kimiWantSums(t, hs,
		"started mock",
		`call m1 t1 Bash {"command":"sleep 300"}`,
		`call m1 permission-1 kimi.permission {"tool":"Bash","decision":"allow_always"}`,
		`result permission-1 "allowed (allow_always)" err=false images=0`,
		`result t1 "Interrupted by user" err=true images=0`,
		`ended interrupted model=mock err="" unacted=[]`,
	)
	// The answer to the permission request and session/cancel are written by
	// goroutines of their own: their order is not fixed.
	got := slices.Sorted(slices.Values(r.methods()))
	want := slices.Sorted(slices.Values([]string{"initialize 1", "session/new 2", "session/prompt 3", "session/prompt 4", "answer", "session/cancel"}))
	if !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if r.find("session/cancel").Params["sessionId"] != kimiHandSession {
		t.Fatalf("session/cancel = %+v", r.find("session/cancel"))
	}
	if r.clk.pending(kimiInterruptWait) {
		t.Fatal("the escalation is still armed after the turn ended")
	}
	spec.Prompt = "again"
	if p := r.proc(); p == nil || !p.reusable(spec) {
		t.Fatal("the process did not live on after the interrupt")
	}
}

// TestKimiSteerUnsupported leaves a steer to the core's fallback while the
// turn runs (nothing is written) and refuses one after it ended.
func TestKimiSteerUnsupported(t *testing.T) {
	r := newKimiRig(t)
	if r.k.NativeSteer() {
		t.Fatal("NativeSteer is true")
	}
	tr := r.start(r.spec("go", "steer.jsonl"))
	claudeUntilDelta(t, tr, "Going")
	if err := tr.Steer(t.Context(), "s1", "do it differently"); !errors.Is(err, ErrSteerUnsupported) {
		t.Fatalf("Steer while running = %v", err)
	}
	if got, want := r.methods(), []string{"initialize 1", "session/new 2", "session/prompt 3"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	err := tr.Steer(t.Context(), "s2", "too late")
	if err == nil || errors.Is(err, ErrSteerUnsupported) || !errors.Is(err, errKimiTurnOver) {
		t.Fatalf("Steer after the end = %v", err)
	}
}

// TestKimiInterruptEscalates ends a turn that ignores session/cancel: SIGINT
// to the group after the grace, then SIGTERM and SIGKILL, which go on after
// the leader was reaped and reach a tool's child that ignores the first two;
// the process is retired.
func TestKimiInterruptEscalates(t *testing.T) {
	r := newKimiRig(t)
	tr := r.start(r.spec("stuck job", "escalate.jsonl"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	claudeWaitFor(t, "the fake to hold after session/cancel", func() bool { return len(r.logLines("hold")) == 1 })
	r.clk.fire(kimiInterruptWait) // SIGINT: the leader exits, the child does not
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	p := tr.(*kimiTurn).p
	<-p.done
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGINT is gone already")
	}
	r.clk.fire(kimiKillWait) // SIGTERM, after the leader was reaped
	time.Sleep(200 * time.Millisecond)
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGTERM is gone already")
	}
	r.clk.fire(kimiKillWait) // SIGKILL
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
	if r.proc() != nil {
		t.Fatal("the process that had to be killed is still the conversation's")
	}
}

// TestKimiDeadProcessKillsGroup ends the process group of a kimi that died
// by itself: a child it left behind holding its stdout is killed.
func TestKimiDeadProcessKillsGroup(t *testing.T) {
	r := newKimiRig(t)
	tr := r.start(r.spec("go", "die_child.jsonl"))
	claudeWaitFor(t, "the child to start", func() bool { return len(r.logLines("child")) == 1 })
	pid := r.childPid()
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFailed || e.Error != "the kimi process exited with status 3" {
		t.Fatalf("end = %+v", e)
	}
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestKimiProcessDiesMidTurn ends the turn failed, with a fixed phrase for
// how the process ended, when it dies before the prompt's answer; what it
// printed on standard error is shown without the key and the prompt.
func TestKimiProcessDiesMidTurn(t *testing.T) {
	r := newKimiRig(t)
	hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, "die.jsonl")))
	kimiWantSums(t, hs,
		"started mock",
		"session "+kimiHandSession,
		`delta m1 "Half"`,
		`done m1 "Half" mock`,
		`ended failed model=mock err="the kimi process exited with status 3" unacted=[]`,
	)
	if r.proc() != nil {
		t.Fatal("the dead process is still the conversation's")
	}

	r = newKimiRig(t)
	e := claudeEnd(claudeDrain(t, r.start(r.spec(claudeTestPrompt, "die_stderr.jsonl"))))
	if e.Status != agentwire.PromptFailed || !strings.HasPrefix(e.Error, "the kimi process exited with status 1: ") ||
		strings.Contains(e.Error, claudeTestKey) || strings.Contains(e.Error, claudeTestPrompt) {
		t.Fatalf("end = %+v", e)
	}
	r.noSecrets()
}

// TestKimiStopReasons maps every stop reason, and an error answer that says a
// limit was reached to a UsageLimit; the error's own text never shows the
// prompt.
func TestKimiStopReasons(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec(claudeTestPrompt, "stop_reasons.jsonl")
	for i, want := range []struct {
		status  agentwire.PromptStatus
		errText string
	}{
		{agentwire.PromptFailed, "kimi stopped: the model reached its output limit"},
		{agentwire.PromptFailed, "kimi stopped: the model refused to continue"},
		{agentwire.PromptFailed, "kimi stopped: the turn reached its limit of model requests"},
		{agentwire.PromptFailed, "kimi ended the turn with stop reason something_new"},
		{agentwire.PromptFailed, "kimi cancelled the turn"},
		{agentwire.PromptFailed, "kimi refused the prompt: rate limit reached for [redacted]"},
	} {
		if i > 0 {
			spec.SessionID = kimiHandSession
		}
		hs := claudeDrain(t, r.start(spec))
		e := claudeEnd(hs)
		if e.Status != want.status || e.Error != want.errText {
			t.Fatalf("turn %d: end = %+v, want %v %q", i+1, e, want.status, want.errText)
		}
		if i == 5 {
			var usage []string
			for _, h := range hs {
				if u, ok := h.(UsageLimit); ok {
					usage = append(usage, string(u.Data))
				}
			}
			if !slices.Equal(usage, []string{`{"kind":"rate_limit"}`}) {
				t.Fatalf("usage limits = %q", usage)
			}
		}
	}
	r.noSecrets()
}

// TestKimiUnknownIgnored goes on past unknown methods, lines that are not
// messages, other kinds of update, another session's update and a line over
// 64 MiB, and answers a request of the agent other than permission with an
// error.
func TestKimiUnknownIgnored(t *testing.T) {
	r := newKimiRig(t)
	kimiWantSums(t, claudeDrain(t, r.start(r.spec("go", "unknown.jsonl"))),
		"started mock",
		"session "+kimiHandSession,
		`delta m1 "After"`,
		`done m1 "After" mock`,
		kimiEnded,
	)
	var answered bool
	for _, l := range r.logLines("stdin") {
		if strings.Contains(l, `"id":"srv-1"`) && strings.Contains(l, `"code":-32601`) && strings.Contains(l, `"error"`) {
			answered = true
		}
	}
	if !answered {
		t.Fatal("the request of the agent was not answered with an error")
	}
}

// TestKimiToolsAndText maps text, a tool with its input at once and a result
// by rawOutput, and text again: each text its own message, the tool a group
// of its own.
func TestKimiToolsAndText(t *testing.T) {
	r := newKimiRig(t)
	kimiWantSums(t, claudeDrain(t, r.start(r.spec("go", "text_tool_text.jsonl"))),
		"started mock",
		"session "+kimiHandSession,
		`delta m1 "Let me "`,
		`delta m1 "look."`,
		`done m1 "Let me look." mock`,
		`call m2 t9 Read {"path":"/w/a"}`,
		`result t9 "{\"lines\":3}" err=false images=0`,
		`delta m3 "Found it."`,
		`done m3 "Found it." mock`,
		kimiEnded,
	)
}

// TestKimiModelChange picks the model the session offers with
// session/set_config_option, and a change of model or effort starts a new
// process.
func TestKimiModelChange(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("first", "model_set.jsonl", "model_load.jsonl")
	spec.Model, spec.ReasoningEffort = "other", "high"
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started other",
		"session "+kimiHandSession,
		`delta m1 "One"`,
		`done m1 "One" other`,
		`ended finished model=other err="" unacted=[]`,
	)
	set := r.find("session/set_config_option")
	if set.Params["sessionId"] != kimiHandSession || set.Params["configId"] != "model" || set.Params["value"] != "other" {
		t.Fatalf("session/set_config_option = %+v", set)
	}
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	spec.SessionID = kimiHandSession
	if !p.reusable(spec) {
		t.Fatal("the same model and effort do not reuse the process")
	}
	for _, tc := range []struct{ model, effort string }{{"", "high"}, {"other", ""}, {"mock", "high"}} {
		s := spec
		s.Model, s.ReasoningEffort = tc.model, tc.effort
		if p.reusable(s) {
			t.Fatalf("model %q effort %q reuse the process of other/high", tc.model, tc.effort)
		}
	}

	spec.Model, spec.ReasoningEffort, spec.Prompt = "", "", "second"
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		`delta m1 "Two"`,
		`done m1 "Two" mock`,
		kimiEnded,
	)
	if n := len(r.logLines("args")); n != 2 {
		t.Fatalf("%d processes, want 2", n)
	}
	// The process of the old model ended the way kimi exits by itself: its
	// input closed, status 0, not a signal.
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process of the old model did not exit")
	}
	if p.exit != "the kimi process exited with status 0" {
		t.Fatalf("the old process ended as %q", p.exit)
	}
}

// TestKimiContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestKimiContextCancelStopsTurn(t *testing.T) {
	r := newKimiRig(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr, err := r.k.Start(ctx, r.spec("stuck job", "hold.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	claudeUntilDelta(t, tr, "Stuck")
	cancel()
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
	select {
	case <-tr.(*kimiTurn).p.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the cancelled turn")
	}
}

// TestKimiClose ends a running turn, and takes no turn after; an idle
// process has its standard input closed and exits by itself.
func TestKimiClose(t *testing.T) {
	r := newKimiRig(t)
	tr := r.start(r.spec("stuck job", "hold.jsonl"))
	claudeUntilDelta(t, tr, "Stuck")
	if err := r.k.Close(); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFailed && e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	if _, err := r.k.Start(t.Context(), r.spec("again", "hold.jsonl")); !errors.Is(err, errKimiClosed) {
		t.Fatalf("Start after Close = %v", err)
	}

	r = newKimiRig(t)
	claudeDrain(t, r.start(r.spec("go", "model_unoffered.jsonl")))
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	if err := r.k.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	default:
		t.Fatal("Close returned before the idle process exited")
	}
	if p.exit != "the kimi process exited with status 0" {
		t.Fatalf("the idle process ended as %q, want a clean exit after its input closed", p.exit)
	}
}

// TestKimiStartRefusals refuses a missing kimi and values that are not valid,
// without echoing them.
func TestKimiStartRefusals(t *testing.T) {
	r := newKimiRig(t)
	for _, tc := range []struct {
		name string
		edit func(*TurnSpec)
	}{
		{"session", func(s *TurnSpec) { s.SessionID = "-x\nCANARY" }},
		{"long session", func(s *TurnSpec) { s.SessionID = strings.Repeat("s", 300) + "CANARY" }},
		{"model", func(s *TurnSpec) { s.Model = "m\x01CANARY" }},
		{"effort", func(s *TurnSpec) { s.ReasoningEffort = "--CANARY" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := r.spec("go", "model_unoffered.jsonl")
			tc.edit(&spec)
			_, err := r.k.Start(t.Context(), spec)
			if err == nil || strings.Contains(err.Error(), "CANARY") {
				t.Fatalf("Start = %v", err)
			}
		})
	}
	missing := NewKimi(KimiOptions{Home: t.TempDir(), Binary: filepath.Join(t.TempDir(), "kimi")})
	if _, err := missing.Start(t.Context(), r.spec("go", "model_unoffered.jsonl")); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("Start without kimi = %v", err)
	}
	if n := len(r.logLines("args")); n != 0 {
		t.Fatalf("%d processes started", n)
	}
}

// TestKimiDetectFindsInstallDir looks in <home>/.kimi-code/bin when kimi is
// on no PATH (PATH is empty here: Detect with an empty PATH finds only that).
func TestKimiDetectFindsInstallDir(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // a kimi on the real PATH must not be found, let alone run
	home := t.TempDir()
	bin := filepath.Join(home, ".kimi-code", "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	k := NewKimi(KimiOptions{Home: home})
	if st := k.Detect(t.Context()); st != (agentwire.HarnessState{Provider: agentwire.ProviderKimi}) {
		t.Fatalf("Detect without kimi = %+v", st)
	}
	claudeScript(t, bin, "kimi", `echo "kimi, version 2.10.1"`)
	want := agentwire.HarnessState{Provider: agentwire.ProviderKimi, Installed: true, Version: "2.10.1"}
	if st := k.Detect(t.Context()); st != want {
		t.Fatalf("Detect = %+v, want %+v", st, want)
	}
	if got, err := k.find([]string{"PATH=/nonexistent-canary-dir"}); err != nil || got != filepath.Join(bin, "kimi") {
		t.Fatalf("find = %q, %v", got, err)
	}
	// A kimi on the turn's PATH comes first.
	other := t.TempDir()
	onPath := claudeScript(t, other, "kimi", `echo "kimi, version 9.9.9"`)
	if got, err := k.find([]string{"PATH=" + other}); err != nil || got != onPath {
		t.Fatalf("find with PATH = %q, %v", got, err)
	}
}

// TestKimiInstall runs `bbraft-agents install kimi`, streams its output, and
// reports a failure without the command line.
func TestKimiInstall(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "kimi", `echo "kimi, version 2.10.1"`)
	ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
	bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)

	var out bytes.Buffer
	k := NewKimi(KimiOptions{Home: dir, Binary: bin, InstallCommand: ok})
	if err := k.Install(t.Context(), &out); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := out.String(); got != "helper got: install kimi\n" {
		t.Fatalf("output = %q", got)
	}

	out.Reset()
	k = NewKimi(KimiOptions{Home: dir, Binary: bin, InstallCommand: bad})
	err := k.Install(t.Context(), &out)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
		t.Fatalf("Install error = %v", err)
	}

	k = NewKimi(KimiOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
	if err := k.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Install that leaves no kimi = %v", err)
	}
}

// TestDenyCoversKimi disables kimi like the others, by its name or its alias:
// a run for it fails at once, with no process started.
func TestDenyCoversKimi(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		logPath := filepath.Join(t.TempDir(), "fake.log")
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		k := NewKimi(KimiOptions{Home: t.TempDir(), Binary: exe})
		loadEnv := func() ([]string, error) {
			return []string{"PATH=/usr/bin", DenyEnv + "= Kimi-Code ,nope", "BBRAFT_FAKE_KIMI_LOG=" + logPath}, nil
		}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{k}, LoadEnv: loadEnv})

		hellos, _, _ := cp.snapshot()
		if len(hellos) == 0 || len(hellos[0].Harnesses) != 1 ||
			hellos[0].Harnesses[0] != (agentwire.HarnessState{Provider: agentwire.ProviderKimi}) {
			t.Fatalf("hello = %+v, want kimi reported as not installed", hellos)
		}

		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderKimi)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the kimi harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a process of the disabled harness ran (stat = %v)", err)
		}
	})
}

// TestKimiLateCancelSkipped does not write session/cancel for a turn that
// ended while the write was waiting: a steer arrives as the turn ends by
// itself, the core interrupts, the turn ends with end_turn and the
// continuation reuses the process; a cancel written then would cancel the
// continuation and lose the steer.
func TestKimiLateCancelSkipped(t *testing.T) {
	r := newKimiRig(t)
	release, written := make(chan struct{}), make(chan struct{})
	r.k.beforeCancel = func() { <-release }
	r.k.afterCancel = func() { close(written) }
	spec := r.spec("first", "race_end.jsonl")
	tr := r.start(spec)
	claudeUntilDelta(t, tr, "Going")
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The turn ends by itself while the cancel's goroutine is held.
	if err := os.WriteFile(filepath.Join(r.dir, "gate"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFinished {
		t.Fatalf("end = %+v", e)
	}
	spec.SessionID, spec.Prompt = kimiHandSession, "the steer"
	tr = r.start(spec) // the prompt is written when Start returns
	close(release)
	select {
	case <-written:
	case <-time.After(30 * time.Second):
		t.Fatal("the cancel's goroutine did not finish")
	}
	kimiWantSums(t, claudeDrain(t, tr),
		"started mock",
		`delta m1 "Two"`,
		`done m1 "Two" mock`,
		kimiEnded,
	)
	if got, want := r.methods(), []string{"initialize 1", "session/new 2", "session/prompt 3", "session/prompt 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
}

// TestKimiLoadRetriesPassingError loads the session again, once, after an
// internal error, instead of starting a new session that the core would keep.
func TestKimiLoadRetriesPassingError(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("go", "load_retry.jsonl")
	spec.SessionID = kimiHandSession
	kimiWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock",
		`delta m1 "Back"`,
		`done m1 "Back" mock`,
		kimiEnded,
	)
	if got, want := r.methods(), []string{"initialize 1", "session/load 2", "session/load 3", "session/prompt 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
}

// TestKimiPermissionIDsUnique gives the permission notes of different turns
// different call ids.
func TestKimiPermissionIDsUnique(t *testing.T) {
	r := newKimiRig(t)
	spec := r.spec("one", "permission_two_turns.jsonl")
	var ids []string
	collect := func(hs []Happening) {
		for _, h := range hs {
			if c, ok := h.(ToolCall); ok && c.Name == "kimi.permission" {
				ids = append(ids, c.CallID)
			}
		}
	}
	collect(claudeDrain(t, r.start(spec)))
	spec.SessionID, spec.Prompt = kimiHandSession, "two"
	collect(claudeDrain(t, r.start(spec)))
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("permission call ids = %q, want two different ones", ids)
	}
}

// TestKimiIdleExpiryClosesInput ends an idle process the way kimi exits by
// itself: its input closed, status 0, not SIGTERM.
func TestKimiIdleExpiryClosesInput(t *testing.T) {
	r := newKimiRig(t)
	claudeDrain(t, r.start(r.spec("go", "model_unoffered.jsonl")))
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	r.clk.fire(kimiIdleTimeout)
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the idle process did not exit")
	}
	if p.exit != "the kimi process exited with status 0" {
		t.Fatalf("the idle process ended as %q", p.exit)
	}
}

// TestKimiCloseWaitsForEscalation waits at Close for the whole escalation: an
// idle process that ignores its closed input and SIGTERM is gone when Close
// returns (SIGKILL comes twice kimiKillWait after the input closes).
func TestKimiCloseWaitsForEscalation(t *testing.T) {
	t.Parallel()
	r := newKimiRig(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r.k.Close()
	r.k = NewKimi(KimiOptions{Home: r.dir, Binary: exe, DesktopUnit: filepath.Join(r.dir, "no-desktop.service")}) // the real clock
	t.Cleanup(func() { r.k.Close() })
	claudeDrain(t, r.start(r.spec("go", "stubborn.jsonl")))
	claudeWaitFor(t, "the fake to hold", func() bool { return len(r.logLines("hold")) == 1 })
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	if err := r.k.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	default:
		t.Fatal("Close returned before the process that ignores SIGTERM was killed")
	}
}

// TestKimiEnvUpdateSwitch: the process gets the sandbox environment, plus
// kimi's update switch once it is known (kimiNoUpdate), over any value the
// environment gives.
func TestKimiEnvUpdateSwitch(t *testing.T) {
	got := kimiEnv([]string{"A=1", "KIMI_CODE_NO_AUTO_UPDATE=0", "KIMI_CLI_NO_AUTO_UPDATE=0"})
	want := []string{"A=1", "KIMI_CODE_NO_AUTO_UPDATE=0", "KIMI_CLI_NO_AUTO_UPDATE=0",
		"KIMI_CODE_NO_AUTO_UPDATE=1", "KIMI_CLI_NO_AUTO_UPDATE=1"}
	if !slices.Equal(got, want) {
		t.Fatalf("env = %q, want %q (both switches, last, over the environment's values)", got, want)
	}
}
