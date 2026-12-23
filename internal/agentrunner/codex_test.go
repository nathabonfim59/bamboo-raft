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

// The tests of the Codex adapter run the test binary as the fake `codex
// app-server` (codex_fake_test.go) on the M0 recordings under testdata/codex
// (codex__*, copied as they are) and on hand-written scripts (*.jsonl, each
// with a first-line comment). Every test runs with PATH and HOME set to
// empty temporary directories (TestMain), so no real codex can be found.

// Facts of the recordings.
const (
	codexRunThread   = "01a2828f-922c-7c63-b772-523c37304d1c"
	codexRunTurn     = "01a2828f-923a-7e01-a526-3fd917fa7a6b"
	codexRunText     = "Step two: the file is written, and this answer arrives in five chunks."
	codexStreamTurn  = "01a28291-bba9-7fc2-892e-63a86cc4212e"
	codexToolTurn    = "01a28292-28e8-7d92-9a3f-ce892cadd43e"
	codexSteerText   = "M0STEER-7f3a please also say the word pineapple"
	codexStreamText  = "Step two streams slowly so that a second message can arrive while it does, one chunk each second."
	codexToolText    = "Step two: done after the slow tool call."
	codexRecordedCmd = `{"command":"/bin/bash -lc 'echo m0-step1 > /home/user/m0-step1.txt'","cwd":"/home/user/m0repo"}`
)

// codexRig is an adapter whose codex is the fake, with a clock the test
// drives.
type codexRig struct {
	t    *testing.T
	c    *Codex
	clk  *claudeClock
	logs *coreLogBuffer
	dir  string
	log  string
}

func newCodexRig(t *testing.T) *codexRig {
	t.Helper()
	dir := t.TempDir()
	r := &codexRig{t: t, dir: dir, log: filepath.Join(dir, "fake.log")}
	r.restart()
	return r
}

// restart replaces the adapter with a new one (the agent server restarted),
// keeping the fake's log.
func (r *codexRig) restart() {
	r.t.Helper()
	exe, err := os.Executable()
	if err != nil {
		r.t.Fatal(err)
	}
	if r.c != nil {
		r.c.Close()
	}
	r.clk, r.logs = newClaudeClock(r.t), &coreLogBuffer{}
	c := NewCodex(CodexOptions{
		Log:       slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:      r.dir,
		Binary:    exe,
		AfterFunc: r.clk.after,
	})
	r.c = c
	r.t.Cleanup(func() { c.Close() })
}

// spec is a turn of conversation "conv-1" that replays the fixtures (one per
// process, in order).
func (r *codexRig) spec(prompt string, scripts ...string) TurnSpec {
	var abs []string
	for _, s := range scripts {
		p, err := filepath.Abs(filepath.Join("testdata", "codex", s))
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
			"BBRAFT_FAKE_CODEX=1",
			"BBRAFT_FAKE_CODEX_SCRIPT=" + strings.Join(abs, ","),
			"BBRAFT_FAKE_CODEX_LOG=" + r.log,
			"OPENAI_API_KEY=" + claudeTestKey,
		},
	}
}

func (r *codexRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.c.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *codexRig) logLines(kind string) []string {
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

// codexSent is a message the adapter wrote to the app server.
type codexSent struct {
	ID     int64          `json:"id"`
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

// sent decodes what the fake read on its stdin, in order.
func (r *codexRig) sent() []codexSent {
	r.t.Helper()
	var out []codexSent
	for _, l := range r.logLines("stdin") {
		var m codexSent
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			r.t.Fatalf("stdin line %q: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

// methods are the methods of what the adapter wrote, with their ids.
func (r *codexRig) methods() []string {
	var out []string
	for _, m := range r.sent() {
		if m.Method == "" {
			out = append(out, fmt.Sprintf("answer %d", m.ID))
			continue
		}
		out = append(out, fmt.Sprintf("%s %d", m.Method, m.ID))
	}
	return out
}

// find is the first sent message of method.
func (r *codexRig) find(method string) codexSent {
	r.t.Helper()
	for _, m := range r.sent() {
		if m.Method == method {
			return m
		}
	}
	r.t.Fatalf("no %s was sent; sent %q", method, r.methods())
	return codexSent{}
}

// noSecrets checks that the log holds none of the texts.
func (r *codexRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// proc is the live process of the conversation, or nil.
func (r *codexRig) proc() *codexProc {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.c.procs["conv-1"]
}

// childPid is the pid of the one child the fake started.
func (r *codexRig) childPid() int {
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

// codexInputText is the text of the input of a sent turn/start or
// turn/steer.
func codexInputText(t *testing.T, m codexSent) string {
	t.Helper()
	in, _ := m.Params["input"].([]any)
	if len(in) != 1 {
		t.Fatalf("%s input = %v", m.Method, m.Params["input"])
	}
	item, _ := in[0].(map[string]any)
	if item["type"] != "text" {
		t.Fatalf("%s input = %v", m.Method, item)
	}
	s, _ := item["text"].(string)
	return s
}

// codexRunSums are the happenings of the recorded run.
func codexRunSums() []string {
	return []string{
		"started mock-model",
		"session " + codexRunThread,
		"call " + codexRunTurn + " call_mock_000001 commandExecution " + codexRecordedCmd,
		`result call_mock_000001 "exit code 0" err=false images=0`,
		`delta msg_mock_000002 "Step two: the "`,
		`delta msg_mock_000002 "file is writte"`,
		`delta msg_mock_000002 "n, and this an"`,
		`delta msg_mock_000002 "swer arrives i"`,
		`delta msg_mock_000002 "n five chunks."`,
		fmt.Sprintf("done msg_mock_000002 %q mock-model", codexRunText),
		`ended finished model=mock-model err="" unacted=[]`,
	}
}

// TestCodexFullTurn maps the recording of a real Codex turn (a command, then
// an answer that streams): the process is `codex app-server`, the requests
// are the ones M0 sent, and the prompt is only in turn/start's body.
func TestCodexFullTurn(t *testing.T) {
	r := newCodexRig(t)
	hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, "codex__run-stdout")))
	claudeWantSums(t, hs, codexRunSums()...)

	args := r.logLines("args")
	if !slices.Equal(args, []string{"-c check_for_update_on_startup=false app-server"}) {
		t.Fatalf("args = %q", args)
	}
	cwd := r.logLines("cwd")
	if len(cwd) != 1 || !samePath(t, "cwd="+cwd[0], "cwd="+r.dir) {
		t.Fatalf("cwd = %q, want %q", cwd, r.dir)
	}
	if got, want := r.methods(), []string{"initialize 1", "initialized 0", "thread/start 2", "turn/start 3"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	ts := r.find("thread/start")
	if ts.Params["approvalPolicy"] != "never" || ts.Params["sandbox"] != "danger-full-access" || !samePath(t, fmt.Sprint(ts.Params["cwd"]), r.dir) {
		t.Fatalf("thread/start params = %v", ts.Params)
	}
	st := r.find("turn/start")
	if st.Params["threadId"] != codexRunThread || codexInputText(t, st) != claudeTestPrompt {
		t.Fatalf("turn/start params = %v", st.Params)
	}
	for _, l := range r.logLines("stdin") {
		if strings.Contains(l, claudeTestPrompt) && !strings.Contains(l, `"method":"turn/start"`) {
			t.Fatalf("the prompt is outside turn/start: %q", l)
		}
	}
	r.noSecrets()
}

// TestCodexPromptNotInArgv keeps the prompt, the model and the session out of
// the command line, whatever the turn carries.
func TestCodexPromptNotInArgv(t *testing.T) {
	r := newCodexRig(t)
	spec := r.spec(claudeTestPrompt, "codex__run-stdout")
	spec.Model, spec.ReasoningEffort = "gpt-canary-model", "high"
	claudeDrain(t, r.start(spec))
	for _, a := range r.logLines("args") {
		if a != "-c check_for_update_on_startup=false app-server" {
			t.Fatalf("args = %q", a)
		}
	}
	st := r.find("turn/start")
	if st.Params["model"] != "gpt-canary-model" || st.Params["effort"] != "high" {
		t.Fatalf("turn/start params = %v", st.Params)
	}
	if ts := r.find("thread/start"); ts.Params["model"] != "gpt-canary-model" {
		t.Fatalf("thread/start params = %v", ts.Params)
	}
}

// TestCodexSessionResumedAfterRestart learns the thread id from the first
// turn and resumes it in the process of a new adapter (the agent server
// restarted): thread/resume with the id, and no thread/start.
func TestCodexSessionResumedAfterRestart(t *testing.T) {
	r := newCodexRig(t)
	var learned string
	for _, h := range claudeDrain(t, r.start(r.spec("first", "codex__run-stdout"))) {
		if s, ok := h.(SessionLearned); ok {
			learned = s.ID
		}
	}
	if learned != codexRunThread {
		t.Fatalf("learned thread = %q", learned)
	}

	r.restart()
	if err := os.Truncate(r.log, 0); err != nil {
		t.Fatal(err)
	}
	spec := r.spec("second", "resume.jsonl")
	spec.SessionID = learned
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock-model",
		`delta msg_h2 "Resumed"`,
		`done msg_h2 "Resumed" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	if got, want := r.methods(), []string{"initialize 1", "initialized 0", "thread/resume 2", "turn/start 3"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if rs := r.find("thread/resume"); rs.Params["threadId"] != codexRunThread || rs.Params["approvalPolicy"] != "never" {
		t.Fatalf("thread/resume params = %v", rs.Params)
	}
	if st := r.find("turn/start"); st.Params["threadId"] != codexRunThread || codexInputText(t, st) != "second" {
		t.Fatalf("turn/start params = %v", st.Params)
	}
}

// TestCodexSecondTurnReusesProcess keeps one process for the turns of a
// conversation: one start, a second turn/start on the same thread.
func TestCodexSecondTurnReusesProcess(t *testing.T) {
	r := newCodexRig(t)
	spec := r.spec("first", "two_turns.jsonl")
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock-model",
		"session thr_2",
		`delta msg_a "One"`,
		`done msg_a "One" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	if !r.clk.pending(codexIdleTimeout) {
		t.Fatal("the idle time did not start")
	}
	spec.SessionID, spec.Prompt = "thr_2", "second"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock-model",
		`delta msg_b "Two"`,
		`done msg_b "Two" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	if r.proc() != p {
		t.Fatal("the second turn did not reuse the process")
	}
	if got, want := r.methods(), []string{"initialize 1", "initialized 0", "thread/start 2", "turn/start 3", "turn/start 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("%d processes started, want 1", n)
	}
}

// TestCodexResumeFailsStartsNewThread starts a new thread, once, when Codex
// refuses thread/resume, reports its id and says so in the turn's first
// message.
func TestCodexResumeFailsStartsNewThread(t *testing.T) {
	r := newCodexRig(t)
	spec := r.spec("again", "resume_fail.jsonl")
	spec.SessionID = codexRunThread
	spec.FreshPrompt = handoffFreshMark
	hs := claudeDrain(t, r.start(spec))
	// The new thread gets the whole conversation.
	handoffSentFresh(t, r.logLines("stdin"))
	sums := claudeSums(hs)
	if len(hs) < 3 {
		t.Fatalf("happenings %q", sums)
	}
	if d, ok := hs[2].(MessageDone); !ok || d.Text != codexResumeNotice {
		t.Fatalf("third happening = %q, want the notice", sums[2])
	}
	sums[2] = "notice"
	want := []string{
		"started mock-model",
		"session thr_new",
		"notice",
		`delta msg_h3 "Fresh"`,
		`done msg_h3 "Fresh" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	}
	if !slices.Equal(sums, want) {
		t.Fatalf("happenings:\n%s\nwant:\n%s", strings.Join(sums, "\n"), strings.Join(want, "\n"))
	}
	if got, want := r.methods(), []string{"initialize 1", "initialized 0", "thread/resume 2", "thread/start 3", "turn/start 4"}; !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("%d processes, want 1", n)
	}
	r.noSecrets()
}

// codexSteerAt starts the recorded steer fixture, steers once the turn
// reached the happening that until reports, and drains the turn.
func codexSteerAt(t *testing.T, script string, until func(Happening) bool) (*codexRig, []Happening) {
	t.Helper()
	r := newCodexRig(t)
	tr := r.start(r.spec("M0 task: write the file the script wants, then report.", script))
	var hs []Happening
	for {
		h := claudeNext(t, tr)
		hs = append(hs, h)
		if until(h) {
			break
		}
	}
	if err := tr.Steer(t.Context(), "steer-1", codexSteerText); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	hs = append(hs, claudeDrain(t, tr)...)
	return r, hs
}

// TestCodexSteerWhileStreaming delivers a steer as turn/steer while text
// streams (the steer-stream recording): Codex echoes it and answers in a
// new message, so it is not unacted. The message it abandoned gets the text
// it streamed as its whole text.
func TestCodexSteerWhileStreaming(t *testing.T) {
	r, hs := codexSteerAt(t, "codex__steer-stream-stdout", func(h Happening) bool {
		_, ok := h.(TextDelta)
		return ok
	})
	sums := claudeSums(hs)
	if !slices.Contains(sums, `done msg_mock_000002 "Step two stre" mock-model`) {
		t.Fatalf("the abandoned message was not closed: %q", sums)
	}
	if !slices.Contains(sums, fmt.Sprintf("done msg_mock_000003 %q mock-model", codexStreamText)) {
		t.Fatalf("no answer after the steer: %q", sums)
	}
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	st := r.find("turn/steer")
	if st.ID != 4 || st.Params["expectedTurnId"] != codexStreamTurn || codexInputText(t, st) != codexSteerText {
		t.Fatalf("turn/steer = %+v", st)
	}
	codexOneDonePerMessage(t, hs)
}

// TestCodexSteerWhileToolRuns delivers a steer while a command runs (the
// steer-tool recording).
func TestCodexSteerWhileToolRuns(t *testing.T) {
	r, hs := codexSteerAt(t, "codex__steer-tool-stdout", func(h Happening) bool {
		_, ok := h.(ToolCall)
		return ok
	})
	if !slices.Contains(claudeSums(hs), fmt.Sprintf("done msg_mock_000002 %q mock-model", codexToolText)) {
		t.Fatalf("no answer after the steer: %q", claudeSums(hs))
	}
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	if st := r.find("turn/steer"); st.Params["expectedTurnId"] != codexToolTurn {
		t.Fatalf("turn/steer = %+v", st)
	}
	codexOneDonePerMessage(t, hs)
}

// codexOneDonePerMessage checks the rule of one MessageDone per message.
func codexOneDonePerMessage(t *testing.T, hs []Happening) {
	t.Helper()
	seen := map[string]bool{}
	for _, h := range hs {
		if d, ok := h.(MessageDone); ok {
			if seen[d.MessageID] {
				t.Fatalf("two MessageDone for %s", d.MessageID)
			}
			seen[d.MessageID] = true
		}
	}
}

// TestCodexSteerAfterEnd refuses a steer once the turn sent TurnEnded, and
// sends nothing.
func TestCodexSteerAfterEnd(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("go", "codex__run-stdout"))
	claudeDrain(t, tr)
	if err := tr.Steer(t.Context(), "late", "too late"); !errors.Is(err, errCodexTurnOver) {
		t.Fatalf("Steer after the end = %v", err)
	}
	for _, m := range r.sent() {
		if m.Method == "turn/steer" {
			t.Fatal("a turn/steer was sent after the end")
		}
	}
}

// TestCodexUnactedSteerResumesInNewProcess lists a steer Codex accepted
// without echoing it in Unacted, retires the process, and runs the next turn
// in a new process that resumes the thread.
func TestCodexUnactedSteerResumesInNewProcess(t *testing.T) {
	r := newCodexRig(t)
	spec := r.spec("first", "unacted.jsonl", "unacted_resume.jsonl")
	tr := r.start(spec)
	claudeUntilDelta(t, tr, "Working")
	if err := tr.Steer(t.Context(), "steer-1", "the steer"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"steer-1"}) {
		t.Fatalf("end = %+v", e)
	}
	old := r.proc()
	if old != nil {
		select {
		case <-old.done:
		case <-time.After(30 * time.Second):
			t.Fatal("the retired process did not exit")
		}
	}

	// The core's continuation: the same thread, the steer as the input.
	spec.SessionID, spec.Prompt, spec.Continuation = "thr_u", "the steer", true
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock-model",
		`delta msg_u2 "Continued"`,
		`done msg_u2 "Continued" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	if n := len(r.logLines("args")); n != 2 {
		t.Fatalf("%d processes, want 2", n)
	}
	got := r.methods()
	want := []string{
		"initialize 1", "initialized 0", "thread/start 2", "turn/start 3", "turn/steer 4",
		"initialize 1", "initialized 0", "thread/resume 2", "turn/start 3",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("sent %q, want %q", got, want)
	}
	var resume codexSent
	for _, m := range r.sent() {
		if m.Method == "thread/resume" {
			resume = m
		}
	}
	if resume.Params["threadId"] != "thr_u" {
		t.Fatalf("thread/resume = %+v", resume)
	}
}

// TestCodexEchoNeedsTurnAndOrder takes for a steer's echo only a user
// message of its turn, sent after it, matched by its clientId or else by its
// text: steer-1 has look-alikes only (one of the turn from before it was
// sent, one of another turn) and stays unacted; steer-2 is echoed by
// clientId and steer-3 by text alone, after steer-1's missing echo, and
// both count as acted on. With echo matching off, all three are listed.
func TestCodexEchoNeedsTurnAndOrder(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("first", "echo_repeat.jsonl"))
	claudeUntilDelta(t, tr, "Ready")
	for _, s := range []struct{ id, text string }{{"steer-1", "again"}, {"steer-2", "two"}, {"steer-3", "three"}} {
		if err := tr.Steer(t.Context(), s.id, s.text); err != nil {
			t.Fatalf("Steer %s: %v", s.id, err)
		}
	}
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"steer-1"}) {
		t.Fatalf("end = %+v, want only steer-1 unacted", e)
	}
	var ids []string
	for _, m := range r.sent() {
		if m.Method == "turn/start" || m.Method == "turn/steer" {
			id, _ := m.Params["clientUserMessageId"].(string)
			if id == "" || slices.Contains(ids, id) {
				t.Fatalf("%s without a fresh clientUserMessageId: %v", m.Method, m.Params)
			}
			ids = append(ids, id)
		}
	}
	if len(ids) != 4 {
		t.Fatalf("clientUserMessageIds = %q", ids)
	}
}

// TestCodexSteerUnansweredStaysUnacted keeps a steer whose turn/steer was
// written but not answered within the call: Codex may have taken it, so the
// turn lists it in Unacted.
func TestCodexSteerUnansweredStaysUnacted(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("first", "steer_noanswer.jsonl"))
	claudeUntilDelta(t, tr, "Ready")
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	err := tr.Steer(ctx, "steer-1", "the steer")
	cancel()
	if err == nil || strings.Contains(err.Error(), "the steer") {
		t.Fatalf("Steer = %v, want an error without the message", err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"steer-1"}) {
		t.Fatalf("end = %+v, want steer-1 unacted", e)
	}
}

// TestCodexTurnIDFromAnswer takes the turn's id from the answer to
// turn/start alone: a turn/started of another turn that comes before the
// answer, and that turn's text, are not this turn's.
func TestCodexTurnIDFromAnswer(t *testing.T) {
	r := newCodexRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("go", "turnid.jsonl"))),
		"started mock-model",
		"session thr_t",
		`delta msg_r "Right"`,
		`done msg_r "Right" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
}

// TestCodexModelChangeStartsNewProcess starts a new process for a turn that
// asks for another model or effort than the last turn/start of the live one
// (Codex keeps them "for this turn and subsequent turns"), and reports the
// model in force: the one asked for, else the one the thread's answer names.
func TestCodexModelChangeStartsNewProcess(t *testing.T) {
	r := newCodexRig(t)
	spec := r.spec("first", "model_turn.jsonl", "model_resume.jsonl")
	spec.Model, spec.ReasoningEffort = "model-one", "high"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started model-one",
		"session thr_m",
		`delta msg_m1 "One"`,
		`done msg_m1 "One" model-one`,
		`ended finished model=model-one err="" unacted=[]`,
	)
	p := r.proc()
	if p == nil {
		t.Fatal("no process lives on after the turn")
	}
	spec.SessionID = "thr_m"
	if !p.reusable(spec) {
		t.Fatal("the same model and effort do not reuse the process")
	}
	for _, tc := range []struct{ model, effort string }{{"", "high"}, {"model-one", ""}, {"model-two", "high"}} {
		s := spec
		s.Model, s.ReasoningEffort = tc.model, tc.effort
		if p.reusable(s) {
			t.Fatalf("model %q effort %q reuse the process of model-one/high", tc.model, tc.effort)
		}
	}

	spec.Model, spec.ReasoningEffort, spec.Prompt = "", "", "second"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started mock-model",
		`delta msg_m2 "Two"`,
		`done msg_m2 "Two" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	if n := len(r.logLines("args")); n != 2 {
		t.Fatalf("%d processes, want 2", n)
	}
	var starts []codexSent
	for _, m := range r.sent() {
		if m.Method == "turn/start" {
			starts = append(starts, m)
		}
	}
	if len(starts) != 2 || starts[0].Params["model"] != "model-one" || starts[0].Params["effort"] != "high" ||
		starts[1].Params["model"] != nil || starts[1].Params["effort"] != nil {
		t.Fatalf("turn/starts = %+v", starts)
	}
}

// TestCodexDeadServerKillsGroup ends the process group of an app server that
// died by itself: a child it left behind (as the npm wrapper's native server
// and its tools would be) holding its stdout is killed.
func TestCodexDeadServerKillsGroup(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("go", "die_child.jsonl"))
	claudeWaitFor(t, "the child to start", func() bool { return len(r.logLines("child")) == 1 })
	pid := r.childPid()
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFailed || e.Error != "the codex process exited with status 3" {
		t.Fatalf("end = %+v", e)
	}
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestCodexInterrupt sends turn/interrupt with the thread and the turn; the
// turn ends interrupted and the process lives on.
func TestCodexInterrupt(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("stuck job", "interrupt.jsonl"))
	claudeUntilDelta(t, tr, "Busy")
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
	in := r.find("turn/interrupt")
	if in.Params["threadId"] != "thr_i" || in.Params["turnId"] != "turn_i" {
		t.Fatalf("turn/interrupt = %+v", in)
	}
	if r.clk.pending(codexInterruptWait) {
		t.Fatal("the escalation is still armed after the turn ended")
	}
	if p := r.proc(); p == nil || !p.reusable(TurnSpec{SessionID: "thr_i", Cwd: r.dir, Env: r.spec("", "interrupt.jsonl").Env}) {
		t.Fatal("the process did not live on after the interrupt")
	}
}

// TestCodexInterruptEscalates ends a turn that ignores turn/interrupt: SIGINT
// to the group after the grace, then SIGTERM and SIGKILL, which go on after
// the leader was reaped and reach a tool's child that ignores the first two.
func TestCodexInterruptEscalates(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("stuck job", "escalate.jsonl"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	claudeWaitFor(t, "the fake to hold after turn/interrupt", func() bool { return len(r.logLines("hold")) == 1 })
	r.clk.fire(codexInterruptWait) // SIGINT: the leader exits, the child does not
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	p := tr.(*codexTurn).p
	<-p.done
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGINT is gone already")
	}
	r.clk.fire(codexKillWait) // SIGTERM, after the leader was reaped
	time.Sleep(200 * time.Millisecond)
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGTERM is gone already")
	}
	r.clk.fire(codexKillWait) // SIGKILL
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestCodexProcessDiesMidTurn ends the turn failed, with how the process
// ended, when it dies before turn/completed.
func TestCodexProcessDiesMidTurn(t *testing.T) {
	r := newCodexRig(t)
	hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, "die.jsonl")))
	claudeWantSums(t, hs,
		"started mock-model",
		"session thr_d",
		`delta msg_d "Half"`,
		`done msg_d "Half" mock-model`,
		`ended failed model=mock-model err="the codex process exited with status 3" unacted=[]`,
	)
	if r.proc() != nil {
		t.Fatal("the dead process is still the conversation's")
	}
}

// TestCodexUnknownIgnored goes on past unknown methods, lines that are not
// messages, another thread's work, an item kind it does not map and a line
// over 64 MiB, and answers a request of the app server with an error.
func TestCodexUnknownIgnored(t *testing.T) {
	r := newCodexRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("go", "unknown.jsonl"))),
		"started mock-model",
		"session thr_k",
		`delta msg_k "After"`,
		`done msg_k "After" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`,
	)
	var answered bool
	for _, l := range r.logLines("stdin") {
		if strings.Contains(l, `"srv-1"`) && strings.Contains(l, "-32601") {
			answered = true
		}
	}
	if !answered {
		t.Fatal("the request of the app server was not answered")
	}
}

// TestCodexItems maps a file change, a failed command, a usage limit (once),
// compactions (one told by thread/compacted and by its contextCompaction
// item counts once), and a failed turn whose error is cut of the prompt.
func TestCodexItems(t *testing.T) {
	r := newCodexRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec(claudeTestPrompt, "items.jsonl"))),
		"started mock-model",
		"session thr_x",
		`call turn_x fc_1 fileChange {"changes":[{"path":"/w/a.txt","kind":"add"}]}`,
		`result fc_1 "add /w/a.txt\n+hello\n" err=false images=0`,
		`delta msg_x1 "Now the tests."`,
		`done msg_x1 "Now the tests." mock-model`,
		`call msg_x1 cmd_1 commandExecution {"command":"make test","cwd":"/w"}`,
		`result cmd_1 "FAIL\n" err=true images=0`,
		`usage {"kind":"rate_limit_reached"}`,
		"compaction ",
		"compaction ",
		`usage {"kind":"usageLimitExceeded"}`,
		`ended failed model=mock-model err="codex ended the turn with an error: the request failed: [redacted]" unacted=[]`,
	)
	r.noSecrets()
}

// TestCodexContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestCodexContextCancelStopsTurn(t *testing.T) {
	r := newCodexRig(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr, err := r.c.Start(ctx, r.spec("stuck job", "hold.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	claudeUntilDelta(t, tr, "Stuck")
	cancel()
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
	select {
	case <-tr.(*codexTurn).p.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the cancelled turn")
	}
}

// TestCodexClose ends a running turn, and takes no turn after.
func TestCodexClose(t *testing.T) {
	r := newCodexRig(t)
	tr := r.start(r.spec("stuck job", "hold.jsonl"))
	claudeUntilDelta(t, tr, "Stuck")
	if err := r.c.Close(); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFailed && e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	if _, err := r.c.Start(t.Context(), r.spec("again", "hold.jsonl")); !errors.Is(err, errCodexClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
}

// TestCodexStartRefusals refuses a missing codex and values that are not
// valid, without echoing them.
func TestCodexStartRefusals(t *testing.T) {
	r := newCodexRig(t)
	for _, tc := range []struct {
		name string
		edit func(*TurnSpec)
	}{
		{"session", func(s *TurnSpec) { s.SessionID = "-x\nCANARY" }},
		{"model", func(s *TurnSpec) { s.Model = "m\x01CANARY" }},
		{"effort", func(s *TurnSpec) { s.ReasoningEffort = "--CANARY" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := r.spec("go", "codex__run-stdout")
			tc.edit(&spec)
			_, err := r.c.Start(t.Context(), spec)
			if err == nil || strings.Contains(err.Error(), "CANARY") {
				t.Fatalf("Start = %v", err)
			}
		})
	}
	missing := NewCodex(CodexOptions{Home: t.TempDir(), Binary: filepath.Join(t.TempDir(), "codex")})
	if _, err := missing.Start(t.Context(), r.spec("go", "codex__run-stdout")); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("Start without codex = %v", err)
	}
	if n := len(r.logLines("args")); n != 0 {
		t.Fatalf("%d processes started", n)
	}
}

// TestCodexDetectFindsNpmBin looks in <home>/.local/bin (the npm global bin
// of the install script) when codex is on no PATH, and reports the local
// login (the file existing, never read).
func TestCodexDetectFindsNpmBin(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // a codex on the real PATH must not be found, let alone run
	home := t.TempDir()
	bin := filepath.Join(home, ".local", "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	c := NewCodex(CodexOptions{Home: home})
	if st := c.Detect(t.Context()); st != (agentwire.HarnessState{Provider: agentwire.ProviderCodex}) {
		t.Fatalf("Detect without codex = %+v", st)
	}
	claudeScript(t, bin, "codex", `echo "codex-cli 0.178.0"`)
	want := agentwire.HarnessState{Provider: agentwire.ProviderCodex, Installed: true, Version: "0.178.0"}
	if st := c.Detect(t.Context()); st != want {
		t.Fatalf("Detect = %+v, want %+v", st, want)
	}
	if got, err := c.find([]string{"PATH=/nonexistent-canary-dir"}); err != nil || got != filepath.Join(bin, "codex") {
		t.Fatalf("find = %q, %v", got, err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "auth.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	want.LocalLogin = true
	if st := c.Detect(t.Context()); st != want {
		t.Fatalf("Detect with a login = %+v, want %+v", st, want)
	}
}

// TestCodexInstall runs `bbraft-agents install codex`, streams its output,
// and reports a failure without the command line.
func TestCodexInstall(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "codex", `echo "codex-cli 0.178.0"`)
	ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
	bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)

	var out bytes.Buffer
	c := NewCodex(CodexOptions{Home: dir, Binary: bin, InstallCommand: ok})
	if err := c.Install(t.Context(), &out); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := out.String(); got != "helper got: install codex\n" {
		t.Fatalf("output = %q", got)
	}

	out.Reset()
	c = NewCodex(CodexOptions{Home: dir, Binary: bin, InstallCommand: bad})
	err := c.Install(t.Context(), &out)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
		t.Fatalf("Install error = %v", err)
	}

	c = NewCodex(CodexOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
	if err := c.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Install that leaves no codex = %v", err)
	}
}

// TestDenyCoversCodex disables codex like the others: a run for it fails at
// once, with no process started.
func TestDenyCoversCodex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		logPath := filepath.Join(t.TempDir(), "fake.log")
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cx := NewCodex(CodexOptions{Home: t.TempDir(), Binary: exe})
		loadEnv := func() ([]string, error) {
			return []string{"PATH=/usr/bin", DenyEnv + "= Codex ,nope", "BBRAFT_FAKE_CODEX_LOG=" + logPath}, nil
		}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{cx}, LoadEnv: loadEnv})

		hellos, _, _ := cp.snapshot()
		if len(hellos) == 0 || len(hellos[0].Harnesses) != 1 ||
			hellos[0].Harnesses[0] != (agentwire.HarnessState{Provider: agentwire.ProviderCodex}) {
			t.Fatalf("hello = %+v, want codex reported as not installed", hellos)
		}

		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderCodex)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the codex harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a process of the disabled harness ran (stat = %v)", err)
		}
	})
}
