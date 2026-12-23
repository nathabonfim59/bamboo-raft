package agentrunner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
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
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// claudeTestKey stands for a secret in the turn's environment, and
// claudeTestPrompt for prompt text: neither may show in an error or a log.
const (
	claudeTestKey    = "sk-test-canary-0123456789"
	claudeTestPrompt = "PROMPT-CANARY-do-the-secret-thing"
)

// claudeFlags is the command line of a process that resumes nothing.
const claudeFlags = "-p --input-format stream-json --output-format stream-json --verbose " +
	"--include-partial-messages --replay-user-messages --permission-mode bypassPermissions"

// claudeRig is an adapter whose claude is the fake in claude_fake_test.go,
// with a clock the test drives.
type claudeRig struct {
	t    *testing.T
	c    *Claude
	clk  *claudeClock
	logs *coreLogBuffer
	dir  string
	log  string
}

func newClaudeRig(t *testing.T) *claudeRig {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	r := &claudeRig{t: t, clk: newClaudeClock(t), logs: &coreLogBuffer{}, dir: dir, log: filepath.Join(dir, "fake.log")}
	r.c = NewClaude(ClaudeOptions{
		Log:       slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:      dir,
		Binary:    exe,
		AfterFunc: r.clk.after,
	})
	t.Cleanup(func() { r.c.Close() })
	return r
}

// spec is a turn of conversation "conv-1" that replays the fixture script.
func (r *claudeRig) spec(script, prompt string) TurnSpec {
	abs, err := filepath.Abs(filepath.Join("testdata", "claude", script+".ndjson"))
	if err != nil {
		r.t.Fatal(err)
	}
	return TurnSpec{
		ConversationID: "conv-1",
		Prompt:         prompt,
		Cwd:            r.dir,
		Env: []string{
			"BBRAFT_FAKE_CLAUDE=1",
			"BBRAFT_FAKE_CLAUDE_SCRIPT=" + abs,
			"BBRAFT_FAKE_CLAUDE_LOG=" + r.log,
			"ANTHROPIC_API_KEY=" + claudeTestKey,
		},
	}
}

func (r *claudeRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.c.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *claudeRig) logLines(kind string) []string {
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

// proc is the live process of the conversation, or nil.
func (r *claudeRig) proc() *claudeProc {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.c.procs["conv-1"]
}

// noSecrets checks that the log holds none of the texts.
func (r *claudeRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// claudeNext reads one happening.
func claudeNext(t *testing.T, tr Turn) Happening {
	t.Helper()
	select {
	case h, ok := <-tr.Happenings():
		if !ok {
			t.Fatal("the turn ended without TurnEnded")
		}
		return h
	case <-time.After(30 * time.Second):
		t.Fatal("no happening within 30 seconds")
	}
	return nil
}

// claudeUntilDelta reads happenings up to and including the text delta.
func claudeUntilDelta(t *testing.T, tr Turn, text string) []Happening {
	t.Helper()
	var out []Happening
	for {
		h := claudeNext(t, tr)
		out = append(out, h)
		if d, ok := h.(TextDelta); ok && d.Text == text {
			return out
		}
	}
}

// claudeDrain reads the turn to its end and checks that the channel closes
// after exactly one TurnEnded, the last happening.
func claudeDrain(t *testing.T, tr Turn) []Happening {
	t.Helper()
	var out []Happening
	timeout := time.After(30 * time.Second)
	for {
		select {
		case h, ok := <-tr.Happenings():
			if !ok {
				if len(out) == 0 {
					t.Fatal("the turn closed without happenings")
				}
				if _, ok := out[len(out)-1].(TurnEnded); !ok {
					t.Fatalf("the last happening is %T, want TurnEnded", out[len(out)-1])
				}
				return out
			}
			if len(out) > 0 {
				if _, ended := out[len(out)-1].(TurnEnded); ended {
					t.Fatalf("a %T came after TurnEnded", h)
				}
			}
			out = append(out, h)
		case <-timeout:
			t.Fatal("the turn did not end within 30 seconds")
		}
	}
}

// claudeEnd is the TurnEnded of a drained turn.
func claudeEnd(hs []Happening) TurnEnded { return hs[len(hs)-1].(TurnEnded) }

// claudeSum is a one-line form of a happening.
func claudeSum(h Happening) string {
	switch h := h.(type) {
	case TurnStarted:
		return "started " + h.Model
	case SessionLearned:
		return "session " + h.ID
	case TextDelta:
		return fmt.Sprintf("delta %s %q", h.MessageID, h.Text)
	case MessageDone:
		return fmt.Sprintf("done %s %q %s", h.MessageID, h.Text, h.Model)
	case ToolCall:
		return fmt.Sprintf("call %s %s %s %s", h.MessageID, h.CallID, h.Name, h.Input)
	case ToolResult:
		return fmt.Sprintf("result %s %q err=%t images=%d", h.CallID, h.Content, h.IsError, len(h.Images))
	case UsageLimit:
		return "usage " + string(h.Data)
	case Compaction:
		return "compaction " + string(h.Data)
	case TurnEnded:
		return fmt.Sprintf("ended %s model=%s err=%q unacted=%v", h.Status, h.Model, h.Error, h.Unacted)
	}
	return fmt.Sprintf("unknown %T", h)
}

func claudeSums(hs []Happening) []string {
	out := make([]string, len(hs))
	for i, h := range hs {
		out[i] = claudeSum(h)
	}
	return out
}

func claudeWantSums(t *testing.T, got []Happening, want ...string) {
	t.Helper()
	if s := claudeSums(got); !slices.Equal(s, want) {
		t.Fatalf("happenings:\n%s\nwant:\n%s", strings.Join(s, "\n"), strings.Join(want, "\n"))
	}
}

// claudeStdinLine decodes a user line the adapter wrote.
func claudeStdinLine(t *testing.T, line string) (id, content string) {
	t.Helper()
	var in struct {
		Type    string `json:"type"`
		UUID    string `json:"uuid"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal([]byte(line), &in); err != nil {
		t.Fatalf("stdin line %q: %v", line, err)
	}
	if in.Type != "user" || in.Message.Role != "user" || in.UUID == "" {
		t.Fatalf("stdin line is not a user line with a uuid: %q", line)
	}
	return in.UUID, in.Message.Content
}

const claudeFinished = `ended finished model=claude-test-1 err="" unacted=[]`

// TestClaudeTurnTextAndTool maps a turn with text deltas, a tool call and
// its result, and a second message; the process is started as documented.
func TestClaudeTurnTextAndTool(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("text_tool", claudeTestPrompt)
	hs := claudeDrain(t, r.start(spec))
	claudeWantSums(t, hs,
		"started claude-test-1",
		"session sess-1",
		`delta msg_01 "Hel"`,
		`delta msg_01 "lo"`,
		`done msg_01 "Hello" claude-test-1`,
		`call msg_01 toolu_01 Bash {"command":"echo hi"}`,
		`result toolu_01 "hi\n" err=false images=0`,
		`delta msg_02 "Done"`,
		`done msg_02 "Done" claude-test-1`,
		claudeFinished,
	)
	if got := r.logLines("args"); !slices.Equal(got, []string{claudeFlags}) {
		t.Fatalf("args = %q", got)
	}
	env := r.logLines("env")
	if len(env) != 1 || !strings.HasPrefix(env[0], "autoupdater=1 traffic=1 cwd=") ||
		!samePath(t, strings.TrimPrefix(env[0], "autoupdater=1 traffic=1 "), "cwd="+r.dir) {
		t.Fatalf("env = %q", env)
	}
	stdin := r.logLines("stdin")
	if len(stdin) != 1 {
		t.Fatalf("stdin lines = %q", stdin)
	}
	if _, content := claudeStdinLine(t, stdin[0]); content != claudeTestPrompt {
		t.Fatalf("the prompt line carries %q", content)
	}
	r.noSecrets()
}

// samePath compares "cwd=<a>" with "cwd=<b>" after resolving symlinks.
func samePath(t *testing.T, got, want string) bool {
	t.Helper()
	g, err1 := filepath.EvalSymlinks(strings.TrimPrefix(got, "cwd="))
	w, err2 := filepath.EvalSymlinks(strings.TrimPrefix(want, "cwd="))
	return err1 == nil && err2 == nil && g == w
}

// TestClaudeSecondTurnReusesProcess keeps one process for the turns of a
// conversation: one start, two prompts on its stdin.
func TestClaudeSecondTurnReusesProcess(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("two_turns", "first")
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started claude-test-1", "session sess-1", `done msg_a1 "First" claude-test-1`, claudeFinished)
	if !r.clk.pending(claudeIdleTimeout) {
		t.Fatal("the idle timer is not armed after the turn")
	}
	spec.Prompt = "second"
	spec.SessionID = "sess-1"
	tr := r.start(spec)
	if r.clk.pending(claudeIdleTimeout) {
		t.Fatal("the idle timer still runs while a turn runs")
	}
	claudeWantSums(t, claudeDrain(t, tr),
		"started claude-test-1", "session sess-1", `done msg_a2 "Second" claude-test-1`, claudeFinished)
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("the process was started %d times, want 1", n)
	}
	stdin := r.logLines("stdin")
	if len(stdin) != 2 {
		t.Fatalf("stdin lines = %q", stdin)
	}
	if _, content := claudeStdinLine(t, stdin[1]); content != "second" {
		t.Fatalf("the second prompt line carries %q", content)
	}
}

// TestClaudeResumeOnNewProcess starts a new process with --resume and --model
// when the turn's model or environment differs from the live process's.
func TestClaudeResumeOnNewProcess(t *testing.T) {
	r := newClaudeRig(t)
	claudeDrain(t, r.start(r.spec("two_turns", "first")))
	first := r.proc()

	spec := r.spec("resumed", "again")
	spec.SessionID = "sess-1"
	spec.Model = "claude-opus-test"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started claude-test-2", "session sess-1", `done msg_r1 "Resumed" claude-test-2`,
		`ended finished model=claude-test-2 err="" unacted=[]`)
	select {
	case <-first.done:
	default:
		t.Fatal("the first process is still alive")
	}
	args := r.logLines("args")
	want := []string{claudeFlags, claudeFlags + " --resume sess-1 --model claude-opus-test"}
	if !slices.Equal(args, want) {
		t.Fatalf("args = %q\nwant %q", args, want)
	}
}

// TestClaudeIdleProcessEnds ends the process when the conversation was idle
// for the idle time, and resumes the session in a new one.
func TestClaudeIdleProcessEnds(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("text_tool", "first")
	claudeDrain(t, r.start(spec))
	first := r.proc()
	r.clk.fire(claudeIdleTimeout)
	select {
	case <-first.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the idle process did not end")
	}
	spec.SessionID = "sess-1"
	claudeWantSums(t, claudeDrain(t, r.start(spec))[:2], "started claude-test-1", "session sess-1")
	args := r.logLines("args")
	if len(args) != 2 || strings.Contains(args[0], "--resume") || !strings.HasSuffix(args[1], "--resume sess-1") {
		t.Fatalf("args = %q", args)
	}
}

// TestClaudeIdleTimerIsNotStale checks that a timer armed for an earlier idle
// time does nothing once a turn started.
func TestClaudeIdleTimerIsNotStale(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("two_turns", "first")
	claudeDrain(t, r.start(spec))
	stale := r.clk.find(claudeIdleTimeout)
	if stale == nil {
		t.Fatal("no idle timer")
	}
	spec.Prompt, spec.SessionID = "second", "sess-1"
	tr := r.start(spec)
	stale.f() // fires although the turn stopped it
	claudeDrain(t, tr)
	if p := r.proc(); p == nil || p.current() != nil {
		t.Fatal("the process was lost")
	}
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("the process was started %d times, want 1", n)
	}
}

// TestClaudeSteerConsumed delivers a steer as a user line; Claude echoes it
// back, so the turn lists nothing as unacted and the process lives on.
func TestClaudeSteerConsumed(t *testing.T) {
	r := newClaudeRig(t)
	tr := r.start(r.spec("steer_consumed", "do it"))
	claudeUntilDelta(t, tr, "Working")
	if err := tr.Steer(t.Context(), "s1", "also add tests"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	stdin := r.logLines("stdin")
	if len(stdin) != 2 {
		t.Fatalf("stdin lines = %q", stdin)
	}
	id0, _ := claudeStdinLine(t, stdin[0])
	id1, content := claudeStdinLine(t, stdin[1])
	if content != "also add tests" || id1 == id0 {
		t.Fatalf("steer line: uuid %q (prompt %q), content %q", id1, id0, content)
	}
	if !r.clk.pending(claudeIdleTimeout) {
		t.Fatal("the process was retired although the steer was consumed")
	}
	r.noSecrets("also add tests")
}

// TestClaudeSteerNotConsumed lists a steer Claude took without acting on it
// as unacted, retires the process (Claude holds the line as a turn of its
// own), and runs the continuation in a new process that resumes the session.
func TestClaudeSteerNotConsumed(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("steer_unconsumed", "do it")
	tr := r.start(spec)
	first := r.proc()
	claudeUntilDelta(t, tr, "Almost done")
	if err := tr.Steer(t.Context(), "s1", "one more thing"); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	hs := claudeDrain(t, tr)
	e := claudeEnd(hs)
	if e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"s1"}) {
		t.Fatalf("end = %+v, want finished with s1 unacted", e)
	}
	if r.clk.pending(claudeIdleTimeout) {
		t.Fatal("an idle timer runs for a retired process")
	}
	select {
	case <-first.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process was not ended")
	}

	next := r.spec("resumed", "one more thing")
	next.SessionID = "sess-1"
	next.Continuation = true
	claudeWantSums(t, claudeDrain(t, r.start(next)),
		"started claude-test-2", "session sess-1", `done msg_r1 "Resumed" claude-test-2`,
		`ended finished model=claude-test-2 err="" unacted=[]`)
	args := r.logLines("args")
	if len(args) != 2 || !strings.HasSuffix(args[1], "--resume sess-1") {
		t.Fatalf("args = %q", args)
	}
	r.noSecrets("one more thing")
}

// TestClaudeSteerAfterResult refuses a steer once the turn ended and writes
// nothing.
func TestClaudeSteerAfterResult(t *testing.T) {
	r := newClaudeRig(t)
	tr := r.start(r.spec("text_tool", "do it"))
	claudeDrain(t, tr)
	if err := tr.Steer(t.Context(), "s1", "too late"); !errors.Is(err, errClaudeTurnOver) {
		t.Fatalf("Steer after the end = %v, want errClaudeTurnOver", err)
	}
	if n := len(r.logLines("stdin")); n != 1 {
		t.Fatalf("stdin lines = %d, want only the prompt", n)
	}
}

// TestClaudeInterrupt sends SIGINT: the turn ends interrupted when Claude
// answers with its error result, and the process serves the next turn.
func TestClaudeInterrupt(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("interrupt", "long job")
	tr := r.start(spec)
	claudeUntilDelta(t, tr, "Thinking")
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("Interrupt: %v", err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("second Interrupt: %v", err)
	}
	hs := claudeDrain(t, tr)
	if want := `ended interrupted model=claude-test-1 err="" unacted=[]`; claudeSum(hs[len(hs)-1]) != want {
		t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
	}
	if r.clk.pending(claudeInterruptWait) {
		t.Fatal("the escalation timer is still armed after the turn ended")
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("Interrupt after the end: %v", err)
	}

	spec.Prompt, spec.SessionID = "next job", "sess-1"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started claude-test-1", "session sess-1", `done msg_i2 "Back" claude-test-1`, claudeFinished)
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("the process was started %d times, want 1 (SIGINT keeps it)", n)
	}
}

// TestClaudeInterruptEscalates ends a process that ignores SIGINT with
// SIGTERM after the wait, and one that ignores SIGTERM too with SIGKILL.
func TestClaudeInterruptEscalates(t *testing.T) {
	for _, tc := range []struct {
		script string
		fires  []time.Duration
	}{
		{"hold", []time.Duration{claudeInterruptWait}},
		{"hold_ignore_term", []time.Duration{claudeInterruptWait, claudeKillWait}},
	} {
		t.Run(tc.script, func(t *testing.T) {
			r := newClaudeRig(t)
			tr := r.start(r.spec(tc.script, "stuck job"))
			claudeUntilDelta(t, tr, "Stuck")
			p := r.proc()
			if err := tr.Interrupt(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, d := range tc.fires {
				r.clk.fire(d)
			}
			hs := claudeDrain(t, tr)
			if want := `ended interrupted model=claude-test-1 err="" unacted=[]`; claudeSum(hs[len(hs)-1]) != want {
				t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
			}
			<-p.done
			if got := p.exit; !strings.HasPrefix(got, "the claude process was stopped by signal") {
				t.Fatalf("exit = %q", got)
			}
		})
	}
}

// TestClaudeContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestClaudeContextCancelStopsTurn(t *testing.T) {
	r := newClaudeRig(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr, err := r.c.Start(ctx, r.spec("hold", "stuck job"))
	if err != nil {
		t.Fatal(err)
	}
	claudeUntilDelta(t, tr, "Stuck")
	p := r.proc()
	cancel()
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the cancelled turn")
	}
}

// TestClaudeContextEndsAfterTurnKeepsProcess checks that the context of Start
// ending after the turn (the run ended) does not touch the process that
// lives on between turns.
func TestClaudeContextEndsAfterTurnKeepsProcess(t *testing.T) {
	r := newClaudeRig(t)
	ctx, cancel := context.WithCancel(t.Context())
	tr, err := r.c.Start(ctx, r.spec("two_turns", "first"))
	if err != nil {
		t.Fatal(err)
	}
	claudeDrain(t, tr)
	cancel()
	p := r.proc()
	select {
	case <-p.done:
		t.Fatal("the process ended with the run's context")
	case <-time.After(200 * time.Millisecond):
	}
	spec := r.spec("two_turns", "second")
	spec.SessionID = "sess-1"
	claudeDrain(t, r.start(spec))
	if n := len(r.logLines("args")); n != 1 {
		t.Fatalf("the process was started %d times, want 1", n)
	}
}

// TestClaudeProcessDiesMidTurn ends the turn failed with a one-line error
// that names the exit status and the first line of standard error.
func TestClaudeProcessDiesMidTurn(t *testing.T) {
	r := newClaudeRig(t)
	hs := claudeDrain(t, r.start(r.spec("died", "do it")))
	claudeWantSums(t, hs,
		"started claude-test-1",
		"session sess-1",
		`delta msg_d1 "Partial"`,
		`ended failed model=claude-test-1 err="the claude process exited with status 3: boom: the backend fell over" unacted=[]`,
	)
}

// TestClaudeNoSecretInErrorsOrLogs keeps the environment's key and the prompt
// out of the error of a result and of a dying process, and out of the log.
func TestClaudeNoSecretInErrorsOrLogs(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("leak", claudeTestPrompt)
	e := claudeEnd(claudeDrain(t, r.start(spec)))
	if want := "claude ended the turn with an error: Invalid key [redacted] for [redacted]"; e.Status != agentwire.PromptFailed || e.Error != want {
		t.Fatalf("end = %+v, want error %q", e, want)
	}
	e = claudeEnd(claudeDrain(t, r.start(spec)))
	if want := "the claude process exited with status 1: fatal: [redacted] [redacted]"; e.Status != agentwire.PromptFailed || e.Error != want {
		t.Fatalf("end = %+v, want error %q", e, want)
	}
	r.noSecrets()
}

// TestClaudeResultErrors maps the error results to failed turns with a
// one-line reason.
func TestClaudeResultErrors(t *testing.T) {
	r := newClaudeRig(t)
	for i, want := range []string{
		"claude stopped at its turn limit",
		"claude stopped at its spending limit",
		"claude stopped with an error while working: tool crashed",
		"claude ended the turn with an error: Invalid API key · Please run /login",
	} {
		e := claudeEnd(claudeDrain(t, r.start(r.spec("errors", fmt.Sprintf("turn %d", i)))))
		if e.Status != agentwire.PromptFailed || e.Error != want {
			t.Fatalf("turn %d: end = %+v, want error %q", i, e, want)
		}
	}
}

// TestClaudeUsageLimitAndCompaction maps a rate-limit retry, a compaction and
// a refused request; other retries and allowed requests make nothing.
func TestClaudeUsageLimitAndCompaction(t *testing.T) {
	r := newClaudeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("usage_compaction", "go"))),
		"started claude-test-1",
		"session sess-1",
		`usage {"kind":"rate_limit","status":429,"attempt":1,"retryDelayMs":2000}`,
		`compaction {"trigger":"auto","pre_tokens":150000}`,
		`usage {"status":"rejected","resetsAt":2}`,
		claudeFinished,
	)
}

// TestClaudeToolResultImages maps a tool result with text and an image.
func TestClaudeToolResultImages(t *testing.T) {
	r := newClaudeRig(t)
	hs := claudeDrain(t, r.start(r.spec("tool_images", "go")))
	var got *ToolResult
	for _, h := range hs {
		if tr, ok := h.(ToolResult); ok {
			got = &tr
		}
	}
	if got == nil || got.CallID != "toolu_a" || got.Content != "caption" || !got.IsError || len(got.Images) != 1 {
		t.Fatalf("tool result = %+v", got)
	}
	if img := got.Images[0]; img.MediaType != "image/png" || !bytes.Equal(img.Data, []byte("\x89PNG\r\n\x1a\n")) {
		t.Fatalf("image = %+v", img)
	}
}

// TestClaudeClose ends the processes and refuses later turns.
func TestClaudeClose(t *testing.T) {
	r := newClaudeRig(t)
	claudeDrain(t, r.start(r.spec("two_turns", "first")))
	p := r.proc()
	if err := r.c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-p.done:
	default:
		t.Fatal("Close returned before the process exited")
	}
	if _, err := r.c.Start(t.Context(), r.spec("two_turns", "second")); !errors.Is(err, errClaudeClosed) {
		t.Fatalf("Start after Close = %v, want errClaudeClosed", err)
	}
}

// TestClaudeStartErrors says what failed without the command line, the
// working directory or a value of the request.
func TestClaudeStartErrors(t *testing.T) {
	r := newClaudeRig(t)
	cases := []struct {
		name   string
		mod    func(*TurnSpec)
		want   string
		absent string
	}{
		{"missing directory", func(s *TurnSpec) { s.Cwd = "/nonexistent-canary-dir" }, "missing", "nonexistent-canary-dir"},
		{"session is a flag", func(s *TurnSpec) { s.SessionID = "--dangerous-canary" }, "session id is not valid", "dangerous-canary"},
		{"model is a flag", func(s *TurnSpec) { s.Model = "--dangerous-canary" }, "model name is not valid", "dangerous-canary"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := r.spec("text_tool", claudeTestPrompt)
			tc.mod(&spec)
			_, err := r.c.Start(t.Context(), spec)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), tc.absent) ||
				strings.Contains(err.Error(), claudeTestKey) || strings.Contains(err.Error(), claudeTestPrompt) {
				t.Fatalf("Start error = %v, want one with %q and without %q", err, tc.want, tc.absent)
			}
		})
	}
	c := NewClaude(ClaudeOptions{Binary: "/nonexistent-canary-dir/claude"})
	if _, err := c.Start(t.Context(), r.spec("text_tool", "x")); err == nil || !strings.Contains(err.Error(), "not installed") ||
		strings.Contains(err.Error(), "nonexistent-canary-dir") {
		t.Fatalf("Start without claude = %v", err)
	}
	r.noSecrets()
}

// claudeScript writes an executable shell script and returns its path.
func claudeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestClaudeDetect reports the binary, its version and the local login (the
// credentials file existing; its content is never read).
func TestClaudeDetect(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "claude", `echo "2.1.3 (Claude Code)"`)
	home := t.TempDir()
	c := NewClaude(ClaudeOptions{Home: home, Binary: bin})

	st := c.Detect(t.Context())
	want := agentwire.HarnessState{Provider: agentwire.ProviderClaude, Installed: true, Version: "2.1.3"}
	if st != want {
		t.Fatalf("Detect = %+v, want %+v", st, want)
	}
	if err := os.MkdirAll(filepath.Join(home, ".claude"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".claude", ".credentials.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	want.LocalLogin = true
	if st := c.Detect(t.Context()); st != want {
		t.Fatalf("Detect with a login = %+v, want %+v", st, want)
	}

	missing := NewClaude(ClaudeOptions{Home: home, Binary: filepath.Join(dir, "absent")})
	if st := missing.Detect(t.Context()); st.Installed || st.Version != "" || !st.LocalLogin {
		t.Fatalf("Detect without claude = %+v", st)
	}
}

// TestClaudeDetectFindsLocalBin looks in <home>/.local/bin when claude is
// on no PATH.
func TestClaudeDetectFindsLocalBin(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // a claude on the real PATH must not be found, let alone run
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".local", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	claudeScript(t, filepath.Join(home, ".local", "bin"), "claude", `echo "9.9.9 (Claude Code)"`)
	c := NewClaude(ClaudeOptions{Home: home})
	if st := c.Detect(t.Context()); !st.Installed || st.Version != "9.9.9" {
		t.Fatalf("Detect = %+v", st)
	}
	bin, err := c.find([]string{"PATH=/nonexistent-canary-dir"})
	if err != nil || bin != filepath.Join(home, ".local", "bin", "claude") {
		t.Fatalf("find = %q, %v", bin, err)
	}
}

// TestClaudeInstall runs the install helper with its arguments, streams its
// output, and reports a failure without the command line.
func TestClaudeInstall(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "claude", `echo "2.1.3 (Claude Code)"`)
	ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
	bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)

	var out bytes.Buffer
	c := NewClaude(ClaudeOptions{Home: dir, Binary: bin, InstallCommand: ok})
	if err := c.Install(t.Context(), &out); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := out.String(); got != "helper got: install claude\n" {
		t.Fatalf("output = %q", got)
	}

	out.Reset()
	c = NewClaude(ClaudeOptions{Home: dir, Binary: bin, InstallCommand: bad})
	err := c.Install(t.Context(), &out)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
		t.Fatalf("Install error = %v", err)
	}
	if got := out.String(); got != "helper failed\n" {
		t.Fatalf("output = %q", got)
	}

	c = NewClaude(ClaudeOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
	if err := c.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Install that leaves no claude = %v", err)
	}
	c = NewClaude(ClaudeOptions{Home: dir, Binary: bin, InstallCommand: filepath.Join(dir, "absent-helper")})
	if err := c.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "helper is not installed") {
		t.Fatalf("Install without the helper = %v", err)
	}
}

// TestClaudeReadLine drops a line over the limit and goes on with the next.
func TestClaudeReadLine(t *testing.T) {
	in := "short\n" + strings.Repeat("x", 100) + "\nafter\nlast"
	br := bufio.NewReaderSize(strings.NewReader(in), 16)
	var got []string
	for {
		line, err := claudeReadLine(br, 16)
		if err != nil {
			break
		}
		got = append(got, string(line))
	}
	if want := []string{"short", "", "after", "last"}; !slices.Equal(got, want) {
		t.Fatalf("lines = %q, want %q", got, want)
	}
}

// TestClaudeDetail cuts an error detail to its first line, without secrets.
func TestClaudeDetail(t *testing.T) {
	secrets := []string{"hunter2-hunter2"}
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"\n\n  first line \nsecond", "first line"},
		{"key hunter2-hunter2 here", "key [redacted] here"},
		{"bell \x07 and\ttab", "bell  andtab"},
		{strings.Repeat("é", 200), strings.Repeat("é", claudeDetailMax/2)},
	} {
		if got := claudeDetail(tc.in, secrets); got != tc.want {
			t.Errorf("claudeDetail(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestClaudeArgs puts the flags in place and resumes only a known session.
func TestClaudeArgs(t *testing.T) {
	if got := strings.Join(claudeArgs(TurnSpec{}), " "); got != claudeFlags {
		t.Fatalf("args = %q", got)
	}
	got := strings.Join(claudeArgs(TurnSpec{SessionID: "s", Model: "m"}), " ")
	if got != claudeFlags+" --resume s --model m" {
		t.Fatalf("args = %q", got)
	}
}

// TestClaudeEnv keeps the pinned version and the traffic down unless the
// environment says otherwise.
func TestClaudeEnv(t *testing.T) {
	got := claudeEnv([]string{"A=1", "DISABLE_AUTOUPDATER=0"})
	want := []string{"A=1", "DISABLE_AUTOUPDATER=0", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1"}
	if !slices.Equal(got, want) {
		t.Fatalf("env = %q, want %q", got, want)
	}
}

// claudeWaitFor polls until cond holds, for up to 30 seconds.
func claudeWaitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for range 3000 {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// claudeAlive reports whether the process pid runs: one that ended and waits
// to be reaped (a zombie) does not.
func claudeAlive(pid int) bool {
	if syscall.Kill(pid, 0) != nil {
		return false
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	// The state follows the command name, which is in parentheses.
	if i := bytes.LastIndexByte(stat, ')'); i >= 0 && i+2 < len(stat) && stat[i+2] == 'Z' {
		return false
	}
	return true
}

// claudeGone reports whether the process has been reaped.
func claudeGone(p *claudeProc) bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// TestClaudeSteerNotProvenIsUnacted lists a steer as unacted, and ends the
// process, unless Claude echoed it and a message of the main conversation
// started after the echo: no echo at all, an echo and no message after it, and
// an echo followed only by a sub-agent's message are all unproven.
func TestClaudeSteerNotProvenIsUnacted(t *testing.T) {
	for _, tc := range []struct{ script, delta string }{
		{"steer_next_message", "Step one"},
		{"steer_echo_only", "Almost"},
		{"steer_sub_only", "Delegating"},
	} {
		t.Run(tc.script, func(t *testing.T) {
			r := newClaudeRig(t)
			tr := r.start(r.spec(tc.script, "do it"))
			p := r.proc()
			claudeUntilDelta(t, tr, tc.delta)
			if err := tr.Steer(t.Context(), "s1", "one more thing"); err != nil {
				t.Fatalf("Steer: %v", err)
			}
			e := claudeEnd(claudeDrain(t, tr))
			if e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"s1"}) {
				t.Fatalf("end = %+v, want finished with s1 unacted", e)
			}
			claudeWaitFor(t, "the process to end", func() bool { return claudeGone(p) })
			if r.clk.pending(claudeIdleTimeout) {
				t.Fatal("an idle timer runs for a retired process")
			}
		})
	}
}

// TestClaudeTaintedProcessIsNotReused retires a process that prints a turn
// nobody asked for after a result: its result would end the next turn.
func TestClaudeTaintedProcessIsNotReused(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("orphan", "first")
	tr := r.start(spec)
	p := r.proc() // before the process is retired and forgotten
	claudeDrain(t, tr)
	claudeWaitFor(t, "the orphan events to retire the process", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.retired
	})
	spec.Prompt, spec.SessionID = "second", "sess-1"
	claudeWantSums(t, claudeDrain(t, r.start(spec)),
		"started claude-test-1", "session sess-1", `done msg_o1 "First" claude-test-1`, `ended finished model=claude-test-1 err="" unacted=[]`)
	if n := len(r.logLines("args")); n != 2 {
		t.Fatalf("the process was started %d times, want 2 (the first one was tainted)", n)
	}
}

// TestClaudeSubAgentEventsAreNotTopLevel leaves a sub-agent's messages, tool
// calls and results out of the turn's happenings.
func TestClaudeSubAgentEventsAreNotTopLevel(t *testing.T) {
	r := newClaudeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("subagent", "go"))),
		"started claude-test-1",
		"session sess-1",
		`call msg_m1 toolu_task Task {"prompt":"look"}`,
		`result toolu_task "done" err=false images=0`,
		`done msg_m2 "ok" claude-test-1`,
		claudeFinished,
	)
}

// TestClaudeLargePromptToSlowProcess delivers a prompt over the pipe's 64 KiB
// to a process that starts reading after more than five seconds.
func TestClaudeLargePromptToSlowProcess(t *testing.T) {
	r := newClaudeRig(t)
	prompt := strings.Repeat("0123456789", 30<<10)
	hs := claudeDrain(t, r.start(r.spec("slow_start", prompt)))
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished {
		t.Fatalf("end = %+v", e)
	}
	stdin := r.logLines("stdin")
	if len(stdin) != 1 {
		t.Fatalf("stdin lines = %d", len(stdin))
	}
	if _, content := claudeStdinLine(t, stdin[0]); content != prompt {
		t.Fatalf("the prompt arrived cut: %d bytes of %d", len(content), len(prompt))
	}
}

// TestClaudeInterruptSparesTheTools sends SIGINT to the process alone: a tool
// it started (here, a child in its group) lives on.
func TestClaudeInterruptSparesTheTools(t *testing.T) {
	r := newClaudeRig(t)
	tr := r.start(r.spec("interrupt_child", "long job"))
	claudeUntilDelta(t, tr, "Busy")
	logged := r.logLines("child")
	if len(logged) != 1 {
		t.Fatalf("child log = %q", logged)
	}
	var pid int
	if _, err := fmt.Sscan(logged[0], &pid); err != nil || pid <= 0 {
		t.Fatalf("child pid %q", logged[0])
	}
	t.Cleanup(func() { syscall.Kill(pid, syscall.SIGKILL) })
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	time.Sleep(300 * time.Millisecond) // a SIGINT to the group would have killed it by now
	if !claudeAlive(pid) {
		t.Fatal("the child did not survive the interrupt")
	}
}

// TestClaudeEscalationReachesOrphans goes on with SIGKILL to the group after
// the leader exited of SIGTERM, for a member that ignores SIGTERM.
func TestClaudeEscalationReachesOrphans(t *testing.T) {
	r := newClaudeRig(t)
	tr := r.start(r.spec("hold_child_ignore_term", "stuck job"))
	claudeUntilDelta(t, tr, "Busy")
	logged := r.logLines("child")
	var pid int
	if len(logged) != 1 {
		t.Fatalf("child log = %q", logged)
	}
	if _, err := fmt.Sscan(logged[0], &pid); err != nil || pid <= 0 {
		t.Fatalf("child pid %q", logged[0])
	}
	t.Cleanup(func() { syscall.Kill(pid, syscall.SIGKILL) })
	p := r.proc()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.clk.fire(claudeInterruptWait) // SIGTERM: the leader dies, the child does not
	claudeDrain(t, tr)
	claudeWaitFor(t, "the leader to be reaped", func() bool { return claudeGone(p) })
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGTERM is gone already")
	}
	r.clk.fire(claudeKillWait) // SIGKILL to the group, the leader being reaped
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestClaudeResumeThatFailsStartsANewSession retries a turn without --resume
// when the process exits at start, says so in the first message, and reports
// the new session.
func TestClaudeResumeThatFailsStartsANewSession(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("resume_expired", "carry on")
	spec.SessionID = "sess-old"
	spec.FreshPrompt = handoffFreshMark
	hs := claudeDrain(t, r.start(spec))
	// The new session gets the whole conversation.
	handoffSentFresh(t, r.logLines("stdin"))
	var sessions []string
	var texts []string
	for _, h := range hs {
		switch h := h.(type) {
		case SessionLearned:
			sessions = append(sessions, h.ID)
		case MessageDone:
			texts = append(texts, h.Text)
		}
	}
	if !slices.Equal(sessions, []string{"sess-9"}) {
		t.Fatalf("sessions = %q", sessions)
	}
	if !slices.Equal(texts, []string{claudeResumeNotice, "Fresh"}) {
		t.Fatalf("messages = %q", texts)
	}
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished {
		t.Fatalf("end = %+v", e)
	}
	args := r.logLines("args")
	if len(args) != 2 || !strings.HasSuffix(args[0], "--resume sess-old") || strings.Contains(args[1], "--resume") {
		t.Fatalf("args = %q", args)
	}
}

// TestClaudeStringIsLenient reads a string with invalid UTF-8 as the rest of
// the output is read.
func TestClaudeStringIsLenient(t *testing.T) {
	if got := claudeString(jsontext.Value("\"a\xffb\"")); !strings.HasPrefix(got, "a") || !strings.HasSuffix(got, "b") {
		t.Fatalf("claudeString = %q", got)
	}
}

// TestClaudeIdleExpiryRacingANewTurn starts a new process when the idle timer
// retires the chosen one between the choice and the prompt.
func TestClaudeIdleExpiryRacingANewTurn(t *testing.T) {
	r := newClaudeRig(t)
	spec := r.spec("text_tool", "first")
	claudeDrain(t, r.start(spec))
	first := r.proc()
	r.c.beforeBegin = func() { r.clk.fire(claudeIdleTimeout) }
	spec.SessionID = "sess-1"
	claudeWantSums(t, claudeDrain(t, r.start(spec))[:2], "started claude-test-1", "session sess-1")
	claudeWaitFor(t, "the idle process to end", func() bool { return claudeGone(first) })
	if n := len(r.logLines("args")); n != 2 {
		t.Fatalf("the process was started %d times, want 2", n)
	}
}

// TestClaudeRedactsEscapedForms keeps the prompt out of an error that quotes
// the request, where its quotes are escaped.
func TestClaudeRedactsEscapedForms(t *testing.T) {
	r := newClaudeRig(t)
	prompt := `say "PROMPT-CANARY-quoted"`
	e := claudeEnd(claudeDrain(t, r.start(r.spec("leak_escaped", prompt))))
	if e.Status != agentwire.PromptFailed || strings.Contains(e.Error, "PROMPT-CANARY-quoted") || !strings.Contains(e.Error, claudeRedacted) {
		t.Fatalf("end = %+v", e)
	}
	r.noSecrets("PROMPT-CANARY-quoted")

	got := claudeSecrets([]string{`KEY=ab"cd\efgh`})
	if want := []string{`ab"cd\efgh`, `ab\"cd\\efgh`}; !slices.Equal(got, want) {
		t.Fatalf("secrets = %q, want %q", got, want)
	}
}

// TestClaudeTwoTextBlocksOneDone sends one MessageDone for a message whose
// text came in two events: the core drops everything after the first.
func TestClaudeTwoTextBlocksOneDone(t *testing.T) {
	r := newClaudeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("two_text_blocks", "go"))),
		"started claude-test-1", "session sess-1", `done msg_tb "One. Two." claude-test-1`, claudeFinished)
}

// TestClaudeBadSessionIdIgnored does not take a session id that looks like a
// flag, and does not log it.
func TestClaudeBadSessionIdIgnored(t *testing.T) {
	r := newClaudeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("bad_session", "go"))),
		"started claude-test-1", `done msg_bs "Hi" claude-test-1`, claudeFinished)
	r.noSecrets("--evil-flag")
}
