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
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// The tests of the pi and Prime adapters (the engine is pirpc.go) run the
// test binary as the fake `pi --mode rpc` / `prime-agent --mode rpc`
// (pi_fake_test.go) on the M0 recordings under testdata/{pi,prime} (copied as
// they are) and on scripts the tests write (each with a first-line comment).
// Every test runs with PATH and HOME set to empty temporary directories
// (TestMain), so no real pi or prime-agent can be found. Each test runs for
// both harnesses.

// piCase is what differs between the two harnesses in the tests.
type piCase struct {
	name       string
	provider   agentwire.Provider
	dir        string // under testdata
	prefix     string // of the recorded files
	newAdapter func(PiOptions) (Harness, *piHarness)

	resumeFlag  string
	binary      string
	login       string // relative to the home directory
	versionOut  string
	version     string
	settle      bool // a run ends with agent_settled after agent_end
	steerInTool bool
	// splitModel and interruptGroup are the piKind switches of the same name.
	splitModel     bool
	interruptGroup bool
	envLog         string // what the fake logs of the telemetry and update variables

	runSession    string
	streamSession string
	runSums       []string
}

const (
	piSteerText  = "M0STEER-7f3a please also say the word pineapple"
	piRunText    = "Step two: the file is written, and this answer arrives in five chunks."
	piStreamText = "Step two streams slowly so that a second message can arrive while it does, one chunk each second."
	piToolText   = "Step two: done after the slow tool call."
	primeText    = "no shell tool offered"
)

var piCases = []piCase{
	{
		name:     "pi",
		provider: agentwire.ProviderPi,
		dir:      "pi", prefix: "pi__",
		newAdapter: func(o PiOptions) (Harness, *piHarness) {
			a := NewPi(o)
			return a, a.piHarness
		},
		resumeFlag: "--session", binary: "pi", login: ".pi/agent/auth.json",
		versionOut: "1.10.0", version: "1.10.0",
		settle: true, steerInTool: true, envLog: "||1",
		runSession:    "01a2828f-9a3d-7199-8001-8a8a7a77ce86",
		streamSession: "01a28292-9435-70f4-af06-183ebe382f8b",
		runSums: []string{
			"started mock-model",
			"session 01a2828f-9a3d-7199-8001-8a8a7a77ce86",
			`call m1 call_mock_000001 bash {"command":"echo m0-step1 > /home/user/m0-step1.txt"}`,
			`result call_mock_000001 "(no output)" err=false images=0`,
			`delta m2 "Step two: the "`,
			`delta m2 "file is writte"`,
			`delta m2 "n, and this an"`,
			`delta m2 "swer arrives i"`,
			`delta m2 "n five chunks."`,
			fmt.Sprintf("done m2 %q mock-model", piRunText),
			`ended finished model=mock-model err="" unacted=[]`,
		},
	},
	{
		name:     "prime",
		provider: agentwire.ProviderPrimeAgent,
		dir:      "prime", prefix: "prime__",
		newAdapter: func(o PiOptions) (Harness, *piHarness) {
			a := NewPrime(PrimeOptions(o))
			return a, a.piHarness
		},
		resumeFlag: "--resume", binary: "prime-agent", login: ".prime/agent/auth.json",
		versionOut: "prime-agent 0.10.8", version: "0.10.8",
		splitModel: true, interruptGroup: true,
		envLog:        "0|1|",
		runSession:    "01a2828f-e353-7243-b67f-d6c5371ef8dd",
		streamSession: "01a28292-ef09-7535-9e2c-98fa732d34f3",
		runSums: []string{
			"started mock-model",
			"session 01a2828f-e353-7243-b67f-d6c5371ef8dd",
			`delta m1 "no shell tool offered"`,
			`done m1 "no shell tool offered" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`,
		},
	},
}

// forEachPi runs a test for both harnesses.
func forEachPi(t *testing.T, f func(t *testing.T, c piCase)) {
	t.Helper()
	for _, c := range piCases {
		t.Run(c.name, func(t *testing.T) { f(t, c) })
	}
}

// Lines of the scripts the tests write.

func (c piCase) state(sid string) string {
	return `{"type":"response","command":"get_state","success":true,"data":{"model":{"id":"mock-model"},"sessionId":"` + sid + `"}}`
}

const (
	piPromptOK = `{"type":"response","command":"prompt","success":true}`
	piSteerOK  = `{"type":"response","command":"steer","success":true}`
	piRunStart = `{"type":"agent_start"}`
)

func piStr(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// end is the end of a run.
func (c piCase) end(aborted bool) []string {
	l := []string{`{"type":"agent_end","messages":[]}`}
	if c.settle {
		l = append(l, fmt.Sprintf(`{"type":"agent_settled","aborted":%t}`, aborted))
	}
	return l
}

func piDelta(text string) string {
	return `{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":` + piStr(text) + `}}`
}

func piAsstStart() string {
	return `{"type":"message_start","message":{"role":"assistant","content":[],"model":"mock-model","stopReason":"pending"}}`
}

func piAsstEnd(text, stop string) string {
	return `{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":` + piStr(text) + `}],"model":"mock-model","stopReason":"` + stop + `"}}`
}

// piAsst is an assistant message of text, as one delta.
func piAsst(text string) []string {
	return []string{piAsstStart(), piDelta(text), piAsstEnd(text, "stop")}
}

// piUserLines is a user message: the echo of the prompt or of a steer.
func piUserLines(text string) []string {
	m := `{"role":"user","content":[{"type":"text","text":` + piStr(text) + `}]}`
	return []string{`{"type":"message_start","message":` + m + `}`, `{"type":"message_end","message":` + m + `}`}
}

// piToolMsg is an assistant message that only calls a tool.
func piToolMsg(id, name, args string) []string {
	call := `{"type":"toolCall","id":"` + id + `","name":"` + name + `","arguments":` + args + `}`
	return []string{
		piAsstStart(),
		`{"type":"message_update","assistantMessageEvent":{"type":"toolcall_end","contentIndex":0,"toolCall":` + call + `}}`,
		`{"type":"message_end","message":{"role":"assistant","content":[` + call + `],"model":"mock-model","stopReason":"toolUse"}}`,
	}
}

func piToolStart(id, name, args string) string {
	return `{"type":"tool_execution_start","toolCallId":"` + id + `","toolName":"` + name + `","args":` + args + `}`
}

func piToolEnd(id, name, text string, isErr bool) string {
	return `{"type":"tool_execution_end","toolCallId":"` + id + `","toolName":"` + name + `","result":{"content":[{"type":"text","text":` + piStr(text) + `}]},"isError":` + strconv.FormatBool(isErr) + `}`
}

// body is the lines of a run that answers text, after the answer to prompt.
func (c piCase) body(text string) []string {
	l := []string{piRunStart, `{"type":"turn_start"}`}
	l = append(l, piAsst(text)...)
	l = append(l, `{"type":"turn_end"}`)
	return append(l, c.end(false)...)
}

// turn is a whole script of one turn: the state, the prompt's answer, and
// the run.
func (c piCase) turn(sid, text string) []string {
	return append([]string{c.state(sid), piPromptOK}, c.body(text)...)
}

// piRig is an adapter whose binary is the fake, with a clock the test
// drives.
type piRig struct {
	t      *testing.T
	c      piCase
	ad     Harness
	ph     *piHarness
	clk    *claudeClock
	logs   *coreLogBuffer
	dir    string
	log    string
	goFile string
	nth    int
}

func newPiRig(t *testing.T, c piCase) *piRig {
	t.Helper()
	dir := t.TempDir()
	r := &piRig{t: t, c: c, dir: dir, log: filepath.Join(dir, "fake.log"), goFile: filepath.Join(dir, "go")}
	r.restart()
	return r
}

// restart replaces the adapter with a new one (the agent server restarted),
// keeping the fake's log.
func (r *piRig) restart() {
	r.t.Helper()
	exe, err := os.Executable()
	if err != nil {
		r.t.Fatal(err)
	}
	if r.ph != nil {
		r.ph.Close()
	}
	r.clk, r.logs = newClaudeClock(r.t), &coreLogBuffer{}
	ad, ph := r.c.newAdapter(PiOptions{
		Log:       slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:      r.dir,
		Binary:    exe,
		AfterFunc: r.clk.after,
	})
	r.ad, r.ph = ad, ph
	r.t.Cleanup(func() { ph.Close() })
}

// rec is the path of a recording of the harness.
func (r *piRig) rec(name string) string {
	p, err := filepath.Abs(filepath.Join("testdata", r.c.dir, r.c.prefix+name))
	if err != nil {
		r.t.Fatal(err)
	}
	return p
}

// script writes a script of the fake, with the comment that marks it as
// hand-written, and returns its path.
func (r *piRig) script(lines ...[]string) string {
	r.t.Helper()
	r.nth++
	all := []string{"# hand-written: a script of " + r.t.Name()}
	for _, l := range lines {
		all = append(all, l...)
	}
	p := filepath.Join(r.dir, fmt.Sprintf("script%d.jsonl", r.nth))
	if err := os.WriteFile(p, []byte(strings.Join(all, "\n")+"\n"), 0o600); err != nil {
		r.t.Fatal(err)
	}
	return p
}

// spec is a turn of conversation "conv-1" that replays the scripts (one per
// process, in order).
func (r *piRig) spec(prompt string, scripts ...string) TurnSpec {
	return TurnSpec{
		ConversationID: "conv-1",
		Prompt:         prompt,
		Cwd:            r.dir,
		Env: []string{
			"BBRAFT_FAKE_PI=1",
			"BBRAFT_FAKE_PI_SCRIPT=" + strings.Join(scripts, ","),
			"BBRAFT_FAKE_PI_LOG=" + r.log,
			"BBRAFT_FAKE_PI_GO=" + r.goFile,
			"OPENAI_API_KEY=" + claudeTestKey,
		},
	}
}

func (r *piRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.ad.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *piRig) logLines(kind string) []string {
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

// piSent is a command the adapter wrote.
type piSent struct {
	Type    string `json:"type"`
	ID      string `json:"id"`
	Message string `json:"message"`
}

// sent decodes what the fake read on its stdin, in order.
func (r *piRig) sent() []piSent {
	r.t.Helper()
	var out []piSent
	for _, l := range r.logLines("stdin") {
		var m piSent
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			r.t.Fatalf("stdin line %q: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

// types are the types of the commands the adapter wrote.
func (r *piRig) types() []string {
	var out []string
	for _, m := range r.sent() {
		out = append(out, m.Type)
	}
	return out
}

// ofType are the commands of a type.
func (r *piRig) ofType(typ string) []piSent {
	var out []piSent
	for _, m := range r.sent() {
		if m.Type == typ {
			out = append(out, m)
		}
	}
	return out
}

// noSecrets checks that the log holds none of the texts.
func (r *piRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// proc is the live process of the conversation, or nil.
func (r *piRig) proc() *piProc {
	r.ph.mu.Lock()
	defer r.ph.mu.Unlock()
	return r.ph.procs["conv-1"]
}

// childPid is the pid of the one child the fake started.
func (r *piRig) childPid() int {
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

// release lets a script that waits for #wait-file go on.
func (r *piRig) release() {
	r.t.Helper()
	if err := os.WriteFile(r.goFile, nil, 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// piNorm gives the happenings as lines, with the message ids (fresh UUIDs)
// replaced by m1, m2, ... in the order they first show.
func piNorm(hs []Happening) []string {
	ids := map[string]string{}
	alias := func(id string) string {
		if id == "" {
			return id
		}
		if a, ok := ids[id]; ok {
			return a
		}
		a := "m" + strconv.Itoa(len(ids)+1)
		ids[id] = a
		return a
	}
	out := make([]string, len(hs))
	for i, h := range hs {
		switch v := h.(type) {
		case TextDelta:
			v.MessageID = alias(v.MessageID)
			h = v
		case MessageDone:
			v.MessageID = alias(v.MessageID)
			h = v
		case ToolCall:
			v.MessageID = alias(v.MessageID)
			h = v
		}
		out[i] = claudeSum(h)
	}
	return out
}

func piWantSums(t *testing.T, got []Happening, want ...string) {
	t.Helper()
	if s := piNorm(got); !slices.Equal(s, want) {
		t.Fatalf("happenings:\n%s\nwant:\n%s", strings.Join(s, "\n"), strings.Join(want, "\n"))
	}
}

// piOneDonePerMessage checks the rule of one MessageDone per message and no
// delta after it.
func piOneDonePerMessage(t *testing.T, hs []Happening) {
	t.Helper()
	done := map[string]bool{}
	for _, h := range hs {
		switch v := h.(type) {
		case MessageDone:
			if done[v.MessageID] {
				t.Fatalf("message %s is done twice", v.MessageID)
			}
			done[v.MessageID] = true
		case TextDelta:
			if done[v.MessageID] {
				t.Fatalf("a delta of message %s came after its end", v.MessageID)
			}
		}
	}
}

// piCount counts the happenings that are MessageDone.
func piDones(hs []Happening) (out []MessageDone) {
	for _, h := range hs {
		if d, ok := h.(MessageDone); ok {
			out = append(out, d)
		}
	}
	return out
}

// TestPiFullTurn maps the recording of a real turn: the process is started as
// documented, its first command is get_state, the prompt is only in the
// prompt command's body, and the session learned is the recording's.
func TestPiFullTurn(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, r.rec("run-stdout"))))
		piWantSums(t, hs, c.runSums...)

		if got := r.logLines("args"); !slices.Equal(got, []string{"--mode rpc"}) {
			t.Fatalf("args = %q", got)
		}
		if got := r.logLines("env"); !slices.Equal(got, []string{c.envLog}) {
			t.Fatalf("telemetry and update env = %q, want %q", got, c.envLog)
		}
		cwd := r.logLines("cwd")
		if len(cwd) != 1 || !samePath(t, "cwd="+cwd[0], "cwd="+r.dir) {
			t.Fatalf("cwd = %q, want %q", cwd, r.dir)
		}
		if got, want := r.types(), []string{"get_state", "prompt"}; !slices.Equal(got, want) {
			t.Fatalf("sent %q, want %q", got, want)
		}
		if p := r.ofType("prompt")[0]; p.Message != claudeTestPrompt {
			t.Fatalf("prompt = %+v", p)
		}
		for _, l := range r.logLines("stdin") {
			if strings.Contains(l, claudeTestPrompt) && !strings.Contains(l, `"type":"prompt"`) {
				t.Fatalf("the prompt is outside the prompt command: %q", l)
			}
		}
		for _, kind := range []string{"args", "env", "cwd"} {
			for _, l := range r.logLines(kind) {
				if strings.Contains(l, claudeTestPrompt) {
					t.Fatalf("the prompt is in the process's %s: %q", kind, l)
				}
			}
		}
		if c.settle && r.clk.pending(piSettleWait) {
			t.Fatal("the settle timer is still armed after agent_settled")
		}
		piOneDonePerMessage(t, hs)
		r.noSecrets()
	})
}

// TestPiPromptNotInArgv keeps the prompt and the session out of the command
// line; the model and the effort are flags, a model "vendor/id" whole for pi
// (its --model takes provider/id) and as --provider and --model for Prime.
func TestPiPromptNotInArgv(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		vendorModel := "--mode rpc --model mock/mock-model --thinking high" // pi: whole
		if c.splitModel {
			vendorModel = "--mode rpc --provider mock --model mock-model --thinking high"
		}
		for _, tc := range []struct{ model, effort, want string }{
			{"mock/mock-model", "high", vendorModel},
			{"plain-model", "", "--mode rpc --model plain-model"},
		} {
			r := newPiRig(t, c)
			spec := r.spec(claudeTestPrompt, r.rec("run-stdout"))
			spec.Model, spec.ReasoningEffort = tc.model, tc.effort
			claudeDrain(t, r.start(spec))
			if got := r.logLines("args"); !slices.Equal(got, []string{tc.want}) {
				t.Fatalf("args = %q, want %q", got, tc.want)
			}
		}
	})
}

// TestPiSessionResumedAfterRestart learns the session id from the first turn
// and resumes it in the process of a new adapter (the agent server
// restarted): the id goes to the resume flag, never alone (Prime's --resume
// without an id opens its agents view), and no notice is made.
func TestPiSessionResumedAfterRestart(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		var learned string
		for _, h := range claudeDrain(t, r.start(r.spec("first", r.rec("run-stdout")))) {
			if s, ok := h.(SessionLearned); ok {
				learned = s.ID
			}
		}
		if learned != c.runSession {
			t.Fatalf("learned session = %q", learned)
		}

		r.restart()
		if err := os.Truncate(r.log, 0); err != nil {
			t.Fatal(err)
		}
		spec := r.spec("second", r.script(c.turn(learned, "Resumed")))
		spec.SessionID = learned
		piWantSums(t, claudeDrain(t, r.start(spec)),
			"started mock-model",
			`delta m1 "Resumed"`,
			`done m1 "Resumed" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`,
		)
		if got, want := r.logLines("args"), []string{"--mode rpc " + c.resumeFlag + " " + learned}; !slices.Equal(got, want) {
			t.Fatalf("args = %q, want %q", got, want)
		}
	})
}

// TestPiErrorAfterRefusedResumeHidesHandoff: an error of the new session
// that started after a refused resume, echoing what that session was sent
// (the full handoff of TurnSpec.FreshPrompt), shows no line of it.
func TestPiErrorAfterRefusedResumeHidesHandoff(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		const line = "User: an earlier prompt only the full handoff holds"
		r := newPiRig(t, c)
		spec := r.spec("go", r.script([]string{"#stderr resume failed", "#exit 1"}),
			r.script([]string{c.state("fresh-session"), piPromptOK, "#stderr " + line, "#exit 3"}))
		spec.SessionID = "old-session"
		spec.FreshPrompt = handoffHeader + "\n\n## Turn\n" + line + "\n\n" + handoffSeparator + "\n\ngo"
		hs := claudeDrain(t, r.start(spec))
		e := claudeEnd(hs)
		if e.Status != agentwire.PromptFailed || strings.Contains(e.Error, "earlier prompt") || !strings.Contains(e.Error, "[redacted]") {
			t.Fatalf("end = %+v: the handoff's line must be redacted", e)
		}
		for _, h := range hs {
			if strings.Contains(fmt.Sprint(h), "earlier prompt") {
				t.Fatalf("a happening shows the handoff: %+v", h)
			}
		}
	})
}

// TestPiResumeFailsStartsNewSession starts a new session once when the
// resume does not work: the process exits, or it opens another session. The
// turn says so first. Two failures fail the turn, in words.
func TestPiResumeFailsStartsNewSession(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		notice := "The earlier " + c.ph().kind.name + " session could not be resumed, so this turn started a new session."
		for _, tc := range []struct {
			name  string
			first []string
		}{
			{"exits", []string{"#stderr resume failed", "#exit 1"}},
			{"other session", []string{c.state("other-session")}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newPiRig(t, c)
				spec := r.spec("go", r.script(tc.first), r.script(c.turn("fresh-session", "Fresh")))
				spec.SessionID = "old-session"
				spec.FreshPrompt = handoffFreshMark
				hs := claudeDrain(t, r.start(spec))
				// The new session gets the whole conversation.
				handoffSentFresh(t, r.logLines("stdin"))
				piWantSums(t, hs,
					"started mock-model",
					"session fresh-session",
					fmt.Sprintf("done m1 %q ", notice),
					`delta m2 "Fresh"`,
					`done m2 "Fresh" mock-model`,
					`ended finished model=mock-model err="" unacted=[]`,
				)
				if got, want := r.logLines("args"), []string{"--mode rpc " + c.resumeFlag + " old-session", "--mode rpc"}; !slices.Equal(got, want) {
					t.Fatalf("args = %q, want %q", got, want)
				}
			})
		}

		r := newPiRig(t, c)
		spec := r.spec("go", r.script([]string{"#exit 1"}), r.script([]string{"#exit 2"}))
		spec.SessionID = "old-session"
		_, err := r.ad.Start(t.Context(), spec)
		if err == nil || !strings.Contains(err.Error(), "did not start") || strings.Contains(err.Error(), "old-session") {
			t.Fatalf("Start = %v", err)
		}
		if r.proc() != nil {
			t.Fatal("a process that did not start is still the conversation's")
		}
	})
}

// ph is the adapter of the case, for what the tests read of its table.
func (c piCase) ph() *piHarness {
	_, ph := c.newAdapter(PiOptions{})
	return ph
}

// TestPiSecondTurnReusesProcess keeps one process for the turns of a
// conversation: one start, two prompts on its stdin, and the idle timer.
func TestPiSecondTurnReusesProcess(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		script := r.script(c.turn("sess-1", "One"), []string{"#wait prompt 2", piPromptOK}, c.body("Two"))
		spec := r.spec("first", script)
		piWantSums(t, claudeDrain(t, r.start(spec)),
			"started mock-model", "session sess-1", `delta m1 "One"`, `done m1 "One" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`)
		if !r.clk.pending(piIdleTimeout) {
			t.Fatal("the idle timer is not armed after the turn")
		}
		spec.SessionID, spec.Prompt = "sess-1", "second"
		piWantSums(t, claudeDrain(t, r.start(spec)),
			"started mock-model", `delta m1 "Two"`, `done m1 "Two" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`)
		if n := len(r.logLines("args")); n != 1 {
			t.Fatalf("%d processes, want 1", n)
		}
		if got, want := r.types(), []string{"get_state", "prompt", "prompt"}; !slices.Equal(got, want) {
			t.Fatalf("sent %q, want %q", got, want)
		}
		r.noSecrets()
	})
}

// piSteerAt starts the recorded script, steers once the turn reached the
// happening that until reports, and drains the turn.
func piSteerAt(t *testing.T, c piCase, script string, until func(Happening) bool) (*piRig, []Happening) {
	t.Helper()
	r := newPiRig(t, c)
	tr := r.start(r.spec("M0 task: write the file the script wants, then report.", r.rec(script)))
	var hs []Happening
	for {
		h := claudeNext(t, tr)
		hs = append(hs, h)
		if until(h) {
			break
		}
	}
	if err := tr.Steer(t.Context(), "steer-1", piSteerText); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	hs = append(hs, claudeDrain(t, tr)...)
	return r, hs
}

// TestPiSteerWhileStreaming sends a steer while text streams (the
// steer-stream recordings): the harness echoes it as a user message and
// answers in a new message, so it is not unacted, and every message is done
// once.
func TestPiSteerWhileStreaming(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r, hs := piSteerAt(t, c, "steer-stream-stdout", func(h Happening) bool {
			_, ok := h.(TextDelta)
			return ok
		})
		want := piStreamText
		if c.name == "prime" {
			want = primeText
		}
		dones := piDones(hs)
		if len(dones) != 2 || dones[0].Text != want || dones[1].Text != want {
			t.Fatalf("dones = %+v, want two of %q", dones, want)
		}
		if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 || e.Error != "" {
			t.Fatalf("end = %+v", e)
		}
		steers := r.ofType("steer")
		if len(steers) != 1 || steers[0].Message != piSteerText {
			t.Fatalf("steers = %+v", steers)
		}
		if got, want := r.types(), []string{"get_state", "prompt", "steer"}; !slices.Equal(got, want) {
			t.Fatalf("sent %q, want %q", got, want)
		}
		piOneDonePerMessage(t, hs)
	})
}

// TestPiSteerWhileToolRunsRecorded sends a steer while a command runs (the
// pi steer-tool recording; Prime's mock had no tool to run, so the other
// harness is covered by TestPiSteerDuringTool).
func TestPiSteerWhileToolRunsRecorded(t *testing.T) {
	c := piCases[0]
	r, hs := piSteerAt(t, c, "steer-tool-stdout", func(h Happening) bool {
		_, ok := h.(ToolCall)
		return ok
	})
	if !slices.Contains(piNorm(hs), fmt.Sprintf("done m2 %q mock-model", piToolText)) {
		t.Fatalf("no answer after the steer: %q", piNorm(hs))
	}
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	if st := r.ofType("steer"); len(st) != 1 || st[0].Message != piSteerText {
		t.Fatalf("steers = %+v", st)
	}
	piOneDonePerMessage(t, hs)
}

// piWaitTools waits for the turn to see n tool calls executing.
func piWaitTools(t *testing.T, tr Turn, n int) {
	t.Helper()
	pt := tr.(*piTurn)
	claudeWaitFor(t, "the tool to start", func() bool {
		pt.mu.Lock()
		defer pt.mu.Unlock()
		return len(pt.tools) == n
	})
}

// toolScript is a turn that runs a tool and holds it until released. The
// harness that takes a steer during a tool answers it at once; the other
// gets it when the tool ended. echo says whether it acts on the steer.
func (c piCase) toolScript(r *piRig, echo bool) string {
	args := `{"command":"sleep 6"}`
	l := []string{c.state("sess-tool"), piPromptOK, piRunStart, `{"type":"turn_start"}`}
	// The prompt's own echo comes first: the next user message is a steer's.
	l = append(l, piUserLines("go")...)
	l = append(l, piToolMsg("call_1", "bash", args)...)
	l = append(l, piToolStart("call_1", "bash", args))
	if c.steerInTool {
		l = append(l, piSteerOK)
	}
	l = append(l, "#wait-file", piToolEnd("call_1", "bash", "done", false), `{"type":"turn_end"}`, `{"type":"turn_start"}`)
	if echo {
		if !c.steerInTool {
			l = append(l, "#wait steer", piSteerOK)
		}
		l = append(l, "#echo-steer")
	}
	l = append(l, piAsst("After")...)
	l = append(l, `{"type":"turn_end"}`)
	l = append(l, c.end(false)...)
	return r.script(l)
}

// TestPiSteerDuringTool sends a steer while a tool runs. pi takes it at once;
// Prime's M0 run had no tool, so nothing is recorded: the adapter holds it
// (accepted, not written), as a guess, and writes it when the tool ended. The harness acts on it and echoes it: it is
// not unacted.
func TestPiSteerDuringTool(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		tr := r.start(r.spec("go", c.toolScript(r, true)))
		pre := piUntilTool(t, tr, false)
		piWaitTools(t, tr, 1)
		if err := tr.Steer(t.Context(), "steer-1", piSteerText); err != nil {
			t.Fatalf("Steer: %v", err)
		}
		if got := len(r.ofType("steer")); (got == 1) != c.steerInTool {
			t.Fatalf("%d steer commands written while the tool runs; harness takes one: %t", got, c.steerInTool)
		}
		r.release()
		hs := append(pre, claudeDrain(t, tr)...)
		if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
			t.Fatalf("end = %+v", e)
		}
		if st := r.ofType("steer"); len(st) != 1 || st[0].Message != piSteerText {
			t.Fatalf("steers = %+v", st)
		}
		if d := piDones(hs); len(d) != 1 || d[0].Text != "After" {
			t.Fatalf("dones = %+v", d)
		}
	})
}

// piUntilTool reads happenings up to the tool call (result false)
// or its result.
func piUntilTool(t *testing.T, tr Turn, result bool) []Happening {
	t.Helper()
	var out []Happening
	for {
		h := claudeNext(t, tr)
		out = append(out, h)
		switch h.(type) {
		case ToolCall:
			if !result {
				return out
			}
		case ToolResult:
			return out
		}
	}
}

// TestPiSteerNotActedOnIsUnacted lists a steer the harness accepted (or the
// adapter held) and never echoed in TurnEnded.Unacted, and never uses that
// process again: the next turn resumes the session in a new one.
func TestPiSteerNotActedOnIsUnacted(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		spec := r.spec("go", c.toolScript(r, false), r.script(c.turn("sess-tool", "Again")))
		tr := r.start(spec)
		pre := piUntilTool(t, tr, false)
		piWaitTools(t, tr, 1)
		if err := tr.Steer(t.Context(), "steer-1", piSteerText); err != nil {
			t.Fatalf("Steer: %v", err)
		}
		r.release()
		hs := append(pre, claudeDrain(t, tr)...)
		if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || !slices.Equal(e.Unacted, []string{"steer-1"}) {
			t.Fatalf("end = %+v", e)
		}
		if p := r.proc(); p != nil && p.reusable(TurnSpec{SessionID: "sess-tool", Cwd: r.dir, Env: spec.Env}) {
			t.Fatal("the process that may hold the steer is still usable")
		}
		spec.SessionID, spec.Prompt = "sess-tool", "continue"
		piWantSums(t, claudeDrain(t, r.start(spec)),
			"started mock-model", `delta m1 "Again"`, `done m1 "Again" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`)
		if got := r.logLines("args"); len(got) != 2 || got[1] != "--mode rpc "+c.resumeFlag+" sess-tool" {
			t.Fatalf("args = %q, want a second process that resumes the session", got)
		}
	})
}

// TestPiSteerRefused returns an error for a steer the harness refuses, and
// does not list it as unacted (the harness does not have it); the error
// holds none of the text.
func TestPiSteerRefused(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		refused := `{"type":"response","command":"steer","success":false,"error":"CANARY-refusal"}`
		// The run goes on only once Steer has returned; the next test lets it
		// end right after the refusal.
		l := []string{c.state("sess-r"), piPromptOK, piRunStart, piAsstStart(), piDelta("Busy"), refused, "#wait-file", piDelta("..."), piAsstEnd("Busy...", "stop")}
		tr := r.start(r.spec("go", r.script(l, c.end(false))))
		claudeUntilDelta(t, tr, "Busy")
		err := tr.Steer(t.Context(), "steer-1", piSteerText)
		if err == nil || strings.Contains(err.Error(), "CANARY") || strings.Contains(err.Error(), "pineapple") {
			t.Fatalf("Steer = %v", err)
		}
		r.release()
		if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFinished || len(e.Unacted) != 0 {
			t.Fatalf("end = %+v", e)
		}
	})
}

// TestPiSteerRefusedThenEnd does not list a refused steer as unacted when
// the run ends right after the refusal: the record is dropped by the reader
// that handles the answer, not by the caller of Steer some time later.
func TestPiSteerRefusedThenEnd(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		for range 20 {
			r := newPiRig(t, c)
			refused := `{"type":"response","command":"steer","success":false,"error":"no"}`
			l := []string{c.state("sess-r"), piPromptOK, piRunStart, piAsstStart(), piDelta("Busy"), refused, piAsstEnd("Busy", "stop")}
			tr := r.start(r.spec("go", r.script(l, c.end(false))))
			claudeUntilDelta(t, tr, "Busy")
			if err := tr.Steer(t.Context(), "steer-1", piSteerText); err == nil {
				t.Fatal("Steer of a refused message returned nil")
			}
			if e := claudeEnd(claudeDrain(t, tr)); len(e.Unacted) != 0 {
				t.Fatalf("end = %+v: a refused steer is listed as unacted", e)
			}
		}
	})
}

// TestPiSteerAfterEnd returns an error for a steer after the turn ended and
// writes nothing.
func TestPiSteerAfterEnd(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		tr := r.start(r.spec("go", r.rec("run-stdout")))
		claudeDrain(t, tr)
		if err := tr.Steer(t.Context(), "steer-1", piSteerText); err == nil {
			t.Fatal("Steer after the end returned nil")
		}
		if st := r.ofType("steer"); len(st) != 0 {
			t.Fatalf("a steer after the end was written: %+v", st)
		}
	})
}

// TestPiModelChangeStartsNewProcess keeps the model and the effort in the
// reuse key: they are flags of the process.
func TestPiModelChangeStartsNewProcess(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		spec := r.spec("first", r.script(c.turn("sess-m", "One")), r.script(c.turn("sess-m", "Two")))
		spec.Model, spec.ReasoningEffort = "model-one", "high"
		claudeDrain(t, r.start(spec))
		p := r.proc()
		if p == nil {
			t.Fatal("no process lives on after the turn")
		}
		spec.SessionID = "sess-m"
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
		claudeDrain(t, r.start(spec))
		got := r.logLines("args")
		if len(got) != 2 || got[0] != "--mode rpc --model model-one --thinking high" || got[1] != "--mode rpc "+c.resumeFlag+" sess-m" {
			t.Fatalf("args = %q", got)
		}
	})
}

// TestPiDeadProcessKillsGroup ends the process group of a process that died
// by itself: a child it left behind, holding its stdout, is killed. The turn
// fails with a fixed phrase.
func TestPiDeadProcessKillsGroup(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		l := []string{c.state("sess-d"), piPromptOK, piRunStart, "#child-hold-stdout", "#exit 3"}
		tr := r.start(r.spec("go", r.script(l)))
		claudeWaitFor(t, "the child to start", func() bool { return len(r.logLines("child")) == 1 })
		pid := r.childPid()
		hs := claudeDrain(t, tr)
		want := fmt.Sprintf("the %s process exited with status 3", c.ph().kind.name)
		if e := claudeEnd(hs); e.Status != agentwire.PromptFailed || e.Error != want {
			t.Fatalf("end = %+v, want %q", e, want)
		}
		claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
	})
}

// TestPiProcessDiesMidTurn ends the turn failed, with how the process ended,
// when it dies mid-turn: what streamed is closed as a message first, and the
// error holds neither the prompt nor the environment.
func TestPiProcessDiesMidTurn(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		l := []string{c.state("sess-d"), piPromptOK, piRunStart, piAsstStart(), piDelta("Half"), "#stderr " + claudeTestKey, "#exit 3"}
		hs := claudeDrain(t, r.start(r.spec(claudeTestPrompt, r.script(l))))
		piWantSums(t, hs,
			"started mock-model",
			"session sess-d",
			`delta m1 "Half"`,
			`done m1 "Half" mock-model`,
			fmt.Sprintf(`ended failed model=mock-model err="the %s process exited with status 3: [redacted]" unacted=[]`, c.ph().kind.name),
		)
		if r.proc() != nil {
			t.Fatal("the dead process is still the conversation's")
		}
		r.noSecrets()
	})
}

// busyScript is a turn that starts child (a directive of the fake, or ""),
// streams "Busy" and then does what its tail says.
func (c piCase) busyScript(child string, tail ...string) []string {
	l := []string{c.state("sess-i"), piPromptOK, piRunStart, child, piAsstStart(), piDelta("Busy")}
	return append(l, tail...)
}

// abortedEnd is the end of a run that was interrupted.
func (c piCase) abortedEnd() []string {
	return append([]string{piAsstEnd("Busy", "aborted")}, c.end(true)...)
}

// TestPiInterrupt sends SIGINT to the process (only to it) and the turn ends
// interrupted when the process lives on and ends the run; the escalation is
// disarmed and the process serves the next turn.
func TestPiInterrupt(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		spec := r.spec("stuck job", r.script(c.busyScript("#child-hold-stdout", append([]string{"#wait-int"}, c.abortedEnd()...)...)))
		tr := r.start(spec)
		claudeUntilDelta(t, tr, "Busy")
		pid := r.childPid()
		if err := tr.Interrupt(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := tr.Interrupt(t.Context()); err != nil {
			t.Fatal(err)
		}
		hs := claudeDrain(t, tr)
		if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted || e.Error != "" {
			t.Fatalf("end = %+v", e)
		}
		if got := r.logLines("int"); !slices.Equal(got, []string{"1"}) {
			t.Fatalf("the process got SIGINT %q times", got)
		}
		// pi gets SIGINT alone; Prime's launcher may not pass it on, so
		// its group gets it. The child dies of it in its own time: the turn
		// ends when the process (which survives SIGINT) says so, not when
		// the child exited, so its death is waited for, bounded.
		if c.interruptGroup {
			claudeWaitFor(t, "the process's child to die of the group's SIGINT", func() bool { return !claudeAlive(pid) })
		} else if !claudeAlive(pid) {
			t.Fatal("the process's child died: SIGINT reached more than the process")
		}
		if r.clk.pending(piInterruptWait) {
			t.Fatal("the escalation is still armed after the turn ended")
		}
		spec.SessionID = "sess-i"
		if p := r.proc(); p == nil || !p.reusable(spec) {
			t.Fatal("the process did not live on after the interrupt")
		}
	})
}

// TestPiInterruptProcessExits ends the turn interrupted when the process
// exits on SIGINT.
func TestPiInterruptProcessExits(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		tr := r.start(r.spec("stuck job", r.script(c.busyScript("", "#hold"))))
		claudeUntilDelta(t, tr, "Busy")
		claudeWaitFor(t, "the fake to hold", func() bool { return len(r.logLines("hold")) == 1 })
		if err := tr.Interrupt(t.Context()); err != nil {
			t.Fatal(err)
		}
		hs := claudeDrain(t, tr)
		if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted || e.Error != "" {
			t.Fatalf("end = %+v", e)
		}
		if r.proc() != nil {
			t.Fatal("the process that exited is still the conversation's")
		}
	})
}

// TestPiInterruptEscalates ends a turn whose process ignores the first
// SIGINT: SIGINT to the group after the grace, then SIGTERM and SIGKILL,
// which go on after the leader was reaped and reach a tool's child that
// ignores the first two.
func TestPiInterruptEscalates(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		tr := r.start(r.spec("stuck job", r.script(c.busyScript("#child-ignore-int-term", "#hold-second-int"))))
		claudeUntilDelta(t, tr, "Busy")
		pid := r.childPid()
		claudeWaitFor(t, "the fake to hold", func() bool { return len(r.logLines("hold")) == 1 })
		if err := tr.Interrupt(t.Context()); err != nil {
			t.Fatal(err)
		}
		claudeWaitFor(t, "the first SIGINT", func() bool { return len(r.logLines("int")) == 1 })
		r.clk.fire(piInterruptWait) // SIGINT to the group: the leader exits, the child does not
		hs := claudeDrain(t, tr)
		if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted {
			t.Fatalf("end = %+v", e)
		}
		<-tr.(*piTurn).p.done
		if !claudeAlive(pid) {
			t.Fatal("the child that ignores SIGINT is gone already")
		}
		r.clk.fire(piKillWait) // SIGTERM, after the leader was reaped
		time.Sleep(200 * time.Millisecond)
		if !claudeAlive(pid) {
			t.Fatal("the child that ignores SIGTERM is gone already")
		}
		r.clk.fire(piKillWait) // SIGKILL
		claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
	})
}

// TestPiUnknownIgnored goes on past unknown event types, lines that are not
// events, an answer nobody waits for, a tool call and message of kinds it
// does not map, and a line over 64 MiB.
func TestPiUnknownIgnored(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		l := []string{
			c.state("sess-k"), piPromptOK, piRunStart,
			`{"type":"foo_bar","x":1}`,
			"not json",
			"[1,2]",
			`{"type":"queue_update","steering":[],"followUp":[]}`,
			`{"id":"zzz","type":"response","success":true}`,
			`{"type":"message_start","message":{"role":"custom","customType":"x","content":"digest"}}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"thinking_delta","delta":"hmm"}}`,
			`{"type":"message_update","assistantMessageEvent":{"type":"future_kind","delta":5}}`,
			`{"type":"message_update","assistantMessageEvent":"nonsense"}`,
			"#long-line 67108864",
		}
		l = append(l, piAsst("After")...)
		piWantSums(t, claudeDrain(t, r.start(r.spec("go", r.script(l, c.end(false))))),
			"started mock-model",
			"session sess-k",
			`delta m1 "After"`,
			`done m1 "After" mock-model`,
			`ended finished model=mock-model err="" unacted=[]`,
		)
	})
}

// TestPiErrorEnd ends the turn failed, with the harness's own words minus
// secrets, when the last message stopped with an error.
func TestPiErrorEnd(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		bad := `{"type":"message_end","message":{"role":"assistant","content":[],"model":"mock-model","stopReason":"error","errorMessage":"the request failed: ` + claudeTestKey + `"}}`
		l := []string{c.state("sess-e"), piPromptOK, piRunStart, piAsstStart(), bad}
		piWantSums(t, claudeDrain(t, r.start(r.spec("go", r.script(l, c.end(false))))),
			"started mock-model",
			"session sess-e",
			fmt.Sprintf(`ended failed model=mock-model err="%s ended the turn with an error: the request failed: [redacted]" unacted=[]`, c.ph().kind.name),
		)
		r.noSecrets()
	})
}

// TestPiToolsMapped maps a tool call with its result, an image and an error.
func TestPiToolsMapped(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		img := `{"type":"tool_execution_end","toolCallId":"call_2","toolName":"read","result":{"content":[{"type":"text","text":"pic"},{"type":"image","data":"aGk=","mimeType":"image/png"}]},"isError":false}`
		l := []string{c.state("sess-t"), piPromptOK, piRunStart}
		l = append(l, piToolMsg("call_1", "bash", `{"command":"false"}`)...)
		l = append(l, piToolStart("call_1", "bash", `{"command":"false"}`), piToolEnd("call_1", "bash", "boom", true))
		l = append(l, piToolMsg("call_2", "read", `{"path":"/a.png"}`)...)
		l = append(l, piToolStart("call_2", "read", `{"path":"/a.png"}`), img)
		l = append(l, c.end(false)...)
		hs := claudeDrain(t, r.start(r.spec("go", r.script(l))))
		piWantSums(t, hs,
			"started mock-model",
			"session sess-t",
			`call m1 call_1 bash {"command":"false"}`,
			`result call_1 "boom" err=true images=0`,
			`call m2 call_2 read {"path":"/a.png"}`,
			`result call_2 "pic" err=false images=1`,
			`ended finished model=mock-model err="" unacted=[]`,
		)
	})
}

// TestPiContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestPiContextCancelStopsTurn(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tr, err := r.ad.Start(ctx, r.spec("stuck job", r.script(c.busyScript("", "#hold"))))
		if err != nil {
			t.Fatal(err)
		}
		claudeUntilDelta(t, tr, "Busy")
		cancel()
		if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted || e.Error != "" {
			t.Fatalf("end = %+v", e)
		}
		select {
		case <-tr.(*piTurn).p.done:
		case <-time.After(30 * time.Second):
			t.Fatal("the process outlived the cancelled turn")
		}
	})
}

// TestPiClose ends a running turn, and takes no turn after.
func TestPiClose(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		tr := r.start(r.spec("stuck job", r.script(c.busyScript("", "#hold"))))
		claudeUntilDelta(t, tr, "Busy")
		if err := r.ph.Close(); err != nil {
			t.Fatal(err)
		}
		if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptFailed && e.Status != agentwire.PromptInterrupted {
			t.Fatalf("end = %+v", e)
		}
		if _, err := r.ad.Start(t.Context(), r.spec("again", r.rec("run-stdout"))); !errors.Is(err, errPiClosed) {
			t.Fatalf("Start after Close = %v", err)
		}
	})
}

// TestPiStartRefusals refuses a missing binary and values that are not valid,
// without echoing them.
func TestPiStartRefusals(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		r := newPiRig(t, c)
		for _, tc := range []struct {
			name string
			edit func(*TurnSpec)
		}{
			{"session", func(s *TurnSpec) { s.SessionID = "-x\nCANARY" }},
			{"model", func(s *TurnSpec) { s.Model = "m\x01CANARY" }},
			{"effort", func(s *TurnSpec) { s.ReasoningEffort = "--CANARY" }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				spec := r.spec("go", r.rec("run-stdout"))
				tc.edit(&spec)
				_, err := r.ad.Start(t.Context(), spec)
				if err == nil || strings.Contains(err.Error(), "CANARY") {
					t.Fatalf("Start = %v", err)
				}
			})
		}
		missing, _ := c.newAdapter(PiOptions{Home: t.TempDir(), Binary: filepath.Join(t.TempDir(), c.binary)})
		if _, err := missing.Start(t.Context(), r.spec("go", r.rec("run-stdout"))); err == nil || !strings.Contains(err.Error(), "not installed") {
			t.Fatalf("Start without the binary = %v", err)
		}
		if n := len(r.logLines("args")); n != 0 {
			t.Fatalf("%d processes started", n)
		}
	})
}

// TestPiDetectFindsLocalBin looks in <home>/.local/bin when the binary is on
// no PATH (PATH is an empty temporary directory), and reports the local login
// (the file existing, never read).
func TestPiDetectFindsLocalBin(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		t.Setenv("PATH", t.TempDir())
		home := t.TempDir()
		bin := filepath.Join(home, ".local", "bin")
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatal(err)
		}
		ad, ph := c.newAdapter(PiOptions{Home: home})
		if st := ad.Detect(t.Context()); st != (agentwire.HarnessState{Provider: c.provider}) {
			t.Fatalf("Detect without the binary = %+v", st)
		}
		claudeScript(t, bin, c.binary, `echo "`+c.versionOut+`"`)
		want := agentwire.HarnessState{Provider: c.provider, Installed: true, Version: c.version}
		if st := ad.Detect(t.Context()); st != want {
			t.Fatalf("Detect = %+v, want %+v", st, want)
		}
		if got, err := ph.find([]string{"PATH=/nonexistent-canary-dir"}); err != nil || got != filepath.Join(bin, c.binary) {
			t.Fatalf("find = %q, %v", got, err)
		}
		login := filepath.Join(home, c.login)
		if err := os.MkdirAll(filepath.Dir(login), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(login, []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		want.LocalLogin = true
		if st := ad.Detect(t.Context()); st != want {
			t.Fatalf("Detect with a login = %+v, want %+v", st, want)
		}
	})
}

// TestPiInstall runs `bbraft-agents install <name>`, streams its output, and
// reports a failure without the command line.
func TestPiInstall(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		dir := t.TempDir()
		bin := claudeScript(t, dir, c.binary, `echo "`+c.versionOut+`"`)
		ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
		bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)
		name := c.ph().kind.name

		var out bytes.Buffer
		ad, _ := c.newAdapter(PiOptions{Home: dir, Binary: bin, InstallCommand: ok})
		if err := ad.Install(t.Context(), &out); err != nil {
			t.Fatalf("Install: %v", err)
		}
		if got := out.String(); got != "helper got: install "+name+"\n" {
			t.Fatalf("output = %q", got)
		}

		out.Reset()
		ad, _ = c.newAdapter(PiOptions{Home: dir, Binary: bin, InstallCommand: bad})
		err := ad.Install(t.Context(), &out)
		if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
			t.Fatalf("Install error = %v", err)
		}

		ad, _ = c.newAdapter(PiOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
		if err := ad.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("Install that leaves no binary = %v", err)
		}
	})
}

// TestPiProviders names the harnesses as the wire does and gives them native
// steer.
func TestPiProviders(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		ad, _ := c.newAdapter(PiOptions{})
		if ad.Provider() != c.provider || !ad.NativeSteer() {
			t.Fatalf("Provider = %q, NativeSteer = %t", ad.Provider(), ad.NativeSteer())
		}
		if _, ok := ad.(io.Closer); !ok {
			t.Fatal("the adapter is not an io.Closer")
		}
	})
}

// TestDenyCoversPi disables pi and Prime like the others: a run for them
// fails at once, with no process started.
func TestDenyCoversPi(t *testing.T) {
	forEachPi(t, func(t *testing.T, c piCase) {
		synctest.Test(t, func(t *testing.T) {
			cp := newFakeControlPlane()
			logPath := filepath.Join(t.TempDir(), "fake.log")
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			ad, _ := c.newAdapter(PiOptions{Home: t.TempDir(), Binary: exe})
			loadEnv := func() ([]string, error) {
				return []string{"PATH=/usr/bin", DenyEnv + "= " + c.name + " ,nope", "BBRAFT_FAKE_PI_LOG=" + logPath}, nil
			}
			e := coreStart(t, cp, "", Options{Harnesses: []Harness{ad}, LoadEnv: loadEnv})

			hellos, _, _ := cp.snapshot()
			if len(hellos) == 0 || len(hellos[0].Harnesses) != 1 ||
				hellos[0].Harnesses[0] != (agentwire.HarnessState{Provider: c.provider}) {
				t.Fatalf("hello = %+v, want the harness reported as not installed", hellos)
			}

			e.prompt("p1", coreConv(), true, "do the work", c.provider)
			coreSettle()
			_, _, items := cp.snapshot()
			runs := coreRuns(items, "p1")
			if want := fmt.Sprintf("failed:the %s harness is disabled in this sandbox", c.provider); len(runs) == 0 || runs[len(runs)-1] != want {
				t.Fatalf("runs = %q, want the last to be %q", runs, want)
			}
			if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("a process of the disabled harness ran (stat = %v)", err)
			}
		})
	})
}

// TestPiAgentEndWithoutSettled ends a pi turn that got agent_end and no
// agent_settled, after piSettleWait.
func TestPiAgentEndWithoutSettled(t *testing.T) {
	c := piCases[0]
	r := newPiRig(t, c)
	l := []string{c.state("sess-s"), piPromptOK, piRunStart}
	l = append(l, piAsst("Hi")...)
	l = append(l, `{"type":"agent_end","messages":[]}`)
	tr := r.start(r.spec("go", r.script(l)))
	r.clk.fire(piSettleWait)
	piWantSums(t, claudeDrain(t, tr),
		"started mock-model", "session sess-s", `delta m1 "Hi"`, `done m1 "Hi" mock-model`,
		`ended finished model=mock-model err="" unacted=[]`)
}

// primeHeldScript is a Prime turn that runs a tool and holds it until the
// fake gets SIGINT or the go file exists; tail is what follows the tool's
// end.
func primeHeldScript(c piCase, wait string, tail ...string) []string {
	args := `{"command":"sleep 6"}`
	l := []string{c.state("sess-h"), piPromptOK, piRunStart}
	l = append(l, piToolMsg("call_1", "bash", args)...)
	l = append(l, piToolStart("call_1", "bash", args), wait, piToolEnd("call_1", "bash", "done", false))
	return append(l, tail...)
}

// TestPrimeHeldSteerNotSentAfterInterrupt does not write a held steer when
// the turn was interrupted before the tool ended; the turn lists it as
// unacted.
func TestPrimeHeldSteerNotSentAfterInterrupt(t *testing.T) {
	c := piCases[1]
	r := newPiRig(t, c)
	// The run goes on 300 ms after the tool ended: the time a held steer
	// would be written in, were it not skipped.
	tail := append([]string{"#sleep-ms 300", piAsstEnd("Busy", "aborted")}, c.end(true)...)
	tr := r.start(r.spec("go", r.script(primeHeldScript(c, "#wait-int", tail...))))
	pre := piUntilTool(t, tr, false)
	piWaitTools(t, tr, 1)
	if err := tr.Steer(t.Context(), "steer-1", piSteerText); err != nil {
		t.Fatalf("Steer: %v", err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	hs := append(pre, claudeDrain(t, tr)...)
	e := claudeEnd(hs)
	if e.Status != agentwire.PromptInterrupted || !slices.Equal(e.Unacted, []string{"steer-1"}) {
		t.Fatalf("end = %+v", e)
	}
	time.Sleep(200 * time.Millisecond)
	if st := r.ofType("steer"); len(st) != 0 {
		t.Fatalf("a held steer was written after the interrupt: %+v", st)
	}
}

// TestPrimeHeldSteersInOrder writes the held steers in the order they came.
func TestPrimeHeldSteersInOrder(t *testing.T) {
	c := piCases[1]
	r := newPiRig(t, c)
	const n = 8
	// The adapter writes one steer and waits for its answer before the next,
	// so each answer waits for its own command only.
	var tail []string
	for i := range n {
		tail = append(tail, "#wait steer "+strconv.Itoa(i+1), piSteerOK)
	}
	tail = append(tail, piAsst("After")...)
	tail = append(tail, c.end(false)...)
	tr := r.start(r.spec("go", r.script(primeHeldScript(c, "#wait-file", tail...))))
	pre := piUntilTool(t, tr, false)
	piWaitTools(t, tr, 1)
	var want []string
	for i := range n {
		msg := "steer text number " + strconv.Itoa(i)
		want = append(want, msg)
		if err := tr.Steer(t.Context(), "steer-"+strconv.Itoa(i), msg); err != nil {
			t.Fatalf("Steer: %v", err)
		}
	}
	r.release()
	hs := append(pre, claudeDrain(t, tr)...)
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || len(e.Unacted) != n {
		t.Fatalf("end = %+v", e)
	}
	var got []string
	for _, s := range r.ofType("steer") {
		got = append(got, s.Message)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("steers written in order %q, want %q", got, want)
	}
}
