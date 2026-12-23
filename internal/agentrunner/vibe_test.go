package agentrunner

import (
	"bytes"
	"context"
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

// The tests of the Vibe adapter run the test binary as the fake vibe
// (vibe_fake_test.go) on the recorded and hand-written streams under
// testdata/vibe. Every test runs with PATH and HOME set to empty temporary
// directories (TestMain), so no real vibe can be found.

const vibeTestModel = "mock"

// vibeFlags is the start of every command line.
const vibeFlags = "-p --output streaming --auto-approve --trust"

// vibeRig is an adapter whose vibe is the fake, with a clock the test drives.
type vibeRig struct {
	t    *testing.T
	v    *Vibe
	clk  *claudeClock
	logs *coreLogBuffer
	dir  string
	log  string
}

func newVibeRig(t *testing.T, promptFile bool) *vibeRig {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	r := &vibeRig{t: t, clk: newClaudeClock(t), logs: &coreLogBuffer{}, dir: dir, log: filepath.Join(dir, "fake.log")}
	r.v = NewVibe(VibeOptions{
		Log:        slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:       dir,
		Binary:     exe,
		PromptFile: promptFile,
		StateDir:   filepath.Join(dir, "state"),
		AfterFunc:  r.clk.after,
	})
	t.Cleanup(func() { r.v.Close() })
	return r
}

// spec is a turn of conversation "conv-1" that replays the fixture script.
func (r *vibeRig) spec(script, prompt string) TurnSpec {
	abs, err := filepath.Abs(filepath.Join("testdata", "vibe", script+".ndjson"))
	if err != nil {
		r.t.Fatal(err)
	}
	return TurnSpec{
		ConversationID: "conv-1",
		Prompt:         prompt,
		Cwd:            r.dir,
		Env: []string{
			"BBRAFT_FAKE_VIBE=1",
			"BBRAFT_FAKE_VIBE_SCRIPT=" + abs,
			"BBRAFT_FAKE_VIBE_LOG=" + r.log,
			"MISTRAL_API_KEY=" + claudeTestKey,
		},
	}
}

// resumeScript makes the runs with --resume replay another fixture.
func (r *vibeRig) resumeScript(spec *TurnSpec, script string) {
	abs, err := filepath.Abs(filepath.Join("testdata", "vibe", script+".ndjson"))
	if err != nil {
		r.t.Fatal(err)
	}
	spec.Env = append(spec.Env, "BBRAFT_FAKE_VIBE_RESUME_SCRIPT="+abs)
}

func (r *vibeRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.v.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *vibeRig) logLines(kind string) []string {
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

// argAfter is the word after flag in the n-th command line the fake saw.
func (r *vibeRig) argAfter(n int, flag string) string {
	r.t.Helper()
	args := r.logLines("args")
	if n >= len(args) {
		r.t.Fatalf("only %d processes were started", len(args))
	}
	f := strings.Fields(args[n])
	i := slices.Index(f, flag)
	if i < 0 || i+1 >= len(f) {
		r.t.Fatalf("no %s in %q", flag, args[n])
	}
	return f[i+1]
}

// noSecrets checks that the log of the adapter holds none of the texts.
func (r *vibeRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// childPid is the pid of the one child the fake started.
func (r *vibeRig) childPid() int {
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

// vibeEnded is a TurnEnded line of the model-less turns.
func vibeEnded(status, errText string) string {
	return fmt.Sprintf("ended %s model= err=%q unacted=[]", status, errText)
}

// vibeSums replaces {S} in the wanted lines by the session id.
func vibeSums(sid string, lines ...string) []string {
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = strings.ReplaceAll(l, "{S}", sid)
	}
	return out
}

const (
	vibeFullTurn = "turn-5ad5238358884a6bd8a7818e93fe3cdc"
	vibeFullMsg  = "assistant-71b428aa-d893-509c-840b-27093168c90b"
	vibeFullText = "Step two: the file is written, and this answer arrives in five chunks."
)

// vibeFullSums are the happenings of the recorded turn, for a session {S}.
func vibeFullSums() []string {
	return []string{
		"started " + vibeTestModel,
		"session {S}",
		"call " + vibeFullTurn + ` call_mock_000001 file_system.bash {"command":"echo m0-step1 > /home/user/m0-step1.txt"}`,
		`result call_mock_000001 "" err=false images=0`,
		fmt.Sprintf("delta %s %q", vibeFullMsg, vibeFullText),
		fmt.Sprintf("done %s %q %s", vibeFullMsg, vibeFullText, vibeTestModel),
		fmt.Sprintf("ended finished model=%s err=\"\" unacted=[]", vibeTestModel),
	}
}

// e2s is the sum of a TurnEnded.
func e2s(e TurnEnded) string { return claudeSum(e) }

// vibeCount counts the happenings whose sum starts with prefix.
func vibeCount(hs []Happening, prefix string) int {
	n := 0
	for _, h := range hs {
		if strings.HasPrefix(claudeSum(h), prefix) {
			n++
		}
	}
	return n
}

// TestVibeFullTurn maps the recording of a real Vibe turn (a tool step, then
// an answer): the first turn starts the session under an id of ours and
// reports it, the process is started as documented, and the prompt is on its
// standard input and nowhere in its command line. The turn has exactly one
// MessageDone.
func TestVibeFullTurn(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("run_stdout", claudeTestPrompt)
	spec.Model = vibeTestModel
	hs := claudeDrain(t, r.start(spec))

	sid := r.argAfter(0, "--session-id")
	if len(sid) != 36 || sid[14] != '7' {
		t.Fatalf("session id %q is not a UUIDv7", sid)
	}
	claudeWantSums(t, hs, vibeSums(sid, vibeFullSums()...)...)
	if n := vibeCount(hs, "done "); n != 1 {
		t.Fatalf("%d MessageDone, want 1", n)
	}
	args := r.logLines("args")
	if want := []string{vibeFlags + " --session-id " + sid + " --model " + vibeTestModel}; !slices.Equal(args, want) {
		t.Fatalf("args = %q, want %q", args, want)
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{claudeTestPrompt}) {
		t.Fatalf("stdin = %q, want the prompt", got)
	}
	cwd := r.logLines("cwd")
	if len(cwd) != 1 || !samePath(t, "cwd="+cwd[0], "cwd="+r.dir) {
		t.Fatalf("cwd = %q, want %q", cwd, r.dir)
	}
	r.noSecrets()
}

// TestVibeSessionThenResume starts the session under our id on the first turn
// and resumes it on the second, without the model (it applies to new
// sessions only) and without a second SessionLearned.
func TestVibeSessionThenResume(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("run_stdout", "first")
	spec.Model = vibeTestModel
	var learned string
	for _, h := range claudeDrain(t, r.start(spec)) {
		if s, ok := h.(SessionLearned); ok {
			if learned != "" {
				t.Fatalf("a second SessionLearned %q", s.ID)
			}
			learned = s.ID
		}
	}
	if learned == "" || learned != r.argAfter(0, "--session-id") {
		t.Fatalf("learned session = %q, args %q", learned, r.logLines("args"))
	}

	spec.Prompt, spec.SessionID = "second", learned
	hs := claudeDrain(t, r.start(spec))
	if n := vibeCount(hs, "session "); n != 0 {
		t.Fatalf("%d SessionLearned for a resumed session", n)
	}
	args := r.logLines("args")
	if len(args) != 2 || args[1] != vibeFlags+" --resume "+learned {
		t.Fatalf("args = %q", args)
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("stdin = %q", got)
	}
}

// TestVibeResumeFailureStartsNewSession starts one new session, once, when a
// resume fails before vibe did anything, and reports its id; a new session
// that fails too ends the turn; a resume that failed after output is not
// started again.
func TestVibeResumeFailureStartsNewSession(t *testing.T) {
	t.Run("recovers", func(t *testing.T) {
		r := newVibeRig(t, false)
		spec := r.spec("run_stdout", claudeTestPrompt)
		spec.SessionID = "old-session"
		spec.Model = vibeTestModel
		spec.FreshPrompt = handoffFreshMark // what a new session gets
		r.resumeScript(&spec, "resume_fail")
		hs := claudeDrain(t, r.start(spec))

		args := r.logLines("args")
		if len(args) != 2 || args[0] != vibeFlags+" --resume old-session" {
			t.Fatalf("args = %q", args)
		}
		sid := r.argAfter(1, "--session-id")
		if sid == "old-session" || args[1] != vibeFlags+" --session-id "+sid+" --model "+vibeTestModel {
			t.Fatalf("second command line = %q", args[1])
		}
		claudeWantSums(t, hs, vibeSums(sid, vibeFullSums()...)...)
		if got := r.logLines("stdin"); !slices.Equal(got, []string{claudeTestPrompt, handoffFreshMark}) {
			t.Fatalf("stdin = %q", got)
		}
	})
	t.Run("twice at most", func(t *testing.T) {
		r := newVibeRig(t, false)
		spec := r.spec("resume_fail", "go")
		spec.SessionID = "old-session"
		hs := claudeDrain(t, r.start(spec))
		if n := len(r.logLines("args")); n != 2 {
			t.Fatalf("%d processes were started, want 2", n)
		}
		e := claudeEnd(hs)
		if e.Status != agentwire.PromptFailed || !strings.HasPrefix(e.Error, "the vibe process exited with status 1 without output") {
			t.Fatalf("end = %+v", e)
		}
		if n := vibeCount(hs, "session "); n != 0 {
			t.Fatalf("%d SessionLearned, want none: vibe wrote nothing", n)
		}
	})
	t.Run("not after output", func(t *testing.T) {
		r := newVibeRig(t, false)
		spec := r.spec("died", "go")
		spec.SessionID = "old-session"
		hs := claudeDrain(t, r.start(spec))
		if n := len(r.logLines("args")); n != 1 {
			t.Fatalf("%d processes were started, want 1", n)
		}
		if e := claudeEnd(hs); e.Status != agentwire.PromptFailed {
			t.Fatalf("end = %+v", e)
		}
	})
}

// TestVibePromptTransport gives the prompt whole on standard input, also at
// 200 KiB, or in a 0600 file in a 0700 directory that is gone when the turn
// ended; never in the command line.
func TestVibePromptTransport(t *testing.T) {
	big := claudeTestPrompt + strings.Repeat("x", 200<<10)
	for _, tc := range []struct {
		name       string
		promptFile bool
		prompt     string
	}{
		{"stdin", false, claudeTestPrompt},
		{"stdin 200 KiB", false, big},
		{"file", true, claudeTestPrompt},
		{"file 200 KiB", true, big},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newVibeRig(t, tc.promptFile)
			spec := r.spec("run_stdout", tc.prompt)
			if e := claudeEnd(claudeDrain(t, r.start(spec))); e.Status != agentwire.PromptFinished {
				t.Fatalf("end = %+v", e)
			}
			args := r.logLines("args")
			if len(args) != 1 || strings.Contains(args[0], claudeTestPrompt) {
				t.Fatalf("args = %q: the prompt is in the command line, or no process ran", args)
			}
			if tc.promptFile {
				if got := r.logLines("promptfile"); !slices.Equal(got, []string{tc.prompt}) {
					t.Fatalf("the prompt file held %d bytes, want the whole prompt", len(strings.Join(got, "")))
				}
				if got := r.logLines("promptmodes"); !slices.Equal(got, []string{"600 700"}) {
					t.Fatalf("modes of the file and its directory = %q", got)
				}
				if strings.Contains(args[0], "-p ") || !strings.Contains(args[0], "--prompt-file ") {
					t.Fatalf("args = %q", args)
				}
				if got := r.logLines("stdin"); len(got) != 0 && got[0] != "" {
					t.Fatalf("stdin = %q, want none", got)
				}
				left, err := os.ReadDir(filepath.Join(r.dir, "state", "vibe-prompts"))
				if err != nil || len(left) != 0 {
					t.Fatalf("prompt files left: %v, %v", left, err)
				}
				return
			}
			if got := r.logLines("stdin"); !slices.Equal(got, []string{tc.prompt}) {
				t.Fatalf("stdin held %d bytes, want the whole prompt", len(strings.Join(got, "")))
			}
		})
	}
}

// TestVibeArgs is the command line for new and resumed sessions: the model and
// the thinking level only for a new one.
func TestVibeArgs(t *testing.T) {
	spec := TurnSpec{Model: "m1", ReasoningEffort: "high"}
	for _, tc := range []struct {
		name       string
		promptPath string
		session    string
		resume     bool
		spec       TurnSpec
		want       string
	}{
		{"new", "", "S1", false, TurnSpec{}, vibeFlags + " --session-id S1"},
		{"new with model", "", "S1", false, TurnSpec{Model: "m1"}, vibeFlags + " --session-id S1 --model m1"},
		{"new with effort", "", "S1", false, spec, vibeFlags + " --session-id S1 --model m1 --thinking high"},
		{"resume ignores the model", "", "S1", true, spec, vibeFlags + " --resume S1"},
		{"prompt file", "/p/prompt.txt", "S1", false, TurnSpec{}, "--prompt-file /p/prompt.txt --output streaming --auto-approve --trust --session-id S1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := strings.Join(vibeArgs(tc.promptPath, tc.session, tc.resume, tc.spec), " "); got != tc.want {
				t.Fatalf("args = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestVibeEntriesMapping maps what the adapter ignores (lines that are not
// entries, unknown types, the user message, repeated entries) and what it
// reads from the rest: a tool once, its result once, a message of two text
// blocks as one.
func TestVibeEntriesMapping(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("unknown_types", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`call turn-u call_u1 file_system.read {"path":"/x"}`,
		`result call_u1 "file body" err=false images=0`,
		`delta assistant-u1 "Hello world"`,
		`done assistant-u1 "Hello world" `,
		vibeEnded("finished", ""),
	)...)
}

// TestVibeToolFailure maps a tool that failed, once, whatever the number of
// entries it has.
func TestVibeToolFailure(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("tool_fail", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`call turn-1 call_t1 file_system.read {"path":"/x"}`,
		`result call_t1 "file not found" err=true images=0`,
		`delta assistant-t "Sorry"`,
		`done assistant-t "Sorry" `,
		vibeEnded("finished", ""),
	)...)
}

// TestVibeLongLineSkipped skips a line over the limit and reads the next.
func TestVibeLongLineSkipped(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("long_line", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`delta assistant-after "After"`,
		`done assistant-after "After" `,
		vibeEnded("finished", ""),
	)...)
}

// TestVibeSessionFromOutput reports the session vibe says it runs when it is
// not ours, and does not take one that looks like a flag.
func TestVibeSessionFromOutput(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("session_mismatch", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		"session other-session",
		`delta assistant-m "Hi"`,
		`done assistant-m "Hi" `,
		vibeEnded("finished", ""),
	)...)

	r = newVibeRig(t, false)
	hs = claudeDrain(t, r.start(r.spec("bad_session", "go")))
	sid = r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`delta assistant-b "Hi"`,
		`done assistant-b "Hi" `,
		vibeEnded("finished", ""),
	)...)
	r.noSecrets("--evil-flag")
}

// TestVibeFailures ends a turn failed, with a fixed phrase and no secret, for
// a process that died mid-turn, one that exited by itself with status 3 (its
// time limit) and a message that did not commit; the stderr noise is not
// in the phrase.
func TestVibeFailures(t *testing.T) {
	tests := []struct {
		script string
		want   string
	}{
		{"died", "the vibe process exited with status 1 before the turn finished: crashed with [redacted] and [redacted]"},
		{"exit3", "the vibe process exited with status 3 before the turn finished"},
		{"outcome_other", "vibe reported an error: the message ended as aborted"},
		{"noise_only", "the vibe process exited with status 1 without output"},
	}
	for _, tt := range tests {
		t.Run(tt.script, func(t *testing.T) {
			r := newVibeRig(t, false)
			hs := claudeDrain(t, r.start(r.spec(tt.script, claudeTestPrompt)))
			e := claudeEnd(hs)
			if e.Status != agentwire.PromptFailed || e.Error != tt.want {
				t.Fatalf("end = %+v, want failed with %q", e, tt.want)
			}
			for _, s := range []string{claudeTestKey, claudeTestPrompt, "connectors", "keyring"} {
				if strings.Contains(e.Error, s) {
					t.Fatalf("the error holds %q", s)
				}
			}
			if _, ok := hs[0].(TurnStarted); !ok {
				t.Fatalf("the first happening is %T, want TurnStarted", hs[0])
			}
			r.noSecrets()
		})
	}
}

// TestVibeNoiseDoesNotFail finishes a turn whose stderr only has the
// connectors noise.
func TestVibeNoiseDoesNotFail(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("noise_ok", "go")))
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
}

// TestVibeNoOutput fails a process that exits without a word.
func TestVibeNoOutput(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("hold", "go")
	spec.Env[1] = "BBRAFT_FAKE_VIBE_SCRIPT=" + filepath.Join(r.dir, "none.ndjson")
	// A script that cannot be read makes the fake exit with 70 and no output.
	hs := claudeDrain(t, r.start(spec))
	e := claudeEnd(hs)
	if e.Status != agentwire.PromptFailed || !strings.HasPrefix(e.Error, "the vibe process exited with status 70 without output") {
		t.Fatalf("end = %+v", e)
	}
	// started, ended: no entry came, so no session was learned (the core puts
	// the prompt back before a steer when a turn learned none).
	claudeWantSums(t, hs, "started ", e2s(e))
}

// TestVibeSteerIsNotNative says so while the turn runs, delivers nothing, and
// is an error of another kind after the end.
func TestVibeSteerIsNotNative(t *testing.T) {
	r := newVibeRig(t, false)
	if r.v.NativeSteer() {
		t.Fatal("NativeSteer is true")
	}
	tr := r.start(r.spec("hold_ignore_term", "long job"))
	claudeUntilDelta(t, tr, "Stuck")
	if err := tr.Steer(t.Context(), "s1", "do it differently"); !errors.Is(err, ErrSteerUnsupported) {
		t.Fatalf("Steer = %v, want ErrSteerUnsupported", err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.clk.fire(claudeInterruptWait)
	r.clk.fire(claudeKillWait)
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	err := tr.Steer(t.Context(), "s2", "too late")
	if err == nil || errors.Is(err, ErrSteerUnsupported) {
		t.Fatalf("Steer after the end = %v, want an error that is not ErrSteerUnsupported", err)
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{"long job"}) {
		t.Fatalf("the steer reached the process: stdin = %q", got)
	}
}

// TestVibeInterruptSigterm sends SIGTERM to the process alone: it exits with
// status 3 as vibe does and the turn ends interrupted, not failed. A child it
// started lives on until the escalation, which stays armed after the turn
// ended and then ends what the leader left.
func TestVibeInterruptSigterm(t *testing.T) {
	r := newVibeRig(t, false)
	tr := r.start(r.spec("interrupt_exit3", "long job"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("second Interrupt: %v", err)
	}
	hs := claudeDrain(t, tr)
	if want := vibeEnded("interrupted", ""); claudeSum(hs[len(hs)-1]) != want {
		t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
	}
	p := tr.(*vibeTurn).proc()
	<-p.done
	if got := p.exit; got != "the vibe process exited with status 3" {
		t.Fatalf("exit = %q: the fake exits 3 only when SIGTERM reached it", got)
	}
	time.Sleep(300 * time.Millisecond) // a SIGTERM to the group would have killed it by now
	if !claudeAlive(pid) {
		t.Fatal("the child did not survive the interrupt")
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("Interrupt after the end: %v", err)
	}
	if !r.clk.pending(claudeInterruptWait) {
		t.Fatal("the escalation was cancelled by the end of the turn")
	}
	r.clk.fire(claudeInterruptWait) // SIGTERM to the group, whose leader is gone
	claudeWaitFor(t, "the child to end of SIGTERM", func() bool { return !claudeAlive(pid) })
}

// TestVibeInterruptEscalates ends a process that ignores SIGTERM with SIGTERM
// to its group after the wait, and with SIGKILL after that; one that obeys
// ends at once.
func TestVibeInterruptEscalates(t *testing.T) {
	for _, tc := range []struct {
		script string
		fires  []time.Duration
		exit   string
	}{
		{"hold", nil, "the vibe process was stopped by signal terminated"},
		{"hold_ignore_term", []time.Duration{claudeInterruptWait, claudeKillWait}, "the vibe process was stopped by signal killed"},
	} {
		t.Run(tc.script, func(t *testing.T) {
			r := newVibeRig(t, false)
			tr := r.start(r.spec(tc.script, "stuck job"))
			claudeUntilDelta(t, tr, "Stuck")
			if err := tr.Interrupt(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, d := range tc.fires {
				r.clk.fire(d)
			}
			hs := claudeDrain(t, tr)
			if want := vibeEnded("interrupted", ""); claudeSum(hs[len(hs)-1]) != want {
				t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
			}
			p := tr.(*vibeTurn).proc()
			<-p.done
			if p.exit != tc.exit {
				t.Fatalf("exit = %q, want %q", p.exit, tc.exit)
			}
		})
	}
}

// TestVibeEscalationReachesChild goes on with SIGKILL to the group after the
// leader exited of SIGTERM, for a member that ignores SIGTERM.
func TestVibeEscalationReachesChild(t *testing.T) {
	r := newVibeRig(t, false)
	tr := r.start(r.spec("hold_child_ignore_term", "stuck job"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	claudeDrain(t, tr) // the leader died of SIGTERM, the child did not
	r.clk.fire(claudeInterruptWait)
	time.Sleep(200 * time.Millisecond)
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGTERM is gone already")
	}
	r.clk.fire(claudeKillWait) // after the turn ended and the leader was reaped
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestVibeDiesByItselfKillsGroup ends what a process that ended by itself left
// in its group: at once what obeys SIGTERM, after the wait what does not.
func TestVibeDiesByItselfKillsGroup(t *testing.T) {
	t.Run("obeys", func(t *testing.T) {
		r := newVibeRig(t, false)
		hs := claudeDrain(t, r.start(r.spec("child_by_itself", "go")))
		if e := claudeEnd(hs); e.Status != agentwire.PromptFinished {
			t.Fatalf("end = %+v", e)
		}
		pid := r.childPid()
		claudeWaitFor(t, "the child to end of SIGTERM", func() bool { return !claudeAlive(pid) })
	})
	t.Run("ignores SIGTERM", func(t *testing.T) {
		r := newVibeRig(t, false)
		claudeDrain(t, r.start(r.spec("child_ignore_term_by_itself", "go")))
		pid := r.childPid()
		time.Sleep(200 * time.Millisecond)
		if !claudeAlive(pid) {
			t.Fatal("the child that ignores SIGTERM is gone already")
		}
		r.clk.fire(claudeKillWait)
		claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
	})
}

// TestVibeContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestVibeContextCancelStopsTurn(t *testing.T) {
	r := newVibeRig(t, false)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr, err := r.v.Start(ctx, r.spec("hold", "stuck job"))
	if err != nil {
		t.Fatal(err)
	}
	claudeUntilDelta(t, tr, "Stuck")
	cancel()
	hs := claudeDrain(t, tr)
	if e := claudeEnd(hs); e.Status != agentwire.PromptInterrupted || e.Error != "" {
		t.Fatalf("end = %+v", e)
	}
	select {
	case <-tr.(*vibeTurn).proc().done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the cancelled turn")
	}
}

// TestVibeClose ends a running turn, and takes no turn after.
func TestVibeClose(t *testing.T) {
	r := newVibeRig(t, false)
	tr := r.start(r.spec("hold", "stuck job"))
	claudeUntilDelta(t, tr, "Stuck")
	if err := r.v.Close(); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	if _, err := r.v.Start(t.Context(), r.spec("hold", "again")); !errors.Is(err, errVibeClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
}

// TestVibeCloseRacesStart starts no process for a turn that was closed while
// it was starting.
func TestVibeCloseRacesStart(t *testing.T) {
	r := newVibeRig(t, false)
	r.v.beforeLaunch = func() { r.v.shutdown() }
	if _, err := r.v.Start(t.Context(), r.spec("hold", "go")); !errors.Is(err, errVibeClosed) {
		t.Fatalf("Start = %v, want errVibeClosed", err)
	}
	if n := len(r.logLines("args")); n != 0 {
		t.Fatalf("%d processes were started", n)
	}
}

// TestVibePromptWriteFails ends a process that is still there but took no
// prompt (here: it closed its input), with a fixed phrase, and never lets it
// run on.
func TestVibePromptWriteFails(t *testing.T) {
	r := newVibeRig(t, false)
	// Over the pipe's buffer, so the write cannot finish before the fake closes its input.
	spec := r.spec("hold", claudeTestPrompt+strings.Repeat("x", 256<<10))
	spec.Env = append(spec.Env, "BBRAFT_FAKE_VIBE_NOREAD=1")
	tr := r.start(spec)
	hs := claudeDrain(t, tr)
	e := claudeEnd(hs)
	if want := "the prompt could not be written to the vibe process"; e.Status != agentwire.PromptFailed || e.Error != want {
		t.Fatalf("end = %+v, want failed with %q", e, want)
	}
	select {
	case <-tr.(*vibeTurn).proc().done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the failed prompt")
	}
	r.noSecrets()
}

// TestVibeStartRefusals refuses values that could be taken for flags, without
// echoing them, and a missing vibe.
func TestVibeStartRefusals(t *testing.T) {
	r := newVibeRig(t, false)
	for _, tc := range []struct {
		name string
		mod  func(*TurnSpec)
	}{
		{"session flag", func(s *TurnSpec) { s.SessionID = "--dangerous-flag" }},
		{"model flag", func(s *TurnSpec) { s.Model = "--dangerous-flag" }},
		{"model newline", func(s *TurnSpec) { s.Model = "a\nb" }},
		{"effort flag", func(s *TurnSpec) { s.ReasoningEffort = "--dangerous-flag" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := r.spec("run_stdout", "go")
			tc.mod(&spec)
			_, err := r.v.Start(t.Context(), spec)
			if err == nil || strings.Contains(err.Error(), "dangerous") {
				t.Fatalf("Start = %v", err)
			}
		})
	}
	if n := len(r.logLines("args")); n != 0 {
		t.Fatalf("%d processes were started", n)
	}
	missing := NewVibe(VibeOptions{Home: t.TempDir(), Binary: filepath.Join(r.dir, "absent")})
	if _, err := missing.Start(t.Context(), r.spec("run_stdout", "go")); err == nil ||
		!strings.Contains(err.Error(), "not installed") || strings.Contains(err.Error(), r.dir) {
		t.Fatalf("Start without vibe = %v", err)
	}
}

// TestVibeDetect looks in <home>/.local/bin when vibe is on no PATH (an empty
// one, so a real vibe is never found), and reads the version from the forms
// vibe may print.
func TestVibeDetect(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".local", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	v := NewVibe(VibeOptions{Home: home})
	if st := v.Detect(t.Context()); st != (agentwire.HarnessState{Provider: agentwire.ProviderMistral}) {
		t.Fatalf("Detect without vibe = %+v", st)
	}
	for i, tc := range []struct{ out, want string }{
		{"3.2.4", "3.2.4"},
		{"vibe 3.2.4", "3.2.4"},
		{"mistral-vibe v3.2.4 (abc)", "3.2.4"},
		{"no version", ""},
	} {
		dir := t.TempDir()
		bin := claudeScript(t, dir, fmt.Sprintf("vibe%d", i), fmt.Sprintf("echo %q", tc.out))
		st := NewVibe(VibeOptions{Home: dir, Binary: bin}).Detect(t.Context())
		if want := (agentwire.HarnessState{Provider: agentwire.ProviderMistral, Installed: true, Version: tc.want}); st != want {
			t.Errorf("Detect of %q = %+v, want %+v", tc.out, st, want)
		}
	}
	claudeScript(t, filepath.Join(home, ".local", "bin"), "vibe", `echo "vibe 3.2.4"`)
	want := agentwire.HarnessState{Provider: agentwire.ProviderMistral, Installed: true, Version: "3.2.4"}
	if st := v.Detect(t.Context()); st != want {
		t.Fatalf("Detect = %+v, want %+v", st, want)
	}
	bin, err := v.find([]string{"PATH=/nonexistent-canary-dir"})
	if err != nil || bin != filepath.Join(home, ".local", "bin", "vibe") {
		t.Fatalf("find = %q, %v", bin, err)
	}
}

// TestVibeInstall runs the install helper with its arguments, streams its
// output, and reports a failure without the command line.
func TestVibeInstall(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "vibe", `echo "3.2.4"`)
	ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
	bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)

	var out bytes.Buffer
	v := NewVibe(VibeOptions{Home: dir, Binary: bin, InstallCommand: ok})
	if err := v.Install(t.Context(), &out); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := out.String(); got != "helper got: install mistral\n" {
		t.Fatalf("output = %q", got)
	}

	out.Reset()
	v = NewVibe(VibeOptions{Home: dir, Binary: bin, InstallCommand: bad})
	err := v.Install(t.Context(), &out)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
		t.Fatalf("Install error = %v", err)
	}
	if got := out.String(); got != "helper failed\n" {
		t.Fatalf("output = %q", got)
	}

	v = NewVibe(VibeOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
	if err := v.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Install that leaves no vibe = %v", err)
	}
}

// TestDenyCoversVibe disables vibe like claude: a run for it fails at once,
// with no process started.
func TestDenyCoversVibe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		logPath := filepath.Join(t.TempDir(), "fake.log")
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		v := NewVibe(VibeOptions{Home: t.TempDir(), Binary: exe})
		loadEnv := func() ([]string, error) {
			return []string{"PATH=/usr/bin", DenyEnv + "= Mistral ,nope", "BBRAFT_FAKE_VIBE_LOG=" + logPath}, nil
		}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{v}, LoadEnv: loadEnv})

		hellos, _, _ := cp.snapshot()
		if len(hellos) == 0 || len(hellos[0].Harnesses) != 1 ||
			hellos[0].Harnesses[0] != (agentwire.HarnessState{Provider: agentwire.ProviderMistral}) {
			t.Fatalf("hello = %+v, want mistral reported as not installed", hellos)
		}

		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderMistral)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the mistral harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a process of the disabled harness ran (stat = %v)", err)
		}
	})
}

// TestVibeSessionOnlyAfterAnEntry reports no session for a turn vibe wrote
// nothing in, however it ended: the core relies on "no session learned" to put
// the original prompt back before a steer.
func TestVibeSessionOnlyAfterAnEntry(t *testing.T) {
	r := newVibeRig(t, false)
	tr := r.start(r.spec("silent_hold", "long job"))
	if err := tr.Interrupt(t.Context()); err != nil { // the steer, before vibe's first entry
		t.Fatal(err)
	}
	hs := claudeDrain(t, tr)
	claudeWantSums(t, hs, "started ", vibeEnded("interrupted", ""))
}

// TestVibeResumeThatWorkedIsKept does not start a new session when vibe wrote
// an entry after --resume and failed later: the history would be dropped.
func TestVibeResumeThatWorkedIsKept(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("resume_user_then_fail", "go")
	spec.SessionID = "old-session"
	hs := claudeDrain(t, r.start(spec))
	if args := r.logLines("args"); len(args) != 1 || args[0] != vibeFlags+" --resume old-session" {
		t.Fatalf("args = %q, want the one resume", args)
	}
	e := claudeEnd(hs)
	if e.Status != agentwire.PromptFailed || !strings.Contains(e.Error, "the provider answered 500") {
		t.Fatalf("end = %+v", e)
	}
	if n := vibeCount(hs, "session "); n != 0 {
		t.Fatalf("%d SessionLearned for a resumed session", n)
	}
}

// TestVibeEntryUpdatedInPlace commits a message whose entry came again with
// an outcome, and sends its text once.
func TestVibeEntryUpdatedInPlace(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("outcome_update", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`delta assistant-up "Answer"`,
		`done assistant-up "Answer" `,
		vibeEnded("finished", ""),
	)...)
}

// TestVibeToolGroupsFollowTheirText gives the tools after a text a message of
// their own, so that tool, text, tool, text show in that order.
func TestVibeToolGroupsFollowTheirText(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("tools_between_texts", "go")))
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`call turn-1 call_a file_system.read {"path":"/a"}`,
		`result call_a "body a" err=false images=0`,
		`delta assistant-1 "First"`,
		`done assistant-1 "First" `,
		`call turn-1-2 call_b file_system.read {"path":"/b"}`,
		`result call_b "body b" err=false images=0`,
		`delta assistant-2 "Second"`,
		`done assistant-2 "Second" `,
		vibeEnded("finished", ""),
	)...)
}

// TestVibeResumeReportsNoModel reports no model for a resumed session: vibe
// takes --model for a new one only, so a requested model it did not use is not
// claimed.
func TestVibeResumeReportsNoModel(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("run_stdout", "go")
	spec.SessionID = "old-session"
	spec.Model = vibeTestModel
	hs := claudeDrain(t, r.start(spec))
	claudeWantSums(t, hs,
		"started ",
		"call "+vibeFullTurn+` call_mock_000001 file_system.bash {"command":"echo m0-step1 > /home/user/m0-step1.txt"}`,
		`result call_mock_000001 "" err=false images=0`,
		fmt.Sprintf("delta %s %q", vibeFullMsg, vibeFullText),
		fmt.Sprintf("done %s %q ", vibeFullMsg, vibeFullText),
		vibeEnded("finished", ""),
	)
}

// TestVibeDescendantWritingDoesNotHoldTheTurn ends a turn whose process
// exited by itself although a descendant keeps writing to the output, and ends
// the descendant.
func TestVibeDescendantWritingDoesNotHoldTheTurn(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("child_chatter", "go")))
	if e := claudeEnd(hs); e.Status != agentwire.PromptFinished {
		t.Fatalf("end = %+v", e)
	}
}

// TestVibeSweepsStalePromptFiles removes what a crash left under vibe-prompts
// when the adapter is made.
func TestVibeSweepsStalePromptFiles(t *testing.T) {
	state := t.TempDir()
	stale := filepath.Join(state, "vibe-prompts", "turn-old")
	if err := os.MkdirAll(stale, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "prompt.txt"), []byte("old prompt"), 0o600); err != nil {
		t.Fatal(err)
	}
	NewVibe(VibeOptions{Home: t.TempDir(), StateDir: state, PromptFile: true})
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the stale prompt directory is still there (stat = %v)", err)
	}
}

// TestVibePromptFileRemovedWhenNoProcessRuns removes the prompt file of a
// launch that was refused (the turn was stopped) and of one whose process did
// not start.
func TestVibePromptFileRemovedWhenNoProcessRuns(t *testing.T) {
	left := func(r *vibeRig) []os.DirEntry {
		es, err := os.ReadDir(filepath.Join(r.dir, "state", "vibe-prompts"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		return es
	}
	t.Run("refused", func(t *testing.T) {
		r := newVibeRig(t, true)
		r.v.beforeLaunch = func() { r.v.shutdown() }
		if _, err := r.v.Start(t.Context(), r.spec("hold", "go")); !errors.Is(err, errVibeClosed) {
			t.Fatalf("Start = %v", err)
		}
		if es := left(r); len(es) != 0 {
			t.Fatalf("prompt files left: %v", es)
		}
	})
	t.Run("start fails", func(t *testing.T) {
		r := newVibeRig(t, true)
		bad := filepath.Join(r.dir, "vibe-bad")
		// Executable, but its interpreter does not exist: the exec fails.
		if err := os.WriteFile(bad, []byte("#!/nonexistent-interpreter\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		r.v.binary = bad
		_, err := r.v.Start(t.Context(), r.spec("hold", "go"))
		if err == nil || !strings.Contains(err.Error(), "could not start") {
			t.Fatalf("Start = %v", err)
		}
		if es := left(r); len(es) != 0 {
			t.Fatalf("prompt files left: %v", es)
		}
	})
}

// TestVibeRecordedStdinTurn maps the recording of a real turn whose prompt
// came on standard input (vibe 3.2.4, bare -p): one assistant message, the
// session the adapter chose.
func TestVibeRecordedStdinTurn(t *testing.T) {
	r := newVibeRig(t, false)
	hs := claudeDrain(t, r.start(r.spec("stdin_stdout", "M1STDIN v1")))
	sid := r.argAfter(0, "--session-id")
	const text = "the prompt came on standard input"
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		fmt.Sprintf("delta assistant-e286c741-1fec-5270-bbcb-8dc29f86e167 %q", text),
		fmt.Sprintf("done assistant-e286c741-1fec-5270-bbcb-8dc29f86e167 %q ", text),
		vibeEnded("finished", ""),
	)...)
	if got := r.logLines("stdin"); !slices.Equal(got, []string{"M1STDIN v1"}) {
		t.Fatalf("stdin = %q", got)
	}
}

// TestVibeRecordedSigterm maps the recording of a real turn stopped by SIGTERM
// while a tool ran: the tool's entry says "cancelled" with a reason, there is
// no assistant message, and vibe exits with status 3 (the fake waits for the
// SIGTERM and does the same). The turn is interrupted, the tool's result an
// error that carries the reason.
func TestVibeRecordedSigterm(t *testing.T) {
	r := newVibeRig(t, false)
	spec := r.spec("sigterm_stdout", "M1SLEEP vibe sigterm")
	then, err := filepath.Abs(filepath.Join("testdata", "vibe", "sigterm_tail.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	spec.Env = append(spec.Env, "BBRAFT_FAKE_VIBE_THEN="+then)
	tr := r.start(spec)
	var hs []Happening
	for {
		h := claudeNext(t, tr)
		hs = append(hs, h)
		if _, ok := h.(ToolResult); ok {
			break
		}
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	hs = append(hs, claudeDrain(t, tr)...)
	sid := r.argAfter(0, "--session-id")
	claudeWantSums(t, hs, vibeSums(sid,
		"started ",
		"session {S}",
		`call turn-b971a783c84f581f6cfc02cc39666b29 call_mock_000007 file_system.bash {"command":"sleep 300"}`,
		`result call_mock_000007 "client interrupt" err=true images=0`,
		vibeEnded("interrupted", ""),
	)...)
	p := tr.(*vibeTurn).proc()
	<-p.done
	if p.exit != "the vibe process exited with status 3" {
		t.Fatalf("exit = %q", p.exit)
	}
}
