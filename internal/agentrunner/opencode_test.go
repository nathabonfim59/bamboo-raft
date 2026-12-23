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

// The tests of the OpenCode adapter run the test binary as the fake opencode
// (opencode_fake_test.go) on the recorded and hand-written streams under
// testdata/opencode. Every test runs with PATH and HOME set to empty
// temporary directories (TestMain), so no real opencode can be found.

const openCodeTestModel = "mock/mock-model"

// openCodeFlags is the command line of a turn with no session and no model.
const openCodeFlags = "run --format json --standalone --auto"

// openCodeRig is an adapter whose opencode is the fake, with a clock the test
// drives.
type openCodeRig struct {
	t    *testing.T
	o    *OpenCode
	clk  *claudeClock
	logs *coreLogBuffer
	dir  string
	log  string
}

func newOpenCodeRig(t *testing.T) *openCodeRig {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	r := &openCodeRig{t: t, clk: newClaudeClock(t), logs: &coreLogBuffer{}, dir: dir, log: filepath.Join(dir, "fake.log")}
	r.o = NewOpenCode(OpenCodeOptions{
		Log:       slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Home:      dir,
		Binary:    exe,
		AfterFunc: r.clk.after,
	})
	t.Cleanup(func() { r.o.Close() })
	return r
}

// spec is a turn of conversation "conv-1" that replays the fixture script.
func (r *openCodeRig) spec(script, prompt string) TurnSpec {
	abs, err := filepath.Abs(filepath.Join("testdata", "opencode", script+".ndjson"))
	if err != nil {
		r.t.Fatal(err)
	}
	return TurnSpec{
		ConversationID: "conv-1",
		Prompt:         prompt,
		Cwd:            r.dir,
		Env: []string{
			"BBRAFT_FAKE_OPENCODE=1",
			"BBRAFT_FAKE_OPENCODE_SCRIPT=" + abs,
			"BBRAFT_FAKE_OPENCODE_LOG=" + r.log,
			"OPENAI_API_KEY=" + claudeTestKey,
		},
	}
}

func (r *openCodeRig) start(spec TurnSpec) Turn {
	r.t.Helper()
	tr, err := r.o.Start(r.t.Context(), spec)
	if err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	return tr
}

// logLines are the payloads of the fake's log lines of a kind.
func (r *openCodeRig) logLines(kind string) []string {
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

// noSecrets checks that the log of the adapter holds none of the texts.
func (r *openCodeRig) noSecrets(texts ...string) {
	r.t.Helper()
	logs := r.logs.String()
	for _, s := range append(texts, claudeTestKey, claudeTestPrompt) {
		if strings.Contains(logs, s) {
			r.t.Fatalf("the log holds a secret or a prompt text: %q", s)
		}
	}
}

// childPid is the pid of the one child the fake started.
func (r *openCodeRig) childPid() int {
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

// openCodeEnded is a TurnEnded line of the model-less turns.
func openCodeEnded(status, errText string) string {
	return fmt.Sprintf("ended %s model= err=%q unacted=[]", status, errText)
}

const (
	openCodeFullMsg1 = "msg_2828fa6bb001oHtLnQLnNEblWc"
	openCodeFullMsg2 = "msg_2828fa7b7001iNyRIvwY2yYbUv"
	openCodeFullSess = "ses_d7d705d17ffef6bw1qu0FHh0yz"
	openCodeFullText = "Step two: the file is written, and this answer arrives in five chunks."
)

// openCodeFullSums are the happenings of the recorded turn.
func openCodeFullSums() []string {
	return []string{
		"started " + openCodeTestModel,
		"session " + openCodeFullSess,
		"call " + openCodeFullMsg1 + ` call_mock_000002 shell {"command":"echo m0-step1 > /home/user/m0-step1.txt"}`,
		`result call_mock_000002 "(no output, exit code 0)" err=false images=0`,
		fmt.Sprintf("delta %s %q", openCodeFullMsg2, openCodeFullText),
		fmt.Sprintf("done %s %q %s", openCodeFullMsg2, openCodeFullText, openCodeTestModel),
		fmt.Sprintf("ended finished model=%s err=\"\" unacted=[]", openCodeTestModel),
	}
}

// TestOpenCodeFullTurn maps the recording of a real OpenCode turn (a tool
// step, then an answer): the process is started as documented, the prompt is
// on its standard input and nowhere in its command line.
func TestOpenCodeFullTurn(t *testing.T) {
	r := newOpenCodeRig(t)
	spec := r.spec("run_stdout", claudeTestPrompt)
	spec.Model = openCodeTestModel
	hs := claudeDrain(t, r.start(spec))
	claudeWantSums(t, hs, openCodeFullSums()...)

	args := r.logLines("args")
	if want := []string{openCodeFlags + " --model " + openCodeTestModel}; !slices.Equal(args, want) {
		t.Fatalf("args = %q, want %q", args, want)
	}
	if strings.Contains(args[0], claudeTestPrompt) {
		t.Fatal("the prompt is in the command line")
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{claudeTestPrompt}) {
		t.Fatalf("stdin = %q, want the prompt", got)
	}
	cwd := r.logLines("cwd")
	if len(cwd) != 1 || !samePath(t, "cwd="+cwd[0], "cwd="+r.dir) {
		t.Fatalf("cwd = %q, want %q", cwd, r.dir)
	}
	if got := r.logLines("env"); !slices.Equal(got, []string{"OPENCODE_DISABLE_AUTOUPDATE=1"}) {
		t.Fatalf("update env = %q, want auto-update off", got)
	}
	r.noSecrets()
}

// TestOpenCodeEnvTurnsUpdatesOff: the switch is added, and wins over a value
// the sandbox environment gives.
func TestOpenCodeEnvTurnsUpdatesOff(t *testing.T) {
	got := openCodeEnv([]string{"A=1", "OPENCODE_DISABLE_AUTOUPDATE=0"})
	if v, _ := lookupEnv(got, "OPENCODE_DISABLE_AUTOUPDATE"); v != "1" || !slices.Contains(got, "A=1") {
		t.Fatalf("env = %q", got)
	}
}

// TestOpenCodeSessionLearnedThenReused learns the session id from the events
// of the first turn and passes it to the second.
func TestOpenCodeSessionLearnedThenReused(t *testing.T) {
	r := newOpenCodeRig(t)
	spec := r.spec("run_stdout", "first")
	var learned string
	for _, h := range claudeDrain(t, r.start(spec)) {
		if s, ok := h.(SessionLearned); ok {
			learned = s.ID
		}
	}
	if learned != openCodeFullSess {
		t.Fatalf("learned session = %q", learned)
	}

	spec.Prompt, spec.SessionID = "second", learned
	hs := claudeDrain(t, r.start(spec))
	// The id is the one the turn was given: nothing new to report.
	for _, h := range hs {
		if s, ok := h.(SessionLearned); ok {
			t.Fatalf("a second SessionLearned %q for the same session", s.ID)
		}
	}
	args := r.logLines("args")
	if len(args) != 2 || args[0] != openCodeFlags || args[1] != openCodeFlags+" --session "+openCodeFullSess {
		t.Fatalf("args = %q", args)
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("stdin = %q", got)
	}
}

// openCodeUnknownSums are the happenings of unknown_events: the types the
// adapter does not know, a line that is not JSON and one that is not an
// object are ignored, the hyphen spelling is read, and two text parts of a
// message make one message.
func openCodeUnknownSums() []string {
	return []string{
		"started ",
		"session ses_h1",
		`delta msg_h1 "Hello"`,
		`delta msg_h1 " world"`,
		`done msg_h1 "Hello world" `,
		openCodeEnded("finished", ""),
	}
}

// TestOpenCodeUnknownEventsIgnored goes on past events it does not know.
func TestOpenCodeUnknownEventsIgnored(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("unknown_events", "go"))), openCodeUnknownSums()...)
}

// TestOpenCodeSessionReplaced reports the session actually used when the one
// asked for did not exist and OpenCode made another.
func TestOpenCodeSessionReplaced(t *testing.T) {
	r := newOpenCodeRig(t)
	spec := r.spec("unknown_events", "go")
	spec.SessionID = "ses_old"
	claudeWantSums(t, claudeDrain(t, r.start(spec)), openCodeUnknownSums()...)
	if args := r.logLines("args"); !slices.Equal(args, []string{openCodeFlags + " --session ses_old"}) {
		t.Fatalf("args = %q", args)
	}
}

// TestOpenCodeLongLineSkipped skips a line over the limit and reads the next.
func TestOpenCodeLongLineSkipped(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("long_line", "go"))),
		"started ",
		"session ses_h2",
		`delta msg_h2 "After"`,
		`done msg_h2 "After" `,
		openCodeEnded("finished", ""),
	)
}

// TestOpenCodeToolError maps a tool that failed, once, whatever the number of
// events its part has.
func TestOpenCodeToolError(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("tool_error", "go"))),
		"started ",
		"session ses_h5",
		`call msg_h5 call_h5 read {"filePath":"/x"}`,
		`result call_h5 "file not found" err=true images=0`,
		openCodeEnded("finished", ""),
	)
}

// TestOpenCodeFailures ends a turn failed, with a fixed phrase and no secret,
// for a process that died mid-turn and for one that reported an error.
func TestOpenCodeFailures(t *testing.T) {
	tests := []struct {
		script string
		want   string
	}{
		{"died", "the opencode process exited with status 1 before the turn finished: crashed with [redacted] and [redacted]"},
		{"error_event", "opencode reported an error: the provider refused [redacted]"},
	}
	for _, tt := range tests {
		t.Run(tt.script, func(t *testing.T) {
			r := newOpenCodeRig(t)
			hs := claudeDrain(t, r.start(r.spec(tt.script, claudeTestPrompt)))
			e := claudeEnd(hs)
			if e.Status != agentwire.PromptFailed || e.Error != tt.want {
				t.Fatalf("end = %+v, want failed with %q", e, tt.want)
			}
			for _, s := range []string{claudeTestKey, claudeTestPrompt} {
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

// TestOpenCodeNoOutput fails a process that exits without a word.
func TestOpenCodeNoOutput(t *testing.T) {
	r := newOpenCodeRig(t)
	spec := r.spec("hold", "go")
	spec.Env[1] = "BBRAFT_FAKE_OPENCODE_SCRIPT=" + filepath.Join(r.dir, "none.ndjson")
	// A script that cannot be read makes the fake exit with 70 and no output.
	hs := claudeDrain(t, r.start(spec))
	e := claudeEnd(hs)
	if e.Status != agentwire.PromptFailed || !strings.HasPrefix(e.Error, "the opencode process exited with status 70 without output") {
		t.Fatalf("end = %+v", e)
	}
	if len(hs) != 2 {
		t.Fatalf("happenings = %v", claudeSums(hs))
	}
}

// TestOpenCodeSteerIsNotNative says so, and the turn goes on.
func TestOpenCodeSteerIsNotNative(t *testing.T) {
	r := newOpenCodeRig(t)
	if r.o.NativeSteer() {
		t.Fatal("NativeSteer is true")
	}
	tr := r.start(r.spec("interrupt_child", "long job"))
	claudeUntilDelta(t, tr, "Busy")
	if err := tr.Steer(t.Context(), "s1", "do it differently"); !errors.Is(err, ErrSteerUnsupported) {
		t.Fatalf("Steer = %v, want ErrSteerUnsupported", err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted || len(e.Unacted) != 0 {
		t.Fatalf("end = %+v", e)
	}
	if err := tr.Steer(t.Context(), "s2", "too late"); !errors.Is(err, ErrSteerUnsupported) {
		t.Fatalf("Steer after the end = %v", err)
	}
	if got := r.logLines("stdin"); !slices.Equal(got, []string{"long job"}) {
		t.Fatalf("the steer reached the process: stdin = %q", got)
	}
}

// TestOpenCodeInterruptSparesTheTools sends SIGINT to the process alone: a
// child it started lives on, and the turn ends interrupted. The escalation
// stays armed after the turn ended and then ends what the leader left.
func TestOpenCodeInterruptSparesTheTools(t *testing.T) {
	r := newOpenCodeRig(t)
	tr := r.start(r.spec("interrupt_child", "long job"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatalf("second Interrupt: %v", err)
	}
	hs := claudeDrain(t, tr)
	if want := openCodeEnded("interrupted", ""); claudeSum(hs[len(hs)-1]) != want {
		t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
	}
	time.Sleep(300 * time.Millisecond) // a SIGINT to the group would have killed it by now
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

// TestOpenCodeInterruptEscalates ends a process that ignores SIGINT with
// SIGTERM after the wait, and one that ignores SIGTERM too with SIGKILL.
func TestOpenCodeInterruptEscalates(t *testing.T) {
	for _, tc := range []struct {
		script string
		fires  []time.Duration
	}{
		{"hold", []time.Duration{claudeInterruptWait}},
		{"hold_ignore_term", []time.Duration{claudeInterruptWait, claudeKillWait}},
	} {
		t.Run(tc.script, func(t *testing.T) {
			r := newOpenCodeRig(t)
			tr := r.start(r.spec(tc.script, "stuck job"))
			claudeUntilDelta(t, tr, "Stuck")
			if err := tr.Interrupt(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, d := range tc.fires {
				r.clk.fire(d)
			}
			hs := claudeDrain(t, tr)
			if want := openCodeEnded("interrupted", ""); claudeSum(hs[len(hs)-1]) != want {
				t.Fatalf("end = %s, want %s", claudeSum(hs[len(hs)-1]), want)
			}
			ot := tr.(*openCodeTurn)
			<-ot.done
			if got := ot.exit; !strings.HasPrefix(got, "the opencode process was stopped by signal") {
				t.Fatalf("exit = %q", got)
			}
		})
	}
}

// TestOpenCodeEscalationReachesOrphans goes on with SIGKILL to the group after
// the leader exited of SIGTERM, for a member that ignores SIGTERM.
func TestOpenCodeEscalationReachesOrphans(t *testing.T) {
	r := newOpenCodeRig(t)
	tr := r.start(r.spec("hold_child_ignore_term", "stuck job"))
	claudeUntilDelta(t, tr, "Busy")
	pid := r.childPid()
	if err := tr.Interrupt(t.Context()); err != nil {
		t.Fatal(err)
	}
	r.clk.fire(claudeInterruptWait) // SIGTERM: the leader dies, the child does not
	claudeDrain(t, tr)
	time.Sleep(200 * time.Millisecond)
	if !claudeAlive(pid) {
		t.Fatal("the child that ignores SIGTERM is gone already")
	}
	r.clk.fire(claudeKillWait) // after the turn ended and the leader was reaped
	claudeWaitFor(t, "the child to be killed", func() bool { return !claudeAlive(pid) })
}

// TestOpenCodeContextCancelStopsTurn ends the turn and its process when the
// context of Start ends.
func TestOpenCodeContextCancelStopsTurn(t *testing.T) {
	r := newOpenCodeRig(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr, err := r.o.Start(ctx, r.spec("hold", "stuck job"))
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
	case <-tr.(*openCodeTurn).done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the cancelled turn")
	}
}

// TestOpenCodeClose ends a running turn, and takes no turn after.
func TestOpenCodeClose(t *testing.T) {
	r := newOpenCodeRig(t)
	tr := r.start(r.spec("hold", "stuck job"))
	claudeUntilDelta(t, tr, "Stuck")
	if err := r.o.Close(); err != nil {
		t.Fatal(err)
	}
	if e := claudeEnd(claudeDrain(t, tr)); e.Status != agentwire.PromptInterrupted {
		t.Fatalf("end = %+v", e)
	}
	if _, err := r.o.Start(t.Context(), r.spec("hold", "again")); !errors.Is(err, errOpenCodeClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
}

// TestOpenCodeStartRefusals refuses values that could be taken for flags,
// without echoing them, and a missing opencode.
func TestOpenCodeStartRefusals(t *testing.T) {
	r := newOpenCodeRig(t)
	for _, tc := range []struct {
		name string
		mod  func(*TurnSpec)
	}{
		{"session flag", func(s *TurnSpec) { s.SessionID = "--dangerous-flag" }},
		{"model flag", func(s *TurnSpec) { s.Model = "--dangerous-flag" }},
		{"model newline", func(s *TurnSpec) { s.Model = "a\nb" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := r.spec("run_stdout", "go")
			tc.mod(&spec)
			_, err := r.o.Start(t.Context(), spec)
			if err == nil || strings.Contains(err.Error(), "dangerous") {
				t.Fatalf("Start = %v", err)
			}
		})
	}
	if n := len(r.logLines("args")); n != 0 {
		t.Fatalf("%d processes were started", n)
	}
	missing := NewOpenCode(OpenCodeOptions{Home: t.TempDir(), Binary: filepath.Join(r.dir, "absent")})
	if _, err := missing.Start(t.Context(), r.spec("run_stdout", "go")); err == nil ||
		!strings.Contains(err.Error(), "not installed") || strings.Contains(err.Error(), r.dir) {
		t.Fatalf("Start without opencode = %v", err)
	}
}

// TestOpenCodeDetectFindsHomeBin looks in <home>/.opencode/bin when opencode is
// on no PATH, and reports the local login (the file existing, never read).
func TestOpenCodeDetectFindsHomeBin(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // an opencode on the real PATH must not be found, let alone run
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".opencode", "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	o := NewOpenCode(OpenCodeOptions{Home: home})
	if st := o.Detect(t.Context()); st != (agentwire.HarnessState{Provider: agentwire.ProviderOpenCode}) {
		t.Fatalf("Detect without opencode = %+v", st)
	}
	claudeScript(t, filepath.Join(home, ".opencode", "bin"), "opencode", `echo "2.5.1"`)
	want := agentwire.HarnessState{Provider: agentwire.ProviderOpenCode, Installed: true, Version: "2.5.1"}
	if st := o.Detect(t.Context()); st != want {
		t.Fatalf("Detect = %+v, want %+v", st, want)
	}
	bin, err := o.find([]string{"PATH=/nonexistent-canary-dir"})
	if err != nil || bin != filepath.Join(home, ".opencode", "bin", "opencode") {
		t.Fatalf("find = %q, %v", bin, err)
	}
	auth := filepath.Join(home, ".local", "share", "opencode")
	if err := os.MkdirAll(auth, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(auth, "auth.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	want.LocalLogin = true
	if st := o.Detect(t.Context()); st != want {
		t.Fatalf("Detect with a login = %+v, want %+v", st, want)
	}
}

// TestOpenCodeInstall runs the install helper with its arguments, streams its
// output, and reports a failure without the command line.
func TestOpenCodeInstall(t *testing.T) {
	dir := t.TempDir()
	bin := claudeScript(t, dir, "opencode", `echo "2.5.1"`)
	ok := claudeScript(t, dir, "agents-ok", `echo "helper got: $*"`)
	bad := claudeScript(t, dir, "agents-bad", `echo "helper failed" >&2; exit 3`)

	var out bytes.Buffer
	o := NewOpenCode(OpenCodeOptions{Home: dir, Binary: bin, InstallCommand: ok})
	if err := o.Install(t.Context(), &out); err != nil {
		t.Fatalf("Install: %v", err)
	}
	if got := out.String(); got != "helper got: install opencode\n" {
		t.Fatalf("output = %q", got)
	}

	out.Reset()
	o = NewOpenCode(OpenCodeOptions{Home: dir, Binary: bin, InstallCommand: bad})
	err := o.Install(t.Context(), &out)
	if err == nil || !strings.Contains(err.Error(), "exit status 3") || strings.Contains(err.Error(), dir) {
		t.Fatalf("Install error = %v", err)
	}
	if got := out.String(); got != "helper failed\n" {
		t.Fatalf("output = %q", got)
	}

	o = NewOpenCode(OpenCodeOptions{Home: dir, Binary: filepath.Join(dir, "absent"), InstallCommand: ok})
	if err := o.Install(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("Install that leaves no opencode = %v", err)
	}
}

// TestDenyCoversOpenCode disables opencode like claude: a run for it fails at
// once, with no process started, and its install command is refused.
func TestDenyCoversOpenCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		logPath := filepath.Join(t.TempDir(), "fake.log")
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		oc := NewOpenCode(OpenCodeOptions{Home: t.TempDir(), Binary: exe})
		loadEnv := func() ([]string, error) {
			return []string{"PATH=/usr/bin", DenyEnv + "= OpenCode ,nope", "BBRAFT_FAKE_OPENCODE_LOG=" + logPath}, nil
		}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{oc}, LoadEnv: loadEnv})

		hellos, _, _ := cp.snapshot()
		if len(hellos) == 0 || len(hellos[0].Harnesses) != 1 ||
			hellos[0].Harnesses[0] != (agentwire.HarnessState{Provider: agentwire.ProviderOpenCode}) {
			t.Fatalf("hello = %+v, want opencode reported as not installed", hellos)
		}

		e.prompt("p1", coreConv(), true, "do the work", agentwire.ProviderOpenCode)
		coreSettle()
		_, _, items := cp.snapshot()
		runs := coreRuns(items, "p1")
		if want := "failed:the opencode harness is disabled in this sandbox"; len(runs) == 0 || runs[len(runs)-1] != want {
			t.Fatalf("runs = %q, want the last to be %q", runs, want)
		}
		if _, err := os.Stat(logPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a process of the disabled harness ran (stat = %v)", err)
		}
	})
}

// TestOpenCodeTextUpdate sends only what an updated text part added, and a
// replaced one nothing until the done, which carries the whole text.
func TestOpenCodeTextUpdate(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("text_update", "go"))),
		"started ",
		"session ses_h9",
		`delta msg_h9 "Hel"`,
		`delta msg_h9 "lo"`,
		`delta msg_h9 "x"`,
		`done msg_h9 "HelloY" `,
		openCodeEnded("finished", ""),
	)
}

// TestOpenCodeTextThroughTheCore feeds a turn's happenings to the core's event
// mapping: a message of two text parts must end as one event with both (the
// core drops what follows a message's done).
func TestOpenCodeTextThroughTheCore(t *testing.T) {
	for _, tc := range []struct{ script, id, want string }{
		{"unknown_events", "msg_h1", "Hello world"},
		{"text_update", "msg_h9", "HelloY"},
	} {
		t.Run(tc.script, func(t *testing.T) {
			rig := newOpenCodeRig(t)
			hs := claudeDrain(t, rig.start(rig.spec(tc.script, "go")))
			core, err := New(Options{StateDir: t.TempDir(), Home: "/home/user", Caller: newFakeControlPlane()})
			if err != nil {
				t.Fatal(err)
			}
			defer core.close()
			te := newTurnEvents(core, coreConv(), "p1", "")
			for _, h := range hs {
				te.handle(h)
			}
			te.close()
			lines, err := core.out.pending(1000, 1<<30)
			if err != nil {
				t.Fatal(err)
			}
			var last *responseData
			for _, l := range lines {
				var it agentwire.Item
				mustUnmarshal(t, l, &it)
				if it.Kind != agentwire.ItemEvent || it.Event.ID != tc.id {
					continue
				}
				var d responseData
				mustUnmarshal(t, it.Event.Data, &d)
				last = &d
			}
			if last == nil || last.IsStreaming || last.Content != tc.want {
				t.Fatalf("final event of %s = %+v, want the text %q", tc.id, last, tc.want)
			}
		})
	}
}

// TestOpenCodeReadsOutputAfterExit reads what a descendant writes to the pipe
// after the process exited, as long as something comes within the wait: the
// events go on for three seconds, longer than the wait.
func TestOpenCodeReadsOutputAfterExit(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("late_output", "go"))),
		"started ",
		"session ses_late",
		`delta msg_first "First"`,
		`done msg_first "First" `,
		`delta msg_late "A"`,
		`delta msg_late "B"`,
		`delta msg_late "C"`,
		`done msg_late "ABC" `,
		openCodeEnded("finished", ""),
	)
}

// TestOpenCodeBadSessionIdIgnored does not take a session id that looks like
// a flag, and does not log it.
func TestOpenCodeBadSessionIdIgnored(t *testing.T) {
	r := newOpenCodeRig(t)
	claudeWantSums(t, claudeDrain(t, r.start(r.spec("bad_session", "go"))),
		"started ",
		`delta msg_h10 "Hi"`,
		`done msg_h10 "Hi" `,
		openCodeEnded("finished", ""),
	)
	r.noSecrets("--evil-flag")
}

// TestOpenCodePromptWriteFails ends a process that is still there but took no
// prompt (here: it closed its input), with a fixed phrase, and never lets it
// run on.
func TestOpenCodePromptWriteFails(t *testing.T) {
	r := newOpenCodeRig(t)
	// Over the pipe's buffer, so the write cannot finish before the fake closes its input.
	spec := r.spec("hold", claudeTestPrompt+strings.Repeat("x", 256<<10))
	spec.Env = append(spec.Env, "BBRAFT_FAKE_OPENCODE_NOREAD=1")
	tr := r.start(spec)
	hs := claudeDrain(t, tr)
	e := claudeEnd(hs)
	if want := "the prompt could not be written to the opencode process"; e.Status != agentwire.PromptFailed || e.Error != want {
		t.Fatalf("end = %+v, want failed with %q", e, want)
	}
	select {
	case <-tr.(*openCodeTurn).done:
	case <-time.After(30 * time.Second):
		t.Fatal("the process outlived the failed prompt")
	}
	r.noSecrets()
}

// TestOpenCodeCloseRacesStart ends, reaps and closes the pipes of a process
// that was started while the adapter closed.
func TestOpenCodeCloseRacesStart(t *testing.T) {
	r := newOpenCodeRig(t)
	var pid int
	r.o.beforeRegister = func(p int) {
		pid = p
		r.o.Close()
	}
	if _, err := r.o.Start(t.Context(), r.spec("hold", "go")); !errors.Is(err, errOpenCodeClosed) {
		t.Fatalf("Start = %v, want errOpenCodeClosed", err)
	}
	if pid == 0 {
		t.Fatal("the hook did not run")
	}
	if claudeAlive(pid) {
		t.Fatal("the process of the refused turn is still there")
	}
}

// TestOpenCodeVersionParse reads the version from the forms OpenCode may print.
func TestOpenCodeVersionParse(t *testing.T) {
	for _, tc := range []struct{ out, want string }{
		{"2.5.1\n", "2.5.1"},
		{"v2.5.1\n", "2.5.1"},
		{"opencode 2.5.1\n", "2.5.1"},
		{"opencode v2.5.1 (abc)\n", "2.5.1"},
		{"no version here\n", ""},
		{"", ""},
	} {
		if got := openCodeVersion(tc.out); got != tc.want {
			t.Errorf("openCodeVersion(%q) = %q, want %q", tc.out, got, tc.want)
		}
	}
	// Through a real process, with each form.
	for i, out := range []string{"2.5.1", "v2.5.1", "opencode 2.5.1"} {
		dir := t.TempDir()
		bin := claudeScript(t, dir, fmt.Sprintf("opencode%d", i), fmt.Sprintf("echo %q", out))
		st := NewOpenCode(OpenCodeOptions{Home: dir, Binary: bin}).Detect(t.Context())
		if st.Version != "2.5.1" {
			t.Errorf("Detect of %q = %+v", out, st)
		}
	}
}
