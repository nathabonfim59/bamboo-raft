package agentrunner

import (
	"bytes"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Review regressions of the agent server (p6 M7 bug hunt, r1).

// TestR1SteerRacingTurnEnd sends a native steer in the window where the
// adapter already decided its turn's end (its Steer refuses, as the
// contract asks once TurnEnded is on its way) but the core has not read
// TurnEnded yet. The turn is over, so the steer is a late turn, not a
// delivery failure.
func TestR1SteerRacingTurnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, cp, conv, tr := coreRunning(t, h)
		tr.mu.Lock()
		tr.steerErr = errFakeTurnOver // the adapter's end is decided
		tr.mu.Unlock()
		body, err := json.Marshal(&agentwire.Command{ID: "s1", Kind: agentwire.CommandSteer,
			Steer: &agentwire.SteerCommand{ConversationID: conv, Message: "one more thing"}})
		if err != nil {
			t.Fatal(err)
		}
		type answer struct {
			status int
			body   []byte
		}
		answers := make(chan answer, 1)
		go func() {
			status, out := e.raw(http.MethodPost, agentwire.PathCommands, body, agentwire.BearerHeader(e.r.token))
			answers <- answer{status, out}
		}()
		synctest.Wait()
		tr.finish() // the core reads TurnEnded now
		a := <-answers
		if a.status != http.StatusOK {
			t.Fatalf("steer = %d %s, want 200 late (the turn was ending, not failing delivery)", a.status, bytes.TrimSpace(a.body))
		}
		var res agentwire.SteerResult
		mustUnmarshal(t, a.body, &res)
		if res.Mode != agentwire.SteerLate {
			t.Fatalf("steer mode = %s, want late", res.Mode)
		}
		synctest.Wait()
		late := coreStartedTurn(t, h, "the late steer")
		if late.spec.Prompt != "one more thing" || late.spec.Continuation {
			t.Fatalf("late spec = %+v", late.spec)
		}
		late.finish()
		coreSettle()
		_, _, items := cp.snapshot()
		if got := coreSteerModes(items, "s1"); !slices.Equal(got, []agentwire.SteerMode{agentwire.SteerLate}) {
			t.Fatalf("steer results = %v, want [late]", got)
		}
	})
}

// TestR1SteerFailsOnLiveTurn keeps delivery_failed for a Steer that fails
// while the turn goes on: waiting for the turn's end is bounded.
func TestR1SteerFailsOnLiveTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e, _, conv, tr := coreRunning(t, h)
		tr.mu.Lock()
		tr.steerErr = errFakeTurnOver
		tr.mu.Unlock()
		start := time.Now()
		status, _, refused := e.steer("s1", conv, "more")
		if status != http.StatusConflict || refused.Reason != agentwire.RefusalDeliveryFailed {
			t.Fatalf("steer = %d %+v, want 409 delivery_failed", status, refused)
		}
		if d := time.Since(start); d >= steerTimeout {
			t.Fatalf("the refusal took %v, not under the steer timeout %v", d, steerTimeout)
		}
		tr.finish()
		coreSettle()
	})
}

// TestR1OutboxQuarantineMidSegment quarantines a segment whose read fails
// after some of its items were read in the same batch: the good reads
// before the failing one do not reset its failure count (the sender would
// be stuck for good), and the batch then holds the next segment's items
// from its first one: none is skipped (a skipped item would be
// acknowledged with the batch without ever being sent).
func TestR1OutboxQuarantineMidSegment(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("p1"), coreRunItem("p2")); err != nil {
		t.Fatal(err)
	}
	o.close()
	o = coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("p3"), coreRunItem("p4")); err != nil {
		t.Fatal(err)
	}
	if len(o.segs) != 2 || len(o.segs[0].entries) != 2 {
		t.Fatalf("segments = %d, want 2 of 2 items", len(o.segs))
	}
	// The first segment loses its second line: its first item still reads,
	// the second fails.
	first := o.segs[0]
	if err := os.Truncate(filepath.Join(dir, first.name), first.entries[1].off); err != nil {
		t.Fatal(err)
	}
	for i := range maxReadFailures - 1 {
		if _, err := o.pending(10, 1<<20); err == nil {
			t.Fatalf("read %d of a broken segment did not fail", i+1)
		}
	}
	lines, err := o.pending(10, 1<<20)
	if err != nil {
		// The first item's good read must not reset the count of the
		// second's failures: else the sender is stuck on this segment for
		// good and nothing after it is ever sent.
		t.Fatalf("read %d of a broken segment still fails, it was never quarantined: %v", maxReadFailures, err)
	}
	var got []uint64
	for _, l := range lines {
		var it agentwire.Item
		mustUnmarshal(t, l, &it)
		got = append(got, it.Seq)
	}
	if !slices.Equal(got, []uint64{3, 4}) {
		t.Fatalf("pending after quarantine = %v, want [3 4]", got)
	}
	if n := o.lost.Load(); n != 2 {
		t.Fatalf("lost = %d, want 2", n)
	}
}

// TestR1TornLineThenAppend appends to a conversation file whose last line a
// crash cut short (no newline): the new line is read back, not glued onto
// the torn one and lost with it.
func TestR1TornLineThenAppend(t *testing.T) {
	tests := []struct {
		name  string
		file  string
		torn  string
		write func(ts *transcripts, conv string) error
		check func(ts *transcripts, conv string) (bool, error)
	}{
		{
			name: "transcript",
			file: transcriptName,
			torn: `{"id":"e1","type":"respo`,
			write: func(ts *transcripts, conv string) error {
				return ts.appendEvent(&agentwire.SandboxEvent{ID: "e2", Type: agentwire.EventResponse,
					Timestamp: 1, ConversationID: conv, Data: []byte(`{}`)})
			},
			check: func(ts *transcripts, conv string) (bool, error) {
				evs, err := ts.readEvents(conv)
				return slices.ContainsFunc(evs, func(ev agentwire.SandboxEvent) bool { return ev.ID == "e2" }), err
			},
		},
		{
			name: "runs",
			file: runsName,
			torn: `{"run":"p1","harn`,
			write: func(ts *transcripts, conv string) error {
				return ts.appendRun(conv, runRef{Run: "p2", Harness: agentwire.ProviderClaude})
			},
			check: func(ts *transcripts, conv string) (bool, error) {
				runs, err := ts.readRuns(conv)
				if err != nil {
					return false, err
				}
				return slices.Contains(runs.order, "p2"), nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			ts, err := openTranscripts(dir, slog.New(slog.DiscardHandler))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { ts.close() })
			conv := coreConv()
			if _, err := ts.create(conv, time.Now()); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, conv, tt.file), []byte(tt.torn), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := tt.write(ts, conv); err != nil {
				t.Fatalf("append: %v", err)
			}
			found, err := tt.check(ts, conv)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if !found {
				data, _ := os.ReadFile(filepath.Join(dir, conv, tt.file))
				t.Fatalf("the line appended after a torn one is lost; file:\n%s", data)
			}
		})
	}
}

// r1PiEnv makes the pi merge write models.json.
var r1PiEnv = []string{"ANTHROPIC_API_KEY=k-dummy", "ANTHROPIC_BASE_URL=" + cfgProxy + "/anthropic"}

// TestR1ConfigMergeSymlinkedFile merges into a config file that is a link
// to a file inside the home directory (a dotfiles checkout): the link stays
// a link, and its target gets the entries.
func TestR1ConfigMergeSymlinkedFile(t *testing.T) {
	home := t.TempDir()
	cfgPut(t, home, "dotfiles/pi-models.json", "{}\n")
	if err := os.MkdirAll(filepath.Join(home, ".pi/agent"), 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(home, ".pi/agent/models.json")
	if err := os.Symlink("../../dotfiles/pi-models.json", link); err != nil {
		t.Fatal(err)
	}
	cfgMerge(home, agentwire.ProviderPi, r1PiEnv...)
	fi, err := os.Lstat(link)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("the merge replaced the user's link with a %v file", fi.Mode().Type())
	}
	if got := cfgFile(t, home, "dotfiles/pi-models.json"); !bytes.Contains([]byte(got), []byte(cfgProxy+"/anthropic")) {
		t.Fatalf("the link's target did not get the entries:\n%s", got)
	}
}

// TestR1ConfigMergeKeepsMode keeps the mode of a config file the user made,
// and makes a new one 0600.
func TestR1ConfigMergeKeepsMode(t *testing.T) {
	tests := []struct {
		name     string
		existing bool
		want     os.FileMode
	}{
		{"existing 0644 file", true, 0o644},
		{"a new file", false, 0o600},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := t.TempDir()
			name := ".pi/agent/models.json"
			if tt.existing {
				cfgPut(t, home, name, "{}\n")
				if err := os.Chmod(filepath.Join(home, name), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			cfgMerge(home, agentwire.ProviderPi, r1PiEnv...)
			fi, err := os.Stat(filepath.Join(home, name))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains([]byte(cfgFile(t, home, name)), []byte(cfgProxy+"/anthropic")) {
				t.Fatal("the merge did not write the file")
			}
			if got := fi.Mode().Perm(); got != tt.want {
				t.Fatalf("mode = %v, want %v", got, tt.want)
			}
		})
	}
}
