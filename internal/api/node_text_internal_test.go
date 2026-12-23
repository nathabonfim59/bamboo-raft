package api

import (
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestNodeSignalAnswers: a signal a node reports is left out of the sync answer
// and the attach exit frame (null there) when the record could not hold it, and
// the answer still says the command did not succeed: success and "was it a
// signal" come from the raw exit. The same rule as the record's (db).
func TestNodeSignalAnswers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		signal string
		keep   bool
	}{
		{"name", "SIGKILL", true},
		{"at 32 bytes", strings.Repeat("S", 32), true},
		{"at 33 bytes", strings.Repeat("S", 33), false},
		{"1 MiB", strings.Repeat("S", 1<<20), false},
		{"NUL", "SIG\x00KILL", false},
		{"not UTF-8", "SIG\xffKILL", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := db.CommandSignalStorable(tc.signal); got != tc.keep {
				t.Errorf("db.CommandSignalStorable = %t, want %t", got, tc.keep)
			}
			exit := &nodev1.ExecEvent_Exit{Signal: tc.signal}
			sync := commandResponse(CommandRequest{}, exit, &commandCappedBuffer{}, &commandCappedBuffer{}, time.Now(), time.Now())
			if sync.Success || sync.ExitCode != nil || sync.TimedOut {
				t.Errorf("sync: a killed command reads success %t exitCode %v", sync.Success, sync.ExitCode)
			}
			if tc.keep != (sync.Signal != nil) || tc.keep && *sync.Signal != tc.signal {
				t.Errorf("sync: signal of %d bytes answered %t, want %t", len(tc.signal), sync.Signal != nil, tc.keep)
			}

			process := processTestExitedProcessInternal(exit)
			frame := commandAttachExitFrame(process, 0, 0)
			if (frame.Signal.Value != nil) != tc.keep || tc.keep && *frame.Signal.Value != tc.signal {
				t.Errorf("attach: signal of %d bytes carried %t, want %t", len(tc.signal), frame.Signal.Value != nil, tc.keep)
			}
			if !frame.Signal.Present || frame.ExitCode.Value != nil || frame.Status != "exited" {
				t.Errorf("attach: status %q, exit code %+v, signal %+v", frame.Status, frame.ExitCode, frame.Signal)
			}
		})
	}
}

func processTestExitedProcessInternal(exit *nodev1.ExecEvent_Exit) *nodev1.Process {
	return &nodev1.Process{
		State:           nodev1.ProcessState_PROCESS_STATE_EXITED,
		StartedAtUnixMs: 1,
		Exit:            exit,
	}
}
