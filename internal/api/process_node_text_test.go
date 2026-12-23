package api_test

import (
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestCommandStatusNodeSignalBounded: the signal a node reports (the guest
// writes it) reaches the status answer only when it is a name the record could
// hold (storable text of at most 32 bytes). Success and the exit code are
// decided from the raw exit: a killed command is never successful, whatever
// becomes of its signal's name.
func TestCommandStatusNodeSignalBounded(t *testing.T) {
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
			store := newProcessTestStore()
			store.seed(processTestRecord(7, db.CommandRunning))
			process := processTestExitedProcess(7, "cmd", nil, tc.signal)
			client := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
			handler := processTestStatusHandler(t, store, client)
			recorder := processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "7", "")
			response := processTestDecodeStatus(t, recorder)
			processTestValidate(t, "commandStatus", recorder)
			if response.Success || response.Status != "exited" || response.ExitCode != nil {
				t.Errorf("a killed command reads success %t status %q exitCode %v", response.Success, response.Status, response.ExitCode)
			}
			if tc.keep != (response.Signal != nil) || tc.keep && *response.Signal != tc.signal {
				t.Errorf("signal of %d bytes: answered %t, want %t", len(tc.signal), response.Signal != nil, tc.keep)
			}
			if recorder.Body.Len() > 16<<10 {
				t.Errorf("the answer is %d bytes", recorder.Body.Len())
			}
		})
	}
}

// TestCommandStatusNodeCommand: the status answer carries the node's command
// text only when it is at most MaxJSONBodyBytes and what the record keeps of it
// (the first 64 KiB) is what the record holds; otherwise the record's command.
func TestCommandStatusNodeCommand(t *testing.T) {
	const kept = 64 << 10
	over := strings.Repeat("a", 70<<10)
	for _, tc := range []struct {
		name   string
		node   string
		record string
		want   string
	}{
		{"equal", "stored-command", "stored-command", "stored-command"},
		{"different", "another command", "stored-command", "stored-command"},
		{"over 64 KiB, whole", over, over[:kept], over},
		{"at the limit", strings.Repeat("a", api.MaxJSONBodyBytes), strings.Repeat("a", kept), strings.Repeat("a", api.MaxJSONBodyBytes)},
		{"one over the limit", strings.Repeat("a", api.MaxJSONBodyBytes+1), strings.Repeat("a", kept), strings.Repeat("a", kept)},
		{"4 MiB with the right start", strings.Repeat("a", 4<<20), strings.Repeat("a", kept), strings.Repeat("a", kept)},
		{"over 64 KiB, start differs", "b" + over[1:], over[:kept], over[:kept]},
		{"empty", "", "stored-command", "stored-command"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newProcessTestStore()
			record := processTestRecord(7, db.CommandRunning)
			record.Command = tc.record
			store.seed(record)
			process := processTestRunningProcess(7, tc.node)
			client := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
			handler := processTestStatusHandler(t, store, client)
			recorder := processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "7", "")
			response := processTestDecodeStatus(t, recorder)
			if response.Command == nil || *response.Command != tc.want {
				got := -1
				if response.Command != nil {
					got = len(*response.Command)
				}
				t.Errorf("command of %d bytes, want %d", got, len(tc.want))
			}
		})
	}
}
