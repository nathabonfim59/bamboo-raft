package db

import (
	"testing"
	"time"
)

// TestMergeStartFailureEndsOutput (E1): the node refused the start, so there is
// no output to wait for. Only that ends the output here: every other end is the
// node's to deliver, and a command that has output may have more.
func TestMergeStartFailureEndsOutput(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	before := now.Add(-time.Hour)
	failed := CommandObservation{Status: CommandFailed}
	for _, tc := range []struct {
		name string
		cur  CommandRecord
		obs  CommandObservation
		want *time.Time
	}{
		{"sync", CommandRecord{Mode: CommandModeSync, Status: CommandStarting, Captured: true}, failed, &now},
		{"stream", CommandRecord{Mode: CommandModeStream, Status: CommandStarting, Captured: true}, failed, &now},
		{"detached", CommandRecord{Mode: CommandModeDetached, Status: CommandStarting, Captured: true}, failed, &now},
		{"not captured", CommandRecord{Status: CommandStarting}, failed, nil},
		{"complete already", CommandRecord{Status: CommandStarting, Captured: true, OutputCompleteAt: &before}, failed, &before},
		{"stdout stored", CommandRecord{Status: CommandRunning, Captured: true, StoredStdout: 1}, failed, nil},
		{"stderr stored", CommandRecord{Status: CommandRunning, Captured: true, StoredStderr: 1}, failed, nil},
		{"output known of", CommandRecord{Status: CommandRunning, Captured: true, StdoutBytes: 1}, failed, nil},
		{"final already", CommandRecord{Status: CommandExited, Captured: true}, failed, nil},
		{"running", CommandRecord{Status: CommandStarting, Captured: true}, CommandObservation{Status: CommandRunning}, nil},
		{"exited", CommandRecord{Status: CommandRunning, Captured: true}, CommandObservation{Status: CommandExited}, nil},
		{"lost", CommandRecord{Status: CommandRunning, Captured: true}, CommandObservation{Status: CommandLost}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeCommandObservation(tc.cur, tc.obs, now).OutputCompleteAt
			if (got == nil) != (tc.want == nil) || got != nil && !got.Equal(*tc.want) {
				t.Errorf("output complete at %v, want %v", got, tc.want)
			}
		})
	}
}
