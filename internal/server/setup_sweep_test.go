package server

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestSweepWaitsForSetupScripts: with -commands.stream-max-seconds below the
// setup scripts' limit, a script's record that runs for 30 minutes is not lost,
// in the sweep nor in the give-up of undelivered output. With both limits at 10
// minutes it is.
func TestSweepWaitsForSetupScripts(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		stream, setup int
		lost          bool
	}{
		{600, 3600, false},
		{600, 600, true},
		{3600, 600, false},
	} {
		var cfg config.Config
		cfg.Commands.StreamMaxSeconds, cfg.Lifecycle.SetupTimeoutSeconds = tc.stream, tc.setup
		f := &fakeUpkeepStore{open: []db.SweepCommand{{
			CommandID: "cmd_aaaaaaaaaaaa", OwnerID: uuid.NewV7(), SandboxID: "bx_aaaaaaaa",
			Mode: db.CommandModeProcess, Status: db.CommandRunning,
			CreatedAt: now.Add(-30 * time.Minute), SandboxState: db.StateReady,
		}}}
		var logs lockedBuffer
		u := newUpkeep(f, &logs, now)
		u.maxTimeout = sweepMaxTimeout(&cfg)
		g := &fakeGiveUp{}
		u.giveUp = g
		u.sweepRecords(t.Context())
		u.sweepOutput(t.Context())
		if got := len(f.lost) == 1; got != tc.lost {
			t.Errorf("stream %d s, setup %d s: lost %v", tc.stream, tc.setup, f.lost)
		}
		if want := time.Duration(max(tc.stream, tc.setup)) * time.Second; len(g.rounds) != 1 || g.rounds[0].MaxTimeout != want {
			t.Errorf("stream %d s, setup %d s: give-up rounds %+v, want %s", tc.stream, tc.setup, g.rounds, want)
		}
	}
}
