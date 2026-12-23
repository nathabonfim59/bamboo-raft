package server

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestCommandsOptionsSyncMemory pins the wire from -commands.sync-memory-mib to
// the command handlers: a handler given no budget silently takes the default,
// so a lost wire would not show anywhere else.
func TestCommandsOptionsSyncMemory(t *testing.T) {
	for _, mib := range []int{config.MinSyncMemoryMiB, 300, config.MaxSyncMemoryMiB} {
		cfg := &config.Config{}
		cfg.Commands.StreamMaxSeconds = 7200
		cfg.Commands.SyncMemoryMiB = mib
		opts := commandsOptions(cfg, nil, nil, nil)
		if opts.SyncMemory == nil {
			t.Fatalf("%d MiB: no budget reached the handler options", mib)
		}
		if got, want := opts.SyncMemory.Total(), int64(mib)<<20; got != want {
			t.Errorf("%d MiB: budget = %d bytes, want %d", mib, got, want)
		}
		if opts.StreamMaxSeconds != 7200 {
			t.Errorf("stream max = %d", opts.StreamMaxSeconds)
		}
	}
}
