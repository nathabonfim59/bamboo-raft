package node

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
)

// TestSuspendSaveLogsHelperCause: a save helper that fails before it reads a
// byte ends at once, and QEMU's write into the closed pipe fails the
// migration. The suspend's log line names the helper's code and message, not
// only the failed migration, and the refusal is the helper's: save_failed
// for a helper that could not harden, no_key for a sealed key that does not
// open (node.proto, VM.memory_refused), as when the migration completes.
// Before the fix the failed-migration path cancelled the helper and dropped
// its result: the line said "migrate: the migration failed" alone, and the
// reason was save_failed for both.
func TestSuspendSaveLogsHelperCause(t *testing.T) {
	tests := []struct {
		name    string
		code    memhelper.Code
		message string
		refused string
	}{
		{"harden", memhelper.CodeHarden, "mlockall: cannot allocate memory", refusedSaveFailed},
		{"no key", memhelper.CodeNoKey, "the sealed key does not open", refusedNoKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs portLogBuffer
			e := memSetup(t, func(cfg *Config) {
				cfg.Log = slog.New(slog.NewTextHandler(&logs, nil))
				inner := cfg.memoryRun
				cfg.memoryRun = func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
					if spec.Mode != memhelper.ModeSave {
						return inner(ctx, spec)
					}
					// As the real helper that fails early: its ends close
					// at once, and Run reports its status only when not
					// cancelled first.
					spec.Source.Close()
					spec.Sink.Close()
					if ctx.Err() != nil {
						return memhelper.Result{}, ctx.Err()
					}
					return memhelper.Result{}, &memhelper.HelperError{Code: tt.code, Message: tt.message}
				}
			})
			e.q.setMode(memMigrateFailed)
			mk, _ := e.key(e.id)
			vm := e.suspend(e.id, mk)
			e.wantRefused(vm, e.id, tt.refused)
			if tt.code == memhelper.CodeNoKey {
				return // logged as a refusal, without the error (saveMemory)
			}
			var line string
			for l := range strings.Lines(logs.String()) {
				if strings.Contains(l, `msg="node: suspend: save"`) {
					line = l
				}
			}
			if line == "" {
				t.Fatalf("no save failure logged:\n%s", logs.String())
			}
			for _, want := range []string{"migrat", string(tt.code), tt.message} {
				if !strings.Contains(line, want) {
					t.Errorf("the save failure log line lacks %q: %s", want, line)
				}
			}
		})
	}
}
