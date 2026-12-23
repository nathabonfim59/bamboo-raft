package api_test

// Suspended commands in the memory read (Phase 5 B9), over a fake store and
// validated against api/bbraft-ext.yaml. Helpers carry the memLife prefix.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestMemLifeSuspendedCommands: the open commands of a sandbox with a row are
// listed as {commandId, command, startedAt}, in the store's order; without any
// the member is an empty array; nothing but those three members is shown.
func TestMemLifeSuspendedCommands(t *testing.T) {
	ext := memAPIExt(t)
	at := time.Date(2026, 12, 16, 8, 30, 0, 0, time.FixedZone("x", 3600))
	withCommands := memAPIKept()
	withCommands.SuspendedCommands = []db.SuspendedCommand{
		{CommandID: "cmd_a", Command: "sleep 3600", StartedAt: at},
		{CommandID: "cmd_b", Command: "make serve", StartedAt: at.Add(time.Minute)},
	}
	for _, tc := range []struct {
		name string
		view db.SandboxMemory
		want []api.SuspendedCommand
	}{
		{"none", memAPIKept(), []api.SuspendedCommand{}},
		{"two", withCommands, []api.SuspendedCommand{
			{CommandID: "cmd_a", Command: "sleep 3600", StartedAt: at.UTC()},
			{CommandID: "cmd_b", Command: "make serve", StartedAt: at.Add(time.Minute).UTC()},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &lifecycleCompatStore{memory: func(context.Context, uuid.UUID, string) (db.SandboxMemory, error) { return tc.view, nil }}
			h := memAPIHandlers(t, store, db.MemorySettings{})
			body := memAPICall(t, ext, h.GetSandboxMemory, "bbraftGetSandboxMemory", http.MethodGet, api.PathSandboxMemory, "", coreCompatOwner, 200)
			var got struct {
				SuspendedCommands []api.SuspendedCommand `json:"suspendedCommands"`
			}
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
			if len(got.SuspendedCommands) != len(tc.want) {
				t.Fatalf("suspendedCommands = %+v, want %+v (body %s)", got.SuspendedCommands, tc.want, body)
			}
			for i, w := range tc.want {
				if g := got.SuspendedCommands[i]; g.CommandID != w.CommandID || g.Command != w.Command || !g.StartedAt.Equal(w.StartedAt) {
					t.Errorf("command %d = %+v, want %+v", i, g, w)
				}
			}
			if len(tc.want) == 0 && !strings.Contains(string(body), `"suspendedCommands":[]`) {
				t.Errorf("empty list is not []: %s", body)
			}
		})
	}
}
