package api_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestDetachedLargeProcessIDs: the process ids of a sandbox with a copied disk
// begin at the unix time, so a start and a status carry every uint32 unchanged,
// also one above int32, and an id outside the range is refused before the node.
func TestDetachedLargeProcessIDs(t *testing.T) {
	for _, id := range []uint32{1_765_700_000, 2_200_000_000, 4_294_967_295} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			store := newProcessTestStore()
			store.next = id - 1
			client := &processTestClient{start: func(_ context.Context, r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
				return processTestRunningProcess(r.ProcessId, r.Command), nil
			}}
			recorder := processTestServeStart(t, processTestStartHandler(t, store, client), processTestOwner, processTestSandboxID,
				processTestBody(t, map[string]any{"command": "true", "detached": true}))
			if got := processTestDecodeStarted(t, recorder).ProcessID; got != id {
				t.Fatalf("started process id = %d, want %d", got, id)
			}
			processTestValidate(t, "command", recorder)

			process := processTestRunningProcess(id, "true")
			process.StdoutSize, process.StderrSize = 0, 0
			node := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
			recorder = processTestServeStatus(t, processTestStatusHandler(t, store, node), processTestOwner, processTestSandboxID, fmt.Sprint(id), "")
			if got := processTestDecodeStatus(t, recorder).ProcessID; got != id {
				t.Fatalf("status process id = %d, want %d", got, id)
			}
			processTestValidate(t, "commandStatus", recorder)
			if len(node.getReqs) != 1 || node.getReqs[0].ProcessId != id {
				t.Fatalf("GetProcess requests = %v, want one for %d", node.getReqs, id)
			}
		})
	}

	client := &processTestClient{}
	handler := processTestStatusHandler(t, newProcessTestStore(), client)
	if recorder := processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "4294967296", ""); recorder.Code/100 != 4 {
		t.Fatalf("status of id 4294967296 = %d, want a refusal; %s", recorder.Code, http.StatusText(recorder.Code))
	}
	if _, gets := client.counts(); gets != 0 {
		t.Fatalf("GetProcess calls for an id out of range = %d, want 0", gets)
	}
}
