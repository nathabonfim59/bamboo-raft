package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// movedRecords notes the node a start names.
type movedRecords struct {
	*commandTestRecords
	node string
}

func (r *movedRecords) StartCommand(ctx context.Context, owner uuid.UUID, p db.StartCommandParams) (db.CommandRecord, error) {
	r.node = p.NodeID
	return r.commandTestRecords.StartCommand(ctx, owner, p)
}

// TestCommandNamesItsNode: the record is made for the node the API then calls, and
// when the sandbox is on another one by now, nothing is started: the answer is the
// retryable 409 of a sandbox that is starting. Sync, stream and detached.
func TestCommandNamesItsNode(t *testing.T) {
	for _, tc := range []struct {
		name, body, node string
	}{
		{"sync", commandRecordsSyncBody, commandTestNodeID},
		{"stream", commandRecordsStreamBody, commandTestNodeID},
		{"detached", `{"command":"sleep 9","detached":true}`, processTestNodeID},
	} {
		serve := func(t *testing.T, moved bool) (*httptest.ResponseRecorder, string, int) {
			if tc.name == "detached" {
				store := newProcessTestStore()
				if moved {
					store.allocateErr = db.ErrSandboxMoved
				}
				client := &processTestClient{start: func(_ context.Context, r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
					return processTestRunningProcess(r.ProcessId, r.Command), nil
				}}
				records := newCommandTestRecords().withOutputNode(processTestNodeID)
				rec := processTestServeStart(t, detachedRecordsHandler(t, store, records, client), processTestOwner, processTestSandboxID, tc.body)
				calls, _ := client.counts()
				return rec, store.lastAllocate.NodeID, calls
			}
			records := &movedRecords{commandTestRecords: newCommandTestRecords().withOutputNode(commandTestNodeID)}
			if moved {
				records.startErr = db.ErrSandboxMoved
			}
			calls := 0
			client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				calls++
				return &commandTestStream{ctx: ctx, events: []*nodev1.ExecEvent{commandTestStarted(), commandTestExit(new(int32(0)), "", false, false)}}, nil
			}}
			rec := commandTestServe(t, commandRecordsHandler(t, records, client), commandTestOwner, commandTestSandboxID, tc.body)
			return rec, records.node, calls
		}
		t.Run(tc.name, func(t *testing.T) {
			rec, named, calls := serve(t, false)
			if rec.Code != http.StatusOK || named != tc.node || calls != 1 {
				t.Errorf("status %d, the record names %q, %d calls, want 200 %q 1", rec.Code, named, calls, tc.node)
			}
			rec, _, calls = serve(t, true)
			envelope := commandTestDecodeError(t, rec)
			if rec.Code != http.StatusConflict || envelope.Code != apierr.CodeSandboxStarting || envelope.Error.Details["retryable"] != true {
				t.Errorf("moved: status %d code %q details %v", rec.Code, envelope.Code, envelope.Error.Details)
			}
			if calls != 0 {
				t.Errorf("moved: the node was called %d times", calls)
			}
			processTestValidate(t, "command", rec)
		})
	}
}

var _ api.CommandRecords = (*movedRecords)(nil)
