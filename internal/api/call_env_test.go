package api_test

import (
	"bytes"
	"context"
	"log/slog"
	"maps"
	"net/http"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestCommandsCarryTheCallEnv: a sandbox whose guest agent is too old to hold its
// environment gets the variables with every command, in each of the three modes;
// no answer and no log line shows them.
func TestCommandsCarryTheCallEnv(t *testing.T) {
	const planted = "planted-value"
	for _, env := range []map[string]string{{"PLANTED": planted}, nil} {
		target := &commandTestLookup{targets: []api.CommandTarget{{NodeID: "node-a", State: api.StateReady, Env: env}}}
		var logs bytes.Buffer
		logged := func(o *api.CommandsOptions) { o.Logger = slog.New(slog.NewTextHandler(&logs, nil)) }

		for _, body := range []string{`{"command":"true"}`, `{"command":"true","stream":true}`} {
			client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
				commandTestStarted(), commandTestExit(new(int32(0)), "", false, false),
			}, nil)
			recorder := commandTestServe(t, commandTestHandler(t, target, commandTestFactory(client), logged), processTestOwner, processTestSandboxID, body)
			if recorder.Code != http.StatusOK || *request == nil || !maps.Equal((*request).GetEnv(), env) {
				t.Errorf("%s: status %d, request %v", body, recorder.Code, *request)
			}
			if strings.Contains(recorder.Body.String(), planted) {
				t.Errorf("%s: the answer shows a variable", body)
			}
		}

		client := &processTestClient{start: func(_ context.Context, request *nodev1.StartProcessRequest) (*nodev1.Process, error) {
			return processTestRunningProcess(request.ProcessId, request.Command), nil
		}}
		detached := commandTestHandler(t, target, commandTestFactory(client), logged, func(o *api.CommandsOptions) { o.Store = newProcessTestStore() })
		recorder := processTestServeStart(t, detached, processTestOwner, processTestSandboxID, `{"command":"true","detached":true}`)
		if len(client.startReqs) != 1 || !maps.Equal(client.startReqs[0].GetEnv(), env) {
			t.Errorf("detached: status %d, requests %v", recorder.Code, client.startReqs)
		}
		if strings.Contains(recorder.Body.String(), planted) || strings.Contains(logs.String(), planted) {
			t.Error("an answer or a log line shows a variable")
		}
	}
}

// TestCommandStartCarriesEverything: one start names its node to the record and
// sends the variables of an old guest, the working directory, the time limit and
// the journal with its cap, in each of the three modes. A sandbox that moved, or a
// working directory that is too long, starts nothing.
func TestCommandStartCarriesEverything(t *testing.T) {
	env := map[string]string{"PLANTED": "planted-value"}
	long := "/" + strings.Repeat("d", db.MaxCommandPathBytes)
	for _, tc := range []struct {
		name, members string
		limit         uint32
		journal       uint64
	}{
		{"sync", `"timeoutSeconds":7`, 7, api.CommandSyncCaptureBytes},
		{"stream", `"timeoutSeconds":9,"stream":true`, 9, 0},
		{"detached", `"detached":true`, 0, 0},
	} {
		for _, refusal := range []string{"", "moved", "long cwd"} {
			t.Run(strings.TrimSpace(tc.name+" "+refusal), func(t *testing.T) {
				target := &commandTestLookup{targets: []api.CommandTarget{{NodeID: "node-a", State: api.StateReady, Env: env}}}
				records := &movedRecords{commandTestRecords: newCommandTestRecords().withOutputNode("node-a")}
				store := newProcessTestStore()
				cwd, want := "/home/user/work", http.StatusOK
				switch refusal {
				case "moved":
					records.startErr, store.allocateErr, want = db.ErrSandboxMoved, db.ErrSandboxMoved, http.StatusConflict
				case "long cwd":
					cwd, want = long, http.StatusBadRequest
				}

				var sent []commandStart
				client := &startRecorder{
					commandTestClient: &commandTestClient{exec: func(ctx context.Context, r *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
						sent = append(sent, commandStart{r, r.GetTimeoutSeconds()})
						return &commandTestStream{ctx: ctx, events: []*nodev1.ExecEvent{commandTestStarted(), commandTestExit(new(int32(0)), "", false, false)}}, nil
					}},
					start: func(r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
						sent = append(sent, commandStart{r, 0})
						return processTestRunningProcess(r.ProcessId, r.Command), nil
					},
				}
				handler := commandTestHandler(t, target, commandTestFactory(client), commandTestWithRecords(records),
					func(o *api.CommandsOptions) { o.Store = store })
				rec := commandTestServe(t, handler, processTestOwner, processTestSandboxID,
					`{"command":"true","cwd":"`+cwd+`",`+tc.members+`}`)
				if rec.Code != want {
					t.Fatalf("status %d, want %d: %s", rec.Code, want, rec.Body)
				}
				if refusal != "" {
					if len(sent) != 0 {
						t.Fatalf("%d starts reached the node", len(sent))
					}
					return
				}
				if len(sent) != 1 {
					t.Fatalf("%d starts, want 1", len(sent))
				}
				got := sent[0]
				if !maps.Equal(got.GetEnv(), env) || got.GetCwd() != cwd || got.limit != tc.limit {
					t.Errorf("%d variables, cwd %q, limit %d, want %d %q %d", len(got.GetEnv()), got.GetCwd(), got.limit, len(env), cwd, tc.limit)
				}
				if c := got.GetCapture(); got.GetCommandId() == "" || !c.GetEnabled() || c.GetMaxStreamBytes() != tc.journal {
					t.Errorf("command id %q, journal %v, want a cap of %d", got.GetCommandId(), c, tc.journal)
				}
				node := records.node
				if tc.name == "detached" {
					node = store.lastAllocate.NodeID
				}
				if node != "node-a" {
					t.Errorf("the record names %q", node)
				}
			})
		}
	}
}

// nodeStart is what both kinds of start send.
type nodeStart interface {
	GetEnv() map[string]string
	GetCwd() string
	GetCommandId() string
	GetCapture() *nodev1.Capture
}

// commandStart is one start the node got, and the time limit of an Exec.
type commandStart struct {
	nodeStart
	limit uint32
}

// startRecorder is a node client with both kinds of start.
type startRecorder struct {
	*commandTestClient
	start func(*nodev1.StartProcessRequest) (*nodev1.Process, error)
}

func (c *startRecorder) StartProcess(_ context.Context, r *nodev1.StartProcessRequest, _ ...grpc.CallOption) (*nodev1.Process, error) {
	return c.start(r)
}
