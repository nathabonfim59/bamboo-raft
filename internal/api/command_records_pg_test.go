package api_test

// The command handler over the real store (BBRAFT_TEST_DATABASE_URL, through
// dbtest.Open): the row it writes, and the end of a captured command reached
// from the API first or from the collector first.

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const commandPGNode = "node-records"

// commandPGSandbox returns an account and a ready sandbox on a node that
// reports command_output (when withFeature).
func commandPGSandbox(t *testing.T, store *db.Store, withFeature bool) (uuid.UUID, string) {
	t.Helper()
	var features []string
	if withFeature {
		features = []string{db.FeatureCommandOutput}
	}
	if err := store.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: commandPGNode, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 64 << 10}, DiskFreeGiB: 1000,
		SeenAt: time.Now(), Features: features,
	}); err != nil {
		t.Fatalf("UpsertNodeInfo: %v", err)
	}
	account, err := store.EnsureAccount(t.Context(), "records-"+uuid.NewV7().String())
	if err != nil {
		t.Fatalf("EnsureAccount: %v", err)
	}
	created, err := store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account.ID, NodeID: commandPGNode,
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	ready, err := store.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: created.Sandbox.ID, Owner: account.ID,
		FromStates:      []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: created.Sandbox.Version, To: db.StateReady,
	})
	if err != nil {
		t.Fatalf("ready transition: %v", err)
	}
	return account.ID, ready.ID
}

// commandPGLookup resolves every sandbox to the test node.
type commandPGLookup struct{}

func (commandPGLookup) TargetLookup(context.Context, string, string) (api.CommandTarget, error) {
	return api.CommandTarget{NodeID: commandPGNode, State: api.StateReady}, nil
}

// TestCommandRecordsRealStore runs a sync command that exits 3 on a captured
// node, ending the output through the store as the collector would.
func TestCommandRecordsRealStore(t *testing.T) {
	for _, collectorFirst := range []bool{false, true} {
		name := "api first"
		if collectorFirst {
			name = "collector first"
		}
		t.Run(name, func(t *testing.T) {
			store := dbtest.Open(t)
			owner, sandbox := commandPGSandbox(t, store, true)
			collect := func(commandID string, nodeStatus string, status db.CommandStatus) {
				t.Helper()
				if _, err := store.AppendSegment(t.Context(), db.AppendSegmentParams{
					SandboxID: sandbox, CommandID: commandID, Stream: db.StreamStdout,
					Start: 0, End: 5, Kind: db.SegmentData, Inline: []byte("hello"),
					Limits: db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 1 << 40, SpoolAccountCap: 1 << 40},
				}); err != nil {
					t.Fatalf("AppendSegment: %v", err)
				}
				obs := db.CommandObservation{Status: status, StdoutBytes: 5}
				if status == db.CommandExited {
					obs.ExitCode = new(int32(3))
				}
				if _, err := store.FinishOutput(t.Context(), db.FinishOutputParams{
					SandboxID: sandbox, CommandID: commandID, NodeStatus: nodeStatus, Observation: obs,
				}); err != nil {
					t.Fatalf("FinishOutput: %v", err)
				}
			}
			var seen string
			client := &commandTestClient{exec: func(ctx context.Context, req *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				seen = req.GetCommandId()
				stream := &commandTestStream{ctx: ctx, events: []*nodev1.ExecEvent{
					commandTestStarted(), commandTestStdout("hello"),
				}}
				if collectorFirst {
					// The node's journal reaches the collector before the
					// exit reaches this handler; the node recorded LOST.
					stream.beforeExit = func() { collect(seen, "lost", db.CommandLost) }
				}
				stream.events = append(stream.events, commandTestExit(new(int32(3)), "", false, false))
				return stream, nil
			}}
			handler := commandTestHandler(t, commandPGLookup{}, commandTestFactory(client),
				commandTestWithRecords(store))
			recorder := commandTestServe(t, handler, owner.String(), sandbox, commandRecordsSyncBody)
			response := commandTestDecodeResponse(t, recorder)
			if response.ExitCode == nil || *response.ExitCode != 3 {
				t.Fatalf("answer exit = %v, want 3", response.ExitCode)
			}
			if !collectorFirst {
				collect(response.CommandID, "exited", db.CommandExited)
			}

			row, err := store.CommandByID(t.Context(), owner, sandbox, response.CommandID)
			if err != nil {
				t.Fatalf("CommandByID: %v", err)
			}
			want := db.CommandExited
			if collectorFirst {
				want = db.CommandLost
			}
			if row.Status != want || !row.Captured || row.OutputCompleteAt == nil || row.StoredStdout != 5 || row.StdoutBytes != 5 {
				t.Errorf("row = status %q captured %v complete %v stored %d bytes %d, want %q captured complete 5 5",
					row.Status, row.Captured, row.OutputCompleteAt, row.StoredStdout, row.StdoutBytes, want)
			}
			if want == db.CommandExited && (row.ExitCode == nil || *row.ExitCode != 3) {
				t.Errorf("exit = %v, want 3", row.ExitCode)
			}
		})
	}
}

// TestCommandRecordsRealStoreOldNodeAndMonitoring: an old node's row is not
// captured and says its output is truncated; with monitoring off there is no
// row.
func TestCommandRecordsRealStoreOldNodeAndMonitoring(t *testing.T) {
	store := dbtest.Open(t)
	owner, sandbox := commandPGSandbox(t, store, false)
	client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("x"), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	handler := commandTestHandler(t, commandPGLookup{}, commandTestFactory(client), commandTestWithRecords(store))

	response := commandTestDecodeResponse(t,
		commandTestServe(t, handler, owner.String(), sandbox, commandRecordsSyncBody))
	row, err := store.CommandByID(t.Context(), owner, sandbox, response.CommandID)
	if err != nil {
		t.Fatalf("CommandByID: %v", err)
	}
	if row.Captured || !row.OutputTruncated || row.Status != db.CommandExited || (*request).GetCapture() != nil {
		t.Errorf("old node row = %+v capture %v", row, (*request).GetCapture())
	}

	if _, err := store.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, sandbox); err != nil {
		t.Fatalf("monitoring off: %v", err)
	}
	before := len(storeCommandRows(t, store, owner, sandbox))
	response = commandTestDecodeResponse(t,
		commandTestServe(t, handler, owner.String(), sandbox, commandRecordsSyncBody))
	if response.CommandID != "" {
		t.Errorf("monitoring off answered command id %q", response.CommandID)
	}
	if after := len(storeCommandRows(t, store, owner, sandbox)); after != before {
		t.Errorf("monitoring off stored a row: %d -> %d", before, after)
	}
}

// storeCommandRows lists every command row of one sandbox.
func storeCommandRows(t *testing.T, store *db.Store, owner uuid.UUID, sandbox string) []string {
	t.Helper()
	rows, err := store.Pool().Query(t.Context(),
		`SELECT id FROM command_records WHERE owner_id = $1 AND sandbox_id = $2`, owner, sandbox)
	if err != nil {
		t.Fatalf("list rows: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}
