package api_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	commandRecordsSyncBody   = `{"command":"printf hello"}`
	commandRecordsStreamBody = `{"command":"printf hello","stream":true}`
	commandRecordsMiB        = 1 << 20
)

// commandRecordsHandler builds the command handler over records.
func commandRecordsHandler(t *testing.T, records api.CommandRecords, client nodev1.NodeClient, opts ...func(*api.CommandsOptions)) http.Handler {
	t.Helper()
	opts = append([]func(*api.CommandsOptions){commandTestWithRecords(records)}, opts...)
	return commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(client), opts...)
}

// commandRecordsLogCapture returns a logger option and the text it collected.
func commandRecordsLogCapture() (func(*api.CommandsOptions), func() string) {
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	logger := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), &slog.HandlerOptions{Level: slog.LevelDebug}))
	return func(o *api.CommandsOptions) { o.Logger = logger }, func() string {
		mu.Lock()
		defer mu.Unlock()
		return buf.String()
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestCommandRecordSyncCaptured(t *testing.T) {
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("hello"), commandTestStderr("warn"),
		commandTestExit(new(int32(3)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
	response := commandTestDecodeResponse(t, recorder)
	commandTestValidateJSON(t, recorder)

	row := records.only(t)
	if response.CommandID != row.CommandID || row.CommandID == "" {
		t.Errorf("answer commandId = %q, row %q", response.CommandID, row.CommandID)
	}
	if row.Mode != db.CommandModeSync || !row.Captured {
		t.Errorf("row mode %q captured %v, want sync captured", row.Mode, row.Captured)
	}
	if row.Status != db.CommandExited || row.ExitCode == nil || *row.ExitCode != 3 {
		t.Errorf("row final = %q exit %v, want exited 3", row.Status, row.ExitCode)
	}
	if row.StdoutBytes != 5 || row.StderrBytes != 4 || row.OutputTruncated {
		t.Errorf("row bytes %d/%d truncated %v, want 5/4 false", row.StdoutBytes, row.StderrBytes, row.OutputTruncated)
	}
	if got := records.statuses(0); len(got) != 2 || got[0] != db.CommandRunning || got[1] != db.CommandExited {
		t.Errorf("observations = %v, want running then exited", got)
	}
	got := *request
	if got.GetCommandId() != row.CommandID {
		t.Errorf("Exec command_id = %q, want the row's %q", got.GetCommandId(), row.CommandID)
	}
	if c := got.GetCapture(); !c.GetEnabled() || c.GetMaxStreamBytes() != 8*commandRecordsMiB {
		t.Errorf("Exec capture = %v, want enabled with the 8 MiB cap", c)
	}
}

// TestCommandRecordNineMiB is the cap: 9 MiB of stdout and exit code 3. The
// answer holds 8 MiB and says so, the exit code is still the command's, and
// the row counts every byte the node sent.
func TestCommandRecordNineMiB(t *testing.T) {
	chunk := bytes.Repeat([]byte("x"), 64<<10)
	events := []*nodev1.ExecEvent{commandTestStarted()}
	for range 9 * commandRecordsMiB / len(chunk) {
		events = append(events, commandTestStdoutBytes(chunk))
	}
	events = append(events, commandTestExit(new(int32(3)), "", false, false))
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	client, _, _ := commandTestStaticClient(events, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
	response := commandTestDecodeResponse(t, recorder)

	if len(response.Stdout) != 8*commandRecordsMiB {
		t.Errorf("stdout = %d bytes, want 8 MiB", len(response.Stdout))
	}
	if response.StdoutTruncated == nil || !*response.StdoutTruncated {
		t.Errorf("stdoutTruncated = %v, want true", response.StdoutTruncated)
	}
	if response.StderrTruncated != nil {
		t.Errorf("stderrTruncated = %v, want absent", response.StderrTruncated)
	}
	if response.ExitCode == nil || *response.ExitCode != 3 || response.Success {
		t.Errorf("exit = %v success %v, want 3 false", response.ExitCode, response.Success)
	}
	row := records.only(t)
	if row.StdoutBytes != 9*commandRecordsMiB || !row.OutputTruncated {
		t.Errorf("row stdout %d truncated %v, want 9 MiB true", row.StdoutBytes, row.OutputTruncated)
	}
	if row.ExitCode == nil || *row.ExitCode != 3 {
		t.Errorf("row exit = %v, want 3", row.ExitCode)
	}
}

// TestCommandRecordOldNode: a node without command_output gets no capture, and
// the record says its output was not kept.
func TestCommandRecordOldNode(t *testing.T) {
	records := newCommandTestRecords() // no feature
	client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("x"), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
	response := commandTestDecodeResponse(t, recorder)
	row := records.only(t)

	if row.Captured || !row.OutputTruncated {
		t.Errorf("row captured %v truncated %v, want false true", row.Captured, row.OutputTruncated)
	}
	if (*request).GetCapture() != nil || (*request).GetCommandId() != "" {
		t.Errorf("old node got capture %v / id %q", (*request).GetCapture(), (*request).GetCommandId())
	}
	if response.CommandID != row.CommandID {
		t.Errorf("answer commandId = %q, want %q", response.CommandID, row.CommandID)
	}
	if row.Status != db.CommandExited {
		t.Errorf("row status = %q, want exited", row.Status)
	}
}

// TestCommandRecordFeatureLookupFails: an unreadable feature list is an
// uncaptured command, not a failed one.
func TestCommandRecordFeatureLookupFails(t *testing.T) {
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	records.featureErr = errors.New("db: connection refused")
	client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
	commandTestDecodeResponse(t, recorder)
	if row := records.only(t); row.Captured || !row.OutputTruncated {
		t.Errorf("row captured %v truncated %v, want false true", row.Captured, row.OutputTruncated)
	}
	if (*request).GetCapture() != nil {
		t.Errorf("capture sent although the feature could not be read")
	}
}

// TestCommandRecordMonitoringOff: no row, no capture, no id in the answer.
func TestCommandRecordMonitoringOff(t *testing.T) {
	for _, body := range []string{commandRecordsSyncBody, commandRecordsStreamBody} {
		records := newCommandTestRecords().withOutputNode(commandTestNodeID)
		records.monitoring = false
		client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
			commandTestStarted(), commandTestStdout("x"), commandTestExit(new(int32(0)), "", false, false),
		}, nil)
		recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
			commandTestOwner, commandTestSandboxID, body)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d\n%s", recorder.Code, recorder.Body.Bytes())
		}
		if strings.Contains(recorder.Body.String(), "commandId") {
			t.Errorf("answer names a command id with monitoring off: %s", recorder.Body.Bytes())
		}
		if rows := records.snapshot(); len(rows) != 0 {
			t.Errorf("monitoring off stored %d rows: %+v", len(rows), rows)
		}
		if (*request).GetCapture() != nil || (*request).GetCommandId() != "" {
			t.Errorf("monitoring off sent capture %v / id %q", (*request).GetCapture(), (*request).GetCommandId())
		}
		if len(records.writeCtxErrs) != 0 {
			t.Errorf("monitoring off wrote %d observations", len(records.writeCtxErrs))
		}
	}
}

// TestCommandRecordExitStatuses: the row's status is cmdlog.APIStatus of the
// node's exit and nothing else.
func TestCommandRecordExitStatuses(t *testing.T) {
	tests := []struct {
		name     string
		exit     *nodev1.ExecEvent
		want     db.CommandStatus
		wantCode *int32
		signal   string
	}{
		{"zero", commandTestExit(new(int32(0)), "", false, false), db.CommandExited, new(int32(0)), ""},
		{"nonzero", commandTestExit(new(int32(7)), "", false, false), db.CommandExited, new(int32(7)), ""},
		{"timeout", commandTestExit(nil, "", true, false), db.CommandTimedOut, nil, ""},
		{"signal", commandTestExit(nil, "SIGKILL", false, false), db.CommandKilled, nil, "SIGKILL"},
	}
	for _, mode := range []struct{ name, body string }{{"sync", commandRecordsSyncBody}, {"stream", commandRecordsStreamBody}} {
		for _, tt := range tests {
			t.Run(mode.name+"/"+tt.name, func(t *testing.T) {
				records := newCommandTestRecords().withOutputNode(commandTestNodeID)
				client, _, _ := commandTestStaticClient([]*nodev1.ExecEvent{commandTestStarted(), tt.exit}, nil)
				recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
					commandTestOwner, commandTestSandboxID, mode.body)
				if recorder.Code != http.StatusOK {
					t.Fatalf("status = %d\n%s", recorder.Code, recorder.Body.Bytes())
				}
				row := records.only(t)
				if row.Status != tt.want {
					t.Errorf("status = %q, want %q", row.Status, tt.want)
				}
				if (row.ExitCode == nil) != (tt.wantCode == nil) || (row.ExitCode != nil && *row.ExitCode != *tt.wantCode) {
					t.Errorf("exit code = %v, want %v", row.ExitCode, tt.wantCode)
				}
				if (row.Signal != nil && *row.Signal != tt.signal) || (row.Signal == nil && tt.signal != "") {
					t.Errorf("signal = %v, want %q", row.Signal, tt.signal)
				}
				if row.FinishedAt == nil {
					t.Error("finishedAt is nil on a final row")
				}
			})
		}
	}
}

// TestCommandRecordStream: the started frame names the command, and the row is
// final before the exit frame has gone out.
func TestCommandRecordStream(t *testing.T) {
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	client, request, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("héllo"), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsStreamBody)
	commandTestValidateNDJSON(t, recorder)
	frames := commandTestFrames(t, recorder)
	row := records.only(t)

	if len(frames) == 0 || frames[0].Type != api.CommandFrameStarted || frames[0].CommandID != row.CommandID {
		t.Fatalf("first frame = %+v, want started with command id %q", frames, row.CommandID)
	}
	if row.Mode != db.CommandModeStream || row.Status != db.CommandExited || row.StdoutBytes != int64(len("héllo")) {
		t.Errorf("row = mode %q status %q stdout %d", row.Mode, row.Status, row.StdoutBytes)
	}
	if c := (*request).GetCapture(); !c.GetEnabled() || c.GetMaxStreamBytes() != 0 {
		t.Errorf("stream capture = %v, want enabled and uncapped", c)
	}
}

// TestCommandRecordCollectorFirst: the collector may write the end before or
// after the API; the first final status stays.
func TestCommandRecordCollectorFirst(t *testing.T) {
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	exitWrites := 0
	records.onFinalize = func() {
		// The collector gets in just before the API's second write (the exit).
		exitWrites++
		if exitWrites != 2 {
			return
		}
		records.mu.Lock()
		row := records.rows[0]
		row.Status = db.CommandLost
		records.mu.Unlock()
	}
	client, _, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestStdout("abc"), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
	response := commandTestDecodeResponse(t, recorder)
	if response.ExitCode == nil || *response.ExitCode != 0 {
		t.Errorf("answer exit = %v, want the node's 0 whatever the collector wrote", response.ExitCode)
	}
	row := records.only(t)
	if row.Status != db.CommandLost {
		t.Errorf("status = %q, want the collector's lost to stay", row.Status)
	}
	if row.StdoutBytes != 3 {
		t.Errorf("stdout bytes = %d, want the API's count merged in", row.StdoutBytes)
	}
}

// TestCommandRecordClientGone: the client leaves before the exit. A command
// without a journal is recorded killed, by a write that outlives the request.
// A captured one is left to the collector.
func TestCommandRecordClientGone(t *testing.T) {
	for _, tt := range []struct {
		name     string
		captured bool
		body     string
		want     db.CommandStatus
	}{
		{"sync uncaptured", false, commandRecordsSyncBody, db.CommandKilled},
		{"stream uncaptured", false, commandRecordsStreamBody, db.CommandKilled},
		{"sync captured", true, commandRecordsSyncBody, db.CommandRunning},
		{"stream captured", true, commandRecordsStreamBody, db.CommandRunning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			records := newCommandTestRecords()
			if tt.captured {
				records.withOutputNode(commandTestNodeID)
			}
			client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
				return &commandTestStream{
					ctx:        ctx,
					events:     []*nodev1.ExecEvent{commandTestStarted(), commandTestStdout("partial")},
					blockAfter: true,
				}, nil
			}}
			handler := commandRecordsHandler(t, records, client)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				done <- processTestServeStartWithContext(t, handler, ctx, commandTestOwner, commandTestSandboxID, tt.body)
			}()
			deadline := time.After(5 * time.Second)
			for {
				rows := records.snapshot()
				if len(rows) == 1 && rows[0].Status == db.CommandRunning {
					break
				}
				select {
				case <-deadline:
					t.Fatal("the row never reached running")
				case <-time.After(5 * time.Millisecond):
				}
			}
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not return after the client left")
			}
			row := records.only(t)
			if row.Status != tt.want {
				t.Errorf("status = %q, want %q", row.Status, tt.want)
			}
			if tt.want == db.CommandKilled {
				if !row.OutputTruncated || row.ExitCode != nil {
					t.Errorf("killed row truncated %v exit %v, want true nil", row.OutputTruncated, row.ExitCode)
				}
				if row.StdoutBytes != int64(len("partial")) {
					t.Errorf("stdout bytes = %d, want what was seen", row.StdoutBytes)
				}
			}
			for i, err := range records.writeCtxErrs {
				if err != nil {
					t.Errorf("write %d ran under a cancelled context: %v", i, err)
				}
			}
		})
	}
}

// TestCommandRecordStartFailures: only a definite refusal is a failed row.
func TestCommandRecordStartFailures(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
		want db.CommandStatus
	}{
		{"not found", status.Error(codes.NotFound, "no vm"), db.CommandFailed},
		{"precondition", status.Error(codes.FailedPrecondition, "not ready"), db.CommandFailed},
		{"capacity", status.Error(codes.ResourceExhausted, "full"), db.CommandFailed},
		{"link lost", status.Error(codes.Unavailable, "link"), db.CommandStarting},
		{"unknown", errors.New("boom"), db.CommandStarting},
	} {
		for _, mode := range []struct{ name, body string }{{"sync", commandRecordsSyncBody}, {"stream", commandRecordsStreamBody}} {
			t.Run(mode.name+"/"+tt.name, func(t *testing.T) {
				for _, atExec := range []bool{true, false} {
					records := newCommandTestRecords().withOutputNode(commandTestNodeID)
					client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
						if atExec {
							return nil, tt.err
						}
						return &commandTestStream{ctx: ctx, finalErr: tt.err}, nil
					}}
					commandTestServe(t, commandRecordsHandler(t, records, client),
						commandTestOwner, commandTestSandboxID, mode.body)
					if row := records.only(t); row.Status != tt.want {
						t.Errorf("atExec=%v: status = %q, want %q", atExec, row.Status, tt.want)
					}
				}
			})
		}
	}
}

// TestCommandRecordStoreFailures: a store that cannot record stops the command
// before the node is called.
func TestCommandRecordStoreFailures(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*commandTestRecords)
		status int
		code   string
	}{
		{"insert fails", func(r *commandTestRecords) { r.startErr = errors.New("db: down") }, 500, apierr.CodeInternal},
		{"state refused", func(r *commandTestRecords) { r.startErr = db.ErrInvalidState }, 409, apierr.CodeSandboxNotReady},
		{"sandbox gone", func(r *commandTestRecords) { r.startErr = db.ErrNotFound }, 404, apierr.CodeNotFound},
		{"monitoring unreadable", func(r *commandTestRecords) { r.monitoringErr = errors.New("db: down") }, 500, apierr.CodeInternal},
		{"monitoring not found", func(r *commandTestRecords) { r.monitoringErr = db.ErrNotFound }, 404, apierr.CodeNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			records := newCommandTestRecords()
			tt.mutate(records)
			client, _, calls := commandTestStaticClient(nil, nil)
			recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
				commandTestOwner, commandTestSandboxID, commandRecordsSyncBody)
			envelope := commandTestDecodeError(t, recorder)
			if recorder.Code != tt.status || envelope.Code != tt.code {
				t.Errorf("answer = %d %q, want %d %q", recorder.Code, envelope.Code, tt.status, tt.code)
			}
			if *calls != 0 {
				t.Errorf("node called %d times although the row could not be written", *calls)
			}
		})
	}
}

// TestCommandRecordNoSecretsInLogs: a store error that carries text, and the
// command's own text, stay out of the logs.
func TestCommandRecordNoSecretsInLogs(t *testing.T) {
	const planted = "PLANTED-SECRET-7f3a"
	records := newCommandTestRecords().withOutputNode(commandTestNodeID)
	records.finalizeErr = errors.New("db: password=" + planted)
	logOpt, logs := commandRecordsLogCapture()
	client, _, _ := commandTestStaticClient([]*nodev1.ExecEvent{
		commandTestStarted(), commandTestExit(new(int32(0)), "", false, false),
	}, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client, logOpt),
		commandTestOwner, commandTestSandboxID, `{"command":"echo `+planted+`"}`)
	commandTestDecodeResponse(t, recorder)
	if text := logs(); strings.Contains(text, planted) {
		t.Errorf("logs hold the planted value:\n%s", text)
	} else if !strings.Contains(text, "command record write failed") {
		t.Errorf("a failed record write is not logged:\n%s", text)
	}
}

// TestCommandRecordNeedsRecords: the constructor refuses a handler that would
// silently record nothing.
func TestCommandRecordNeedsRecords(t *testing.T) {
	_, err := api.NewCommandsHandler(api.CommandsOptions{
		Lookup:  commandTestWithReadyLookup(commandTestNodeID),
		Clients: commandTestFactory(&commandTestClient{}),
	})
	if err == nil {
		t.Fatal("NewCommandsHandler accepted nil Records")
	}
}

// TestCommandRecordOwnerMustBeAccount: a sync command needs an account id for
// its row.
func TestCommandRecordOwnerMustBeAccount(t *testing.T) {
	records := newCommandTestRecords()
	client, _, calls := commandTestStaticClient(nil, nil)
	recorder := commandTestServe(t, commandRecordsHandler(t, records, client),
		"not-a-uuid", commandTestSandboxID, commandRecordsSyncBody)
	if recorder.Code != http.StatusUnauthorized || *calls != 0 {
		t.Errorf("status %d, node calls %d, want 401 and none", recorder.Code, *calls)
	}
}

// --- detached ---------------------------------------------------------------

// detachedRecordsHandler builds the start handler over command records.
func detachedRecordsHandler(t *testing.T, store api.CommandStore, records api.CommandRecords, client nodev1.NodeClient) http.Handler {
	t.Helper()
	return processTestStartHandler(t, store, client, commandTestWithRecords(records))
}

func TestDetachedRecordCapture(t *testing.T) {
	store := newProcessTestStore()
	records := newCommandTestRecords().withOutputNode(processTestNodeID)
	client := &processTestClient{start: func(_ context.Context, r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
		return processTestRunningProcess(r.ProcessId, r.Command), nil
	}}
	recorder := processTestServeStart(t, detachedRecordsHandler(t, store, records, client),
		processTestOwner, processTestSandboxID, `{"command":"sleep 100","detached":true}`)
	response := processTestDecodeStarted(t, recorder)

	if !store.lastAllocate.Captured || store.lastAllocate.Command != "sleep 100" {
		t.Errorf("allocation = %+v, want captured with the command", store.lastAllocate)
	}
	request := client.startReqs[0]
	if request.GetCommandId() != response.CommandID || response.CommandID == "" {
		t.Errorf("StartProcess command_id = %q, answer %q", request.GetCommandId(), response.CommandID)
	}
	if c := request.GetCapture(); !c.GetEnabled() || c.GetMaxStreamBytes() != 0 {
		t.Errorf("capture = %v, want enabled and uncapped", c)
	}
}

// TestDetachedRecordRetryKeepsIDs: the one retry sends the same process id and
// the same command id, with the same capture.
func TestDetachedRecordRetryKeepsIDs(t *testing.T) {
	store := newProcessTestStore()
	records := newCommandTestRecords().withOutputNode(processTestNodeID)
	calls := 0
	client := &processTestClient{start: func(_ context.Context, r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
		calls++
		if calls == 1 {
			return nil, status.Error(codes.Unavailable, "link")
		}
		return processTestRunningProcess(r.ProcessId, r.Command), nil
	}}
	recorder := processTestServeStart(t, detachedRecordsHandler(t, store, records, client),
		processTestOwner, processTestSandboxID, `{"command":"true","detached":true}`)
	response := processTestDecodeStarted(t, recorder)
	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.startReqs) != 2 {
		t.Fatalf("StartProcess calls = %d, want 2", len(client.startReqs))
	}
	first, second := client.startReqs[0], client.startReqs[1]
	if first.ProcessId != second.ProcessId || first.CommandId != second.CommandId ||
		first.CommandId != response.CommandID || first.CommandId == "" ||
		!second.GetCapture().GetEnabled() {
		t.Errorf("retry changed ids or capture: %+v then %+v (answer %q)", first, second, response.CommandID)
	}
}

func TestDetachedRecordOldNodeAndMonitoringOff(t *testing.T) {
	tests := []struct {
		name       string
		monitoring bool
		feature    bool
		wantText   string
		wantCap    bool
	}{
		{"old node", true, false, "sleep 1", false},
		{"monitoring off", false, true, "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newProcessTestStore()
			records := newCommandTestRecords()
			records.monitoring = tt.monitoring
			if tt.feature {
				records.withOutputNode(processTestNodeID)
			}
			client := &processTestClient{start: func(_ context.Context, r *nodev1.StartProcessRequest) (*nodev1.Process, error) {
				return processTestRunningProcess(r.ProcessId, r.Command), nil
			}}
			recorder := processTestServeStart(t, detachedRecordsHandler(t, store, records, client),
				processTestOwner, processTestSandboxID, `{"command":"sleep 1","detached":true}`)
			response := processTestDecodeStarted(t, recorder)
			if store.lastAllocate.Captured || store.lastAllocate.Command != tt.wantText {
				t.Errorf("allocation = captured %v command %q, want false %q",
					store.lastAllocate.Captured, store.lastAllocate.Command, tt.wantText)
			}
			request := client.startReqs[0]
			if request.GetCapture() != nil || request.GetCommandId() != "" {
				t.Errorf("start carried capture %v / id %q", request.GetCapture(), request.GetCommandId())
			}
			// The caller still gets the full command text back.
			if response.Command != "sleep 1" {
				t.Errorf("answer command = %q, want the request's", response.Command)
			}
		})
	}
}

// TestDetachedRecordStopHidesRecordWithoutMonitoring: stopCommand answers the
// record, or null when the sandbox keeps no history.
func TestDetachedRecordStopHidesRecordWithoutMonitoring(t *testing.T) {
	for _, tt := range []struct {
		name       string
		monitoring bool
		wantNull   bool
	}{{"monitoring on", true, false}, {"monitoring off", false, true}} {
		t.Run(tt.name, func(t *testing.T) {
			store := newProcessTestStore()
			code := int32(0)
			now := time.Now().UTC()
			store.seed(db.CommandRecord{
				CommandID: "cmd_stoptest01", OwnerID: uuid.MustParse(processTestOwner),
				SandboxID: processTestSandboxID, ProcessID: 1, Mode: db.CommandModeDetached,
				Command: "true", Status: db.CommandExited, ExitCode: &code,
				StartedAt: now, FinishedAt: &now,
			})
			records := newCommandTestRecords()
			records.monitoring = tt.monitoring
			handler := processAttachTestStopHandler(t, store, &processTestClient{}, commandTestWithRecords(records))
			mux := http.NewServeMux()
			mux.Handle("DELETE "+api.ProcessStatusPath, handler)
			request := httptest.NewRequest(http.MethodDelete,
				"/api/v1/sandboxes/"+processTestSandboxID+"/commands/1", nil)
			request = request.WithContext(auth.WithIdentity(request.Context(),
				auth.Identity{Owner: processTestOwner, KeyID: "key_test"}))
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, request)
			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d\n%s", recorder.Code, recorder.Body.Bytes())
			}
			var body struct {
				Command jsontext.Value `json:"command"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if isNull := string(body.Command) == "null"; isNull != tt.wantNull {
				t.Errorf("command = %s, want null=%v", body.Command, tt.wantNull)
			}
			processTestValidate(t, "stopCommand", recorder)
		})
	}
}
