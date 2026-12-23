package api_test

// The working directory of a command is bounded: the API refuses a cwd over
// 4096 bytes (or one that cannot be stored) before a row is written or a node
// is called, for every mode, and a cwd a node reports is untrusted.

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// cwdTestClient is a node that runs every command to a clean exit and starts
// every process; it counts the calls.
type cwdTestClient struct {
	nodev1.NodeClient
	execs, starts atomic.Int32
	// cwd is what StartProcess reports as the working directory; logPath and
	// errLogPath replace the log paths when set.
	cwd, logPath, errLogPath string
}

func (c *cwdTestClient) Exec(ctx context.Context, _ *nodev1.ExecRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	c.execs.Add(1)
	events := []*nodev1.ExecEvent{commandTestStarted(), commandTestExit(new(int32(0)), "", false, false)}
	return &commandTestStream{ctx: ctx, events: events}, nil
}

func (c *cwdTestClient) StartProcess(_ context.Context, request *nodev1.StartProcessRequest, _ ...grpc.CallOption) (*nodev1.Process, error) {
	c.starts.Add(1)
	process := processTestRunningProcess(request.ProcessId, request.Command)
	process.Cwd = c.cwd
	if c.logPath != "" {
		process.LogPath, process.ErrLogPath = c.logPath, c.errLogPath
	}
	return process, nil
}

type cwdTestEnv struct {
	handler http.Handler
	node    *cwdTestClient
	records *commandTestRecords
	store   *processTestStore
}

func newCwdTestEnv(t *testing.T) *cwdTestEnv {
	t.Helper()
	env := &cwdTestEnv{
		node:    &cwdTestClient{cwd: "/home/user"},
		records: newCommandTestRecords(),
		store:   newProcessTestStore(),
	}
	env.handler = commandTestHandler(t, commandTestWithReadyLookup(commandTestNodeID), commandTestFactory(env.node),
		commandTestWithRecords(env.records), func(o *api.CommandsOptions) { o.Store = env.store })
	return env
}

// serve sends one command of the mode with the cwd given as JSON text.
func (e *cwdTestEnv) serve(t *testing.T, mode, cwdJSON string) (status int, code string) {
	t.Helper()
	body := `{"command":"true","cwd":` + cwdJSON + `,"timeoutSeconds":5`
	switch mode {
	case "stream":
		body += `,"stream":true`
	case "detached":
		body += `,"detached":true`
	}
	recorder := commandTestServe(t, e.handler, commandTestOwner, commandTestSandboxID, body+`}`)
	if recorder.Code != http.StatusOK {
		code = commandTestDecodeError(t, recorder).Code
	}
	return recorder.Code, code
}

// TestCommandCwdBound: exactly 4096 bytes is accepted, one more is 400 with the
// code a bad request body has, and nothing is written or called for it.
func TestCommandCwdBound(t *testing.T) {
	const limit = 4096
	long := func(n int) string { return `"/` + strings.Repeat("d", n-1) + `"` }
	// Bytes count, not characters: 2048 two-byte characters are 4096 bytes.
	wide := func(runes int) string { return `"` + strings.Repeat("é", runes) + `"` }
	cases := []struct {
		name    string
		cwd     string
		allowed bool
	}{
		{"at the limit", long(limit), true},
		{"one byte over", long(limit + 1), false},
		{"far over", long(1 << 20), false},
		{"at the limit in two-byte characters", wide(limit / 2), true},
		{"over in two-byte characters", wide(limit/2 + 1), false},
		{"NUL", `"/tmp/a\u0000b"`, false},
		{"relative short", `"src"`, true},
	}
	for _, mode := range []string{"sync", "stream", "detached"} {
		for _, tc := range cases {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				env := newCwdTestEnv(t)
				status, code := env.serve(t, mode, tc.cwd)
				rows := len(env.records.snapshot())
				allocated, _, _ := env.store.callCounts()
				calls := int(env.node.execs.Load() + env.node.starts.Load())
				if tc.allowed {
					if status != http.StatusOK {
						t.Fatalf("status %d (%s), want 200", status, code)
					}
					if calls != 1 {
						t.Errorf("node calls = %d, want 1", calls)
					}
					return
				}
				if status != http.StatusBadRequest || code != "invalid_json" {
					t.Errorf("status %d code %q, want 400 invalid_json", status, code)
				}
				if rows != 0 || allocated != 0 {
					t.Errorf("rows written = %d (records) + %d (allocations), want none", rows, allocated)
				}
				if calls != 0 {
					t.Errorf("node called %d times, want 0", calls)
				}
			})
		}
	}
}

// TestDetachedNodeCwdUntrusted: a cwd the node reports that is too long, not
// UTF-8 or holds a NUL is dropped, from the answer and from the observation; a
// valid one at the limit is kept.
func TestDetachedNodeCwdUntrusted(t *testing.T) {
	cases := []struct {
		name string
		cwd  string
		keep bool
	}{
		{"valid", "/home/user/work", true},
		{"at the limit", "/" + strings.Repeat("d", 4095), true},
		{"one byte over", "/" + strings.Repeat("d", 4096), false},
		{"megabyte", "/" + strings.Repeat("d", 1<<20), false},
		{"NUL", "/tmp/a\x00b", false},
		{"not UTF-8", "/tmp/\xff\xfe", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCwdTestEnv(t)
			env.node.cwd = tc.cwd
			recorder := commandTestServe(t, env.handler, commandTestOwner, commandTestSandboxID,
				`{"command":"true","detached":true}`)
			response := processTestDecodeStarted(t, recorder)
			obs, ok := env.store.lastObservation()
			if !ok {
				t.Fatal("the start was not observed")
			}
			var kept string
			if obs.Cwd != nil {
				kept = *obs.Cwd
			}
			switch {
			case tc.keep && (response.Cwd != tc.cwd || kept != tc.cwd):
				t.Errorf("valid cwd: answer %d bytes, observation %d bytes, want it kept", len(response.Cwd), len(kept))
			case !tc.keep && (response.Cwd != "" || obs.Cwd != nil):
				t.Errorf("hostile cwd: answer has %d bytes, observation has it: %t; want it dropped", len(response.Cwd), obs.Cwd != nil)
			}
			processTestValidate(t, "command", recorder)
		})
	}
}

// TestCommandStatusNodeCwdUntrusted: the status read drops a hostile cwd too.
func TestCommandStatusNodeCwdUntrusted(t *testing.T) {
	store := newProcessTestStore()
	store.seed(processTestRecord(1, db.CommandRunning))
	long := "/" + strings.Repeat("d", 1<<20)
	process := processTestRunningProcess(1, "true")
	process.Cwd = long
	process.StdoutSize, process.StderrSize = 0, 0
	client := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
	handler := processTestStatusHandler(t, store, client)
	recorder := processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "1", "")
	response := processTestDecodeStatus(t, recorder)
	if response.Cwd != nil && len(*response.Cwd) > 4096 {
		t.Errorf("status answers a cwd of %d bytes", len(*response.Cwd))
	}
}

// TestCommandStatusStoredCwd: the status answers the stored cwd when the node
// reports none that can be shown. It is what reads the cwd of a detached command
// whose sandbox keeps no history, so the row has it without the command text.
func TestCommandStatusStoredCwd(t *testing.T) {
	for _, tc := range []struct{ name, node, want string }{
		{"the node reports none", "", "/srv/app"},
		{"the node's cannot be shown", "/tmp/a\x00b", "/srv/app"},
		{"the node reports one", "/home/user/work", "/home/user/work"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := processTestRecord(1, db.CommandRunning)
			record.Command, record.Cwd = "", new("/srv/app")
			store := newProcessTestStore()
			store.seed(record)
			process := processTestRunningProcess(1, "true")
			process.Cwd = tc.node
			process.StdoutSize, process.StderrSize = 0, 0
			client := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
			handler := processTestStatusHandler(t, store, client)
			response := processTestDecodeStatus(t,
				processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "1", ""))
			if response.Cwd == nil || *response.Cwd != tc.want {
				t.Fatalf("cwd = %v, want %q", response.Cwd, tc.want)
			}
		})
	}
}

// TestDetachedNodeLogPathsUntrusted: the log paths a node reports are held to the
// rule of the cwd (valid UTF-8, no NUL, at most 4096 bytes): one that is not is
// dropped from the answer and the observation, and the start is not refused.
func TestDetachedNodeLogPathsUntrusted(t *testing.T) {
	cases := []struct {
		name string
		path string
		keep bool
	}{
		{"valid", "/home/user/.ascii/processes/1.log", true},
		{"at the limit", "/" + strings.Repeat("d", 4095), true},
		{"one byte over", "/" + strings.Repeat("d", 4096), false},
		{"megabyte", "/" + strings.Repeat("d", 1<<20), false},
		{"NUL", "/tmp/a\x00b", false},
		{"not UTF-8", "/tmp/\xff\xfe", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newCwdTestEnv(t)
			env.node.logPath, env.node.errLogPath = tc.path, tc.path
			recorder := commandTestServe(t, env.handler, commandTestOwner, commandTestSandboxID,
				`{"command":"true","detached":true}`)
			response := processTestDecodeStarted(t, recorder)
			obs, ok := env.store.lastObservation()
			if !ok {
				t.Fatal("the start was not observed")
			}
			if tc.keep && (response.LogPath != tc.path || response.ErrLogPath != tc.path || obs.LogPath != tc.path || obs.ErrLogPath != tc.path) {
				t.Errorf("valid path not kept: answer %d/%d bytes, observation %d/%d bytes",
					len(response.LogPath), len(response.ErrLogPath), len(obs.LogPath), len(obs.ErrLogPath))
			}
			if !tc.keep && (response.LogPath != "" || response.ErrLogPath != "" || obs.LogPath != "" || obs.ErrLogPath != "") {
				t.Errorf("hostile path not dropped: answer %d/%d bytes, observation %d/%d bytes",
					len(response.LogPath), len(response.ErrLogPath), len(obs.LogPath), len(obs.ErrLogPath))
			}
			processTestValidate(t, "command", recorder)
		})
	}
}

// TestCommandStatusNodeLogPathsUntrusted: the status read drops them too.
func TestCommandStatusNodeLogPathsUntrusted(t *testing.T) {
	store := newProcessTestStore()
	store.seed(processTestRecord(1, db.CommandRunning))
	long := "/" + strings.Repeat("d", 1<<20)
	process := processTestRunningProcess(1, "true")
	process.LogPath, process.ErrLogPath = long, "/tmp/a\x00b"
	process.StdoutSize, process.StderrSize = 0, 0
	client := processTestOutputClient(process, processTestStatusOutput(process, nil, nil, 0, 0))
	handler := processTestStatusHandler(t, store, client)
	recorder := processTestServeStatus(t, handler, processTestOwner, processTestSandboxID, "1", "")
	response := processTestDecodeStatus(t, recorder)
	if len(response.LogPath) > 4096 || strings.ContainsRune(response.ErrLogPath, 0) {
		t.Errorf("status answers log paths of %d bytes and %d bytes (NUL: %t)", len(response.LogPath), len(response.ErrLogPath), strings.ContainsRune(response.ErrLogPath, 0))
	}
}
