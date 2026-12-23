package server

// Detached commands of a sandbox whose disk is a copy, through the public API
// against PostgreSQL. The node is a nodefake that also keeps process records on
// the disk, as the guest does: the fake alone forgets them on a fork, which
// hides that a copy must not reuse its source's process ids.
//
// The tests skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// procidNode is a nodefake whose VMs find the process records of the disk they
// boot from. StartProcess returns such a record for its id, whatever the
// command, and starts nothing.
type procidNode struct {
	*nodefake.Node
	root string
}

// record is the file that holds the command text of one process.
func (n procidNode) record(sandboxID string, processID uint32) string {
	return filepath.Join(n.root, "vms", sandboxID, "home/user/.bbraft/processes", strconv.FormatUint(uint64(processID), 10))
}

// StartProcess implements nodev1.NodeServer.
func (n procidNode) StartProcess(ctx context.Context, req *nodev1.StartProcessRequest) (*nodev1.Process, error) {
	path := n.record(req.GetSandboxId(), req.GetProcessId())
	command, err := os.ReadFile(path)
	if err == nil {
		return &nodev1.Process{
			ProcessId: req.GetProcessId(), State: nodev1.ProcessState_PROCESS_STATE_LOST,
			Command: string(command), Cwd: "/home/user", StartedAtUnixMs: time.Now().Add(-time.Hour).UnixMilli(),
			LogPath: "/home/user/.bbraft/processes/source.log", ErrLogPath: "/home/user/.bbraft/processes/source.err.log",
		}, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, status.Errorf(codes.Internal, "read process record: %v", err)
	}
	p, err := n.Node.StartProcess(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, []byte(req.GetCommand()), 0o600); err != nil {
		return nil, status.Errorf(codes.Internal, "write process record: %v", err)
	}
	return p, nil
}

// procidStart runs the server with an object store and one procidNode.
func procidStart(t *testing.T) *runEnv {
	t.Helper()
	env := newRunEnv(t)
	store := memstore.New()
	env.p2snapStart(store)

	env.nodeRoot = t.TempDir()
	env.node = nodefake.New(runTestNodeID, env.nodeRoot)
	env.node.Store = store
	server := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(server, procidNode{Node: env.node, root: env.nodeRoot})
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{
			Addr: env.listeners.Node.Addr().String(), NodeID: runTestNodeID, Token: env.nodeToken,
			Log: testLogger(), MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		}, server)
	})
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	env.waitNodeFresh()
	env.waitAPI()
	return env
}

// procidWaitReady waits until key's sandbox is ready.
func (e *runEnv) procidWaitReady(key, id string) {
	e.t.Helper()
	e.waitFor(p2snapWait, "sandbox ready", func() bool {
		response := e.do(http.MethodGet, "/api/v1/sandboxes/"+id, key, "", nil)
		var got struct {
			Sandbox struct {
				State string `json:"state"`
			} `json:"sandbox"`
		}
		return response.status == http.StatusOK && json.Unmarshal(response.body, &got) == nil &&
			(got.Sandbox.State == "ready" || got.Sandbox.State == "idle")
	})
}

// procidRun starts command detached and waits for its output. Anything but a
// process of its own that ends with status 0 fails the test.
func (e *runEnv) procidRun(key, id, command string) (processID uint32, stdout string) {
	e.t.Helper()
	body, err := json.Marshal(map[string]any{"command": command, "detached": true})
	if err != nil {
		e.t.Fatal(err)
	}
	response := e.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/commands", key, string(body), nil)
	var started processRunStarted
	if response.status != http.StatusOK || json.Unmarshal(response.body, &started) != nil || started.ProcessID == 0 {
		e.t.Fatalf("start %q = %d %s", command, response.status, response.body)
	}
	var got processRunStatus
	e.waitFor(p2snapWait, "the command's end", func() bool {
		response = e.do(http.MethodGet, "/api/v1/sandboxes/"+id+"/commands/"+processIDString(started.ProcessID), key, "", nil)
		return response.status == http.StatusOK && json.Unmarshal(response.body, &got) == nil && !got.Running
	})
	if got.Status != "exited" || got.ExitCode == nil || *got.ExitCode != 0 {
		e.t.Fatalf("command %q as process %d ended %s", command, started.ProcessID, response.body)
	}
	return started.ProcessID, got.Stdout
}

// TestRunDetachedCommandsOfAFork: the first detached commands of a fork run,
// with the text of one the source ran and with another, under ids of their own.
func TestRunDetachedCommandsOfAFork(t *testing.T) {
	env := procidStart(t)
	source := env.createSandbox(`{"type":"small"}`)
	env.waitReady(source)
	for want := range uint32(2) {
		if id, _ := env.procidRun(env.key, source, "echo source"); id != want+1 {
			t.Fatalf("process id of the source = %d, want %d", id, want+1)
		}
	}

	began := time.Now().Unix()
	response := env.do(http.MethodPost, "/api/v1/sandboxes/"+source+"/fork", env.key, "", nil)
	var forked struct {
		ID string `json:"id"`
	}
	if response.status != http.StatusAccepted || json.Unmarshal(response.body, &forked) != nil || forked.ID == "" {
		t.Fatalf("fork = %d %s", response.status, response.body)
	}
	env.procidWaitReady(env.key, forked.ID)
	node := procidNode{Node: env.node, root: env.nodeRoot}
	for _, id := range []uint32{1, 2} {
		if _, err := os.Stat(node.record(forked.ID, id)); err != nil {
			t.Fatalf("the fork's disk lacks the source's process %d: %v", id, err)
		}
	}

	first, out := env.procidRun(env.key, forked.ID, "echo fork")
	if out != "fork\n" {
		t.Fatalf("output of the fork's command = %q", out)
	}
	// The database's clock and this one are the same machine's or close.
	if int64(first) < began-3600 {
		t.Fatalf("the fork's first process id = %d, want about the clock, %d", first, began)
	}
	second, out := env.procidRun(env.key, forked.ID, "echo source; echo again >> /dev/null")
	if second != first+1 || out != "source\n" {
		t.Fatalf("second command of the fork = process %d, %q; want %d", second, out, first+1)
	}
	if third, out := env.procidRun(env.key, forked.ID, "echo source"); third != first+2 || out != "source\n" {
		t.Fatalf("a command the source also ran = process %d, %q; want %d", third, out, first+2)
	}
	if id, _ := env.procidRun(env.key, source, "echo source"); id != 3 {
		t.Fatalf("the source's next process id = %d, want 3", id)
	}
}

// TestRunDetachedCommandsOfAShareCode: the same for a sandbox from another
// account's share code, and nothing the other account gets or the server logs
// tells how many commands the source ran.
func TestRunDetachedCommandsOfAShareCode(t *testing.T) {
	env := procidStart(t)
	source := env.createSandbox(`{"type":"small"}`)
	env.waitReady(source)
	env.procidRun(env.key, source, "echo source")

	response := env.do(http.MethodPost, "/api/v1/saved-snapshots", env.key, `{"sandboxId":"`+source+`","name":"shared"}`, nil)
	if response.status != http.StatusAccepted {
		t.Fatalf("save = %d %s", response.status, response.body)
	}
	env.waitFor(p2snapWait, "the saved snapshot", func() bool {
		response := env.do(http.MethodGet, "/api/v1/saved-snapshots/shared", env.key, "", nil)
		return response.status == http.StatusOK && strings.Contains(string(response.body), `"ready"`)
	})
	tag, err := env.store.Pool().Exec(t.Context(),
		`UPDATE command_process_counters SET last_process_id = 98765432 WHERE sandbox_id = $1`, source)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("set the source's counter: %v", err)
	}
	owner, err := env.store.EnsureAccount(t.Context(), env.owner)
	if err != nil {
		t.Fatal(err)
	}
	_, code, err := env.store.CreateSnapshotShare(t.Context(), owner.ID, "shared")
	if err != nil {
		t.Fatalf("share: %v", err)
	}

	body, err := json.Marshal(map[string]any{"from": code})
	if err != nil {
		t.Fatal(err)
	}
	response = env.do(http.MethodPost, "/api/v1/sandboxes", env.otherKey, string(body), nil)
	var created struct {
		Sandbox struct {
			ID string `json:"id"`
		} `json:"sandbox"`
	}
	if response.status != http.StatusAccepted || json.Unmarshal(response.body, &created) != nil || created.Sandbox.ID == "" {
		t.Fatalf("create from the share = %d", response.status)
	}
	id := created.Sandbox.ID
	env.procidWaitReady(env.otherKey, id)

	response = env.do(http.MethodPost, "/api/v1/sandboxes/"+id+"/commands", env.otherKey, `{"command":"echo copy","detached":true}`, nil)
	if response.status != http.StatusOK {
		t.Fatalf("first command = %d %s", response.status, response.body)
	}
	if _, out := env.procidRun(env.otherKey, id, "echo copy"); out != "copy\n" {
		t.Fatalf("output of the copy's command = %q", out)
	}
	for name, text := range map[string]string{"answer": string(response.body), "log": env.logs.String()} {
		if strings.Contains(text, "98765432") {
			t.Errorf("the %s tells the source's last process id", name)
		}
	}
	if strings.Contains(string(response.body), source) {
		t.Error("the answer names the source")
	}
}
