package server

// The logs role through real Run instances on nodefake, Postgres and an
// object store: the roles as separate processes would run them, and as one
// with -roles all, and an install without an object store. Needs
// BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it).

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
)

// startRoles runs one Run instance for roles with the given object store (nil:
// none) and options tweaked by tweak, and requires a clean shutdown.
func (e *runEnv) startRoles(roles config.Roles, objects objstore.Store, tweak func(*Options)) func() {
	cfg := *e.cfg
	cfg.Roles = roles
	options := e.options()
	options.ObjectStore = objects
	if tweak != nil {
		tweak(&options)
	}
	ctx, cancel := context.WithCancel(e.t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, options) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					e.t.Errorf("Run(%s) = %v", roles.String(), err)
				}
			case <-time.After(20 * time.Second):
				e.t.Errorf("Run(%s) did not stop", roles.String())
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

// logsRoleConfig gives the test config the logs settings Load would have set.
func logsRoleConfig(e *runEnv) {
	e.cfg.Logs = config.Logs{
		SpoolMaxMiB:           config.DefaultLogsSpoolMaxMiB,
		CommandRetentionDays:  config.DefaultLogsCommandRetentionDays,
		ProcessRetentionHours: config.DefaultLogsProcessRetentionHours,
	}
}

// logsRead reads one stream of a command's history to its end through the
// API. It returns what the API calls the data and whether it said done.
func (e *runEnv) logsRead(sandboxID, commandID, stream string) (string, bool) {
	e.t.Helper()
	var out strings.Builder
	var offset int64
	for range 50 {
		resp := e.do(http.MethodGet, "/api/v1/sandboxes/"+sandboxID+"/command-history/"+commandID+
			"/logs?stream="+stream+"&offset="+strconv.FormatInt(offset, 10), e.key, "", nil)
		if resp.status != http.StatusOK {
			e.t.Fatalf("logs %s %s = %d body = %s", commandID, stream, resp.status, resp.body)
		}
		var page struct {
			NextOffset int64  `json:"nextOffset"`
			Data       string `json:"data"`
			Done       bool   `json:"done"`
		}
		if err := json.Unmarshal(resp.body, &page); err != nil {
			e.t.Fatalf("logs body: %v", err)
		}
		out.WriteString(page.Data)
		if page.Done {
			return out.String(), true
		}
		if page.NextOffset == offset {
			return out.String(), false
		}
		offset = page.NextOffset
	}
	return out.String(), false
}

// logsWaitEqual waits until the API gives exactly want for the stream and says
// done: the collector has moved everything and the command ended.
func (e *runEnv) logsWaitEqual(sandboxID, commandID, stream, want string) {
	e.t.Helper()
	var got string
	var done bool
	e.waitFor(30*time.Second, "the "+stream+" of "+commandID+" to be complete", func() bool {
		got, done = e.logsRead(sandboxID, commandID, stream)
		return done
	})
	if got != want {
		e.t.Fatalf("%s of %s = %q, want %q", stream, commandID, got, want)
	}
}

// logsWaitJournalGone waits until the node no longer holds the command's
// journal: the server acknowledged its end.
func (e *runEnv) logsWaitJournalGone(sandboxID, commandID string) {
	e.t.Helper()
	e.waitFor(30*time.Second, "the node to drop the journal of "+commandID, func() bool {
		_, err := e.node.ReadCommandOutput(e.t.Context(), &nodev1.ReadCommandOutputRequest{
			SandboxId: sandboxID, CommandId: commandID, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT,
		})
		return status.Code(err) == codes.NotFound
	})
}

const (
	logsMarker  = "LOGSROLE-planted-output-7c1e"
	logsCommand = "printf '" + logsMarker + "-%s'"
)

// logsRunCommands runs a sync, a stream and a detached command in the sandbox
// and returns their command ids by kind, with what each wrote to stdout.
func (e *runEnv) logsRunCommands(sandboxID string) (ids, want map[string]string) {
	e.t.Helper()
	ids, want = map[string]string{}, map[string]string{}
	run := func(kind, body string) runResponse {
		resp := e.do(http.MethodPost, "/api/v1/sandboxes/"+sandboxID+"/commands", e.key, body, nil)
		if resp.status != http.StatusOK {
			e.t.Fatalf("%s command = %d body = %s", kind, resp.status, resp.body)
		}
		return resp
	}
	for kind, extra := range map[string]string{"sync": "", "stream": `,"stream":true`, "detached": `,"detached":true`} {
		text := strings.Replace(logsCommand, "%s", kind, 1)
		want[kind] = logsMarker + "-" + kind
		resp := run(kind, `{"command":`+logsQuote(text+"; printf 'err-"+kind+"' >&2")+extra+`}`)
		switch kind {
		case "stream":
			line, _, _ := bytes.Cut(resp.body, []byte("\n"))
			var frame api.CommandStreamFrame
			if err := json.Unmarshal(line, &frame); err != nil || frame.Type != api.CommandFrameStarted || frame.CommandID == "" {
				e.t.Fatalf("stream start frame = %s (%v)", line, err)
			}
			ids[kind] = frame.CommandID
		default:
			var got struct {
				CommandID string `json:"commandId"`
			}
			if err := json.Unmarshal(resp.body, &got); err != nil || got.CommandID == "" {
				e.t.Fatalf("%s response has no command id: %s", kind, resp.body)
			}
			ids[kind] = got.CommandID
		}
	}
	return ids, want
}

// logsQuote is s as a JSON string.
func logsQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// logsExpectCollected checks every command's output through the API and the
// node's journals gone, and that the logs of the roles hold none of it.
func (e *runEnv) logsExpectCollected(sandboxID string, ids, want map[string]string) {
	e.t.Helper()
	for kind, id := range ids {
		e.logsWaitEqual(sandboxID, id, "stdout", want[kind])
		e.logsWaitEqual(sandboxID, id, "stderr", "err-"+kind)
		e.logsWaitJournalGone(sandboxID, id)
		rec := e.do(http.MethodGet, "/api/v1/sandboxes/"+sandboxID+"/command-history/"+id, e.key, "", nil)
		if rec.status != http.StatusOK {
			e.t.Fatalf("record of %s = %d body = %s", kind, rec.status, rec.body)
		}
	}
	if got := e.logs.String(); strings.Contains(got, logsMarker) || strings.Contains(got, "printf") {
		e.t.Errorf("the roles' logs hold output or command text:\n%s", got)
	}
}

// TestLogsRoleEndToEnd: nodehub, lifecycle, api and logs as separate Run
// instances, then everything in one with -roles all, then split without an
// object store. A sync, a stream and a detached command each: the API's logs
// equal what the command wrote, and the node's journal is empty afterwards.
func TestLogsRoleEndToEnd(t *testing.T) {
	split := func(e *runEnv, objects objstore.Store) {
		e.startRoles(config.Roles{config.RoleNodeHub: true}, objects, nil)
		e.startRoles(config.Roles{config.RoleLifecycle: true}, objects, nil)
		e.startRoles(config.Roles{config.RoleAPI: true}, objects, nil)
		e.startRoles(config.Roles{config.RoleLogs: true}, objects, nil)
	}
	all := func(e *runEnv, objects objstore.Store) {
		roles, err := config.ParseRoles(config.RolesAll)
		if err != nil {
			t.Fatal(err)
		}
		delete(roles, config.RoleEdge) // no -edge.domain
		e.startRoles(roles, objects, nil)
	}
	tests := []struct {
		name    string
		start   func(*runEnv, objstore.Store)
		objects func() objstore.Store
	}{
		{"split roles with an object store", split, func() objstore.Store { return memstore.New() }},
		{"all roles with an object store", all, func() objstore.Store { return memstore.New() }},
		{"split roles without an object store", split, func() objstore.Store { return nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newRunEnv(t)
			logsRoleConfig(env)
			tt.start(env, tt.objects())
			env.startNode(0)
			env.waitNodeFresh()
			env.waitAPI()
			// The inventory stored the capability: from now on commands are captured.
			env.waitFor(10*time.Second, "the node's command_output feature", func() bool {
				node, err := env.store.Node(t.Context(), runTestNodeID)
				return err == nil && node.Has(db.FeatureCommandOutput)
			})
			id := env.createSandbox(`{"type":"small","ttlSeconds":600,"name":"logs-role"}`)
			env.waitReady(id)

			ids, want := env.logsRunCommands(id)
			env.logsExpectCollected(id, ids, want)
		})
	}
}

// TestOutputAlwaysEndsThroughTheGateway: the sweep asks a node the way the logs role
// does, through the gateway of the nodehub role. The command that never reached the
// node ends: its logs say done. The one whose output nobody has collected yet
// is left alone, however old it is, and arrives in full once the logs role
// runs. A node that is not connected is an error there, never "no journal".
func TestOutputAlwaysEndsThroughTheGateway(t *testing.T) {
	env := newRunEnv(t)
	logsRoleConfig(env)
	objects := memstore.New()
	env.startRoles(config.Roles{config.RoleNodeHub: true, config.RoleLifecycle: true, config.RoleAPI: true}, objects, nil)
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()
	env.waitFor(10*time.Second, "the node's command_output feature", func() bool {
		node, err := env.store.Node(t.Context(), runTestNodeID)
		return err == nil && node.Has(db.FeatureCommandOutput)
	})
	id := env.createSandbox(`{"type":"small","ttlSeconds":600,"name":"output-ends"}`)
	env.waitReady(id)
	ids, want := env.logsRunCommands(id)

	var owner uuid.UUID
	if err := env.store.Pool().QueryRow(t.Context(), `SELECT owner_id FROM sandboxes WHERE id = $1`, id).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	never, err := env.store.StartCommand(t.Context(), owner, db.StartCommandParams{
		SandboxID: id, Mode: db.CommandModeSync, Command: "never sent", Captured: true, NodeID: runTestNodeID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.Pool().Exec(t.Context(), `UPDATE command_records SET created_at = created_at - interval '30 hours',
		updated_at = updated_at - interval '30 hours', finished_at = finished_at - interval '30 hours'`); err != nil {
		t.Fatal(err)
	}

	factory := nodegateway.NewClientFactory(env.cfg.Node.GatewayDial, env.cfg.Node.GatewayToken, nil)
	dial := func(node string) (cmdlog.GiveUpNode, error) { return factory.Dial(node) }
	giveUp, err := cmdlog.NewGiveUp(cmdlog.GiveUpOptions{Store: env.store, FreshWithin: scheduler.DefaultFreshWithin, Dial: dial})
	if err != nil {
		t.Fatal(err)
	}
	for i, ended := range []int{1, 0} {
		if res, err := giveUp.Round(t.Context(), cmdlog.SweepParams{}); err != nil || res != (cmdlog.GiveUpResult{Ended: ended}) {
			t.Fatalf("round %d = %+v, %v, want %d ended", i, res, err, ended)
		}
	}
	for _, stream := range []string{"stdout", "stderr"} {
		if data, done := env.logsRead(id, never.CommandID, stream); data != "" || !done {
			t.Errorf("%s of the command that never ran: %q, done %t", stream, data, done)
		}
	}

	other, err := dial("node-that-is-not-connected")
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	_, err = other.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{
		SandboxId: id, CommandId: never.CommandID, Stream: nodev1.OutputStream_OUTPUT_STREAM_STDOUT, Offset: 1 << 62, Limit: 1,
	})
	if err == nil || status.Code(err) == codes.NotFound {
		t.Errorf("a node that is not connected answers %v", err)
	}

	env.startRoles(config.Roles{config.RoleLogs: true}, objects, nil)
	env.logsExpectCollected(id, ids, want)
}
