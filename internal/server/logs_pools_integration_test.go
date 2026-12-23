package server

// Store handles of the logs role, and the missing-collector warning through
// real roles. Needs BBRAFT_TEST_DATABASE_URL (newRunEnv skips without it).

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// logsWithPoolMax adds pool_max_conns to a connection string of either form.
func logsWithPoolMax(t *testing.T, dsn string, n string) string {
	t.Helper()
	if strings.Contains(dsn, "://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("connection string is not a URL")
		}
		values := u.Query()
		values.Set("pool_max_conns", n)
		u.RawQuery = values.Encode()
		return u.String()
	}
	return dsn + " pool_max_conns=" + n
}

// TestLogsLeaseHandleSurvivesAFullMainPool: with every connection of the main
// pool taken (as a burst of appends takes them), the lease calls, which go to
// their own handle, still succeed; on the main handle they would wait.
func TestLogsLeaseHandleSurvivesAFullMainPool(t *testing.T) {
	env := newRunEnv(t)
	secrets, err := db.NewSecrets(env.master[:])
	if err != nil {
		t.Fatal(err)
	}
	if err := env.store.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: "node-lease", CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 4, MemoryMiB: 4096}, DiskFreeGiB: 100, SeenAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	// The URL's pool_max_conns wins over the role's default of 32.
	main, err := db.OpenSized(t.Context(), logsWithPoolMax(t, env.dsn, "3"), secrets, logsMainConns)
	if err != nil {
		t.Fatal("main store open failed")
	}
	t.Cleanup(main.Close)
	if got := main.Pool().Config().MaxConns; got != 3 {
		t.Fatalf("main pool max = %d, want the URL's 3", got)
	}
	leases, err := db.OpenSized(t.Context(), env.dsn, secrets, 0)
	if err != nil {
		t.Fatal("lease store open failed")
	}
	t.Cleanup(leases.Close)
	store := leaseStore{Store: main, leases: leases}

	// Take every connection of the main pool.
	for range 3 {
		conn, err := main.Pool().Acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(conn.Release)
	}

	// On the main handle a renewal has no connection to run on.
	short, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	_, err = main.AcquireCollector(short, "node-lease", "holder", 30*time.Second)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a lease call on the full main pool = %v, want it to wait until the deadline", err)
	}

	// Through the lease handle all three calls work at once.
	ctx, cancelCtx := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelCtx()
	lease, err := store.AcquireCollector(ctx, "node-lease", "holder", 30*time.Second)
	if err != nil {
		t.Fatalf("AcquireCollector with the main pool full: %v", err)
	}
	if _, err := store.RenewCollector(ctx, "node-lease", lease.Token, 30*time.Second); err != nil {
		t.Fatalf("RenewCollector with the main pool full: %v", err)
	}
	if err := store.ReleaseCollector(ctx, "node-lease", lease.Token); err != nil {
		t.Fatalf("ReleaseCollector with the main pool full: %v", err)
	}
}

// TestRolePoolSizes: the logs role's main handle gets 32 connections, its lease
// handle 4, every other handle pgxpool's default, and pool_max_conns in the URL wins for all.
func TestRolePoolSizes(t *testing.T) {
	env := newRunEnv(t)
	open := func(dsn string, role config.Role) int32 {
		t.Helper()
		cfg := &config.Config{Database: config.Database{URL: dsn}, Secrets: config.Secrets{MasterKey: env.master}}
		store, err := Options{}.storeOpener(cfg)(t.Context(), role)
		if err != nil {
			t.Fatalf("open %s: %v", role, err)
		}
		t.Cleanup(store.Close)
		return store.Pool().Config().MaxConns
	}
	standard := int32(max(4, runtime.NumCPU()))
	for _, tt := range []struct {
		name string
		dsn  string
		role config.Role
		want int32
	}{
		{"logs", env.dsn, config.RoleLogs, 32},
		{"logs leases", env.dsn, roleLogsLeases, 4},
		{"api", env.dsn, config.RoleAPI, standard},
		{"logs with pool_max_conns", logsWithPoolMax(t, env.dsn, "6"), config.RoleLogs, 6},
		{"logs leases with pool_max_conns", logsWithPoolMax(t, env.dsn, "5"), roleLogsLeases, 5},
	} {
		if got := open(tt.dsn, tt.role); got != tt.want {
			t.Errorf("%s: pool max = %d, want %d", tt.name, got, tt.want)
		}
	}

	// The event streams' handle: 8 connections, closed after a minute idle;
	// every other handle keeps pgxpool's idle default.
	idle := func(role config.Role) time.Duration {
		t.Helper()
		cfg := &config.Config{Database: config.Database{URL: env.dsn}, Secrets: config.Secrets{MasterKey: env.master}}
		store, err := Options{}.storeOpener(cfg)(t.Context(), role)
		if err != nil {
			t.Fatalf("open %s: %v", role, err)
		}
		t.Cleanup(store.Close)
		return store.Pool().Config().MaxConnIdleTime
	}
	if got := open(env.dsn, roleAgentStream); got != agents.StreamHubConns {
		t.Errorf("agent stream: pool max = %d, want %d", got, agents.StreamHubConns)
	}
	if got := idle(roleAgentStream); got != time.Minute {
		t.Errorf("agent stream: idle = %s, want 1m", got)
	}
	if got := idle(config.RoleAPI); got != 30*time.Minute {
		t.Errorf("api: idle = %s, want pgxpool's 30m", got)
	}
}

// TestCollectorWarningEndToEnd: a node with command_output and no logs role
// anywhere gets a log line from the lifecycle role and a warning in the api
// role's /healthz (still 200, no node id); once a logs role runs, both clear.
func TestCollectorWarningEndToEnd(t *testing.T) {
	env := newRunEnv(t)
	logsRoleConfig(env)
	fast := func(o *Options) {
		o.CollectorWarning = CollectorWarningTiming{
			GapAge: 200 * time.Millisecond, Hold: 300 * time.Millisecond,
			LifecycleEvery: 50 * time.Millisecond, HealthEvery: 50 * time.Millisecond,
		}
	}
	env.startRoles(config.Roles{config.RoleNodeHub: true}, nil, fast)
	env.startRoles(config.Roles{config.RoleLifecycle: true}, nil, fast)
	env.startRoles(config.Roles{config.RoleAPI: true}, nil, fast)
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()

	health := func() (int, string) {
		t.Helper()
		resp, err := env.client.Get(env.apiBase + HealthPath)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	env.waitFor(15*time.Second, "the health warning", func() bool {
		code, body := health()
		return code == http.StatusOK && strings.Contains(body, "warning:")
	})
	if _, body := health(); strings.Contains(body, runTestNodeID) {
		t.Fatalf("/healthz names the node: %q", body)
	}
	env.waitFor(15*time.Second, "the lifecycle line", func() bool {
		return strings.Contains(env.logs.String(), "no collector follows the node")
	})
	if !strings.Contains(env.logs.String(), "node_id="+runTestNodeID) {
		t.Errorf("the lifecycle line does not name the node:\n%s", env.logs.String())
	}

	// The logs role takes the node's lease: the warning clears.
	env.startRoles(config.Roles{config.RoleLogs: true}, nil, fast)
	env.waitFor(30*time.Second, "the health warning to clear", func() bool {
		code, body := health()
		return code == http.StatusOK && body == "ok\n"
	})
	env.waitFor(15*time.Second, "the clearing line", func() bool {
		return strings.Contains(env.logs.String(), "a collector follows the node again")
	})
}
