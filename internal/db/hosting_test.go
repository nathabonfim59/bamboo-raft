package db_test

// Hosted-port persistence against PostgreSQL. These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// hostingHash stands in for the hash of the token at epoch.
func hostingHash(epoch uint) []byte {
	sum := sha256.Sum256([]byte("token-" + strconv.FormatUint(uint64(epoch), 10)))
	return sum[:]
}

// hostingSpec is a protected port.
func hostingSpec(port int) db.HostedPortSpec {
	return db.HostedPortSpec{Port: port, TokenSHA256: hostingHash}
}

// hostingSubdomain is a fresh valid subdomain. NOTIFY is database-wide, so
// tests that listen need names no parallel test uses.
func hostingSubdomain() string {
	return "host-" + strings.TrimPrefix(ids.Sandbox(), "bx_") + "-x"
}

// hostingSandbox creates a sandbox that has a subdomain.
func hostingSandbox(t *testing.T, s *db.Store) (db.Sandbox, string) {
	t.Helper()
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	created := create(t, s, db.CreateSandboxParams{}).Sandbox
	name := hostingSubdomain()
	patched, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{
		Owner: created.OwnerID, SandboxID: created.ID, Subdomain: &name,
	})
	if err != nil {
		t.Fatalf("set subdomain: %v", err)
	}
	return patched, name
}

func hostingMustHost(t *testing.T, s *db.Store, sbx db.Sandbox, spec db.HostedPortSpec) db.HostedPort {
	t.Helper()
	row, err := s.HostPort(t.Context(), sbx.OwnerID, sbx.ID, spec)
	if err != nil {
		t.Fatalf("host port %d: %v", spec.Port, err)
	}
	return row
}

func hostingMustRoute(t *testing.T, s *db.Store, name string, port int) db.EdgeRoute {
	t.Helper()
	route, err := s.EdgeRoute(t.Context(), name, port)
	if err != nil {
		t.Fatalf("edge route %d: %v", port, err)
	}
	return route
}

func TestHostPortEpochs(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)

	spec := hostingSpec(3000)
	spec.Title, spec.Localhost = new("web"), true
	row := hostingMustHost(t, s, sbx, spec)
	if row.TokenEpoch != 0 || row.Public || row.Hidden || !row.Localhost || row.Title == nil || *row.Title != "web" {
		t.Fatalf("first host: %+v", row)
	}
	row = hostingMustHost(t, s, sbx, hostingSpec(3000))
	if row.TokenEpoch != 0 || row.Localhost || row.Title != nil {
		t.Fatalf("re-host must keep the epoch and set localhost and title again: %+v", row)
	}
	if !bytes.Equal(hostingMustRoute(t, s, name, 3000).TokenSHA256, hostingHash(0)) {
		t.Fatal("stored hash is not epoch 0's")
	}

	row = hostingMustHost(t, s, sbx, db.HostedPortSpec{Port: 3000, Public: true})
	if row.TokenEpoch != 1 || !row.Public {
		t.Fatalf("public: %+v", row)
	}
	if route := hostingMustRoute(t, s, name, 3000); route.TokenSHA256 != nil || !route.Public {
		t.Fatal("a public route kept a hash")
	}

	row = hostingMustHost(t, s, sbx, hostingSpec(3000))
	if row.TokenEpoch != 1 || row.Public {
		t.Fatalf("protected again: %+v", row)
	}
	if !bytes.Equal(hostingMustRoute(t, s, name, 3000).TokenSHA256, hostingHash(1)) {
		t.Fatal("stored hash is not epoch 1's")
	}
}

func TestHideHostedPort(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	hostingMustHost(t, s, sbx, hostingSpec(5173))
	hostingMustHost(t, s, sbx, hostingSpec(3000))

	for range 2 { // idempotent
		if err := s.HideHostedPort(t.Context(), sbx.OwnerID, sbx.ID, 5173); err != nil {
			t.Fatalf("hide: %v", err)
		}
	}
	rows, err := s.HostedPorts(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Port != 3000 || rows[0].Hidden || rows[1].Port != 5173 || !rows[1].Hidden {
		t.Fatalf("rows are not ascending with 5173 hidden: %+v", rows)
	}
	route := hostingMustRoute(t, s, name, 5173)
	if !route.Hidden || !bytes.Equal(route.TokenSHA256, hostingHash(0)) {
		t.Fatalf("hidden route must keep its hash: hidden=%t", route.Hidden)
	}
	if row := hostingMustHost(t, s, sbx, hostingSpec(5173)); row.Hidden || row.TokenEpoch != 0 {
		t.Fatalf("hosting again must un-hide at the same epoch: %+v", row)
	}
	if err := s.HideHostedPort(t.Context(), sbx.OwnerID, sbx.ID, 9); !errors.Is(err, db.ErrHostedPortNotFound) {
		t.Fatalf("hide a never hosted port: %v", err)
	}
}

func TestHostedPortsOwnerScope(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	hostingMustHost(t, s, sbx, hostingSpec(3000))
	stranger := owner(t, s)

	if _, err := s.HostPort(t.Context(), stranger, sbx.ID, hostingSpec(3000)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign host: %v", err)
	}
	if err := s.HideHostedPort(t.Context(), stranger, sbx.ID, 3000); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign hide: %v", err)
	}
	if rows, err := s.HostedPorts(t.Context(), stranger, sbx.ID); err != nil || len(rows) != 0 {
		t.Errorf("foreign list: %d rows, %v", len(rows), err)
	}

	if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HostPort(t.Context(), sbx.OwnerID, sbx.ID, hostingSpec(3000)); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("host on a deleted sandbox: %v", err)
	}
	if err := s.HideHostedPort(t.Context(), sbx.OwnerID, sbx.ID, 3000); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("hide on a deleted sandbox: %v", err)
	}
}

func TestHostPortCap(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	for port := 1; port <= db.MaxHostedPorts; port++ {
		hostingMustHost(t, s, sbx, hostingSpec(port))
	}
	next := db.MaxHostedPorts + 1
	if _, err := s.HostPort(t.Context(), sbx.OwnerID, sbx.ID, hostingSpec(next)); !errors.Is(err, db.ErrTooManyHostedPorts) {
		t.Fatalf("51st port: %v", err)
	}
	hostingMustHost(t, s, sbx, hostingSpec(1)) // an existing port is not one more
	if err := s.HideHostedPort(t.Context(), sbx.OwnerID, sbx.ID, 1); err != nil {
		t.Fatal(err)
	}
	hostingMustHost(t, s, sbx, hostingSpec(next)) // hidden ports do not count
	if _, err := s.HostPort(t.Context(), sbx.OwnerID, sbx.ID, hostingSpec(1)); !errors.Is(err, db.ErrTooManyHostedPorts) {
		t.Fatalf("un-hiding past the cap: %v", err)
	}
}

func TestHostPortCapConcurrent(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	const free, callers = 3, 12
	for port := 1; port <= db.MaxHostedPorts-free; port++ {
		hostingMustHost(t, s, sbx, hostingSpec(port))
	}
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			_, errs[i] = s.HostPort(t.Context(), sbx.OwnerID, sbx.ID, hostingSpec(1000+i))
		})
	}
	wg.Wait()
	var accepted int
	for _, err := range errs {
		switch {
		case err == nil:
			accepted++
		case !errors.Is(err, db.ErrTooManyHostedPorts):
			t.Errorf("unexpected error: %v", err)
		}
	}
	if accepted != free {
		t.Errorf("accepted %d, want %d", accepted, free)
	}
}

func TestCreateSandboxWithHostedPorts(t *testing.T) {
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	account := owner(t, s)
	params := db.CreateSandboxParams{
		Owner:          account,
		IdempotencyKey: "with-ports",
		RequestSHA256:  hostingHash(0),
		HostedPorts: []db.HostedPortSpec{
			hostingSpec(8080),
			{Port: 3000, Public: true, Localhost: true, Title: new("api")},
		},
	}
	first := create(t, s, params)
	rows, err := s.HostedPorts(t.Context(), account, first.Sandbox.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Port != 3000 || !rows[0].Public || !rows[0].Localhost ||
		rows[1].Port != 8080 || rows[1].Public || rows[1].TokenEpoch != 0 {
		t.Fatalf("rows: %+v", rows)
	}

	replay := create(t, s, params)
	if !replay.Replayed || replay.Sandbox.ID != first.Sandbox.ID {
		t.Fatalf("replay: replayed=%t", replay.Replayed)
	}
	if n := count(t, s, `SELECT count(*) FROM hosted_ports`); n != 2 {
		t.Fatalf("hosted_ports after replay: %d, want 2", n)
	}

	// A create that fails writes no ports.
	_, err = s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account, NodeID: "node-a",
		Reserve:     db.Resources{VCPUs: 1000, MemoryMiB: 1024, DiskGiB: 1},
		HostedPorts: []db.HostedPortSpec{hostingSpec(80)},
	})
	if !errors.Is(err, db.ErrNoCapacity) {
		t.Fatalf("oversized create: %v", err)
	}
	_, err = s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: account, NodeID: "node-a",
		Reserve:     db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 1},
		HostedPorts: []db.HostedPortSpec{hostingSpec(80), hostingSpec(80)},
	})
	if err == nil {
		t.Fatal("a create with a duplicate port was accepted")
	}
	if n := count(t, s, `SELECT count(*) FROM hosted_ports`); n != 2 {
		t.Fatalf("hosted_ports after refused creates: %d, want 2", n)
	}
}

func TestEdgeRoute(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	spec := hostingSpec(3000)
	spec.Localhost = true
	hostingMustHost(t, s, sbx, spec)

	route := hostingMustRoute(t, s, name, 3000)
	if route.SandboxID != sbx.ID || route.OwnerID != sbx.OwnerID || route.State != db.StateProvisioning ||
		route.NodeID == nil || *route.NodeID != "node-a" || route.Public || !route.Localhost || route.Hidden {
		t.Fatalf("route: sandbox=%s state=%s localhost=%t", route.SandboxID, route.State, route.Localhost)
	}
	desktop, err := s.EdgeDesktopRoute(t.Context(), name)
	if err != nil {
		t.Fatalf("desktop route: %v", err)
	}
	if desktop.SandboxID != sbx.ID || !desktop.Localhost || desktop.Public || desktop.Hidden || desktop.TokenSHA256 != nil {
		t.Fatalf("desktop route before any token: localhost=%t public=%t", desktop.Localhost, desktop.Public)
	}

	for what, err := range map[string]error{
		"unknown port":         hostingRouteErr(t.Context(), s, name, 3001),
		"unknown subdomain":    hostingRouteErr(t.Context(), s, hostingSubdomain(), 3000),
		"unknown desktop name": hostingDesktopErr(t.Context(), s, hostingSubdomain()),
	} {
		if !errors.Is(err, db.ErrNotFound) {
			t.Errorf("%s: %v", what, err)
		}
	}

	renamed := hostingSubdomain()
	if _, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{Owner: sbx.OwnerID, SandboxID: sbx.ID, Subdomain: &renamed}); err != nil {
		t.Fatal(err)
	}
	if err := hostingRouteErr(t.Context(), s, name, 3000); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("old name after a rename: %v", err)
	}
	hostingMustRoute(t, s, renamed, 3000)

	if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if err := hostingRouteErr(t.Context(), s, renamed, 3000); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("deleted sandbox: %v", err)
	}
	if err := hostingDesktopErr(t.Context(), s, renamed); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("deleted sandbox desktop: %v", err)
	}
}

func hostingRouteErr(ctx context.Context, s *db.Store, name string, port int) error {
	_, err := s.EdgeRoute(ctx, name, port)
	return err
}

func hostingDesktopErr(ctx context.Context, s *db.Store, name string) error {
	_, err := s.EdgeDesktopRoute(ctx, name)
	return err
}

// TestEdgeRouteNotify listens like the edge does and checks which changes
// announce which names.
func TestEdgeRouteNotify(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	hostingMustHost(t, s, sbx, hostingSpec(3000))

	conn, err := pgx.ConnectConfig(t.Context(), s.Pool().Config().ConnConfig)
	if err != nil {
		t.Fatal("listen: connect failed")
	}
	defer conn.Close(context.WithoutCancel(t.Context()))
	if _, err := conn.Exec(t.Context(), "LISTEN "+db.EdgeRoutesChannel); err != nil {
		t.Fatalf("listen: %v", err)
	}
	// expect reads until want arrives; other tests share the channel.
	expect := func(what, want string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		for {
			n, err := conn.WaitForNotification(ctx)
			if err != nil {
				t.Fatalf("%s: no notification for %q: %v", what, want, err)
			}
			if n.Payload == want {
				return
			}
		}
	}

	if err := s.HideHostedPort(t.Context(), sbx.OwnerID, sbx.ID, 3000); err != nil {
		t.Fatal(err)
	}
	expect("hide", name)

	renamed := hostingSubdomain()
	if _, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{Owner: sbx.OwnerID, SandboxID: sbx.ID, Subdomain: &renamed}); err != nil {
		t.Fatal(err)
	}
	expect("rename, new name", renamed)
	expect("rename, old name", name)

	hostingMustHost(t, s, sbx, hostingSpec(3000))
	expect("host", renamed)

	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET desktop_public = true WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	expect("desktop change", renamed)

	if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	expect("deletion", renamed)
}

// TestHostingMigrationDownUp rolls migration 00017 back over a populated
// schema and applies it again.
func TestHostingMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	sbx, _ := hostingSandbox(t, s)
	hostingMustHost(t, s, sbx, hostingSpec(3000))

	check := func(stage string, tables, columns, functions int64) {
		t.Helper()
		if n := count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = 'hosted_ports'`); n != tables {
			t.Fatalf("%s: hosted_ports tables = %d, want %d", stage, n, tables)
		}
		if n := count(t, s, `SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'sandboxes'
			AND column_name IN ('desktop_token_sha256', 'desktop_token_epoch', 'desktop_public')`); n != columns {
			t.Fatalf("%s: desktop columns = %d, want %d", stage, n, columns)
		}
		if n := count(t, s, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = current_schema()
			AND p.proname IN ('bbraft_notify_hosted_port_route', 'bbraft_notify_sandbox_route')`); n != functions {
			t.Fatalf("%s: notify functions = %d, want %d", stage, n, functions)
		}
	}
	check("up", 1, 3, 2)
	if err := snapshotMigrateDownTo(t, s, 16); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0, 0, 0)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 1, 3, 2)
	hostingMustHost(t, s, sbx, hostingSpec(3000))
}
