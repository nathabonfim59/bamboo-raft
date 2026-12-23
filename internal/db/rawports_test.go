package db_test

// Raw port and node feature persistence against PostgreSQL. These tests need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// rawPortSandbox creates a sandbox on node-a and moves it to ready.
func rawPortSandbox(t *testing.T, s *db.Store) db.Sandbox {
	t.Helper()
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	node(t, s, "node-b", db.Resources{VCPUs: 64, MemoryMiB: 262144, DiskGiB: 2000})
	created := create(t, s, db.CreateSandboxParams{NodeID: "node-a"}).Sandbox
	return rawPortMove(t, s, created, db.StateReady)
}

func rawPortMove(t *testing.T, s *db.Store, sbx db.Sandbox, to db.SandboxState) db.Sandbox {
	t.Helper()
	moved, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: sbx.ID, Owner: sbx.OwnerID,
		FromStates: []db.SandboxState{sbx.State}, ExpectedVersion: sbx.Version, To: to,
	})
	if err != nil {
		t.Fatalf("move to %s: %v", to, err)
	}
	return moved
}

func rawPortMustOpen(t *testing.T, s *db.Store, sbx db.Sandbox, port int, protocol string) {
	t.Helper()
	if _, _, err := s.OpenRawPort(t.Context(), sbx.OwnerID, sbx.ID, port, protocol); err != nil {
		t.Fatalf("open %s/%d: %v", protocol, port, err)
	}
}

// rawPortPublication is what the node answered for sbx's current boot.
func rawPortPublication(sbx db.Sandbox, port int) db.RawPortPublication {
	return db.RawPortPublication{
		Owner: sbx.OwnerID, SandboxID: sbx.ID, GuestPort: port, Protocol: db.ProtocolTCP,
		NodeID: *sbx.NodeID, Generation: sbx.LifecycleGeneration,
		Host: "203.0.113.10", HostPort: 40000,
	}
}

// rawPortPublished opens and publishes port 80 on a ready sandbox.
func rawPortPublished(t *testing.T, s *db.Store) db.Sandbox {
	t.Helper()
	sbx := rawPortSandbox(t, s)
	rawPortMustOpen(t, s, sbx, 80, db.ProtocolTCP)
	row, err := s.SetRawPortPublished(t.Context(), rawPortPublication(sbx, 80))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if !row.Published() || *row.Host != "203.0.113.10" || *row.HostPort != 40000 {
		t.Fatalf("published row: %+v", row)
	}
	return sbx
}

// rawPortIsPublished reads port 80's row straight from the table, which also
// works for a deleted sandbox.
func rawPortIsPublished(t *testing.T, s *db.Store, sandboxID string) bool {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM raw_ports WHERE sandbox_id = $1
		AND (host IS NOT NULL OR host_port IS NOT NULL OR published_generation IS NOT NULL)`, sandboxID) != 0
}

func TestRawPortOpenListClose(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)

	for _, p := range []struct {
		port     int
		protocol string
	}{{5432, "tcp"}, {53, "udp"}, {53, "tcp"}} {
		row, created, err := s.OpenRawPort(t.Context(), sbx.OwnerID, sbx.ID, p.port, p.protocol)
		if err != nil || !created || row.Published() {
			t.Fatalf("open %v: row=%+v created=%t err=%v", p, row, created, err)
		}
	}
	if _, created, err := s.OpenRawPort(t.Context(), sbx.OwnerID, sbx.ID, 53, "udp"); err != nil || created {
		t.Fatalf("open again: created=%t err=%v", created, err)
	}
	rows, err := s.RawPorts(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range rows {
		got = append(got, strconv.Itoa(r.GuestPort)+"/"+r.Protocol)
	}
	if want := []string{"53/tcp", "53/udp", "5432/tcp"}; !slices.Equal(got, want) {
		t.Fatalf("list = %v, want %v", got, want)
	}

	for range 2 { // idempotent
		if err := s.CloseRawPort(t.Context(), sbx.OwnerID, sbx.ID, 53, "udp"); err != nil {
			t.Fatalf("close: %v", err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM raw_ports`); n != 2 {
		t.Fatalf("rows after close: %d, want 2", n)
	}
}

func TestRawPortOwnerScope(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	stranger := owner(t, s)

	if _, _, err := s.OpenRawPort(t.Context(), stranger, sbx.ID, 81, "tcp"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign open: %v", err)
	}
	if rows, err := s.RawPorts(t.Context(), stranger, sbx.ID); err != nil || len(rows) != 0 {
		t.Errorf("foreign list: %d rows, %v", len(rows), err)
	}
	if err := s.CloseRawPort(t.Context(), stranger, sbx.ID, 80, "tcp"); err != nil {
		t.Errorf("foreign close: %v", err)
	}
	foreign := rawPortPublication(sbx, 80)
	foreign.Owner = stranger
	if _, err := s.SetRawPortPublished(t.Context(), foreign); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign publish: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM raw_ports`); n != 1 {
		t.Errorf("rows after foreign calls: %d, want 1", n)
	}
}

func TestRawPortCap(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)
	const free, callers = 3, 12
	for port := 1; port <= db.MaxRawPorts-free; port++ {
		rawPortMustOpen(t, s, sbx, port, db.ProtocolTCP)
	}
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := range callers {
		wg.Go(func() {
			_, _, errs[i] = s.OpenRawPort(t.Context(), sbx.OwnerID, sbx.ID, 1000+i, db.ProtocolTCP)
		})
	}
	wg.Wait()
	var accepted int
	for _, err := range errs {
		switch {
		case err == nil:
			accepted++
		case !errors.Is(err, db.ErrTooManyRawPorts):
			t.Errorf("unexpected error: %v", err)
		}
	}
	if accepted != free {
		t.Errorf("accepted %d, want %d", accepted, free)
	}
	rawPortMustOpen(t, s, sbx, 1, db.ProtocolTCP) // an open port is not one more
}

func TestRawPortStaleWriteRefused(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortSandbox(t, s)
	rawPortMustOpen(t, s, sbx, 80, db.ProtocolTCP)

	tests := map[string]func(*db.RawPortPublication){
		"older generation": func(p *db.RawPortPublication) { p.Generation-- },
		"newer generation": func(p *db.RawPortPublication) { p.Generation++ },
		"other node":       func(p *db.RawPortPublication) { p.NodeID = "node-b" },
	}
	for name, change := range tests {
		p := rawPortPublication(sbx, 80)
		change(&p)
		if _, err := s.SetRawPortPublished(t.Context(), p); !errors.Is(err, db.ErrRawPortStale) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a stale write was stored")
	}

	if _, err := s.SetRawPortPublished(t.Context(), rawPortPublication(sbx, 81)); !errors.Is(err, db.ErrRawPortNotFound) {
		t.Errorf("a port that is not open: %v", err)
	}

	stopping := rawPortPublication(sbx, 80)
	if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), sbx.OwnerID, sbx.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SetRawPortPublished(t.Context(), stopping); !errors.Is(err, db.ErrRawPortStale) {
		t.Errorf("after a stop: %v", err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a write after the stop was stored")
	}
}

// The next four tests pin one clause each of the WHEN of the trigger
// sandboxes_clear_raw_ports.

func TestRawPortClearedByStop(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	if _, _, _, _, err := s.AcceptSandboxStop(t.Context(), sbx.OwnerID, sbx.ID, false); err != nil {
		t.Fatal(err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a stop kept the publication")
	}
	if n := count(t, s, `SELECT count(*) FROM raw_ports WHERE sandbox_id = $1`, sbx.ID); n != 1 {
		t.Fatalf("a stop must keep the open port: %d rows", n)
	}
}

func TestRawPortClearedByNodeChange(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	// Only the node changes, so no other clause can be what clears.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a move to another node kept the publication")
	}
}

func TestRawPortClearedByGenerationBump(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	if _, err := s.Pool().Exec(t.Context(),
		`UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a new generation kept the publication")
	}
}

func TestRawPortClearedByDeletion(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	// An accepted deletion sets deleted_at and leaves the state alone.
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), sbx.OwnerID, sbx.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a deletion kept the publication")
	}
}

// Moves between the running states and unrelated writes keep a publication.
func TestRawPortKeptWhileRunning(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)
	for _, to := range []db.SandboxState{db.StateIdle, db.StateRunning, db.StateReady} {
		sbx = rawPortMove(t, s, sbx, to)
		if !rawPortIsPublished(t, s, sbx.ID) {
			t.Fatalf("moving to %s cleared the publication", to)
		}
	}
	if _, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{
		Owner: sbx.OwnerID, SandboxID: sbx.ID, Subdomain: new(hostingSubdomain()),
	}); err != nil {
		t.Fatal(err)
	}
	if !rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("a rename cleared the publication")
	}
}

func TestRawPortDiscardAndClearPublished(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)

	// Discard leaves a published port alone.
	if err := s.DiscardRawPort(t.Context(), sbx.OwnerID, sbx.ID, 80, "tcp"); err != nil {
		t.Fatal(err)
	}
	if !rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("discard removed a published port")
	}
	err := s.ClearRawPortPublished(t.Context(), sbx.OwnerID, sbx.ID, "node-a", sbx.LifecycleGeneration+1, 80, "tcp")
	if !errors.Is(err, db.ErrRawPortStale) || !rawPortIsPublished(t, s, sbx.ID) {
		t.Fatalf("stale clear: %v", err)
	}
	if err := s.ClearRawPortPublished(t.Context(), sbx.OwnerID, sbx.ID, "node-a", sbx.LifecycleGeneration, 80, "tcp"); err != nil {
		t.Fatal(err)
	}
	if rawPortIsPublished(t, s, sbx.ID) {
		t.Fatal("clear kept the publication")
	}
	if err := s.DiscardRawPort(t.Context(), sbx.OwnerID, sbx.ID, 80, "tcp"); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM raw_ports`); n != 0 {
		t.Fatalf("discard kept an unpublished port: %d rows", n)
	}
}

func TestNodeFeatures(t *testing.T) {
	s := dbtestOpen(t)
	info := db.NodeInfo{
		ID: "node-f", Capacity: db.Resources{VCPUs: 1, MemoryMiB: 1024}, DiskFreeGiB: 10, SeenAt: time.Now(),
		Features: []string{db.FeatureDesktop, db.FeatureRawPorts},
	}
	upsert := func() {
		t.Helper()
		if err := s.UpsertNodeInfo(t.Context(), info); err != nil {
			t.Fatal(err)
		}
	}
	has := func(nodeID, feature string) bool {
		t.Helper()
		ok, err := s.NodeHasFeature(t.Context(), nodeID, feature)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	upsert()
	n, err := s.Node(t.Context(), "node-f")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(n.Features, info.Features) || !n.Has(db.FeatureRawPorts) || n.Has(db.FeatureHealth) {
		t.Fatalf("features: %v", n.Features)
	}
	if !has("node-f", db.FeatureRawPorts) || has("node-f", db.FeatureHealth) || has("node-unknown", db.FeatureRawPorts) {
		t.Fatal("NodeHasFeature disagrees with the stored features")
	}

	// Marking a node stale, as without an Info answer, keeps them.
	if err := s.TouchNodeSeen(t.Context(), "node-f", time.Unix(0, 0)); err != nil {
		t.Fatal(err)
	}
	if !has("node-f", db.FeatureRawPorts) {
		t.Fatal("TouchNodeSeen dropped the features")
	}

	// A later report replaces them.
	info.Features = nil
	upsert()
	if has("node-f", db.FeatureRawPorts) {
		t.Fatal("a report without features kept the old ones")
	}
}

// TestRawPortMigrationDownUp rolls migration 00018 back over a populated
// schema and applies it again.
func TestRawPortMigrationDownUp(t *testing.T) {
	s := dbtestOpen(t)
	sbx := rawPortPublished(t, s)

	check := func(stage string, want int64) {
		t.Helper()
		if n := count(t, s, `SELECT count(*) FROM information_schema.tables
			WHERE table_schema = current_schema() AND table_name = 'raw_ports'`); n != want {
			t.Fatalf("%s: raw_ports tables = %d, want %d", stage, n, want)
		}
		if n := count(t, s, `SELECT count(*) FROM information_schema.columns
			WHERE table_schema = current_schema() AND table_name = 'nodes' AND column_name = 'features'`); n != want {
			t.Fatalf("%s: nodes.features columns = %d, want %d", stage, n, want)
		}
		if n := count(t, s, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE n.nspname = current_schema() AND p.proname = 'bbraft_clear_raw_ports'`); n != want {
			t.Fatalf("%s: clear functions = %d, want %d", stage, n, want)
		}
	}
	check("up", 1)
	if err := snapshotMigrateDownTo(t, s, 17); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 1)
	rawPortMustOpen(t, s, sbx, 80, db.ProtocolTCP)
}
