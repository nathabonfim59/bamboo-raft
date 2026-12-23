package db_test

// The warm pool's store (pool.go) and migration 00037: the target under
// concurrency, the reservation moving with every row, leases and claims, and
// the node-wide drops. PostgreSQL only: the tests skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"errors"
	"maps"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const poolMigration = 37

var poolStd = db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 51}

// poolNode registers a node with the assign and environment features.
func poolNode(t *testing.T, s *db.Store, id string, features ...string) {
	t.Helper()
	if features == nil {
		features = []string{db.FeatureAssign, db.FeatureEnvironment}
	}
	if err := s.UpsertNodeInfo(t.Context(), db.NodeInfo{
		ID: id, CPUModel: "test-cpu", QEMUVersion: "9.2", DefaultImage: "img",
		Capacity: db.Resources{VCPUs: 64, MemoryMiB: 262144}, DiskFreeGiB: 1000,
		SeenAt: time.Now(), Features: features,
	}); err != nil {
		t.Fatalf("upsert node %s: %v", id, err)
	}
}

func poolInsert(t *testing.T, s *db.Store, node string, target int) (db.PoolVM, uuid.UUID, error) {
	t.Helper()
	token := uuid.NewV7()
	row, err := s.InsertPoolVM(t.Context(), db.InsertPoolVMParams{
		ID: ids.Sandbox(), NodeID: node, MachineType: "default", Reserve: poolStd,
		Target: target, Fresh: time.Minute, Lease: time.Minute, Token: token,
	})
	return row, token, err
}

func poolMustInsert(t *testing.T, s *db.Store, node string, target int) (db.PoolVM, uuid.UUID) {
	t.Helper()
	row, token, err := poolInsert(t, s, node, target)
	if err != nil {
		t.Fatalf("insert pool vm: %v", err)
	}
	return row, token
}

// poolInvariant checks that every node's reserved_* equals the sum of the
// reservations of its sandboxes and of its pool rows nobody took (a taken
// row's reservation is the sandbox's).
func poolInvariant(t *testing.T, s *db.Store) {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT n.id, n.reserved_vcpus, n.reserved_memory_mib, n.reserved_disk_gib,
			COALESCE((SELECT sum(reserved_vcpus) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_vcpus) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0),
			COALESCE((SELECT sum(reserved_memory_mib) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_memory_mib) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0),
			COALESCE((SELECT sum(reserved_disk_gib) FROM sandboxes WHERE node_id = n.id), 0)
			  + COALESCE((SELECT sum(reserved_disk_gib) FROM pool_vms WHERE node_id = n.id AND state <> 'taken'), 0)
		FROM nodes n`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var v, m, d, sv, sm, sd int64
		if err := rows.Scan(&id, &v, &m, &d, &sv, &sm, &sd); err != nil {
			t.Fatal(err)
		}
		if v != sv || m != sm || d != sd {
			t.Errorf("node %s reserves %d/%d/%d, its sandboxes and pool rows sum to %d/%d/%d", id, v, m, d, sv, sm, sd)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

// TestPoolMigrationUpDownUp: the Down refuses while a row exists (it holds a
// reservation and possibly a VM) and drops the table when none does; the next
// Up brings it back.
func TestPoolMigrationUpDownUp(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	row, token := poolMustInsert(t, s, "node-a", 1)
	if _, err := phase1Provider(t, s).DownTo(t.Context(), poolMigration-1); err == nil {
		t.Fatal("the down migration ran with a pool row")
	}
	// The refusal comes from 00037; the later migrations (00046 drops
	// pool_vms.agents) went down before it, so bring the schema back up before
	// the Store, whose SQL names every current column, is used again.
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up after a refused down: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM pool_vms`); n != 1 {
		t.Fatalf("rows after a refused down: %d", n)
	}
	if err := s.DropPoolVM(t.Context(), row.ID, token); err != nil {
		t.Fatal(err)
	}
	if _, err := phase1Provider(t, s).DownTo(t.Context(), poolMigration-1); err != nil {
		t.Fatalf("down with no rows: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'pool_vms'`); n != 0 {
		t.Fatal("pool_vms survived the down migration")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	poolMustInsert(t, s, "node-a", 1)
}

// TestPoolMigrationUpgradePopulated upgrades the shared populated database:
// nothing is lost, no pool row exists, reservations are untouched, and the pool
// works on its nodes afterwards.
func TestPoolMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	genExec(t, s, `UPDATE sandboxes SET from_share_id = NULL`)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version < poolMigration {
		t.Fatalf("schema version %d after the upgrade", version)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	if n := count(t, s, `SELECT count(*) FROM pool_vms`); n != 0 {
		t.Fatalf("%d pool rows after the upgrade", n)
	}
	fx.verifyThroughStore(t, s)
}

func TestPoolInsertTargetAndReservation(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolNode(t, s, "node-b")
	for range 3 {
		poolMustInsert(t, s, "node-a", 3)
	}
	if _, _, err := poolInsert(t, s, "node-b", 3); !errors.Is(err, db.ErrPoolFull) {
		t.Fatalf("a 4th VM for a target of 3: %v, want ErrPoolFull", err)
	}
	if got := nodeReserved(t, s, "node-a"); got != (db.Resources{VCPUs: 12, MemoryMiB: 3 * 8192, DiskGiB: 153}) {
		t.Fatalf("reservation = %+v, want three standard VMs", got)
	}
	if got := nodeReserved(t, s, "node-b"); got != (db.Resources{}) {
		t.Fatalf("a refused insert reserved %+v", got)
	}
	poolInvariant(t, s)
}

func TestPoolInsertRefusals(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "plain", db.FeatureEnvironment) // no assign
	poolNode(t, s, "noenv", db.FeatureAssign)      // no environment
	poolNode(t, s, "forgotten")                    // forgotten below
	poolNode(t, s, "stale")                        // stale below
	poolNode(t, s, "full")                         // too small below
	rsmExec(t, s, `UPDATE nodes SET forgotten_at = now() WHERE id = 'forgotten'`)
	rsmExec(t, s, `UPDATE nodes SET last_seen_at = now() - interval '1 hour' WHERE id = 'stale'`)
	// Too small for one standard VM; its reservation stays the sum of its rows.
	rsmExec(t, s, `UPDATE nodes SET total_vcpus = $1 WHERE id = 'full'`, poolStd.VCPUs-1)
	for _, tt := range []struct {
		node string
		want error
	}{
		{"plain", db.ErrNodeGone}, {"noenv", db.ErrNodeGone}, {"forgotten", db.ErrNodeGone},
		{"stale", db.ErrNodeGone}, {"absent", db.ErrNodeGone}, {"full", db.ErrNoCapacity},
	} {
		t.Run(tt.node, func(t *testing.T) {
			if _, _, err := poolInsert(t, s, tt.node, 5); !errors.Is(err, tt.want) {
				t.Fatalf("insert on %s: %v, want %v", tt.node, err, tt.want)
			}
		})
	}
	if n := count(t, s, `SELECT count(*) FROM pool_vms`); n != 0 {
		t.Fatalf("%d rows after refusals", n)
	}
	poolInvariant(t, s)
}

// TestPoolConcurrentInsertsNeverExceedTarget: many writers, each seeing room,
// make exactly the target (the advisory lock per type serializes the count).
func TestPoolConcurrentInsertsNeverExceedTarget(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolNode(t, s, "node-b")
	var wg sync.WaitGroup
	var mu sync.Mutex
	made, full := 0, 0
	for i := range 24 {
		wg.Go(func() {
			node := "node-a"
			if i%2 == 1 {
				node = "node-b"
			}
			_, _, err := poolInsert(t, s, node, 5)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				made++
			case errors.Is(err, db.ErrPoolFull):
				full++
			default:
				t.Errorf("insert: %v", err)
			}
		})
	}
	wg.Wait()
	if made != 5 || full != 19 {
		t.Fatalf("made %d, refused %d, want 5 and 19", made, full)
	}
	if n := count(t, s, `SELECT count(*) FROM pool_vms`); n != 5 {
		t.Fatalf("rows = %d, want 5", n)
	}
	poolInvariant(t, s)
}

// TestPoolTargetCountsUsableNodesOnly: VMs on a node that lost its features
// or is forgotten do not count against the target.
func TestPoolTargetCountsUsableNodesOnly(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolNode(t, s, "node-b")
	poolMustInsert(t, s, "node-a", 1)
	if _, _, err := poolInsert(t, s, "node-b", 1); !errors.Is(err, db.ErrPoolFull) {
		t.Fatalf("second VM: %v, want ErrPoolFull", err)
	}
	poolNode(t, s, "node-a", db.FeatureEnvironment) // lost assign
	poolMustInsert(t, s, "node-b", 1)
}

func TestPoolLifeCycle(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	row, token := poolMustInsert(t, s, "node-a", 1)
	if row.State != db.PoolCreating || row.MachineID == "" || row.LeaseToken == nil {
		t.Fatalf("new row = %+v", row)
	}
	if err := s.MarkPoolVMReady(t.Context(), row.ID, uuid.NewV7(), "img"); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("ready with another token: %v, want ErrConflict", err)
	}
	if err := s.MarkPoolVMReady(t.Context(), row.ID, token, "img"); err != nil {
		t.Fatal(err)
	}
	rows, err := s.PoolVMs(t.Context())
	if err != nil || len(rows) != 1 || rows[0].State != db.PoolReady || rows[0].Image != "img" || rows[0].ReadyAt == nil || rows[0].LeaseToken != nil {
		t.Fatalf("after ready: %+v, %v", rows, err)
	}
	// A ready row is fresh: nothing to claim.
	claimed, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour})
	if err != nil || len(claimed) != 0 {
		t.Fatalf("claimed %+v, %v from a fresh pool", claimed, err)
	}
	// Too old: claimed as deleting.
	claimed, err = s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Nanosecond})
	if err != nil || len(claimed) != 1 || claimed[0].State != db.PoolDeleting || claimed[0].ID != row.ID {
		t.Fatalf("claimed %+v, %v, want the old row deleting", claimed, err)
	}
	poolInvariant(t, s)
	if err := s.DropPoolVM(t.Context(), row.ID, *claimed[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	if got := nodeReserved(t, s, "node-a"); got != (db.Resources{}) {
		t.Fatalf("reservation after the drop: %+v", got)
	}
	poolInvariant(t, s)
}

// TestPoolStaleImageIsClaimed: a ready row whose image is not the node's
// default is claimed for deletion; one with the default is not.
func TestPoolStaleImageIsClaimed(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	good, tg := poolMustInsert(t, s, "node-a", 2)
	bad, tb := poolMustInsert(t, s, "node-a", 2)
	if err := s.MarkPoolVMReady(t.Context(), good.ID, tg, "img"); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkPoolVMReady(t.Context(), bad.ID, tb, "old-img"); err != nil {
		t.Fatal(err)
	}
	claimed, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour})
	if err != nil || len(claimed) != 1 || claimed[0].ID != bad.ID {
		t.Fatalf("claimed %+v, %v, want only %s", claimed, err, bad.ID)
	}
}

// TestPoolClaimGivesEachRowToOneWorker: two workers claiming at once never
// get the same row (SKIP LOCKED plus the lease).
func TestPoolClaimGivesEachRowToOneWorker(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	for range 6 {
		poolMustInsert(t, s, "node-a", 10)
	}
	rsmExec(t, s, `UPDATE pool_vms SET lease_until = now() - interval '1 minute'`)
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := map[string]int{}
	for range 6 {
		wg.Go(func() {
			got, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour, Limit: 2})
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			defer mu.Unlock()
			for _, r := range got {
				seen[r.ID]++
			}
		})
	}
	wg.Wait()
	if len(seen) != 6 {
		t.Fatalf("claimed %d distinct rows, want 6", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("row %s claimed %d times", id, n)
		}
	}
}

// TestPoolLeasedCreatingRowsAreNotClaimedOrTrimmed: a creating row whose lease
// runs is its filler's; neither a claim nor a trim touches it.
func TestPoolLeasedCreatingRowsAreNotClaimedOrTrimmed(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	creating, _ := poolMustInsert(t, s, "node-a", 5)
	ready, tr := poolMustInsert(t, s, "node-a", 5)
	if err := s.MarkPoolVMReady(t.Context(), ready.ID, tr, "img"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: uuid.NewV7(), Lease: time.Minute, MaxAge: time.Hour}); err != nil || len(got) != 0 {
		t.Fatalf("claimed %+v, %v", got, err)
	}
	// Target 0: everything above it is trimmed, but only what is ready.
	trimmed, err := s.TrimPoolVMs(t.Context(), "default", 0, time.Minute, uuid.NewV7(), time.Minute)
	if err != nil || len(trimmed) != 1 || trimmed[0].ID != ready.ID || trimmed[0].State != db.PoolDeleting {
		t.Fatalf("trimmed %+v, %v, want only the ready row", trimmed, err)
	}
	rows, _ := s.PoolVMs(t.Context())
	for _, r := range rows {
		if r.ID == creating.ID && (r.State != db.PoolCreating || r.LeaseToken == nil) {
			t.Fatalf("the creating row was touched: %+v", r)
		}
	}
	// Within the target nothing is trimmed.
	poolMustInsert(t, s, "node-a", 5)
	if got, err := s.TrimPoolVMs(t.Context(), "default", 5, time.Minute, uuid.NewV7(), time.Minute); err != nil || len(got) != 0 {
		t.Fatalf("trimmed %+v, %v within the target", got, err)
	}
}

// TestPoolCreatingRowIsReclaimedAfterItsLease: a filler that died leaves a
// creating row; once its lease ran out one worker gets it.
func TestPoolCreatingRowIsReclaimedAfterItsLease(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	row, oldToken := poolMustInsert(t, s, "node-a", 1)
	rsmExec(t, s, `UPDATE pool_vms SET lease_until = now() - interval '1 second'`)
	token := uuid.NewV7()
	got, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: token, Lease: time.Minute, MaxAge: time.Hour})
	if err != nil || len(got) != 1 || got[0].ID != row.ID || got[0].State != db.PoolCreating {
		t.Fatalf("claimed %+v, %v", got, err)
	}
	// The dead filler's token no longer works; the new holder's does.
	if err := s.MarkPoolVMReady(t.Context(), row.ID, oldToken, "img"); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("old holder: %v, want ErrConflict", err)
	}
	if err := s.MarkPoolVMReady(t.Context(), row.ID, token, "img"); err != nil {
		t.Fatalf("new holder: %v", err)
	}
	poolInvariant(t, s)
}

func TestPoolDropReadyAndMarkDeleting(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	creating, _ := poolMustInsert(t, s, "node-a", 5)
	ready, tr := poolMustInsert(t, s, "node-a", 5)
	failed, tf := poolMustInsert(t, s, "node-a", 5)
	for id, tok := range map[string]uuid.UUID{ready.ID: tr, failed.ID: tf} {
		if err := s.MarkPoolVMReady(t.Context(), id, tok, "img"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DropReadyPoolVM(t.Context(), creating.ID); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("drop of a creating row: %v, want ErrConflict", err)
	}
	if err := s.DropReadyPoolVM(t.Context(), ready.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkReadyPoolVMDeleting(t.Context(), failed.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkReadyPoolVMDeleting(t.Context(), failed.ID); !errors.Is(err, db.ErrConflict) {
		t.Fatalf("second mark: %v, want ErrConflict", err)
	}
	if got := nodeReserved(t, s, "node-a"); got.VCPUs != 8 { // creating + deleting remain
		t.Fatalf("reservation = %+v, want two VMs", got)
	}
	poolInvariant(t, s)
}

func TestPoolCountsPerNodeAndType(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolNode(t, s, "node-b", db.FeatureEnvironment)
	_, _ = poolMustInsert(t, s, "node-a", 5)
	r, tok := poolMustInsert(t, s, "node-a", 5)
	if err := s.MarkPoolVMReady(t.Context(), r.ID, tok, "img"); err != nil {
		t.Fatal(err)
	}
	got, err := s.PoolCounts(t.Context(), time.Minute)
	if err != nil || len(got) != 1 || got[0] != (db.PoolCount{NodeID: "node-a", MachineType: "default", Creating: 1, Ready: 1}) {
		t.Fatalf("counts = %+v, %v", got, err)
	}
}

// TestPoolDropNodeRowsReleasesReservations: node loss, disk pressure and forget
// drop a node's rows (not a taken one) and release exactly their reservations.
func TestPoolDropNodeRowsReleasesReservations(t *testing.T) {
	forget := func(t *testing.T, s *db.Store) {
		rsmExec(t, s, `UPDATE nodes SET last_seen_at = now() - interval '1 day', last_up_at = now() - interval '1 day' WHERE id = 'node-a'`)
		if _, err := s.ForgetNode(t.Context(), "node-a", time.Minute, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	drop := func(t *testing.T, s *db.Store) {
		if n, err := s.DropNodePoolVMs(t.Context(), "node-a"); err != nil || n != 3 {
			t.Fatalf("dropped %d, %v, want 3", n, err)
		}
	}
	for _, tt := range []struct {
		name string
		do   func(t *testing.T, s *db.Store)
	}{{"drop (node loss, disk pressure)", drop}, {"forget", forget}} {
		t.Run(tt.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			poolNode(t, s, "node-b")
			c, _ := poolMustInsert(t, s, "node-a", 9)
			r, tr := poolMustInsert(t, s, "node-a", 9)
			d, td := poolMustInsert(t, s, "node-a", 9)
			taken, tt2 := poolMustInsert(t, s, "node-a", 9)
			other, _ := poolMustInsert(t, s, "node-b", 9)
			_ = c
			if err := s.MarkPoolVMReady(t.Context(), r.ID, tr, "img"); err != nil {
				t.Fatal(err)
			}
			if err := s.MarkPoolVMDeleting(t.Context(), d.ID, td, time.Minute); err != nil {
				t.Fatal(err)
			}
			if err := s.MarkPoolVMReady(t.Context(), taken.ID, tt2, "img"); err != nil {
				t.Fatal(err)
			}
			// B3's take: the sandbox row owns the reservation from then on.
			rsmExec(t, s, `UPDATE pool_vms SET state = 'taken', taken_by_sandbox = 'bx_taker' WHERE id = $1`, taken.ID)
			tt.do(t, s)
			rows, _ := s.PoolVMs(t.Context())
			left := map[string]string{}
			for _, row := range rows {
				left[row.ID] = row.State
			}
			if len(left) != 2 || left[taken.ID] != db.PoolTaken || left[other.ID] != db.PoolCreating {
				t.Fatalf("rows left = %v, want the taken one and the other node's", left)
			}
			// node-a still holds the taken row's reservation, which belongs to a sandbox.
			if got := nodeReserved(t, s, "node-a"); got.VCPUs != 4 {
				t.Fatalf("node-a reserves %+v, want only the taken VM's 4 vCPUs", got)
			}
			if got := nodeReserved(t, s, "node-b"); got.VCPUs != 4 {
				t.Fatalf("node-b reserves %+v, it must be untouched", got)
			}
		})
	}
}

// TestPoolClaimsReadyRowsOfUnusableNodes: a ready row whose node was forgotten
// or lost assign or environment after the VM became ready is claimed for
// deletion (such rows are not counted against the target, so nothing else
// would release them); a row on a healthy node, and a stale-looking node
// (not seen for an hour: node loss owns that), are left alone.
func TestPoolClaimsReadyRowsOfUnusableNodes(t *testing.T) {
	s := dbtestOpen(t)
	for _, id := range []string{"ok", "noassign", "noenv", "forgotten", "stale"} {
		poolNode(t, s, id)
	}
	ready := map[string]db.PoolVM{}
	for _, id := range []string{"ok", "noassign", "noenv", "forgotten", "stale"} {
		row, tok := poolMustInsert(t, s, id, 20)
		if err := s.MarkPoolVMReady(t.Context(), row.ID, tok, "img"); err != nil {
			t.Fatal(err)
		}
		ready[id] = row
	}
	rsmExec(t, s, `UPDATE nodes SET features = ARRAY['environment'] WHERE id = 'noassign'`)
	rsmExec(t, s, `UPDATE nodes SET features = ARRAY['assign'] WHERE id = 'noenv'`)
	rsmExec(t, s, `UPDATE nodes SET forgotten_at = now() WHERE id = 'forgotten'`)
	rsmExec(t, s, `UPDATE nodes SET last_seen_at = now() - interval '1 hour' WHERE id = 'stale'`)

	token := uuid.NewV7()
	claimed, err := s.ClaimPoolWork(t.Context(), db.ClaimPoolWorkParams{Token: token, Lease: time.Minute, MaxAge: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, c := range claimed {
		if c.State != db.PoolDeleting {
			t.Errorf("claimed %s in state %s, want deleting", c.ID, c.State)
		}
		got[c.ID] = true
	}
	for node, want := range map[string]bool{"ok": false, "noassign": true, "noenv": true, "forgotten": true, "stale": false} {
		if got[ready[node].ID] != want {
			t.Errorf("row on %s claimed = %v, want %v", node, got[ready[node].ID], want)
		}
	}
	for _, c := range claimed {
		if err := s.DropPoolVM(t.Context(), c.ID, token); err != nil {
			t.Fatal(err)
		}
	}
	for _, node := range []string{"noassign", "noenv", "forgotten"} {
		if got := nodeReserved(t, s, node); got != (db.Resources{}) {
			t.Errorf("node %s still reserves %+v", node, got)
		}
	}
	poolInvariant(t, s)
}
