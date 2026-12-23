package db_test

// The warm pool's take and yield in the create transaction (Phase 5, B3):
// which ready row a create takes and which it never takes, the reservation
// moving to the sandbox, concurrency (SKIP LOCKED), refusals rolling the take
// back, idempotent replays, ready pool VMs giving up their room, and the sweep
// of taken rows. PostgreSQL only: the tests skip unless
// BBRAFT_TEST_DATABASE_URL is set (dbtest.Open). Helpers carry the poolTake
// prefix; poolNode, poolMustInsert and poolInvariant are B2's (pool_test.go).

import (
	"context"
	"encoding/json/v2"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// poolTakeReady adds a ready pool VM of type default, size poolStd, on node.
func poolTakeReady(t *testing.T, s *db.Store, node string) db.PoolVM {
	t.Helper()
	row, token := poolMustInsert(t, s, node, 1000)
	if err := s.MarkPoolVMReady(t.Context(), row.ID, token, "img"); err != nil {
		t.Fatal(err)
	}
	got, err := s.PoolVM(t.Context(), row.ID)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// poolTakeParams is an eligible create of a default sandbox of size poolStd.
func poolTakeParams(own uuid.UUID) db.CreateSandboxParams {
	return db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: own, MachineType: "default", Name: "take",
		Reserve: poolStd, MaxAttempts: 3, TakePool: true, PoolFresh: time.Minute, PoolMaxAge: time.Hour,
	}
}

// poolTakeState reads a pool row's state ("" when it is gone).
func poolTakeState(t *testing.T, s *db.Store, id string) string {
	t.Helper()
	row, err := s.PoolVM(t.Context(), id)
	if errors.Is(err, db.ErrNotFound) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return row.State
}

// poolTakeReserved reads a node's reserved_*.
func poolTakeReserved(t *testing.T, s *db.Store, node string) db.Resources {
	t.Helper()
	var r db.Resources
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT reserved_vcpus, reserved_memory_mib, reserved_disk_gib FROM nodes WHERE id = $1`, node).
		Scan(&r.VCPUs, &r.MemoryMiB, &r.DiskGiB); err != nil {
		t.Fatal(err)
	}
	return r
}

// poolTakePayload decodes a provision job's payload.
func poolTakePayload(t *testing.T, job db.Job) db.ProvisionPayload {
	t.Helper()
	var p db.ProvisionPayload
	if err := json.Unmarshal([]byte(job.Payload), &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestPoolTakeCreateTakesTheReadyVM: an eligible create takes the oldest ready
// row: the sandbox gets its id, node and machine id, the env is sealed to
// that id, the reservation moves from the row to the sandbox (the node's is
// unchanged), and the provision job is told so.
func TestPoolTakeCreateTakesTheReadyVM(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	older := poolTakeReady(t, s, "node-a")
	newer := poolTakeReady(t, s, "node-a")
	own := owner(t, s)
	before := poolTakeReserved(t, s, "node-a")

	p := poolTakeParams(own)
	minted := p.ID
	p.Env = map[string]string{"POOL_TAKE": "sealed"}
	res, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	sbx := res.Sandbox
	if sbx.ID != older.ID || sbx.ID == minted {
		t.Fatalf("sandbox id %s, want the older pool VM's %s", sbx.ID, older.ID)
	}
	if sbx.MachineID != older.MachineID || sbx.NodeID == nil || *sbx.NodeID != "node-a" || sbx.Reserved != poolStd {
		t.Fatalf("sandbox machine id %q node %v reserved %+v", sbx.MachineID, sbx.NodeID, sbx.Reserved)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1`, minted); n != 0 {
		t.Fatal("a sandbox was written with the minted id")
	}
	env, err := s.DecryptSandboxEnvForNode(t.Context(), own, sbx.ID)
	if err != nil || env["POOL_TAKE"] != "sealed" {
		t.Fatalf("env of the taken sandbox: %v (%d entries)", err, len(env))
	}
	row, err := s.PoolVM(t.Context(), older.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.State != db.PoolTaken || row.TakenBySandbox != sbx.ID || row.Reserved != (db.Resources{}) {
		t.Fatalf("taken row: state %s by %q reserved %+v", row.State, row.TakenBySandbox, row.Reserved)
	}
	if got := poolTakeState(t, s, newer.ID); got != db.PoolReady {
		t.Fatalf("the newer row is %q", got)
	}
	if after := poolTakeReserved(t, s, "node-a"); after != before {
		t.Fatalf("node reserved %+v after the take, %+v before", after, before)
	}
	payload := poolTakePayload(t, res.Job)
	if !payload.FromPool || payload.NodeID != "node-a" || payload.Resources != poolStd || len(payload.YieldPool) != 0 {
		t.Fatalf("payload %+v", payload)
	}
	poolInvariant(t, s)
}

// TestPoolTakeNeverHandsOut: a ready row is not taken when its image is not
// its node's default (note b), its node lost assign (note b) or environment,
// was forgotten or is stale, or the create's type or size differ. The create
// answers ErrNoPoolVM and writes nothing.
func TestPoolTakeNeverHandsOut(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		edit func(*db.CreateSandboxParams)
	}{
		{"old image", `UPDATE pool_vms SET image = 'img-old'`, nil},
		{"older than the max age", `UPDATE pool_vms SET ready_at = now() - interval '2 hours'`, nil},
		{"node lost assign", `UPDATE nodes SET features = ARRAY['environment']`, nil},
		{"node lost environment", `UPDATE nodes SET features = ARRAY['assign']`, nil},
		{"node forgotten", `UPDATE nodes SET forgotten_at = now()`, nil},
		{"node stale", `UPDATE nodes SET last_seen_at = now() - interval '1 hour'`, nil},
		{"other type", ``, func(p *db.CreateSandboxParams) { p.MachineType = "large" }},
		{"other size", ``, func(p *db.CreateSandboxParams) { p.Reserve.DiskGiB++ }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			row := poolTakeReady(t, s, "node-a")
			if tc.sql != "" {
				genExec(t, s, tc.sql)
			}
			p := poolTakeParams(owner(t, s))
			if tc.edit != nil {
				tc.edit(&p)
			}
			if _, err := s.CreateSandbox(t.Context(), p); !errors.Is(err, db.ErrNoPoolVM) {
				t.Fatalf("create = %v, want ErrNoPoolVM", err)
			}
			if got := poolTakeState(t, s, row.ID); got != db.PoolReady {
				t.Fatalf("row is %q", got)
			}
			if n := count(t, s, `SELECT count(*) FROM sandboxes`); n != 0 {
				t.Fatalf("%d sandboxes written", n)
			}
			poolInvariant(t, s)
		})
	}
}

// TestPoolTakeOnlyFromNothing: a take asked together with a source, a share,
// hosted ports or a yield is refused before anything is written; a batch
// never takes.
func TestPoolTakeOnlyFromNothing(t *testing.T) {
	gen := uuid.NewV7()
	cases := []struct {
		name string
		edit func(*db.CreateSandboxParams)
	}{
		{"manifest", func(p *db.CreateSandboxParams) { p.FromManifest, p.SourceGenerationID = "m", &gen }},
		{"saved snapshot", func(p *db.CreateSandboxParams) { p.Restore = &db.SnapshotSource{NodeID: "node-a"} }},
		{"share", func(p *db.CreateSandboxParams) { p.ShareID = "share" }},
		{"hosted ports", func(p *db.CreateSandboxParams) {
			p.HostedPorts = []db.HostedPortSpec{{Port: 80, Public: true}}
		}},
		{"yield", func(p *db.CreateSandboxParams) { p.YieldPool = true }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			row := poolTakeReady(t, s, "node-a")
			p := poolTakeParams(owner(t, s))
			tc.edit(&p)
			if _, err := s.CreateSandbox(t.Context(), p); err == nil {
				t.Fatal("the create took a pool VM")
			}
			if got := poolTakeState(t, s, row.ID); got != db.PoolReady {
				t.Fatalf("row is %q", got)
			}
		})
	}

	t.Run("batch", func(t *testing.T) {
		s := dbtestOpen(t)
		poolNode(t, s, "node-a")
		row := poolTakeReady(t, s, "node-a")
		own := owner(t, s)
		var ps []db.CreateSandboxParams
		for range 2 {
			ps = append(ps, db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: own, MachineType: "default", NodeID: "node-a", Reserve: poolStd,
			})
		}
		res, err := s.CreateSandboxes(t.Context(), ps)
		if err != nil {
			t.Fatal(err)
		}
		for i, r := range res {
			if r.Sandbox.ID != ps[i].ID {
				t.Fatalf("batch member %d has id %s", i, r.Sandbox.ID)
			}
		}
		if got := poolTakeState(t, s, row.ID); got != db.PoolReady {
			t.Fatalf("row is %q after a batch", got)
		}
		poolInvariant(t, s)
	})
}

// TestPoolTakeConcurrentCreatesTakeOnce: two creates racing for one ready row,
// 50 times: exactly one takes it, the other finds none (and would create
// normally).
func TestPoolTakeConcurrentCreatesTakeOnce(t *testing.T) {
	const rounds = 50
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	// Every round's sandbox keeps its VM's reservation: room for all of them.
	genExec(t, s, `UPDATE nodes SET total_vcpus = $1, total_memory_mib = $2, total_disk_gib = $3 WHERE id = 'node-a'`,
		rounds*poolStd.VCPUs, rounds*poolStd.MemoryMiB, rounds*poolStd.DiskGiB)
	own := owner(t, s)
	for round := range rounds {
		row := poolTakeReady(t, s, "node-a")
		var (
			wg   sync.WaitGroup
			got  [2]string
			errs [2]error
		)
		for i := range 2 {
			wg.Go(func() {
				res, err := s.CreateSandbox(t.Context(), poolTakeParams(own))
				got[i], errs[i] = res.Sandbox.ID, err
			})
		}
		wg.Wait()
		took, none := 0, 0
		for i := range 2 {
			switch {
			case errs[i] == nil && got[i] == row.ID:
				took++
			case errors.Is(errs[i], db.ErrNoPoolVM):
				none++
			default:
				t.Fatalf("round %d: create %d = %q, %v", round, i, got[i], errs[i])
			}
		}
		if took != 1 || none != 1 {
			t.Fatalf("round %d: %d took the row, %d found none", round, took, none)
		}
	}
	poolInvariant(t, s)
}

// TestPoolTakeSkipsALockedRow: a row another transaction holds is skipped, not
// waited for: the create takes the next one at once.
func TestPoolTakeSkipsALockedRow(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	older := poolTakeReady(t, s, "node-a")
	newer := poolTakeReady(t, s, "node-a")
	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(t.Context())) //nolint:errcheck // the test only holds the lock
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM pool_vms WHERE id = $1 FOR UPDATE`, older.ID); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	res, err := s.CreateSandbox(ctx, poolTakeParams(owner(t, s)))
	if err != nil {
		t.Fatalf("create while a row is locked: %v", err)
	}
	if res.Sandbox.ID != newer.ID {
		t.Fatalf("took %s, want the unlocked %s", res.Sandbox.ID, newer.ID)
	}
}

// TestPoolTakeQuotaRefusalKeepsTheRowReady: a create the account's quota
// refuses rolls its take back.
func TestPoolTakeQuotaRefusalKeepsTheRowReady(t *testing.T) {
	s := dbtestOpen(t)
	quotaInstall(t, s)
	poolNode(t, s, "node-a")
	row := poolTakeReady(t, s, "node-a")
	own := quotaOwner(t, s, "capped") // small only
	_, err := s.CreateSandbox(t.Context(), poolTakeParams(own))
	if _, ok := errors.AsType[*quota.Refusal](err); !ok {
		t.Fatalf("create = %v, want a quota refusal", err)
	}
	if got := poolTakeState(t, s, row.ID); got != db.PoolReady {
		t.Fatalf("row is %q after a refused create", got)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes`); n != 0 {
		t.Fatalf("%d sandboxes written", n)
	}
	poolInvariant(t, s)
}

// TestPoolTakeIdempotentReplay: a repeated create with the same key replays
// the sandbox that took the pool VM: same id, one take.
func TestPoolTakeIdempotentReplay(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	row := poolTakeReady(t, s, "node-a")
	other := poolTakeReady(t, s, "node-a")
	own := owner(t, s)
	p := poolTakeParams(own)
	p.IdempotencyKey, p.RequestSHA256 = "pool-take-key", []byte("0123456789abcdef0123456789abcdef")
	first, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	p.ID = ids.Sandbox() // the API mints a new id for every request
	again, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if first.Sandbox.ID != row.ID || again.Sandbox.ID != row.ID || !again.Replayed {
		t.Fatalf("first %s, replay %s (replayed %v), want %s", first.Sandbox.ID, again.Sandbox.ID, again.Replayed, row.ID)
	}
	replayed, found, err := s.ReplayCreateSandbox(t.Context(), own, p.IdempotencyKey, p.RequestSHA256)
	if err != nil || !found || replayed.Sandbox.ID != row.ID {
		t.Fatalf("keyed replay: %s found %v err %v", replayed.Sandbox.ID, found, err)
	}
	if got := poolTakeState(t, s, other.ID); got != db.PoolReady {
		t.Fatalf("the replay took a second row: %q", got)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 1 {
		t.Fatalf("%d sandboxes", n)
	}
}

// TestPoolTakeYield: a create on a full node makes as few of its ready pool
// VMs give up their room as it needs, oldest first, in its own transaction;
// without enough of them, or without asking, it is no capacity and nothing
// changes.
func TestPoolTakeYield(t *testing.T) {
	two := db.Resources{VCPUs: 2 * poolStd.VCPUs, MemoryMiB: 2 * poolStd.MemoryMiB, DiskGiB: 2 * poolStd.DiskGiB}
	cases := []struct {
		name    string
		need    db.Resources
		yield   bool
		wantErr error
		yielded int
	}{
		{"one VM's room", poolStd, true, nil, 1},
		{"two VMs' room", two, true, nil, 2},
		{"not enough pool room", db.Resources{VCPUs: 3 * poolStd.VCPUs, MemoryMiB: poolStd.MemoryMiB, DiskGiB: 1}, true, db.ErrNoCapacity, 0},
		{"not asked", poolStd, false, db.ErrNoCapacity, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			own := owner(t, s)
			if _, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: own, MachineType: "small", NodeID: "node-a",
				Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
			}); err != nil {
				t.Fatal(err)
			}
			older := poolTakeReady(t, s, "node-a")
			newer := poolTakeReady(t, s, "node-a")
			// The node is full: its totals are what it reserves.
			genExec(t, s, `UPDATE nodes SET total_vcpus = reserved_vcpus,
				total_memory_mib = reserved_memory_mib, total_disk_gib = reserved_disk_gib`)
			before := poolTakeReserved(t, s, "node-a")

			res, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
				ID: ids.Sandbox(), Owner: own, MachineType: "large", NodeID: "node-a",
				Reserve: tc.need, YieldPool: tc.yield,
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("create = %v, want %v", err, tc.wantErr)
			}
			want := []string{older.ID, newer.ID}[:tc.yielded]
			if err == nil {
				if got := poolTakePayload(t, res.Job).YieldPool; !slices.Equal(got, want) {
					t.Fatalf("payload yields %v, want %v", got, want)
				}
			}
			for _, row := range []db.PoolVM{older, newer} {
				got, err := s.PoolVM(t.Context(), row.ID)
				if err != nil {
					t.Fatal(err)
				}
				if slices.Contains(want, row.ID) {
					if got.State != db.PoolDeleting || got.Reserved != (db.Resources{}) || got.LeaseToken != nil {
						t.Fatalf("yielded row %s: %s reserved %+v lease %v", row.ID, got.State, got.Reserved, got.LeaseToken)
					}
				} else if got.State != db.PoolReady || got.Reserved != poolStd {
					t.Fatalf("kept row %s: %s reserved %+v", row.ID, got.State, got.Reserved)
				}
			}
			if err != nil {
				if after := poolTakeReserved(t, s, "node-a"); after != before {
					t.Fatalf("a refused create changed the node: %+v, %+v before", after, before)
				}
			}
			poolInvariant(t, s)

			// The job's drop of a yielded row it deleted.
			for _, id := range want {
				if err := s.DropYieldedPoolVM(t.Context(), id, "node-a"); err != nil {
					t.Fatal(err)
				}
				if got := poolTakeState(t, s, id); got != "" {
					t.Fatalf("yielded row %s is %q after its drop", id, got)
				}
			}
			poolInvariant(t, s)
		})
	}
}

// TestPoolTakeNodesWithPoolRoom: a full node is listed with the room of its
// ready pool VMs when that covers the need, and not otherwise.
func TestPoolTakeNodesWithPoolRoom(t *testing.T) {
	s := dbtestOpen(t)
	poolNode(t, s, "node-a")
	poolTakeReady(t, s, "node-a")
	poolTakeReady(t, s, "node-a")
	genExec(t, s, `UPDATE nodes SET total_vcpus = reserved_vcpus,
		total_memory_mib = reserved_memory_mib, total_disk_gib = reserved_disk_gib`)
	if nodes, err := s.NodesWithCapacity(t.Context(), poolStd, time.Minute); err != nil || len(nodes) != 0 {
		t.Fatalf("NodesWithCapacity = %d nodes, %v", len(nodes), err)
	}
	two := db.Resources{VCPUs: 2 * poolStd.VCPUs, MemoryMiB: 2 * poolStd.MemoryMiB, DiskGiB: 2 * poolStd.DiskGiB}
	nodes, err := s.NodesWithPoolRoom(t.Context(), poolStd, time.Minute)
	if err != nil || len(nodes) != 1 || nodes[0].ID != "node-a" || nodes[0].PoolReady != two {
		t.Fatalf("NodesWithPoolRoom = %+v, %v", nodes, err)
	}
	three := db.Resources{VCPUs: 3 * poolStd.VCPUs}
	if nodes, err := s.NodesWithPoolRoom(t.Context(), three, time.Minute); err != nil || len(nodes) != 0 {
		t.Fatalf("NodesWithPoolRoom(three) = %d nodes, %v", len(nodes), err)
	}
}

// TestPoolTakeSweep: the pool round drops taken rows whose sandbox no longer
// boots (deleted, failed or ready) and keeps those of a sandbox still in its
// first boot.
func TestPoolTakeSweep(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		kept bool
	}{
		{"provisioning", ``, true},
		{"deleted", `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, false},
		{"error", `UPDATE sandboxes SET state = 'error' WHERE id = $1`, false},
		{"ready", `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			poolNode(t, s, "node-a")
			row := poolTakeReady(t, s, "node-a")
			ready := poolTakeReady(t, s, "node-a")
			res, err := s.CreateSandbox(t.Context(), poolTakeParams(owner(t, s)))
			if err != nil || res.Sandbox.ID != row.ID {
				t.Fatalf("take: %s, %v", res.Sandbox.ID, err)
			}
			if tc.sql != "" {
				genExec(t, s, tc.sql, row.ID)
			}
			n, err := s.SweepTakenPoolVMs(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			want := db.PoolTaken
			if !tc.kept {
				want = ""
			}
			if got := poolTakeState(t, s, row.ID); got != want || (n == 0) != tc.kept {
				t.Fatalf("after the sweep (%d rows): %q, want %q", n, got, want)
			}
			if got := poolTakeState(t, s, ready.ID); got != db.PoolReady {
				t.Fatalf("the sweep touched a ready row: %q", got)
			}
			poolInvariant(t, s)
		})
	}
}
