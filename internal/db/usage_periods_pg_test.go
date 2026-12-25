package db_test

// Usage periods (migration 00077, usage_periods.go): the trigger that opens and
// closes them with the sandbox's state, the backfill, the cap for a lost node
// and the meters. They need BBRAFT_TEST_DATABASE_URL and skip without it. Every
// helper carries the m3DB prefix.

import (
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const (
	m3DBMigration = 77
	m3DBBefore    = 76
)

// m3DBPeriods lists a sandbox's periods, oldest first, as "type open" or
// "type closed".
func m3DBPeriods(t *testing.T, s *db.Store, sandboxID string) []string {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT machine_type, ended_at IS NULL FROM sandbox_usage_periods WHERE sandbox_id = $1 ORDER BY id`, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var (
			machineType string
			open        bool
		)
		if err := rows.Scan(&machineType, &open); err != nil {
			t.Fatal(err)
		}
		state := "closed"
		if open {
			state = "open"
		}
		out = append(out, machineType+" "+state)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// m3DBFixture is a ready sandbox of one account on node-a.
func m3DBFixture(t *testing.T) (*db.Store, uuid.UUID, db.Sandbox) {
	t.Helper()
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	return s, own, phase1CreateReady(t, s, own, db.CreateSandboxParams{})
}

// TestUsagePeriodsFollowTheSandbox: a period opens when the sandbox comes up,
// stays one while it stays up, closes when it goes down, and a new one starts
// when the machine type changes under it.
func TestUsagePeriodsFollowTheSandbox(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	created := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	if got := m3DBPeriods(t, s, created.ID); len(got) != 0 {
		t.Fatalf("periods of a provisioning sandbox = %v, want none", got)
	}
	sbx := phase1Ready(t, s, own, created)
	const (
		open   = "default open"
		closed = "default closed"
	)
	steps := []struct {
		name, set string
		want      []string
	}{
		{"ready", `name = name`, []string{open}},
		{"idle", `state = 'idle'`, []string{open}},
		{"running", `state = 'running'`, []string{open}},
		{"archiving", `state = 'archiving'`, []string{closed}},
		{"archived", `state = 'archived'`, []string{closed}},
		{"ready again", `state = 'ready'`, []string{closed, open}},
		{"another size", `machine_type = 'large'`, []string{closed, closed, "large open"}},
		{"error", `state = 'error'`, []string{closed, closed, "large closed"}},
		{"size changed while down", `machine_type = 'small'`, []string{closed, closed, "large closed"}},
	}
	for _, step := range steps {
		genExec(t, s, `UPDATE sandboxes SET `+step.set+` WHERE id = $1`, sbx.ID)
		if got := m3DBPeriods(t, s, sbx.ID); !slices.Equal(got, step.want) {
			t.Fatalf("periods after %s = %v, want %v", step.name, got, step.want)
		}
	}

	deleted := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, deleted.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	if got := m3DBPeriods(t, s, deleted.ID); !slices.Equal(got, []string{closed}) {
		t.Fatalf("periods of a deleted sandbox = %v, want %v", got, []string{closed})
	}
}

// TestUsagePeriodsRolledBackChange: a state change that does not commit leaves no
// period.
func TestUsagePeriodsRolledBackChange(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(t.Context()) }()
	if _, err := tx.Exec(t.Context(), `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	var inside int
	if err := tx.QueryRow(t.Context(),
		`SELECT count(*) FROM sandbox_usage_periods WHERE sandbox_id = $1`, sbx.ID).Scan(&inside); err != nil {
		t.Fatal(err)
	}
	if inside != 1 {
		t.Fatalf("periods inside the transaction = %d, want 1", inside)
	}
	if err := tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := m3DBPeriods(t, s, sbx.ID); len(got) != 0 {
		t.Fatalf("periods after the rollback = %v, want none", got)
	}
}

// TestUsagePeriodsEndAfterTheyBegin: the transaction that stops a sandbox may
// have begun before its period did, and the period still ends after it began.
func TestUsagePeriodsEndAfterTheyBegin(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	sbx := create(t, s, db.CreateSandboxParams{Owner: own}).Sandbox
	older, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = older.Rollback(t.Context()) }()
	if _, err := older.Exec(t.Context(), `SELECT pg_sleep(0.05)`); err != nil {
		t.Fatal(err)
	}
	genExec(t, s, `UPDATE sandboxes SET state = 'ready' WHERE id = $1`, sbx.ID)
	if _, err := older.Exec(t.Context(), `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, sbx.ID); err != nil {
		t.Fatal(err)
	}
	if err := older.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandbox_usage_periods WHERE sandbox_id = $1 AND ended_at > started_at`, sbx.ID); n != 1 {
		t.Fatalf("periods that ended after they began = %d, want 1", n)
	}
}

// TestUsagePeriodsBackfill: 00077 rolls back, and coming again opens one period
// for each sandbox that is up and none for the others.
func TestUsagePeriodsBackfill(t *testing.T) {
	s, own, up := m3DBFixture(t)
	stopped, _ := phase1Stopped(t, s, own, phase1CreateReady(t, s, own, db.CreateSandboxParams{}))
	deleted := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, deleted.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	provider := phase1Provider(t, s)
	if _, err := provider.DownTo(t.Context(), m3DBBefore); err != nil {
		t.Fatalf("down: %v", err)
	}
	if _, err := provider.UpTo(t.Context(), m3DBMigration); err != nil {
		t.Fatalf("up: %v", err)
	}
	for _, tc := range []struct {
		name, id string
		want     []string
	}{
		{"up", up.ID, []string{"default open"}},
		{"stopped", stopped.ID, []string{}},
		{"deleted", deleted.ID, []string{}},
	} {
		if got := m3DBPeriods(t, s, tc.id); !slices.Equal(got, tc.want) {
			t.Errorf("periods of the %s sandbox after the backfill = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestUsagePeriodsNodeLost: what a lost node's sandbox used ends when the node
// was last up, on every path that takes it off the node. An ordinary stop is not
// cut short by an old observation.
func TestUsagePeriodsNodeLost(t *testing.T) {
	// started puts the sandbox's period three hours back, and the node's last
	// connected observation one hour back with last_seen_at as a stale node has it.
	started := func(t *testing.T) nlFixture {
		t.Helper()
		f := nlSetup(t)
		genExec(t, f.s, `UPDATE sandbox_usage_periods SET started_at = now() - interval '3 hours' WHERE sandbox_id = $1`, f.sbx.ID)
		genExec(t, f.s, `UPDATE nodes SET last_seen_at = 'epoch' WHERE id = 'node-a'`)
		return f
	}
	endsWithNode := func(t *testing.T, f nlFixture) {
		t.Helper()
		if n := count(t, f.s, `SELECT count(*) FROM sandbox_usage_periods p, nodes n
			WHERE p.sandbox_id = $1 AND n.id = 'node-a' AND p.ended_at = n.last_up_at`, f.sbx.ID); n != 1 {
			t.Fatalf("periods that end when the node was last up = %d, want 1: %v", n, m3DBPeriods(t, f.s, f.sbx.ID))
		}
	}
	t.Run("moved", func(t *testing.T) {
		f := started(t)
		gen := f.nlGeneration(t, 10)
		if _, _, err := f.s.MoveLostSandbox(t.Context(), f.params(t), db.NodeLossMove{
			ToNode: "node-b", GenerationID: gen.ID, ManifestKey: gen.ManifestKey,
		}); err != nil {
			t.Fatal(err)
		}
		endsWithNode(t, f)
	})
	t.Run("failed", func(t *testing.T) {
		f := started(t)
		if _, err := f.s.FailLostSandbox(t.Context(), f.params(t)); err != nil {
			t.Fatal(err)
		}
		endsWithNode(t, f)
	})
	t.Run("stop finished", func(t *testing.T) {
		f := started(t)
		f.nlGeneration(t, 10)
		if _, _, _, _, err := f.s.AcceptSandboxStop(t.Context(), f.own, f.sbx.ID, false); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.s.FinishLostStop(t.Context(), f.params(t)); err != nil {
			t.Fatal(err)
		}
		endsWithNode(t, f)
	})
	t.Run("ordinary stop", func(t *testing.T) {
		f := started(t)
		phase1Stopped(t, f.s, f.own, f.sbx)
		if n := count(t, f.s, `SELECT count(*) FROM sandbox_usage_periods
			WHERE sandbox_id = $1 AND ended_at > now() - interval '1 minute'`, f.sbx.ID); n != 1 {
			t.Fatalf("periods that end with the stop = %d, want 1: %v", n, m3DBPeriods(t, f.s, f.sbx.ID))
		}
	})
}

// m3DBPeriod stores a period of a sandbox id, from and to relative to base; a
// zero to is one still open.
func m3DBPeriod(t *testing.T, s *db.Store, sandboxID string, wallet, creator uuid.UUID, key *uuid.UUID,
	machineType string, base time.Time, from, to time.Duration) {
	t.Helper()
	var ended *time.Time
	if to != 0 {
		ended = new(base.Add(to))
	}
	genExec(t, s, `
		INSERT INTO sandbox_usage_periods (sandbox_id, owner_id, created_by, api_key_id, machine_type, started_at, ended_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, sandboxID, wallet, creator, key, machineType, base.Add(from), ended)
}

// m3DBMeter writes a meter as "type=seconds ... open=n", types sorted.
func m3DBMeter(m db.UsageMeter) string {
	var types []string
	for name, seconds := range m.Seconds {
		types = append(types, fmt.Sprintf("%s=%d", name, int(math.Round(seconds))))
	}
	slices.Sort(types)
	return fmt.Sprintf("%v open=%d", types, m.Open)
}

// TestUsagePeriodsMeters: only the time inside the window counts, a running
// period up to the window's end, and each tenant reads its own rows.
func TestUsagePeriodsMeters(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)
	since := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	until := since.Add(1000 * time.Second)
	sbx, gone := ids.Sandbox(), ids.Sandbox()
	const s0 = time.Second

	// Across the window's start, inside it, still running, over before it, and
	// after it.
	m3DBPeriod(t, s, sbx, own, own, nil, "default", since, -100*s0, 10*s0)
	m3DBPeriod(t, s, sbx, own, own, nil, "large", since, 20*s0, 50*s0)
	m3DBPeriod(t, s, sbx, own, own, nil, "default", since, -500*s0, -400*s0)
	m3DBPeriod(t, s, sbx, own, own, nil, "default", since, 2000*s0, 2100*s0)
	m3DBPeriod(t, s, sbx, own, own, nil, "default", since, 900*s0, 0)
	// A sandbox whose row is gone, and another wallet's.
	m3DBPeriod(t, s, gone, own, own, nil, "small", since, 100*s0, 107*s0)
	theirs := ids.Sandbox()
	m3DBPeriod(t, s, theirs, other, other, nil, "xlarge", since, 100*s0, 200*s0)

	meters, err := s.SandboxUsage(t.Context(), own, []string{sbx, theirs}, since, until)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := m3DBMeter(meters[sbx]), "[default=110 large=30] open=1"; got != want {
		t.Errorf("meter of the sandbox = %s, want %s", got, want)
	}
	if _, ok := meters[theirs]; ok || len(meters) != 1 {
		t.Errorf("meters = %v, want only the wallet's own sandbox", meters)
	}
	deleted, err := s.DeletedSandboxUsage(t.Context(), own, since, until)
	if err != nil {
		t.Fatal(err)
	}
	// Neither sandbox has a row, so both of this wallet's count as deleted.
	if got, want := m3DBMeter(deleted), "[default=110 large=30 small=7] open=1"; got != want {
		t.Errorf("meter of the deleted sandboxes = %s, want %s", got, want)
	}
}

// TestUsagePeriodsKeyMeters: a key's meter is the time of the sandboxes it
// created while its person was their creator, in every wallet, and nobody else
// reads it.
func TestUsagePeriodsKeyMeters(t *testing.T) {
	s := dbtestOpen(t)
	person, teammate := owner(t, s), owner(t, s)
	key, _, err := s.CreateAPIKey(t.Context(), person, db.NewAPIKey{Name: "meter", Prefix: "bmb_", Actions: []string{"*"}})
	if err != nil {
		t.Fatal(err)
	}
	since := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	until := since.Add(1000 * time.Second)
	wallet := owner(t, s)
	sbx := ids.Sandbox()
	const s0 = time.Second
	m3DBPeriod(t, s, sbx, person, person, &key.ID, "default", since, s0, 11*s0)
	m3DBPeriod(t, s, sbx, wallet, person, &key.ID, "large", since, 20*s0, 25*s0)
	// Reassigned: the key stays on the sandbox, the time is the teammate's.
	m3DBPeriod(t, s, sbx, wallet, teammate, &key.ID, "default", since, 30*s0, 500*s0)
	m3DBPeriod(t, s, sbx, person, person, nil, "default", since, 600*s0, 700*s0)

	meters, err := s.APIKeyMeters(t.Context(), person, []uuid.UUID{key.ID}, since, until)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := m3DBMeter(meters[key.ID]), "[default=10 large=5] open=0"; got != want {
		t.Errorf("meter of the key = %s, want %s", got, want)
	}
	foreign, err := s.APIKeyMeters(t.Context(), teammate, []uuid.UUID{key.ID}, since, until)
	if err != nil {
		t.Fatal(err)
	}
	if len(foreign) != 0 {
		t.Errorf("another account reads %v of the key, want nothing", foreign)
	}
}

// m3DBCutoff is the stored cutoff of the retention of periods, "none" without
// one.
func m3DBCutoff(t *testing.T, s *db.Store) string {
	t.Helper()
	var out string
	if err := s.Pool().QueryRow(t.Context(), `SELECT COALESCE(
		(SELECT to_char(pruned_before AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') FROM usage_retention), 'none')`).Scan(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestUsagePeriodsPrune: the prune deletes, a batch at a time, every closed
// period that ended before the cutoff, keeps the newer and the open ones, and
// stores the cutoff, which never goes back.
func TestUsagePeriodsPrune(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	cutoff := time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)
	base := cutoff.Add(-1000 * time.Second)
	old, edge, open := ids.Sandbox(), ids.Sandbox(), ids.Sandbox()
	const s0 = time.Second
	for i := range 5 {
		m3DBPeriod(t, s, old, own, own, nil, "default", base, time.Duration(10*i+1)*s0, time.Duration(10*i+5)*s0)
	}
	// It ends at the cutoff, it runs across it, and it still runs.
	m3DBPeriod(t, s, edge, own, own, nil, "default", base, 900*s0, 1000*s0)
	m3DBPeriod(t, s, edge, own, own, nil, "default", base, 999*s0, 1001*s0)
	m3DBPeriod(t, s, open, own, own, nil, "default", base, s0, 0)

	if got := m3DBCutoff(t, s); got != "none" {
		t.Fatalf("cutoff before any prune = %s", got)
	}
	n, err := s.PruneUsagePeriods(t.Context(), cutoff, 2)
	if err != nil || n != 5 {
		t.Fatalf("PruneUsagePeriods = %d, %v, want 5", n, err)
	}
	if left := count(t, s, `SELECT count(*) FROM sandbox_usage_periods`); left != 3 {
		t.Errorf("%d periods left, want 3", left)
	}
	if left := count(t, s, `SELECT count(*) FROM sandbox_usage_periods WHERE sandbox_id = $1`, old); left != 0 {
		t.Errorf("%d old periods left", left)
	}
	if got := m3DBCutoff(t, s); got != "2025-12-01 00:00:00" {
		t.Errorf("cutoff = %s, want the prune's", got)
	}
	// A server with a longer retention moves nothing back.
	if n, err := s.PruneUsagePeriods(t.Context(), cutoff.Add(-24*time.Hour), 0); err != nil || n != 0 {
		t.Fatalf("an older prune = %d, %v", n, err)
	}
	if got := m3DBCutoff(t, s); got != "2025-12-01 00:00:00" {
		t.Errorf("cutoff after an older prune = %s", got)
	}
}

// TestUsagePeriodsPruneIsOneTransaction: a batch's deletion and the cutoff
// commit together or not at all.
func TestUsagePeriodsPruneIsOneTransaction(t *testing.T) {
	for _, tc := range []struct{ name, trigger string }{
		{"the cutoff is refused", `BEFORE INSERT OR UPDATE ON usage_retention`},
		{"the deletion is refused", `BEFORE DELETE ON sandbox_usage_periods`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtestOpen(t)
			own := owner(t, s)
			cutoff := time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)
			m3DBPeriod(t, s, ids.Sandbox(), own, own, nil, "default", cutoff, -time.Hour, -time.Minute)
			genExec(t, s, `CREATE FUNCTION m3db_refuse() RETURNS trigger AS $$
				BEGIN RAISE EXCEPTION 'refused'; END $$ LANGUAGE plpgsql`)
			genExec(t, s, `CREATE TRIGGER m3db_refuse `+tc.trigger+` FOR EACH ROW EXECUTE FUNCTION m3db_refuse()`)

			if n, err := s.PruneUsagePeriods(t.Context(), cutoff, 0); err == nil || n != 0 {
				t.Fatalf("PruneUsagePeriods = %d, %v, want an error", n, err)
			}
			if left := count(t, s, `SELECT count(*) FROM sandbox_usage_periods`); left != 1 {
				t.Errorf("%d periods left, want the one", left)
			}
			if got := m3DBCutoff(t, s); got != "none" {
				t.Errorf("cutoff = %s, want none", got)
			}
		})
	}
}
