package db_test

// Process samples and monitoring off (migration 00027): the write rules of the
// last sample, the claim of a poll round, the expiry, the removal of the
// detached rows of a sandbox without monitoring, the schema checks, and the
// migration itself (up/down/up and the upgrade of the populated fixture). They
// need BBRAFT_TEST_DATABASE_URL. Helpers carry the psamples prefix.

import (
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// psamplesMigration is the version this migration has.
const psamplesMigration = 27

// psamplesSecret is a command line's secret: it is in a stored sample only when
// the sandbox keeps samples.
const psamplesSecret = "planted-monitor-secret-4c1e"

// psamplesOpen is a test store with two nodes.
func psamplesOpen(t *testing.T) *db.Store {
	t.Helper()
	s := dbtestOpen(t)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 2000})
	node(t, s, "node-b", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 2000})
	return s
}

// psamplesSandbox creates a ready sandbox of own on nodeID.
func psamplesSandbox(t *testing.T, s *db.Store, own uuid.UUID, nodeID string) string {
	t.Helper()
	res := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: nodeID})
	ready, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: res.Sandbox.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: res.Sandbox.Version, To: db.StateReady,
	})
	if err != nil {
		t.Fatalf("ready transition: %v", err)
	}
	return ready.ID
}

// psamplesMonitoringOff switches the flag off the way the create will.
func psamplesMonitoringOff(t *testing.T, s *db.Store, sandboxID string) {
	t.Helper()
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, sandboxID); err != nil {
		t.Fatal(err)
	}
}

// psamplesMove moves the sandbox to a state through the store.
func psamplesMove(t *testing.T, s *db.Store, own uuid.UUID, sandboxID string, to db.SandboxState) {
	t.Helper()
	sbx, err := s.Sandbox(t.Context(), own, sandboxID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: sandboxID, Owner: own, FromStates: []db.SandboxState{sbx.State},
		ExpectedVersion: sbx.Version, To: to,
	}); err != nil {
		t.Fatalf("move %s to %s: %v", sandboxID, to, err)
	}
}

// psamplesSample is a sample of a sandbox, taken at the time.
func psamplesSample(id string, at time.Time, cpu float64) db.ProcessSample {
	return db.ProcessSample{
		SandboxID: id, SampledAt: at, ProcessesTotal: 3, VCPUs: 2, CPUPercent: cpu,
		MemoryUsedBytes: 1 << 20, MemoryTotalBytes: 2 << 20, DiskUsedBytes: 5, DiskTotalBytes: 10, IOPressurePercent: 1,
		Processes: []db.SampleProcess{{PID: 1, CPUPercent: cpu, MemoryBytes: 4096, Command: "run " + psamplesSecret}},
	}
}

func psamplesStore(t *testing.T, s *db.Store, node string, samples ...db.ProcessSample) []db.ProcessSample {
	t.Helper()
	got, err := s.StoreProcessSamples(t.Context(), node, samples)
	if err != nil {
		t.Fatalf("store samples: %v", err)
	}
	return got
}

func psamplesIDs(samples []db.ProcessSample) []string {
	out := make([]string, 0, len(samples))
	for _, s := range samples {
		out = append(out, s.SandboxID)
	}
	slices.Sort(out)
	return out
}

// TestProcessSamplesN2StoreRules: a node can report any id; a sample is stored
// only for a sandbox that is not deleted, has monitoring on and whose row names
// the node that answered. The write returns what it stored, with the owner.
func TestProcessSamplesN2StoreRules(t *testing.T) {
	s := psamplesOpen(t)
	own, other := owner(t, s), owner(t, s)
	now := time.Now().UTC().Truncate(time.Millisecond)

	good := psamplesSandbox(t, s, own, "node-a")
	otherNode := psamplesSandbox(t, s, own, "node-b")
	off := psamplesSandbox(t, s, own, "node-a")
	psamplesMonitoringOff(t, s, off)
	deleted := psamplesSandbox(t, s, own, "node-a")
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, deleted); err != nil {
		t.Fatal(err)
	}
	foreignOwner := psamplesSandbox(t, s, other, "node-a")
	unknown := ids.Sandbox()

	got := psamplesStore(t, s, "node-a",
		psamplesSample(good, now, 5), psamplesSample(otherNode, now, 5), psamplesSample(off, now, 5),
		psamplesSample(deleted, now, 5), psamplesSample(unknown, now, 5), psamplesSample(foreignOwner, now, 7))
	want := []string{good, foreignOwner}
	slices.Sort(want)
	if !slices.Equal(psamplesIDs(got), want) {
		t.Fatalf("stored %v, want %v", psamplesIDs(got), want)
	}
	for _, sample := range got {
		wantOwner := own
		if sample.SandboxID == foreignOwner {
			wantOwner = other // the owner is the sandbox's, whatever the node says
		}
		if sample.OwnerID != wantOwner {
			t.Fatalf("sample of %s has owner %v, want %v", sample.SandboxID, sample.OwnerID, wantOwner)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM process_samples`); n != 2 {
		t.Fatalf("%d rows, want 2", n)
	}
	for _, id := range []string{otherNode, off, deleted, unknown} {
		if n := count(t, s, `SELECT count(*) FROM process_samples WHERE sandbox_id = $1`, id); n != 0 {
			t.Fatalf("a sample of %s was stored", id)
		}
	}
	// The sandbox that is on node-b is stored when node-b says so.
	if got := psamplesStore(t, s, "node-b", psamplesSample(otherNode, now, 5)); len(got) != 1 {
		t.Fatalf("node-b's own sandbox was refused: %v", got)
	}
}

// TestProcessSamplesN2OlderNeverReplacesNewer: within one node, a sample that is
// not newer than the stored one is not stored; a sample twice in one call: the
// newer wins; nothing is returned for what was not stored.
func TestProcessSamplesN2OlderNeverReplacesNewer(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	now := time.Now().UTC().Truncate(time.Millisecond)

	// Twice in one call.
	got := psamplesStore(t, s, "node-a", psamplesSample(id, now.Add(-time.Minute), 1), psamplesSample(id, now, 2))
	if len(got) != 1 || got[0].CPUPercent != 2 {
		t.Fatalf("two samples in one call: %+v", got)
	}
	cpu := func() float64 {
		sample, err := s.LastProcessSample(t.Context(), own, id, now.Add(-time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return sample.CPUPercent
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, now.Add(-time.Second), 3)); len(got) != 0 || cpu() != 2 {
		t.Fatalf("an older sample replaced the newer: %+v cpu %v", got, cpu())
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, now, 4)); len(got) != 0 || cpu() != 2 {
		t.Fatalf("a sample of the same time replaced the stored: %+v cpu %v", got, cpu())
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, now.Add(time.Second), 5)); len(got) != 1 || cpu() != 5 {
		t.Fatalf("a newer sample was not stored: %+v cpu %v", got, cpu())
	}
}

// TestProcessSamplesAMoveToANodeBehind: after a move the new node's clock may be
// behind; its sample replaces the stored one at once (the time compares only
// within a node), and from then on its own older samples do not.
func TestProcessSamplesAMoveToANodeBehind(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	now := time.Now().UTC().Truncate(time.Millisecond)

	psamplesStore(t, s, "node-a", psamplesSample(id, now, 1))
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET node_id = 'node-b' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	// node-a, which no longer holds the sandbox, may not write.
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, now.Add(time.Minute), 9)); len(got) != 0 {
		t.Fatalf("the old node wrote after the move: %+v", got)
	}
	// node-b's clock is ten minutes behind.
	behind := now.Add(-10 * time.Minute)
	if got := psamplesStore(t, s, "node-b", psamplesSample(id, behind, 2)); len(got) != 1 {
		t.Fatal("the sample of the new node was refused for its clock")
	}
	sample, err := s.LastProcessSample(t.Context(), own, id, now.Add(-time.Hour))
	if err != nil || sample.NodeID != "node-b" || sample.CPUPercent != 2 || !sample.SampledAt.Equal(behind) {
		t.Fatalf("after the move: %+v %v", sample, err)
	}
	if got := psamplesStore(t, s, "node-b", psamplesSample(id, behind.Add(-time.Second), 3)); len(got) != 0 {
		t.Fatal("an older sample of the new node replaced a newer")
	}
	if got := psamplesStore(t, s, "node-b", psamplesSample(id, behind.Add(time.Second), 4)); len(got) != 1 {
		t.Fatal("a newer sample of the new node was refused")
	}
}

// psamplesStoredAgo makes the stored sample of a sandbox look stored that long ago.
func psamplesStoredAgo(t *testing.T, s *db.Store, sandboxID string, ago time.Duration) {
	t.Helper()
	tag, err := s.Pool().Exec(t.Context(), `
		UPDATE process_samples SET stored_at = now() - $2 * interval '1 second' WHERE sandbox_id = $1`, sandboxID, ago.Seconds())
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("set the age of the stored sample: %v, %d rows", err, tag.RowsAffected())
	}
}

// TestProcessSamplesClockSetBack: the clock of a node goes back ten minutes. Its
// samples are older than the stored one and are refused while that is fresh; once
// it was stored [db.ProcessSampleStale] ago the next one replaces it, and from
// then on the node's own order counts again. A sample with the very time of the
// stored one is never stored again.
func TestProcessSamplesClockSetBack(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	now := time.Now().UTC().Truncate(time.Millisecond)
	behind := now.Add(-10 * time.Minute)

	psamplesStore(t, s, "node-a", psamplesSample(id, now, 1))
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, behind, 2)); len(got) != 0 {
		t.Fatalf("an older sample replaced one that was just stored: %+v", got)
	}
	psamplesStoredAgo(t, s, id, db.ProcessSampleStale+time.Second)
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, now, 3)); len(got) != 0 {
		t.Fatalf("the stored sample was stored a second time: %+v", got)
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, behind, 4)); len(got) != 1 {
		t.Fatal("the samples of a node whose clock went back are lost until it catches up")
	}
	sample, err := s.LastProcessSample(t.Context(), own, id, now.Add(-time.Hour))
	if err != nil || sample.CPUPercent != 4 || !sample.SampledAt.Equal(behind) {
		t.Fatalf("after the clock went back: %+v %v", sample, err)
	}
	// The row is fresh again: the order of the node's clock counts.
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, behind.Add(-time.Second), 5)); len(got) != 0 {
		t.Fatal("an older sample replaced the one just stored")
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, behind.Add(30*time.Second), 6)); len(got) != 1 {
		t.Fatal("the next sample of the node was refused")
	}
}

// TestProcessSamplesLateFromAHealthyNode: the other side of the rule. A poll lives
// two intervals at most, so a sample that arrives late finds a newer one that was
// stored a minute ago at most. It does not replace it, then or at any time until
// the stored one is [db.ProcessSampleStale] old.
func TestProcessSamplesLateFromAHealthyNode(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	now := time.Now().UTC().Truncate(time.Millisecond)
	psamplesStore(t, s, "node-a", psamplesSample(id, now, 1))
	// The last age leaves room for a slow machine between the two statements.
	for _, ago := range []time.Duration{0, 30 * time.Second, time.Minute, db.ProcessSampleStale - 15*time.Second} {
		psamplesStoredAgo(t, s, id, ago)
		if got := psamplesStore(t, s, "node-a", psamplesSample(id, now.Add(-30*time.Second), 2)); len(got) != 0 {
			t.Fatalf("a late sample replaced a newer one stored %v ago: %+v", ago, got)
		}
	}
	sample, err := s.LastProcessSample(t.Context(), own, id, now.Add(-time.Hour))
	if err != nil || sample.CPUPercent != 1 || !sample.SampledAt.Equal(now) {
		t.Fatalf("the stored sample changed: %+v %v", sample, err)
	}
}

// TestProcessSamplesTwoServersNoDeadlock: two servers store samples of the same
// sandboxes at the same time, given in opposite orders, many times. Neither ever
// has to be ended by PostgreSQL (40P01), which would lose its round.
func TestProcessSamplesTwoServersNoDeadlock(t *testing.T) {
	first := psamplesOpen(t)
	second, err := db.OpenPool(t.Context(), first.Pool().Config().Copy(), db.Secrets{})
	if err != nil {
		t.Fatal("open the second store: connection failed")
	}
	t.Cleanup(second.Close)
	own := owner(t, first)
	forward := make([]string, 40)
	for i := range forward {
		forward[i] = psamplesSandbox(t, first, own, "node-a")
	}
	backward := slices.Clone(forward)
	slices.Reverse(backward)

	const rounds = 300
	base := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	var wg sync.WaitGroup
	for _, server := range []struct {
		name  string
		store *db.Store
		ids   []string
	}{{"first", first, forward}, {"second", second, backward}} {
		wg.Go(func() {
			for round := range rounds {
				samples := make([]db.ProcessSample, 0, len(server.ids))
				for _, id := range server.ids {
					samples = append(samples, psamplesSample(id, base.Add(time.Duration(round)*time.Millisecond), 1))
				}
				if _, err := server.store.StoreProcessSamples(t.Context(), "node-a", samples); err != nil {
					code := ""
					if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
						code = pgErr.Code
					}
					t.Errorf("%s server, round %d: code %q: %v", server.name, round, code, err)
					return
				}
			}
		})
	}
	wg.Wait()
	// The control: both wrote the same rows.
	if n := count(t, first, `SELECT count(*) FROM process_samples WHERE sampled_at = $1`,
		base.Add((rounds-1)*time.Millisecond)); n != int64(len(forward)) && !t.Failed() {
		t.Fatalf("%d of %d sandboxes have the sample of the last round", n, len(forward))
	}
}

// TestProcessSamplesN1MonitoringOffKeepsNothing: with the flag off, the write
// itself refuses (the flag is read in the statement, so one switched off since an
// earlier read wins), and no table holds the planted command; with it on, the
// control finds it.
func TestProcessSamplesN1MonitoringOffKeepsNothing(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	on, off := psamplesSandbox(t, s, own, "node-a"), psamplesSandbox(t, s, own, "node-a")
	now := time.Now().UTC().Truncate(time.Millisecond)

	// The flag is switched off between "read" and "write": nothing is stored.
	monitored, err := s.MonitoredSandboxes(t.Context(), "node-a", []string{on, off})
	if err != nil || len(monitored) != 2 {
		t.Fatalf("monitored before the switch: %v %v", monitored, err)
	}
	psamplesMonitoringOff(t, s, off)
	got := psamplesStore(t, s, "node-a", psamplesSample(on, now, 1), psamplesSample(off, now, 1))
	if !slices.Equal(psamplesIDs(got), []string{on}) {
		t.Fatalf("stored %v, want only the sandbox with monitoring on", psamplesIDs(got))
	}
	if _, err := s.LastProcessSample(t.Context(), own, off, now.Add(-time.Hour)); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("read of a sandbox without a sample: %v", err)
	}
	hits := environmentsScanTables(t, s, psamplesSecret)
	if !slices.Equal(hits, []string{"process_samples.processes"}) {
		t.Fatalf("the planted command is in %v, want only process_samples.processes (the control)", hits)
	}
	if n := count(t, s, `SELECT count(*) FROM process_samples WHERE sandbox_id = $1`, off); n != 0 {
		t.Fatal("a row of the sandbox without monitoring")
	}
	// A sample already stored is no excuse: with the flag off nothing is added.
	if monitored, err := s.MonitoredSandboxes(t.Context(), "node-a", []string{on, off}); err != nil || len(monitored) != 1 {
		t.Fatalf("monitored after the switch: %v %v", monitored, err)
	}
}

// TestMonitoredSandboxes: only the node's own, not deleted, monitored ones.
func TestMonitoredSandboxes(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	mine := psamplesSandbox(t, s, own, "node-a")
	off := psamplesSandbox(t, s, own, "node-a")
	psamplesMonitoringOff(t, s, off)
	elsewhere := psamplesSandbox(t, s, own, "node-b")
	deleted := psamplesSandbox(t, s, own, "node-a")
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, deleted); err != nil {
		t.Fatal(err)
	}
	got, err := s.MonitoredSandboxes(t.Context(), "node-a", []string{mine, off, elsewhere, deleted, ids.Sandbox(), "x"})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]struct{}{mine: {}}; !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got, err := s.MonitoredSandboxes(t.Context(), "node-a", nil); err != nil || len(got) != 0 {
		t.Fatalf("empty list: %v %v", got, err)
	}
}

// TestLastProcessSampleScope: the owner and the age bound the read.
func TestLastProcessSampleScope(t *testing.T) {
	s := psamplesOpen(t)
	own, other := owner(t, s), owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	at := time.Now().UTC().Truncate(time.Millisecond).Add(-time.Hour)
	psamplesStore(t, s, "node-a", psamplesSample(id, at, 6))

	sample, err := s.LastProcessSample(t.Context(), own, id, at)
	if err != nil || sample.ProcessesTotal != 3 || len(sample.Processes) != 1 || sample.Processes[0].Command != "run "+psamplesSecret ||
		sample.VCPUs != 2 || sample.MemoryTotalBytes != 2<<20 || sample.IOPressurePercent != 1 || sample.OwnerID != own {
		t.Fatalf("%+v %v", sample, err)
	}
	if _, err := s.LastProcessSample(t.Context(), other, id, at); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a foreign owner reads the sample: %v", err)
	}
	if _, err := s.LastProcessSample(t.Context(), own, id, at.Add(time.Millisecond)); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a sample older than notBefore is read: %v", err)
	}
	if _, err := s.LastProcessSample(t.Context(), uuid.Nil(), id, at); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("no owner: %v", err)
	}
	if _, err := s.LastProcessSample(t.Context(), own, ids.Sandbox(), at); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown sandbox: %v", err)
	}
}

// TestProcessSamplesExpiryAtSevenDays: a sample just before the cutoff goes, one
// just after stays; a batch smaller than the backlog still empties it.
func TestProcessSamplesExpiryAtSevenDays(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	cutoff := time.Now().UTC().Truncate(time.Millisecond).Add(-db.ProcessSampleKeep)
	before, after, exactly := psamplesSandbox(t, s, own, "node-a"), psamplesSandbox(t, s, own, "node-a"), psamplesSandbox(t, s, own, "node-a")
	var backlog []string
	for range 5 {
		backlog = append(backlog, psamplesSandbox(t, s, own, "node-a"))
	}
	// Written with the SQL: the poller refuses a sample this old, the retention
	// sweep must still clear what a past poller wrote.
	insert := func(id string, at time.Time) {
		if _, err := s.Pool().Exec(t.Context(), `
			INSERT INTO process_samples (sandbox_id, owner_id, node_id, sampled_at, processes_total, vcpus, cpu_percent,
				memory_used_bytes, memory_total_bytes, disk_used_bytes, disk_total_bytes, io_pressure_percent)
			VALUES ($1, $2, 'node-a', $3, 0, 1, 0, 0, 0, 0, 0, 0)`, id, own, at); err != nil {
			t.Fatal(err)
		}
	}
	insert(before, cutoff.Add(-time.Second))
	insert(after, cutoff.Add(time.Second))
	insert(exactly, cutoff)
	for _, id := range backlog {
		insert(id, cutoff.Add(-time.Hour))
	}
	n, err := s.DeleteExpiredProcessSamples(t.Context(), cutoff, 2)
	if err != nil || n != 6 {
		t.Fatalf("deleted %d, %v; want 6 (one just before, five backlog)", n, err)
	}
	present := func(id string) bool {
		return count(t, s, `SELECT count(*) FROM process_samples WHERE sandbox_id = $1`, id) == 1
	}
	if present(before) || !present(after) || !present(exactly) {
		t.Fatalf("before %v, after %v, exactly at the cutoff %v", present(before), present(after), present(exactly))
	}
	if n, err := s.DeleteExpiredProcessSamples(t.Context(), cutoff, 0); err != nil || n != 0 {
		t.Fatalf("second sweep deleted %d, %v", n, err)
	}
}

// TestClaimProcessPoll: one claim per window, at once or later; the window runs
// out; an unknown node is not found; of many callers at once one wins.
func TestClaimProcessPoll(t *testing.T) {
	s := psamplesOpen(t)
	ctx := t.Context()
	claim := func(node string, window time.Duration) bool {
		t.Helper()
		ok, err := s.ClaimProcessPoll(ctx, node, window)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		return ok
	}
	if !claim("node-a", time.Hour) {
		t.Fatal("the first claim was refused")
	}
	if claim("node-a", time.Hour) {
		t.Fatal("a second claim within the window was granted")
	}
	if !claim("node-b", time.Hour) {
		t.Fatal("a claim of another node was refused")
	}
	// The window is the caller's: the same row, a shorter window, once it has run out.
	time.Sleep(120 * time.Millisecond)
	if claim("node-a", time.Hour) {
		t.Fatal("claimed within the hour")
	}
	if !claim("node-a", 100*time.Millisecond) {
		t.Fatal("a claim after the window was refused")
	}
	if _, err := s.ClaimProcessPoll(ctx, "node-unknown", time.Second); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown node: %v", err)
	}
	if _, err := s.ClaimProcessPoll(ctx, "node-a", 0); err == nil {
		t.Fatal("a claim without a window")
	}

	// Many servers at once. The calls start together but reach the database
	// over the time the pool takes to open their connections, so the window
	// is far longer than that spread: the last claim is two hours old, every
	// call may claim when it starts and none may again before the burst ends.
	if _, err := s.Pool().Exec(ctx,
		`UPDATE node_process_polls SET claimed_at = now() - interval '2 hours' WHERE node_id = 'node-a'`); err != nil {
		t.Fatal(err)
	}
	var granted atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if ok, err := s.ClaimProcessPoll(ctx, "node-a", time.Hour); err == nil && ok {
				granted.Add(1)
			}
		})
	}
	wg.Wait()
	if granted.Load() != 1 {
		t.Fatalf("%d of 16 simultaneous claims were granted, want 1", granted.Load())
	}
}

// TestProcessSamplesSchemaChecks: the schema refuses what the poller never
// writes: not-finite or negative numbers, more than 12 processes, a processes
// value that is not a list, and numbers outside their bounds.
func TestProcessSamplesSchemaChecks(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	insert := func(column string, value any) error {
		// One good row with one column replaced.
		cols := map[string]any{
			"processes_total": 1, "processes": "[]", "vcpus": 1, "cpu_percent": 1.0, "memory_used_bytes": 1,
			"memory_total_bytes": 1, "disk_used_bytes": 1, "disk_total_bytes": 1, "io_pressure_percent": 1.0,
		}
		cols[column] = value
		_, err := s.Pool().Exec(t.Context(), `
			INSERT INTO process_samples (sandbox_id, owner_id, node_id, sampled_at, processes_total, processes, vcpus,
				cpu_percent, memory_used_bytes, memory_total_bytes, disk_used_bytes, disk_total_bytes, io_pressure_percent)
			VALUES ($1, $2, 'node-a', now(), $3, $4::jsonb, $5, $6, $7, $8, $9, $10, $11)
			ON CONFLICT (sandbox_id) DO NOTHING`,
			id, own, cols["processes_total"], cols["processes"], cols["vcpus"], cols["cpu_percent"],
			cols["memory_used_bytes"], cols["memory_total_bytes"], cols["disk_used_bytes"], cols["disk_total_bytes"],
			cols["io_pressure_percent"])
		return err
	}
	twelve, thirteen := "[", "["
	for i := range 13 {
		if i > 0 {
			thirteen += ","
		}
		thirteen += `{"pid":1}`
		if i < 12 {
			if i > 0 {
				twelve += ","
			}
			twelve += `{"pid":1}`
		}
	}
	twelve += "]"
	thirteen += "]"
	for _, tc := range []struct {
		name, column string
		value        any
	}{
		{"NaN cpu", "cpu_percent", math.NaN()},
		{"infinite cpu", "cpu_percent", math.Inf(1)},
		{"negative cpu", "cpu_percent", -1.0},
		{"cpu past the bound", "cpu_percent", 500000.0},
		{"NaN io pressure", "io_pressure_percent", math.NaN()},
		{"io pressure past 100", "io_pressure_percent", 100.5},
		{"negative memory", "memory_used_bytes", -1},
		{"negative disk", "disk_total_bytes", -1},
		{"negative total", "processes_total", -1},
		{"total past the bound", "processes_total", 4194305},
		{"negative vcpus", "vcpus", -1},
		{"vcpus past the bound", "vcpus", 4097},
		{"13 processes", "processes", thirteen},
		{"processes not a list", "processes", `{"pid":1}`},
		{"processes a string", "processes", `"x"`},
	} {
		err := insert(tc.column, tc.value)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != "23514" {
			t.Errorf("%s: %v, want a check violation", tc.name, err)
		}
	}
	// The same row with good values, and 12 processes, is accepted.
	if err := insert("processes", twelve); err != nil {
		t.Fatalf("a good row: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM process_samples`); n != 1 {
		t.Fatalf("%d rows", n)
	}
}

// --- item 5: the detached rows of a sandbox without monitoring ----------------------

// psamplesDetached allocates a running detached command that is not captured.
func psamplesDetached(t *testing.T, s *db.Store, own uuid.UUID, sandboxID, text string) db.CommandRecord {
	t.Helper()
	rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: sandboxID, Command: text})
	if err != nil {
		t.Fatalf("allocate: %v", err)
	}
	if _, err := s.ObserveCommand(t.Context(), own, sandboxID, rec.ProcessID, db.CommandObservation{Status: db.CommandRunning, PID: 77}); err != nil {
		t.Fatalf("observe: %v", err)
	}
	return rec
}

func psamplesRows(t *testing.T, s *db.Store, sandboxID string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM command_records WHERE sandbox_id = $1`, sandboxID)
}

// TestUnmonitoredDetachedRowGoesWhenTheSandboxStops: the row of a sandbox with
// monitoring off answers by process id while it runs, also while it is being
// stopped, and is gone when the stop completes, the sandbox fails or it is
// deleted; with monitoring on, nothing is removed.
func TestUnmonitoredDetachedRowGoesWhenTheSandboxStops(t *testing.T) {
	type endFn func(t *testing.T, s *db.Store, own uuid.UUID, id string)
	toState := func(states ...db.SandboxState) endFn {
		return func(t *testing.T, s *db.Store, own uuid.UUID, id string) {
			for _, state := range states {
				psamplesMove(t, s, own, id, state)
			}
		}
	}
	deleteIt := func(t *testing.T, s *db.Store, _ uuid.UUID, id string) {
		if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, id); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name       string
		monitoring bool
		end        endFn
		gone       bool
		// stopping: the test looks at the rows while the sandbox is archiving.
		stopping bool
	}{
		{"stop completes", false, toState(db.StateArchiving, db.StateArchived), true, true},
		{"a failure", false, toState(db.StateError), true, false},
		{"a deletion", false, deleteIt, true, false},
		{"monitoring on, stop completes", true, toState(db.StateArchiving, db.StateArchived), false, true},
		{"monitoring on, a failure", true, toState(db.StateError), false, false},
		{"monitoring on, a deletion", true, deleteIt, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := psamplesOpen(t)
			own := owner(t, s)
			id := psamplesSandbox(t, s, own, "node-a")
			if !tc.monitoring {
				psamplesMonitoringOff(t, s, id)
			}
			first := psamplesDetached(t, s, own, id, "sleep 100")
			second := psamplesDetached(t, s, own, id, "sleep 200")
			// While the sandbox runs, and while it is stopping, the rows answer.
			if _, err := s.CommandRecord(t.Context(), own, id, first.ProcessID); err != nil {
				t.Fatalf("status while running: %v", err)
			}
			psamplesMove(t, s, own, id, db.StateIdle)
			if n := psamplesRows(t, s, id); n != 2 {
				t.Fatalf("%d rows after a move between running states, want 2", n)
			}
			if tc.stopping {
				psamplesMove(t, s, own, id, db.StateArchiving)
				if n := psamplesRows(t, s, id); n != 2 {
					t.Fatalf("%d rows while archiving, want 2: a status by process id works until the stop is complete", n)
				}
				psamplesMove(t, s, own, id, db.StateReady) // back, so tc.end starts from a running state
			}
			tc.end(t, s, own, id)

			want := int64(2)
			if tc.gone {
				want = 0
			}
			if n := psamplesRows(t, s, id); n != want {
				t.Fatalf("%d rows after the end, want %d", n, want)
			}
			if tc.gone {
				// A late observation finds no row and makes none.
				_, err := s.ObserveCommand(t.Context(), own, id, second.ProcessID, db.CommandObservation{Status: db.CommandRunning, PID: 77})
				if !errors.Is(err, db.ErrNotFound) {
					t.Fatalf("late observation: %v, want not found", err)
				}
				if n := psamplesRows(t, s, id); n != 0 {
					t.Fatalf("a late observation made %d rows", n)
				}
				// The process ids are never handed out twice.
				if n := count(t, s, `SELECT last_process_id FROM command_process_counters WHERE sandbox_id = $1`, id); n != 2 {
					t.Fatalf("the counter is %d, want 2", n)
				}
			}
		})
	}
}

// TestUnmonitoredRowsOfOtherSandboxesStay: the trigger takes the rows of the
// sandbox that stopped and no others, and not a captured row.
func TestUnmonitoredRowsOfOtherSandboxesStay(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	stopping := psamplesSandbox(t, s, own, "node-a")
	neighbour := psamplesSandbox(t, s, own, "node-a")
	psamplesMonitoringOff(t, s, stopping)
	psamplesMonitoringOff(t, s, neighbour)
	psamplesDetached(t, s, own, stopping, "a")
	psamplesDetached(t, s, own, neighbour, "b")
	// A captured row (one that has output) is not the trigger's: it is not a
	// row of a sandbox without monitoring in practice, but the rule is "not
	// captured", and a captured row must never lose its segments' parent.
	rec, err := s.AllocateCommand(t.Context(), own, db.AllocateCommandParams{SandboxID: stopping, Command: "c", Captured: true, NodeID: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	psamplesMove(t, s, own, stopping, db.StateArchiving)
	psamplesMove(t, s, own, stopping, db.StateArchived)
	if n := psamplesRows(t, s, stopping); n != 1 {
		t.Fatalf("%d rows left, want only the captured one", n)
	}
	if n := count(t, s, `SELECT count(*) FROM command_records WHERE id = $1`, rec.CommandID); n != 1 {
		t.Fatal("the captured row was removed")
	}
	if n := psamplesRows(t, s, neighbour); n != 1 {
		t.Fatalf("the neighbour lost its row: %d", n)
	}
}

// --- the migration ---------------------------------------------------------------------

var psamplesTables = []string{"process_samples", "node_process_polls"}

// psamplesCopies are the tables of copies that 00027 gives the monitoring setting.
var psamplesCopies = []string{"snapshots", "saved_snapshots"}

// psamplesCopyColumn reports whether a table of copies has the setting.
func psamplesCopyColumn(t *testing.T, s *db.Store, table string) bool {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1 AND column_name = 'monitoring'`, table) == 1
}

// psamplesTrigger reports whether the trigger exists.
func psamplesTrigger(t *testing.T, s *db.Store) bool {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM pg_trigger WHERE tgname = 'sandboxes_drop_unmonitored_commands' AND NOT tgisinternal`) == 1
}

// TestProcessSamplesMigrationUpDownUp rolls 00027 back and forward over a
// database that holds samples and claims: the Down drops them (a sample is
// replaced every 30 s and expires after 7 days; the claims hold nothing), the
// Up makes them again and the trigger works again.
func TestProcessSamplesMigrationUpDownUp(t *testing.T) {
	s := psamplesOpen(t)
	own := owner(t, s)
	id := psamplesSandbox(t, s, own, "node-a")
	psamplesStore(t, s, "node-a", psamplesSample(id, time.Now().UTC(), 1))
	if ok, err := s.ClaimProcessPoll(t.Context(), "node-a", time.Minute); err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	// A copy of a sandbox with monitoring off does not stop the Down; it loses the
	// setting, the sandbox keeps it.
	quiet := psamplesSandbox(t, s, own, "node-a")
	psamplesMonitoringOff(t, s, quiet)
	gen := genComplete(t, s, own, quiet, time.Now())
	saved := snapshotAcceptSave(t, s, own, quiet, "quiet")
	for table, copied := range map[string]uuid.UUID{"snapshots": gen.ID, "saved_snapshots": saved.ID} {
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE id = $1 AND NOT monitoring`, copied); n != 1 {
			t.Fatalf("the row of %s does not have the source's setting", table)
		}
	}

	if _, err := phase1Provider(t, s).DownTo(t.Context(), psamplesMigration-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != psamplesMigration-1 {
		t.Fatalf("schema version after down: %d", version)
	}
	for _, table := range psamplesTables {
		if environmentsTable(t, s, table) {
			t.Fatalf("table %s survived the down migration", table)
		}
	}
	if psamplesTrigger(t, s) || count(t, s, `SELECT count(*) FROM pg_proc WHERE proname = 'bbraft_drop_unmonitored_commands'
		AND pronamespace = current_schema()::regnamespace`) != 0 {
		t.Fatal("the trigger or its function survived the down migration")
	}
	for _, table := range psamplesCopies {
		if psamplesCopyColumn(t, s, table) {
			t.Fatalf("the column of %s survived the down migration", table)
		}
	}
	// The sandboxes are as they were. From here to the up only plain SQL reads: the
	// store's columns are those of the latest migration.
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND NOT monitoring`, quiet); n != 1 {
		t.Fatal("the sandbox lost its setting in the down")
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`, id, own); n != 1 {
		t.Fatalf("%d rows of the sandbox after the down", n)
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	for _, table := range psamplesTables {
		if !environmentsTable(t, s, table) || count(t, s, "SELECT count(*) FROM "+table) != 0 {
			t.Fatalf("table %s is missing or not empty after up", table)
		}
	}
	if !psamplesTrigger(t, s) {
		t.Fatal("the trigger is missing after up")
	}
	for _, table := range psamplesCopies {
		if !psamplesCopyColumn(t, s, table) || count(t, s, "SELECT count(*) FROM "+table+" WHERE NOT monitoring") != 0 {
			t.Fatalf("the column of %s is missing after up, or a row that existed is off", table)
		}
	}
	// And it works: a stop of a sandbox without monitoring takes its detached row.
	psamplesMonitoringOff(t, s, id)
	psamplesDetached(t, s, own, id, "sleep 1")
	psamplesMove(t, s, own, id, db.StateArchiving)
	psamplesMove(t, s, own, id, db.StateArchived)
	if n := psamplesRows(t, s, id); n != 0 {
		t.Fatalf("%d rows after the stop, want 0", n)
	}
	if got := psamplesStore(t, s, "node-a", psamplesSample(id, time.Now().UTC(), 1)); len(got) != 0 {
		t.Fatalf("a sample of a sandbox without monitoring was stored after up: %v", got)
	}
}

// TestProcessSamplesMigrationUpgradePopulated upgrades a database that holds what
// a server at version 23 holds: every row is still there, the new tables are
// empty, a sample can be stored for an upgraded sandbox, and the trigger takes the
// detached rows of an upgraded sandbox whose flag is off while the others keep
// theirs.
func TestProcessSamplesMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if after := populatedCounts(t, s); !maps.Equal(before, after) {
		t.Fatalf("row counts changed by the upgrade:\nbefore %v\nafter  %v", before, after)
	}
	for _, table := range psamplesTables {
		if n := count(t, s, "SELECT count(*) FROM "+table); n != 0 {
			t.Fatalf("table %s holds %d rows right after the upgrade", table, n)
		}
	}
	// The copies that exist are on: nothing could be switched off before.
	for _, table := range psamplesCopies {
		total := count(t, s, "SELECT count(*) FROM "+table)
		if on := count(t, s, "SELECT count(*) FROM "+table+" WHERE monitoring"); total == 0 || on != total {
			t.Fatalf("%d of the %d rows of %s have monitoring on", on, total, table)
		}
	}
	fx.verifyThroughStore(t, s)

	// A sample of an upgraded sandbox is stored and read back.
	running, idle := fx.sandboxes["running"], fx.sandboxes["idle"]
	now := time.Now().UTC().Truncate(time.Millisecond)
	if got := psamplesStore(t, s, "node-a", psamplesSample(running, now, 3)); len(got) != 1 || got[0].OwnerID != fx.ownerA {
		t.Fatalf("a sample of an upgraded sandbox: %+v", got)
	}
	if _, err := s.LastProcessSample(t.Context(), fx.ownerA, running, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	// The fixture's detached rows (8 on "running", 1 on "idle") are not captured.
	// With the flag off on "running", its stop takes its rows and no other.
	rowsBefore := psamplesRows(t, s, idle)
	psamplesMonitoringOff(t, s, running)
	if n := psamplesRows(t, s, running); n != 8 {
		t.Fatalf("the fixture's running sandbox has %d rows, want 8", n)
	}
	if _, err := s.Pool().Exec(t.Context(), `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, running); err != nil {
		t.Fatal(err)
	}
	if n := psamplesRows(t, s, running); n != 0 {
		t.Fatalf("%d rows of the stopped sandbox without monitoring, want 0", n)
	}
	if n := psamplesRows(t, s, idle); n != rowsBefore {
		t.Fatalf("the idle sandbox has %d rows, want %d", n, rowsBefore)
	}
	if n := count(t, s, `SELECT last_process_id FROM command_process_counters WHERE sandbox_id = $1`, running); n != 8 {
		t.Fatalf("the process id counter is %d, want 8", n)
	}

	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	// The Down drops what is there.
	if _, err := phase1Provider(t, s).DownTo(t.Context(), psamplesMigration-1); err != nil {
		t.Fatalf("down: %v", err)
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
}
