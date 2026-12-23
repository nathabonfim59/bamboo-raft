package db_test

// Point B of the environment upgrade: a request that finds a live job for the
// same sandbox, target and boot joins it; each request releases its own share;
// the queue of an account is bounded (migration 00031). They need
// BBRAFT_TEST_DATABASE_URL (dbtest.Open); written, not run, where it is not set.

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// joinPush is the accept of a push of the latest version: live sandboxes only.
func (f *upgradeFixture) joinPush(t *testing.T, within time.Duration) db.UpgradeAccepted {
	t.Helper()
	return f.accept(t, db.UpgradeRequest{LiveOnly: true, Version: f.v2.ID, StartWithin: within})
}

type joinJob struct {
	id       uuid.UUID
	sandbox  string
	state    string
	waiters  int
	notAfter int64
}

// joinJobs reads the environment jobs of the account that have the target v.
func (f *upgradeFixture) joinJobs(t *testing.T, version uuid.UUID) []joinJob {
	t.Helper()
	rows, err := f.s.Pool().Query(t.Context(), `
		SELECT id, sandbox_id, state, waiters, (payload->>'NotAfterMs')::bigint
		FROM jobs WHERE kind = $1 AND owner_id = $2 AND payload->>'Target' = $3 ORDER BY sandbox_id, created_at, id`,
		db.JobEnvironment, f.own, version.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []joinJob
	for rows.Next() {
		var j joinJob
		if err := rows.Scan(&j.id, &j.sandbox, &j.state, &j.waiters, &j.notAfter); err != nil {
			t.Fatal(err)
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func live(jobs []joinJob) []joinJob {
	return slices.DeleteFunc(slices.Clone(jobs), func(j joinJob) bool { return j.state != "queued" && j.state != "running" })
}

func sortedIDs(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	slices.Sort(out)
	return out
}

// TestUpgradeJoinsTheLiveJob: a second request for the same target queues nothing: it gets the
// ids of the jobs that are there, each job has two waiters, the deadline of the job is the later
// of the two, and the answer of each counts the same sandboxes. A job that is running is joined
// too.
func TestUpgradeJoinsTheLiveJob(t *testing.T) {
	f := upgradeSetup(t)
	first := f.joinPush(t, time.Minute)
	second := f.joinPush(t, 5*time.Minute)
	if len(first.JobIDs) != 2 || !slices.Equal(sortedIDs(first.JobIDs), sortedIDs(second.JobIDs)) {
		t.Fatalf("jobs %v and %v, want the same two", first.JobIDs, second.JobIDs)
	}
	if a, b := slices.Sorted(slices.Values(first.Selected)), slices.Sorted(slices.Values(second.Selected)); !slices.Equal(a, b) {
		t.Fatalf("selected %v and %v", a, b)
	}
	jobs := f.joinJobs(t, f.v2.ID)
	if len(jobs) != 2 {
		t.Fatalf("%d jobs for two running sandboxes: %+v", len(jobs), jobs)
	}
	for _, j := range jobs {
		if j.waiters != 2 || j.state != "queued" {
			t.Errorf("job %+v, want two waiters and queued", j)
		}
		if j.notAfter != second.NotAfter.UnixMilli() {
			t.Errorf("deadline %d, want the later request's %d", j.notAfter, second.NotAfter.UnixMilli())
		}
	}
	// A request with an earlier deadline does not shorten it.
	third := f.joinPush(t, time.Second)
	if !third.NotAfter.Before(second.NotAfter) {
		t.Fatal("the third request's deadline is not the earlier one")
	}
	for _, j := range f.joinJobs(t, f.v2.ID) {
		if j.waiters != 3 || j.notAfter != second.NotAfter.UnixMilli() {
			t.Errorf("job %+v after a request with an earlier deadline", j)
		}
	}
	// A running job is joined as well.
	genExec(t, f.s, `UPDATE jobs SET state = 'running' WHERE id = $1`, first.JobIDs[0])
	fourth := f.joinPush(t, time.Minute)
	if !slices.Equal(sortedIDs(first.JobIDs), sortedIDs(fourth.JobIDs)) || len(f.joinJobs(t, f.v2.ID)) != 2 {
		t.Fatal("a running job was not joined")
	}
}

// TestUpgradeJoinUnderConcurrentRequests: two accepts at the same time, repeated: one job per sandbox,
// two waiters, the same ids in both answers.
func TestUpgradeJoinUnderConcurrentRequests(t *testing.T) {
	f := upgradeSetup(t)
	for round := range 10 {
		genExec(t, f.s, `UPDATE jobs SET state = 'cancelled' WHERE state IN ('queued', 'running')`)
		gate := make(chan struct{})
		var wg sync.WaitGroup
		answers := make([]db.UpgradeAccepted, 2)
		errs := make([]error, 2)
		for i := range 2 {
			wg.Go(func() {
				<-gate
				answers[i], errs[i] = f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
					Owner: f.own, Environment: f.base.ID, Version: f.v2.ID, LiveOnly: true, StartWithin: time.Minute})
			})
		}
		close(gate)
		wg.Wait()
		if errs[0] != nil || errs[1] != nil {
			t.Fatalf("round %d: %v / %v", round, errs[0], errs[1])
		}
		if !slices.Equal(sortedIDs(answers[0].JobIDs), sortedIDs(answers[1].JobIDs)) || len(answers[0].JobIDs) != 2 {
			t.Fatalf("round %d: %v and %v", round, answers[0].JobIDs, answers[1].JobIDs)
		}
		jobs := live(f.joinJobs(t, f.v2.ID))
		if len(jobs) != 2 {
			t.Fatalf("round %d: %d live jobs for 2 running sandboxes", round, len(jobs))
		}
		for _, j := range jobs {
			if j.waiters != 2 {
				t.Fatalf("round %d: job %+v", round, j)
			}
		}
	}
}

// TestUpgradeOneHundredRequests: a hundred requests of one account at once leave no more live jobs
// than there are running sandboxes, and every share is counted.
func TestUpgradeOneHundredRequests(t *testing.T) {
	f := upgradeSetup(t)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	errs := make(chan error, 100)
	for range 100 {
		wg.Go(func() {
			<-gate
			_, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
				Owner: f.own, Environment: f.base.ID, Version: f.v2.ID, LiveOnly: true, StartWithin: time.Minute})
			errs <- err
		})
	}
	close(gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("an accept failed: %v", err)
		}
	}
	jobs := f.joinJobs(t, f.v2.ID)
	if len(jobs) != 2 {
		t.Fatalf("%d jobs for two running sandboxes after 100 requests", len(jobs))
	}
	for _, j := range jobs {
		if j.waiters != 100 {
			t.Errorf("job %+v, want 100 waiters", j)
		}
	}
}

// TestUpgradeWithdrawIsTheLastShare: the first of two requests to give up does not cancel the job;
// it stays queued and is claimed and run for the other; when that one gives up it runs nothing
// more; the last release of a job nobody began cancels it once, with one event per sandbox; a
// repeated release does nothing.
func TestUpgradeWithdrawIsTheLastShare(t *testing.T) {
	f := upgradeSetup(t)
	a := f.joinPush(t, time.Minute)
	b := f.joinPush(t, time.Minute)
	events := func() int {
		n := 0
		for _, name := range []string{"running", "ready"} {
			n += len(f.events(t, name))
		}
		return n
	}
	before := events()

	if n, err := f.s.WithdrawUpgradeJobs(t.Context(), a.JobIDs); err != nil || n != 0 {
		t.Fatalf("the first release cancelled %d: %v", n, err)
	}
	for _, j := range f.joinJobs(t, f.v2.ID) {
		if j.state != "queued" || j.waiters != 1 {
			t.Fatalf("after the first release: %+v", j)
		}
	}
	if events() != before {
		t.Fatal("an event was written while a request still waits")
	}
	if q, _, err := f.s.UpgradeJobsPending(t.Context(), b.JobIDs); err != nil || q != 2 {
		t.Fatalf("the other request sees %d queued: %v", q, err)
	}
	// A worker begins one of them for the other request; its release leaves it running.
	genExec(t, f.s, `UPDATE jobs SET state = 'running' WHERE id = $1`, b.JobIDs[0])
	if n, err := f.s.WithdrawUpgradeJobs(t.Context(), b.JobIDs); err != nil || n != 1 {
		t.Fatalf("the last release cancelled %d, want only the one nobody began: %v", n, err)
	}
	if got := events(); got != before+1 {
		t.Fatalf("%d events, want one more than before (%d)", got, before)
	}
	states := map[string]int{}
	for _, j := range f.joinJobs(t, f.v2.ID) {
		states[j.state]++
		if j.waiters != 0 {
			t.Errorf("job %+v has shares left", j)
		}
	}
	if states["running"] != 1 || states["cancelled"] != 1 {
		t.Fatalf("states %v", states)
	}
	if n, _ := f.s.WithdrawUpgradeJobs(t.Context(), b.JobIDs); n != 0 || events() != before+1 {
		t.Fatalf("a repeated release cancelled %d, events %d", n, events())
	}
	if n, _ := f.s.WithdrawUpgradeJobs(t.Context(), a.JobIDs); n != 0 || events() != before+1 {
		t.Fatal("the first request's repeated release changed something")
	}
}

// TestUpgradeJoinAgainstTheLastRelease: a request joins while the last other request gives up. In every
// order the joiner's jobs are live and queued, there is one live job per sandbox, and nobody's job is
// cancelled under it.
func TestUpgradeJoinAgainstTheLastRelease(t *testing.T) {
	f := upgradeSetup(t)
	for round := range 15 {
		genExec(t, f.s, `UPDATE jobs SET state = 'cancelled' WHERE state IN ('queued', 'running')`)
		a := f.joinPush(t, time.Minute)
		gate := make(chan struct{})
		var wg sync.WaitGroup
		var b db.UpgradeAccepted
		var errA, errB error
		wg.Go(func() {
			<-gate
			_, errA = f.s.WithdrawUpgradeJobs(t.Context(), a.JobIDs)
		})
		wg.Go(func() {
			<-gate
			b, errB = f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
				Owner: f.own, Environment: f.base.ID, Version: f.v2.ID, LiveOnly: true, StartWithin: time.Minute})
		})
		close(gate)
		wg.Wait()
		if errA != nil || errB != nil {
			t.Fatalf("round %d: %v / %v", round, errA, errB)
		}
		if q, r, err := f.s.UpgradeJobsPending(t.Context(), b.JobIDs); err != nil || q != 2 || r != 0 {
			t.Fatalf("round %d: the joiner's jobs: %d queued %d running (%v)", round, q, r, err)
		}
		if jobs := live(f.joinJobs(t, f.v2.ID)); len(jobs) != 2 {
			t.Fatalf("round %d: %d live jobs", round, len(jobs))
		}
	}
}

// TestUpgradeDeadRequestNeverReleases: the request that made the job dies (it never releases): the job
// keeps its share, nobody cancels it, and a worker that gets it after its time may not begin the
// upgrade (it ends as the "unavailable" of the lifecycle test, once, by the database's clock).
func TestUpgradeDeadRequestNeverReleases(t *testing.T) {
	f := upgradeSetup(t)
	acc := f.joinPush(t, 700*time.Millisecond)
	// Another request comes and goes while the first is silent: its release is not the last one.
	f.joinPush(t, 700*time.Millisecond)
	if n, err := f.s.WithdrawUpgradeJobs(t.Context(), acc.JobIDs); err != nil || n != 0 {
		t.Fatalf("a release cancelled %d with a share left: %v", n, err)
	}
	time.Sleep(900 * time.Millisecond)
	for _, j := range f.joinJobs(t, f.v2.ID) {
		if j.state != "queued" || j.waiters != 1 {
			t.Fatalf("job %+v: the dead request's share should keep it queued", j)
		}
	}
	sbx := f.sandboxes["running"]
	var generation int64
	// The fixture's creation jobs and the other sandbox's job are not the one claimed here.
	genExec(t, f.s, `UPDATE jobs SET state = 'cancelled' WHERE state = 'queued' AND NOT (kind = 'sandbox.environment' AND sandbox_id = $1)`, sbx)
	if err := f.s.Pool().QueryRow(t.Context(), `SELECT lifecycle_generation FROM sandboxes WHERE id = $1`, sbx).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	job, err := f.s.ClaimJob(t.Context(), "w", time.Minute)
	if err != nil || job.SandboxID == nil || *job.SandboxID != sbx {
		t.Fatalf("claim: %+v %v", job, err)
	}
	var payload db.EnvironmentPayload
	if err := json.Unmarshal([]byte(job.Payload), &payload); err != nil || payload.Target == nil {
		t.Fatalf("payload %s: %v", job.Payload, err)
	}
	_, err = f.s.BeginUpgrade(t.Context(), db.JobClaim{JobID: job.ID, Worker: "w", Token: job.LeaseToken}, f.own, sbx, generation,
		db.UpgradeTarget{Version: *payload.Target, NotAfter: time.UnixMilli(payload.NotAfterMs), Budget: time.Minute})
	if err != db.ErrUpgradeExpired {
		t.Fatalf("a job claimed after its time began: %v", err)
	}
}

// TestUpgradeTargetsAndBootsAreKeys: another target, and another boot of the sandbox, get a job of their
// own (the older one ends as stale, or as unavailable, as before). The live sandboxes behind v2 are
// "running" and "ready"; behind v3 also "current", which was created on v2: each (sandbox, target)
// has exactly one live job.
func TestUpgradeTargetsAndBootsAreKeys(t *testing.T) {
	f := upgradeSetup(t)
	f.joinPush(t, time.Minute)
	v3 := envsSetVar(t, f.s, f.own, f.base.ID, "A", "3")
	acc := f.accept(t, db.UpgradeRequest{LiveOnly: true, Version: v3.ID})
	// liveBySandbox names the live jobs of a target by sandbox, failing on a second one.
	liveBySandbox := func(version uuid.UUID) map[string]uuid.UUID {
		t.Helper()
		out := map[string]uuid.UUID{}
		for _, j := range live(f.joinJobs(t, version)) {
			if _, dup := out[j.sandbox]; dup {
				t.Fatalf("two live jobs of sandbox %s for target %s", j.sandbox, version)
			}
			out[j.sandbox] = j.id
		}
		return out
	}
	names := func(jobs map[string]uuid.UUID) []string {
		var out []string
		for name, id := range f.sandboxes {
			if _, ok := jobs[id]; ok {
				out = append(out, name)
			}
		}
		slices.Sort(out)
		return out
	}
	v2Jobs, v3Jobs := liveBySandbox(f.v2.ID), liveBySandbox(v3.ID)
	if got, want := names(v2Jobs), []string{"ready", "running"}; !slices.Equal(got, want) || len(v2Jobs) != len(want) {
		t.Fatalf("v2 jobs of %v (%d), want %v", got, len(v2Jobs), want)
	}
	if got, want := names(v3Jobs), []string{"current", "ready", "running"}; !slices.Equal(got, want) || len(v3Jobs) != len(want) {
		t.Fatalf("v3 jobs of %v (%d), want %v", got, len(v3Jobs), want)
	}
	if !slices.Equal(sortedIDs(acc.JobIDs), sortedIDs(slices.Collect(maps.Values(v3Jobs)))) {
		t.Fatalf("the newer target's answer names jobs %v, its live jobs are %v", acc.JobIDs, v3Jobs)
	}
	// Another boot of one sandbox.
	genExec(t, f.s, `UPDATE sandboxes SET lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, f.sandboxes["running"])
	f.joinPush(t, time.Minute)
	var perSandbox int64
	if err := f.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND payload->>'Target' = $2
		AND state = 'queued'`, f.sandboxes["running"], f.v2.ID.String()).Scan(&perSandbox); err != nil || perSandbox != 2 {
		t.Fatalf("%d live jobs of the sandbox for the target after a new boot: %v", perSandbox, err)
	}
	if jobs := live(f.joinJobs(t, f.v2.ID)); len(jobs) != 3 {
		t.Fatalf("%d live jobs, want 3 (one sandbox has two boots)", len(jobs))
	}
}

// TestUpgradeAccountQueueIsBounded: an account that has MaxLiveEnvironmentJobs live jobs queues no
// more: the sandbox that has no room is failed with "unavailable" and its event, counted in Failed,
// and not in the jobs; a sandbox that has a job joins it all the same.
func TestUpgradeAccountQueueIsBounded(t *testing.T) {
	f := upgradeSetup(t)
	first := f.joinPush(t, time.Minute)
	// The account's other jobs fill the queue up to one place short of the cap, and the one
	// of the sandbox "running" is already there.
	genExec(t, f.s, `UPDATE jobs SET state = 'cancelled' WHERE id = ANY($1::text[]::uuid[]) AND sandbox_id = $2`,
		uuidStrings(first.JobIDs), f.sandboxes["ready"])
	genExec(t, f.s, `
		INSERT INTO jobs (id, kind, owner_id, payload)
		SELECT gen_random_uuid(), $1, $2, '{}'::jsonb FROM generate_series(1, $3::int)`,
		db.JobEnvironment, f.own, db.MaxLiveEnvironmentJobs-1)
	// Live: 1999 fillers + the job of "running" = 2000.
	acc := f.joinPush(t, time.Minute)
	// Failed holds the two sandboxes that are starting or stopping (always) and the one without room.
	if len(acc.JobIDs) != 1 || acc.Failed != 3 {
		t.Fatalf("jobs %d, failed %d; want the joined job, and three failed (two busy, one without room)", len(acc.JobIDs), acc.Failed)
	}
	ev := f.events(t, "ready")
	if len(ev) != 1 || !upgradeEventIs(t, ev[0], db.UpgradeReasonUnavailable, f.v2.Number) {
		t.Fatalf("events of the sandbox without room: %+v", ev)
	}
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE owner_id = $1 AND kind = $2 AND state IN ('queued', 'running')`,
		f.own, db.JobEnvironment); n != db.MaxLiveEnvironmentJobs {
		t.Fatalf("%d live jobs, want exactly the cap", n)
	}
	if got := live(f.joinJobs(t, f.v2.ID)); len(got) != 1 || got[0].waiters != 2 {
		t.Fatalf("the sandbox that has its job did not join it: %+v", got)
	}
	if !slices.Contains(acc.Selected, f.sandboxes["ready"]) || !slices.Contains(acc.Selected, f.sandboxes["running"]) {
		t.Fatalf("selected %v", acc.Selected)
	}
}

func uuidStrings(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

// TestUpgradeWaitersMigrationDownUp: the Down is refused while a live job is shared and changes nothing;
// once the shares are gone it drops the column and the index; after it only plain SQL runs. The Up
// cancels what the build before could have duplicated (the running one is kept) and then the
// index is unique again.
func TestUpgradeWaitersMigrationDownUp(t *testing.T) {
	f := upgradeSetup(t)
	f.joinPush(t, time.Minute)
	f.joinPush(t, time.Minute) // shared: two waiters

	if err := snapshotMigrateDownTo(t, f.s, 30); err == nil {
		t.Fatal("the down went on over a shared live job")
	}
	if n := count(t, f.s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'jobs' AND column_name = 'waiters'`); n != 1 {
		t.Fatal("a refused down dropped the column")
	}
	// Plain SQL from here until the Up.
	genExec(t, f.s, `UPDATE jobs SET waiters = 1`)
	if err := snapshotMigrateDownTo(t, f.s, 30); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'jobs' AND column_name = 'waiters'`); n != 0 {
		t.Fatal("the column is still there")
	}
	if n := count(t, f.s, `SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = 'jobs_environment_live_idx'`); n != 0 {
		t.Fatal("the index is still there")
	}
	// What the build before could write: the same job queued twice, and once running and queued.
	genExec(t, f.s, `
		INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, state, created_at)
		SELECT gen_random_uuid(), kind, owner_id, sandbox_id, payload, 'running', created_at + interval '1 second'
		FROM jobs WHERE kind = 'sandbox.environment' AND state = 'queued' AND sandbox_id = $1`, f.sandboxes["running"])
	genExec(t, f.s, `
		INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, state, created_at)
		SELECT gen_random_uuid(), kind, owner_id, sandbox_id, payload, 'queued', created_at + interval '2 seconds'
		FROM jobs WHERE kind = 'sandbox.environment' AND state = 'queued' AND sandbox_id = $1`, f.sandboxes["ready"])
	if err := f.s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	for _, name := range []string{"running", "ready"} {
		var live int64
		if err := f.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2
			AND state IN ('queued', 'running')`, f.sandboxes[name], db.JobEnvironment).Scan(&live); err != nil || live != 1 {
			t.Fatalf("%s: %d live jobs after the up: %v", name, live, err)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.environment' AND state = 'running'`, f.sandboxes["running"]); n != 1 {
		t.Fatal("the running job was not the one that was kept")
	}
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE waiters <> 1`); n != 0 {
		t.Fatalf("%d jobs with another count of shares than 1", n)
	}
	// And the index holds again.
	if _, err := f.s.Pool().Exec(t.Context(), `INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload)
		SELECT gen_random_uuid(), kind, owner_id, sandbox_id, payload FROM jobs WHERE kind = 'sandbox.environment' AND state = 'queued' AND sandbox_id = $1`, f.sandboxes["ready"]); err == nil {
		t.Fatal("a second live job for one key was accepted by the index")
	}
}

// TestUpgradeWaitersMigrationUpgradePopulated: a database that holds what version 23 holds, with the
// same job queued twice by the build of that time, is upgraded: every row is still there, the later
// duplicate is cancelled, every job has one share, and the fixture's own counts are the same.
func TestUpgradeWaitersMigrationUpgradePopulated(t *testing.T) {
	s := dbtestOpen(t)
	fx := populate00023(t, s)
	before := populatedCounts(t, s)
	running := fx.sandboxes["running"]
	payload := fmt.Sprintf(`{"NodeID":"node-a","Generation":0,"Target":"%s","NotAfterMs":4102444800000}`, uuid.NewV7())
	for i := range 2 {
		genExec(t, s, `INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, created_at)
			VALUES (gen_random_uuid(), 'sandbox.environment', $1, $2, $3::jsonb, now() + make_interval(secs => $4))`,
			fx.ownerA, running, payload, float64(i))
	}
	jobsBefore := count(t, s, `SELECT count(*) FROM jobs`)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	after := populatedCounts(t, s)
	for table, n := range before {
		if table != "jobs" && after[table] != n {
			t.Fatalf("%s: %d rows before, %d after", table, n, after[table])
		}
	}
	if n := count(t, s, `SELECT count(*) FROM jobs`); n != jobsBefore {
		t.Fatalf("%d jobs before, %d after: a row was removed", jobsBefore, n)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.environment'
		AND payload->>'Target' IS NOT NULL AND state = 'queued'`, running); n != 1 {
		t.Fatalf("%d queued duplicates left, want 1", n)
	}
	if n := count(t, s, `SELECT count(*) FROM jobs WHERE waiters <> 1`); n != 0 {
		t.Fatalf("%d jobs with waiters other than 1", n)
	}
}
