package db_test

// Account quotas against Postgres: what each accept transaction counts, what it
// refuses, and that a refused or rolled back one leaves no trace.

import (
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// quotaOpen is a test store with the quota profiles these tests assign and a
// node with room for all of them.
func quotaOpen(t *testing.T) *db.Store {
	t.Helper()
	s := dbtestOpen(t)
	quotaInstall(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	return s
}

// quotaInstall configures s with the test profiles; the default is unlimited.
func quotaInstall(t *testing.T, s *db.Store) {
	t.Helper()
	profiles, err := quota.NewProfiles(map[string]quota.Profile{
		"one":    {Name: "one", ActiveSandboxes: 100, StartsPerMinute: 1, StartsPerDay: new(2)},
		"two":    {Name: "two", ActiveSandboxes: 100, StartsPerMinute: 2},
		"three":  {Name: "three", ActiveSandboxes: 100, StartsPerMinute: 3},
		"five":   {Name: "five", ActiveSandboxes: 100, StartsPerMinute: 5},
		"active": {Name: "active", ActiveSandboxes: 2, StartsPerMinute: 100},
		"capped": {Name: "capped", ActiveSandboxes: 100, StartsPerMinute: 100,
			MachineTypes: []string{"small"}, MaxTTLSeconds: new(600)},
		"snapshots": {Name: "snapshots", ActiveSandboxes: 100, StartsPerMinute: 100, MaxSnapshots: new(1)},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	s.SetQuotas(profiles)
}

// quotaAssign gives an account a profile.
func quotaAssign(t *testing.T, s *db.Store, own uuid.UUID, profile string) {
	t.Helper()
	genExec(t, s, `UPDATE accounts SET quota_profile = $2 WHERE id = $1`, own, profile)
}

// quotaOwner is a new account on a profile.
func quotaOwner(t *testing.T, s *db.Store, profile string) uuid.UUID {
	t.Helper()
	own := owner(t, s)
	quotaAssign(t, s, own, profile)
	return own
}

// quotaParams is one create on node-a.
func quotaParams(own uuid.UUID) db.CreateSandboxParams {
	return db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: own, NodeID: "node-a", MachineType: "default",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	}
}

// quotaStarts counts the recorded starts of an account of one kind; an empty
// kind counts all.
func quotaStarts(t *testing.T, s *db.Store, own uuid.UUID, kind string) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM sandbox_starts WHERE owner_id = $1 AND ($2 = '' OR kind = $2)`, own, kind)
}

// quotaRefused asserts that err is a refusal of the given kind.
func quotaRefused(t *testing.T, err error, kind quota.Kind) *quota.Refusal {
	t.Helper()
	refusal, ok := errors.AsType[*quota.Refusal](err)
	if !ok || refusal.Kind != kind {
		t.Fatalf("error = %v, want a %s refusal", err, kind)
	}
	return refusal
}

// TestQuotaParallelCreatesNeverExceedTheMinuteLimit races 20 creates of one
// account against a limit of 3 starts a minute.
func TestQuotaParallelCreatesNeverExceedTheMinuteLimit(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "three")

	var wg sync.WaitGroup
	results := make([]error, 20)
	for i := range results {
		wg.Go(func() {
			_, results[i] = s.CreateSandbox(t.Context(), quotaParams(own))
		})
	}
	wg.Wait()

	accepted := 0
	for _, err := range results {
		if err == nil {
			accepted++
			continue
		}
		quotaRefused(t, err, quota.KindStarts)
	}
	if accepted != 3 {
		t.Fatalf("accepted %d creates, want 3", accepted)
	}
	if n := quotaStarts(t, s, own, "create"); n != 3 {
		t.Fatalf("recorded starts = %d, want 3", n)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 3 {
		t.Fatalf("sandboxes = %d, want 3", n)
	}
	if got := nodeReserved(t, s, "node-a"); got.VCPUs != 3 {
		t.Fatalf("reserved vcpus = %d, want 3: a refusal kept a reservation", got.VCPUs)
	}
}

func TestQuotaBatchCreateIsAdmittedOrRefusedWhole(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "five")
	batch := func(n int) []db.CreateSandboxParams {
		out := make([]db.CreateSandboxParams, n)
		for i := range out {
			out[i] = quotaParams(own)
		}
		return out
	}

	if _, err := s.CreateSandboxes(t.Context(), batch(3)); err != nil {
		t.Fatalf("batch of 3: %v", err)
	}
	if n := quotaStarts(t, s, own, "create"); n != 3 {
		t.Fatalf("starts after a batch of 3 = %d", n)
	}
	// Two starts are left: a batch of three gets none of them.
	_, err := s.CreateSandboxes(t.Context(), batch(3))
	quotaRefused(t, err, quota.KindStarts)
	if n := quotaStarts(t, s, own, ""); n != 3 {
		t.Fatalf("starts after the refused batch = %d, want 3", n)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 3 {
		t.Fatalf("sandboxes after the refused batch = %d, want 3", n)
	}
	if got := nodeReserved(t, s, "node-a"); got.VCPUs != 3 {
		t.Fatalf("reserved vcpus = %d, want 3", got.VCPUs)
	}
	if _, err := s.CreateSandboxes(t.Context(), batch(2)); err != nil {
		t.Fatalf("batch of the 2 left: %v", err)
	}
}

func TestQuotaReplayedCreateCountsNothing(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "one")
	p := quotaParams(own)
	hash := sha256.Sum256([]byte("{}"))
	p.IdempotencyKey, p.RequestSHA256 = "key", hash[:]

	first, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	// The account has no start left, yet the retry of an accepted create
	// answers it.
	again, err := s.CreateSandbox(t.Context(), p)
	if err != nil || !again.Replayed || again.Sandbox.ID != first.Sandbox.ID {
		t.Fatalf("replay = %+v, %v", again, err)
	}
	batch, err := s.CreateSandboxes(t.Context(), []db.CreateSandboxParams{p})
	if err != nil || len(batch) != 1 || !batch[0].Replayed {
		t.Fatalf("batch replay = %+v, %v", batch, err)
	}
	if n := quotaStarts(t, s, own, ""); n != 1 {
		t.Fatalf("starts = %d, want 1", n)
	}
}

func TestQuotaRolledBackStartCountsNothing(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "one")
	full := quotaParams(own)
	full.Reserve.VCPUs = 1000
	if _, err := s.CreateSandbox(t.Context(), full); !errors.Is(err, db.ErrNoCapacity) {
		t.Fatalf("create = %v, want ErrNoCapacity", err)
	}
	if n := quotaStarts(t, s, own, ""); n != 0 {
		t.Fatalf("starts after a capacity refusal = %d", n)
	}
	if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err != nil {
		t.Fatalf("the start was not spent, yet: %v", err)
	}
}

// TestQuotaFailFastRefusalCountsNothing drives the scheduler against a node
// that cannot be dialed, so a failFast create finds no ready machine.
func TestQuotaFailFastRefusalCountsNothing(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "one")
	sched, err := scheduler.New(scheduler.Options{
		Store: s,
		Dial: func(string) (scheduler.NodeClient, io.Closer, error) {
			return nil, nil, errors.New("node is away")
		},
		Log: slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = sched.Admit(t.Context(), scheduler.AdmitRequest{
		ID: ids.Sandbox(), Owner: own, MachineType: "default", FailFast: true,
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 1024, DiskGiB: 10},
	})
	if !errors.Is(err, scheduler.ErrNoNode) {
		t.Fatalf("admit = %v, want ErrNoNode", err)
	}
	if n := quotaStarts(t, s, own, ""); n != 0 {
		t.Fatalf("starts after a failFast refusal = %d", n)
	}
}

func TestQuotaResumeIsAStart(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "three")
	first := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	firstStopped, _ := phase1Stopped(t, s, own, first)
	second := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	secondStopped, _ := phase1Stopped(t, s, own, second)

	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: firstStopped.ID}); err != nil {
		t.Fatalf("third start: %v", err)
	}
	if n := quotaStarts(t, s, own, "resume"); n != 1 {
		t.Fatalf("resume starts = %d, want 1", n)
	}
	before := nodeReserved(t, s, "node-a")
	_, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: secondStopped.ID})
	quotaRefused(t, err, quota.KindStarts)
	row, err := s.Sandbox(t.Context(), own, secondStopped.ID)
	if err != nil || row.State != db.StateArchived || row.Version != secondStopped.Version {
		t.Fatalf("refused resume changed the sandbox: %+v, %v", row, err)
	}
	if got := nodeReserved(t, s, "node-a"); got != before {
		t.Fatalf("reservation after a refused resume = %+v, want %+v", got, before)
	}
	if n := quotaStarts(t, s, own, ""); n != 3 {
		t.Fatalf("starts = %d, want 3", n)
	}
}

func TestQuotaResumeElsewhereIsAStart(t *testing.T) {
	r := rsmSetup(t, 10)
	quotaInstall(t, r.s)
	quotaAssign(t, r.s, r.own, "one")
	// Spend the only start of the minute.
	genExec(t, r.s, `INSERT INTO sandbox_starts (owner_id, sandbox_id, kind) VALUES ($1, 'bx_earlier2', 'create')`, r.own)
	_, err := r.s.AcceptSandboxResumeElsewhere(t.Context(), r.params("node-b"))
	quotaRefused(t, err, quota.KindStarts)
	if got := nodeReserved(t, r.s, "node-b"); got != (db.Resources{}) {
		t.Fatalf("node-b reserved after the refusal: %+v", got)
	}

	genExec(t, r.s, `UPDATE sandbox_starts SET at = at - interval '2 minutes' WHERE owner_id = $1`, r.own)
	if _, err := r.s.AcceptSandboxResumeElsewhere(t.Context(), r.params("node-b")); err != nil {
		t.Fatalf("resume elsewhere: %v", err)
	}
	if n := quotaStarts(t, r.s, r.own, "resume"); n != 1 {
		t.Fatalf("resume starts = %d, want 1", n)
	}
}

func TestQuotaForkIsAStart(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "two")
	source, _ := forkSourceReady(t, s, own)

	p := forkAdmitParams(own, source.ID)
	if _, err := s.AdmitFork(t.Context(), p); err != nil {
		t.Fatalf("second start: %v", err)
	}
	if n := quotaStarts(t, s, own, "fork"); n != 1 {
		t.Fatalf("fork starts = %d, want 1", n)
	}
	next := forkAdmitParams(own, source.ID)
	next.IdempotencyKey = "another-key"
	_, err := s.AdmitFork(t.Context(), next)
	quotaRefused(t, err, quota.KindStarts)
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 2 {
		t.Fatalf("sandboxes = %d, want the source and one fork", n)
	}
	// The accepted fork still replays.
	if again, err := s.AdmitFork(t.Context(), p); err != nil || !again.Replayed {
		t.Fatalf("replay = %+v, %v", again, err)
	}
	if n := quotaStarts(t, s, own, ""); n != 2 {
		t.Fatalf("starts = %d, want 2", n)
	}
}

func TestQuotaActiveCap(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "active")
	first := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	phase1CreateReady(t, s, own, db.CreateSandboxParams{})

	_, err := s.CreateSandbox(t.Context(), quotaParams(own))
	if refusal := quotaRefused(t, err, quota.KindActive); refusal.RetryAfter != 30*time.Second {
		t.Fatalf("retry after %v, want 30s", refusal.RetryAfter)
	}
	if n := quotaStarts(t, s, own, ""); n != 2 {
		t.Fatalf("starts = %d, want 2", n)
	}

	// A stopped sandbox frees its slot, and resuming it needs one again.
	stopped, _ := phase1Stopped(t, s, own, first)
	third, err := s.CreateSandbox(t.Context(), quotaParams(own))
	if err != nil {
		t.Fatalf("create after a stop: %v", err)
	}
	_, err = s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: stopped.ID})
	quotaRefused(t, err, quota.KindActive)

	// So does a deleted one.
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, third.Sandbox.ID)
	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: stopped.ID}); err != nil {
		t.Fatalf("resume after a delete: %v", err)
	}

	// Another account is not affected.
	if _, err := s.CreateSandbox(t.Context(), quotaParams(owner(t, s))); err != nil {
		t.Fatalf("another account: %v", err)
	}
}

func TestQuotaMachineTypeAndTTLCaps(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "capped")
	small := func(ttl *int) db.CreateSandboxParams {
		p := quotaParams(own)
		p.MachineType, p.TTLSeconds = "small", ttl
		return p
	}
	large := small(new(600))
	large.MachineType = "large"
	_, err := s.CreateSandbox(t.Context(), large)
	quotaRefused(t, err, quota.KindMachineType)
	_, err = s.CreateSandbox(t.Context(), small(new(601)))
	quotaRefused(t, err, quota.KindTTL)
	_, err = s.CreateSandbox(t.Context(), small(nil))
	quotaRefused(t, err, quota.KindTTL)
	legacy := small(nil)
	legacy.ExpiresAt = new(time.Now().Add(time.Hour))
	_, err = s.CreateSandbox(t.Context(), legacy)
	quotaRefused(t, err, quota.KindTTL)
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 0 {
		t.Fatalf("sandboxes after refusals = %d", n)
	}

	res, err := s.CreateSandbox(t.Context(), small(new(600)))
	if err != nil {
		t.Fatalf("allowed create: %v", err)
	}
	ready := phase1Ready(t, s, own, res.Sandbox)

	fork := forkAdmitParams(own, ready.ID)
	fork.MachineType, fork.TTLSeconds = "default", new(60)
	_, err = s.AdmitFork(t.Context(), fork)
	quotaRefused(t, err, quota.KindMachineType)
	fork.MachineType, fork.TTLSeconds = "small", nil
	_, err = s.AdmitFork(t.Context(), fork)
	quotaRefused(t, err, quota.KindTTL)

	stopped, _ := phase1Stopped(t, s, own, ready)
	for _, ttl := range []*int{new(601), nil} {
		_, err = s.AcceptSandboxResume(t.Context(), db.ResumeParams{
			Owner: own, SandboxID: stopped.ID, TTL: db.TTLOption{Set: true, Seconds: ttl},
		})
		quotaRefused(t, err, quota.KindTTL)
	}
	if _, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: stopped.ID}); err != nil {
		t.Fatalf("resume keeping the allowed TTL: %v", err)
	}
}

// TestQuotaPatchCannotLiftTheTTLCap: PATCH must not give a sandbox an
// auto-stop a create could not have asked for.
func TestQuotaPatchCannotLiftTheTTLCap(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "capped")
	p := quotaParams(own)
	p.MachineType, p.TTLSeconds = "small", new(300)
	res, err := s.CreateSandbox(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	for _, ttl := range []*int{new(601), nil} {
		_, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{
			Owner: own, SandboxID: res.Sandbox.ID, TTL: db.TTLOption{Set: true, Seconds: ttl},
		})
		quotaRefused(t, err, quota.KindTTL)
	}
	row, err := s.Sandbox(t.Context(), own, res.Sandbox.ID)
	if err != nil || row.TTLSeconds == nil || *row.TTLSeconds != 300 {
		t.Fatalf("refused patch changed the TTL: %+v, %v", row.TTLSeconds, err)
	}
	patched, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{
		Owner: own, SandboxID: res.Sandbox.ID, TTL: db.TTLOption{Set: true, Seconds: new(600)},
	})
	if err != nil || patched.TTLSeconds == nil || *patched.TTLSeconds != 600 {
		t.Fatalf("patch to the cap = %+v, %v", patched.TTLSeconds, err)
	}
	if _, err := s.PatchSandbox(t.Context(), db.PatchSandboxParams{
		Owner: own, SandboxID: res.Sandbox.ID, Name: new("renamed"),
	}); err != nil {
		t.Fatalf("patch without a TTL: %v", err)
	}
}

func TestQuotaSavedSnapshotCap(t *testing.T) {
	s := dbtestOpen(t)
	quotaInstall(t, s)
	nodeID := snapshotNode(t, s)
	own := quotaOwner(t, s, "snapshots")
	source := snapshotReadySource(t, s, own, nodeID)
	save := func(name string) error {
		_, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{Owner: own, SandboxID: source.ID, Name: name})
		return err
	}

	first := snapshotAcceptSave(t, s, own, source.ID, "first")
	// A save still running already takes the slot.
	quotaRefused(t, save("second"), quota.KindSnapshots)
	snapshotCompleteSave(t, s, first, 1024)
	quotaRefused(t, save("second"), quota.KindSnapshots)
	if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE owner_id = $1`, own); n != 1 {
		t.Fatalf("snapshot rows = %d, want 1", n)
	}
	// Replacing a saved name adds nothing.
	again := snapshotAcceptSave(t, s, own, source.ID, "first")
	snapshotCompleteSave(t, s, again, 1024)

	if _, err := s.AcceptSnapshotDelete(t.Context(), db.AcceptSnapshotDeleteParams{Owner: own, Name: "first"}); err != nil {
		t.Fatal(err)
	}
	if err := save("second"); err != nil {
		t.Fatalf("save after a delete: %v", err)
	}
}

func TestQuotaWindowsSlideAndOldStartsArePruned(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "one") // 1 a minute, 2 a day
	age := func(by string) {
		genExec(t, s, `UPDATE sandbox_starts SET at = at - $2::interval WHERE owner_id = $1`, own, by)
	}
	try := func() error {
		_, err := s.CreateSandbox(t.Context(), quotaParams(own))
		return err
	}

	if err := try(); err != nil {
		t.Fatal(err)
	}
	refusal := quotaRefused(t, try(), quota.KindStarts)
	if refusal.Window != "minute" || refusal.RetryAfter <= 0 || refusal.RetryAfter > time.Minute {
		t.Fatalf("refusal = %+v", refusal)
	}
	age("2 minutes")
	if err := try(); err != nil {
		t.Fatalf("after the minute passed: %v", err)
	}
	age("2 minutes")
	refusal = quotaRefused(t, try(), quota.KindStarts)
	if refusal.Window != "day" || refusal.RetryAfter <= 23*time.Hour || refusal.RetryAfter > 24*time.Hour {
		t.Fatalf("refusal = %+v", refusal)
	}
	age("25 hours")
	if err := try(); err != nil {
		t.Fatalf("after the day passed: %v", err)
	}
	if n := quotaStarts(t, s, own, ""); n != 1 {
		t.Fatalf("starts kept = %d, want the old ones pruned", n)
	}
}

func TestQuotaUnlimitedRecordsNothing(t *testing.T) {
	s := quotaOpen(t)
	own := owner(t, s) // the default profile
	if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err != nil {
		t.Fatal(err)
	}
	if n := quotaStarts(t, s, own, ""); n != 0 {
		t.Fatalf("starts of an unlimited account = %d", n)
	}
	usage, err := s.QuotaUsage(t.Context(), own)
	if err != nil || !usage.Profile.Unlimited || usage.Active != 1 {
		t.Fatalf("usage = %+v, %v", usage, err)
	}
}

func TestQuotaUsage(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "five")
	for range 2 {
		if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err != nil {
			t.Fatal(err)
		}
	}
	usage, err := s.QuotaUsage(t.Context(), own)
	if err != nil {
		t.Fatal(err)
	}
	windows := usage.Windows()
	if usage.Profile.Name != "five" || usage.Active != 2 || len(windows) != 1 || windows[0].Used != 2 || windows[0].Remaining() != 3 {
		t.Fatalf("usage = %+v, windows %+v", usage, windows)
	}
}

// TestQuotaUndefinedProfileFailsClosed: an account naming a profile the server
// no longer has must not silently become unlimited.
func TestQuotaUndefinedProfileFailsClosed(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "retired")
	if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err == nil {
		t.Fatal("create succeeded under an undefined profile")
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, own); n != 0 {
		t.Fatalf("sandboxes = %d", n)
	}
}

func TestQuotaMigrationDownUp(t *testing.T) {
	s := quotaOpen(t)
	own := quotaOwner(t, s, "five")
	if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err != nil {
		t.Fatal(err)
	}
	check := func(stage string, want int64) {
		t.Helper()
		got := count(t, s, `SELECT
			(SELECT count(*) FROM information_schema.tables
			 WHERE table_schema = current_schema() AND table_name = 'sandbox_starts') +
			(SELECT count(*) FROM information_schema.columns
			 WHERE table_schema = current_schema() AND table_name = 'accounts' AND column_name = 'quota_profile')`)
		if got != want {
			t.Fatalf("%s: quota table and column = %d, want %d", stage, got, want)
		}
	}
	check("up", 2)
	if err := snapshotMigrateDownTo(t, s, 19); err != nil {
		t.Fatalf("down: %v", err)
	}
	check("down", 0)
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	check("up again", 2)
	quotaAssign(t, s, own, "five")
	if _, err := s.CreateSandbox(t.Context(), quotaParams(own)); err != nil {
		t.Fatalf("after up again: %v", err)
	}
}
