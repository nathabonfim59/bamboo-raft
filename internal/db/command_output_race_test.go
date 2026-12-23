package db_test

// Output appenders against the operations that need their sandbox row (resume,
// stop, deletion), and the bounded wait for a lock. Every wait in these tests
// ends with a context deadline, so a regression fails with a message and does
// not hang the run.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

const (
	// outputRaceAppenders is how many commands of one sandbox write at once.
	outputRaceAppenders = 8
	// outputRaceWarm is how many segments each appender stored before the
	// operation starts.
	outputRaceWarm = 3
	// outputRaceLimit is how long the operation may take while they write.
	outputRaceLimit = 2 * time.Second
	// outputRaceDeadline ends the operation with an error instead of a hang.
	outputRaceDeadline = 10 * time.Second
	// outputRaceRounds is how many sandboxes each case goes through.
	outputRaceRounds = 5
)

// outputRaceLimits never refuses: the budget and the spool are not what these
// tests look at, but every other append still takes the spool lock.
var outputRaceLimits = db.OutputLimits{HourlyBudget: 1 << 30, SpoolInstallCap: 1 << 30, SpoolAccountCap: 1 << 30}

// outputDeadlock reports whether err is PostgreSQL's deadlock victim error.
func outputDeadlock(err error) bool {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "40P01" {
		return true
	}
	return err != nil && strings.Contains(err.Error(), "deadlock")
}

// TestOutputAppendersAgainstAccepts runs the accept of a resume, a stop and a
// deletion against 8 steady appenders on 8 commands of the same sandbox (every
// other append spooled, so the advisory spool lock is in play too). The accept
// starts when every appender stored a few segments, runs on a second store so
// the appenders cannot use up its connections, and must finish in 2 s: the
// appenders may not starve it. After a deletion every appender ends with
// ErrOutputRefused and the segment count stops growing; after a resume or a
// stop they have no error. Nothing may be chosen as a deadlock victim.
func TestOutputAppendersAgainstAccepts(t *testing.T) {
	tests := []struct {
		name string
		// stopFirst archives the sandbox before the accept (the resume needs it).
		stopFirst bool
		// deletes is whether the accept ends the appenders.
		deletes bool
		accept  func(ctx context.Context, s *db.Store, own uuid.UUID, sandboxID string) error
	}{
		{
			name: "resume", stopFirst: true,
			accept: func(ctx context.Context, s *db.Store, own uuid.UUID, sandboxID string) error {
				_, err := s.AcceptSandboxResume(ctx, db.ResumeParams{Owner: own, SandboxID: sandboxID})
				return err
			},
		},
		{
			name: "stop",
			accept: func(ctx context.Context, s *db.Store, own uuid.UUID, sandboxID string) error {
				_, _, _, _, err := s.AcceptSandboxStop(ctx, own, sandboxID, false)
				return err
			},
		},
		{
			name: "deletion", deletes: true,
			accept: func(ctx context.Context, s *db.Store, own uuid.UUID, sandboxID string) error {
				_, _, err := s.AcceptSandboxDeletion(ctx, own, sandboxID, db.DeletionExplicit)
				return err
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := outputOpen(t)
			// A limited profile: the resume takes the account row first.
			profiles, err := quota.NewProfiles(map[string]quota.Profile{
				"roomy": {Name: "roomy", ActiveSandboxes: 1000, StartsPerMinute: 1000},
			}, "")
			if err != nil {
				t.Fatal(err)
			}
			s.SetQuotas(profiles)
			other := commandReopen(t, s)
			other.SetQuotas(profiles)
			own := quotaOwner(t, s, "roomy")

			for round := range outputRaceRounds {
				sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
				cmds := make([]*outputCmd, outputRaceAppenders)
				for i := range cmds {
					cmds[i] = outputStart(t, s, own, sbx.ID, true)
				}
				if tc.stopFirst {
					sbx, _ = phase1Stopped(t, s, own, sbx)
				}
				outputRaceRound(t, round, tc.name, tc.deletes, tc.accept, other, own, sbx.ID, cmds)
			}
		})
	}
}

// outputRaceRound is one round of TestOutputAppendersAgainstAccepts.
func outputRaceRound(t *testing.T, round int, name string, deletes bool,
	accept func(ctx context.Context, s *db.Store, own uuid.UUID, sandboxID string) error,
	other *db.Store, own uuid.UUID, sandboxID string, cmds []*outputCmd,
) {
	t.Helper()
	appendCtx, stopAppenders := context.WithTimeout(t.Context(), outputRaceDeadline+20*time.Second)
	defer stopAppenders()

	var (
		wg     sync.WaitGroup
		opDone = make(chan struct{})
		warm   = make(chan struct{}, len(cmds))
		stored = make([]int, len(cmds))
		errs   = make([]error, len(cmds))
	)
	for i, c := range cmds {
		wg.Go(func() {
			warmed := false
			signal := func() {
				if !warmed {
					warmed = true
					warm <- struct{}{}
				}
			}
			// An appender that fails before it is warm still lets the test go on.
			defer signal()
			for n := 0; ; n++ {
				if _, err := c.addCtx(appendCtx, db.StreamStdout, 8, outputRaceLimits, n%2 == 1); err != nil {
					errs[i] = err
					return
				}
				stored[i]++
				if stored[i] >= outputRaceWarm {
					signal()
				}
				if !deletes {
					select {
					case <-opDone:
						return
					default:
					}
				}
			}
		})
	}
	for range cmds {
		select {
		case <-warm:
		case <-appendCtx.Done():
			t.Fatalf("%s round %d: the appenders did not warm up", name, round)
		}
	}

	opCtx, cancel := context.WithTimeout(t.Context(), outputRaceDeadline)
	begin := time.Now()
	opErr := accept(opCtx, other, own, sandboxID)
	took := time.Since(begin)
	cancel()
	close(opDone)
	if opErr != nil {
		// The appenders of a deletion stop on their own only when it committed.
		stopAppenders()
	}
	// Counted on the second store right after the accept returned.
	atAccept := count(t, other, `SELECT count(*) FROM command_output_segments WHERE sandbox_id = $1`, sandboxID)
	wg.Wait()

	if opErr != nil {
		t.Fatalf("%s round %d: accept: %v (deadlock: %v, after %v)", name, round, opErr, outputDeadlock(opErr), took)
	}
	if took > outputRaceLimit {
		t.Fatalf("%s round %d: accept took %v with %d appenders writing, want at most %v", name, round, took, len(cmds), outputRaceLimit)
	}
	var total int64
	for i, err := range errs {
		total += int64(stored[i])
		switch {
		case deletes && !errors.Is(err, db.ErrOutputRefused):
			t.Fatalf("%s round %d: appender %d ended with %v, want ErrOutputRefused", name, round, i, err)
		case !deletes && err != nil:
			t.Fatalf("%s round %d: appender %d: %v (deadlock: %v)", name, round, i, err, outputDeadlock(err))
		}
	}
	rows := count(t, other, `SELECT count(*) FROM command_output_segments WHERE sandbox_id = $1`, sandboxID)
	if rows != total {
		t.Fatalf("%s round %d: %d segments stored, appenders counted %d successes", name, round, rows, total)
	}
	if deletes && rows != atAccept {
		t.Fatalf("%s round %d: segments grew after the deletion committed: %d then, %d now", name, round, atAccept, rows)
	}
}

// TestOutputAppendLockTimeout holds the row an append needs in another
// transaction: the append gives up with SQLSTATE 55P03 within the lock timeout,
// leaves nothing behind (no segment, no offset, no budget or spool charge) and
// succeeds once the lock is free. One case holds the sandbox row, the other the
// advisory spool lock that a spooled append takes after charging the budget.
func TestOutputAppendLockTimeout(t *testing.T) {
	tests := []struct {
		name string
		// hold is the statement that takes the lock; it gets the sandbox id when
		// withSandbox is set.
		hold        string
		withSandbox bool
	}{
		{"sandbox row", `SELECT 1 FROM sandboxes WHERE id = $1 FOR UPDATE`, true},
		{"spool lock", `SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':output_spool', 0))`, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := outputOpen(t)
			c := outputNew(t, s)
			lim := db.OutputLimits{HourlyBudget: 1000, SpoolInstallCap: 1000, SpoolAccountCap: 1000}

			tx, err := s.Pool().Begin(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			released := false
			release := func() {
				if !released {
					released = true
					_ = tx.Rollback(context.WithoutCancel(t.Context()))
				}
			}
			defer release()
			var args []any
			if tc.withSandbox {
				args = append(args, c.sandbox)
			}
			if _, err := tx.Exec(t.Context(), tc.hold, args...); err != nil {
				t.Fatalf("hold the lock: %v", err)
			}

			ctx := outputBound(t, 15*time.Second)
			begin := time.Now()
			_, err = c.addCtx(ctx, db.StreamStdout, 10, lim, true)
			took := time.Since(begin)
			if !db.IsLockTimeout(err) {
				t.Fatalf("append while the lock is held: %v after %v, want SQLSTATE 55P03", err, took)
			}
			if took > 15*time.Second {
				t.Fatalf("append gave up after %v, want within 15s", took)
			}
			if n := outputRows(t, s, c.id); n != 0 {
				t.Fatalf("segments after the timed out append = %d, want 0", n)
			}
			if out, errOut := outputStored(t, s, c.id); out != 0 || errOut != 0 {
				t.Fatalf("stored offsets after the timed out append = %d, %d, want 0, 0", out, errOut)
			}
			if n := count(t, s, `SELECT count(*) FROM output_usage WHERE owner_id = $1 AND encoded_bytes <> 0`, c.own); n != 0 {
				t.Fatalf("budget charged by the timed out append: %d rows", n)
			}
			if n := count(t, s, `SELECT count(*) FROM output_spool WHERE owner_id = $1 AND encoded_bytes <> 0`, c.own); n != 0 {
				t.Fatalf("spool charged by the timed out append: %d rows", n)
			}

			release()
			stored, err := c.addCtx(outputBound(t, 15*time.Second), db.StreamStdout, 10, lim, true)
			if err != nil || stored != 10 {
				t.Fatalf("the same append after the release: %d, %v, want 10, nil", stored, err)
			}
			if n := count(t, s, `SELECT count(*) FROM output_spool WHERE owner_id = $1 AND encoded_bytes = 10`, c.own); n != 1 {
				t.Fatalf("spool after the retried append: %d rows with 10 bytes, want 1", n)
			}
		})
	}
}
