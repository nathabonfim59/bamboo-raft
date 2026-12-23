package db_test

// Spool rules of the output store: a data segment whose object upload keeps
// failing waits in Postgres (spooled), charged against an install cap and,
// above half of it, an account cap.

import (
	"errors"
	"sync"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// outputSpoolLimits: install cap 1000 bytes, account cap 100, no budget.
var outputSpoolLimits = db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 1000, SpoolAccountCap: 100}

// outputSpoolCheck asserts the counter equals the spooled bytes of each
// account and returns the install total.
func outputSpoolCheck(t *testing.T, s *db.Store) int64 {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT o.owner_id, o.encoded_bytes,
		       COALESCE((SELECT sum(g.encoded_bytes) FROM command_output_segments g
		                 WHERE g.owner_id = o.owner_id AND g.spooled), 0)::bigint
		FROM output_spool o`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var total int64
	for rows.Next() {
		var (
			own            uuid.UUID
			counter, spool int64
		)
		if err := rows.Scan(&own, &counter, &spool); err != nil {
			t.Fatal(err)
		}
		if counter != spool {
			t.Fatalf("account %v: spool counter %d, spooled segments hold %d", own, counter, spool)
		}
		total += counter
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return total
}

// outputSpoolAccount is a new account with a command, on a shared store.
func outputSpoolAccount(t *testing.T, s *db.Store) *outputCmd { return outputNew(t, s) }

// TestOutputSpoolRules walks the rules at their exact edges: one account alone
// up to half of the install cap, a noisy and a quiet account above half, the
// install cap before the account cap, and room after an unspool.
func TestOutputSpoolRules(t *testing.T) {
	s := outputOpen(t)
	a, b := outputSpoolAccount(t, s), outputSpoolAccount(t, s)
	c, d, e, f := outputSpoolAccount(t, s), outputSpoolAccount(t, s), outputSpoolAccount(t, s), outputSpoolAccount(t, s)
	g := outputSpoolAccount(t, s)
	spool := func(who *outputCmd, n int) error {
		t.Helper()
		_, err := who.add(db.StreamStdout, n, outputSpoolLimits, true)
		return err
	}
	mustSpool := func(who *outputCmd, n int) {
		t.Helper()
		if err := spool(who, n); err != nil {
			t.Fatalf("spool %d: %v", n, err)
		}
	}

	// One account alone may pass its own cap (100) up to half of the install
	// cap: 500 is allowed, 501 is not.
	for range 10 {
		mustSpool(a, 50)
	}
	if got := outputSpoolCheck(t, s); got != 500 {
		t.Fatalf("install total = %d, want 500", got)
	}
	before, _ := outputStored(t, s, a.id)
	if err := spool(a, 1); !errors.Is(err, db.ErrSpoolFull) {
		t.Fatalf("one byte over half: %v, want ErrSpoolFull", err)
	}
	if after, _ := outputStored(t, s, a.id); after != before || outputRows(t, s, a.id) != 10 {
		t.Fatal("a refused spool append wrote something")
	}
	// The caller appends a gap with reason spool, which costs nothing.
	a.gap(db.StreamStdout, 9, db.GapSpool)
	if got := outputSpoolCheck(t, s); got != 500 {
		t.Fatalf("install total after a gap = %d, want 500", got)
	}

	// Above half a quiet account still gets its own cap and no more.
	mustSpool(b, 50)
	mustSpool(b, 50) // exactly the account cap
	if err := spool(b, 1); !errors.Is(err, db.ErrSpoolFull) {
		t.Fatalf("quiet account over its cap: %v, want ErrSpoolFull", err)
	}
	if err := spool(a, 1); !errors.Is(err, db.ErrSpoolFull) {
		t.Fatalf("noisy account still full: %v, want ErrSpoolFull", err)
	}

	// Fill the install to exactly its cap: 500 + 100 + 4*100 = 1000.
	for _, who := range []*outputCmd{c, d, e, f} {
		mustSpool(who, 100)
	}
	if got := outputSpoolCheck(t, s); got != 1000 {
		t.Fatalf("install total = %d, want 1000", got)
	}

	// At the install cap every account is told to wait, not to drop: the
	// install cap is checked first, also for an account under its own cap and
	// for one over it.
	if err := spool(g, 1); !errors.Is(err, db.ErrSpoolCapped) {
		t.Fatalf("quiet account at the install cap: %v, want ErrSpoolCapped", err)
	}
	if err := spool(a, 1); !errors.Is(err, db.ErrSpoolCapped) {
		t.Fatalf("noisy account at the install cap: %v, want ErrSpoolCapped", err)
	}
	if got := outputSpoolCheck(t, s); got != 1000 {
		t.Fatalf("refusals changed the total: %d", got)
	}

	// Room after an unspool: the mover uploaded one 50-byte segment of a.
	ok, err := s.UnspoolSegment(t.Context(), a.id, db.StreamStdout, 0, "logs/a/0-0-abc")
	if err != nil || !ok {
		t.Fatalf("unspool: %v %v", ok, err)
	}
	if got := outputSpoolCheck(t, s); got != 950 {
		t.Fatalf("install total after unspool = %d, want 950", got)
	}
	mustSpool(g, 50)
	if err := spool(g, 1); !errors.Is(err, db.ErrSpoolCapped) {
		t.Fatalf("full again: %v, want ErrSpoolCapped", err)
	}
	if got := outputSpoolCheck(t, s); got != 1000 {
		t.Fatalf("install total = %d, want 1000", got)
	}
}

// TestOutputSpoolHalfEdge checks the half-way edge with one big segment.
func TestOutputSpoolHalfEdge(t *testing.T) {
	s := outputOpen(t)
	a := outputSpoolAccount(t, s)
	if _, err := a.add(db.StreamStdout, 500, outputSpoolLimits, true); err != nil {
		t.Fatalf("exactly half in one append: %v", err)
	}
	// 501 in one append from another account passes half and its cap (100).
	b := outputSpoolAccount(t, s)
	if _, err := b.add(db.StreamStdout, 101, outputSpoolLimits, true); !errors.Is(err, db.ErrSpoolFull) {
		t.Fatalf("101 bytes above half for a 100 byte account cap: %v, want ErrSpoolFull", err)
	}
	if _, err := b.add(db.StreamStdout, 100, outputSpoolLimits, true); err != nil {
		t.Fatalf("100 bytes: %v", err)
	}
	// A single append that does not fit the install cap at all waits.
	c := outputSpoolAccount(t, s)
	if _, err := c.add(db.StreamStdout, 1001, db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 1000, SpoolAccountCap: 5000}, true); !errors.Is(err, db.ErrSpoolCapped) {
		t.Fatalf("bigger than the cap: %v, want ErrSpoolCapped", err)
	}
	outputSpoolCheck(t, s)
}

// TestOutputSpoolDeleteAndUnspoolBookkeeping covers the counter when rows are
// deleted, the mover's idempotence, and the order of the mover's list.
func TestOutputSpoolDeleteAndUnspoolBookkeeping(t *testing.T) {
	s := outputOpen(t)
	a, b := outputSpoolAccount(t, s), outputSpoolAccount(t, s)
	lim := db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 100000, SpoolAccountCap: 100000}
	for range 3 {
		if _, err := a.add(db.StreamStdout, 10, lim, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.add(db.StreamStderr, 20, lim, true); err != nil {
		t.Fatal(err)
	}
	// A segment that is not spooled never counts.
	if _, err := a.add(db.StreamStderr, 99, lim, false); err != nil {
		t.Fatal(err)
	}
	if got := outputSpoolCheck(t, s); got != 50 {
		t.Fatalf("total = %d, want 50", got)
	}

	list, err := s.SpooledSegments(t.Context(), 0)
	if err != nil || len(list) != 4 {
		t.Fatalf("spooled = %d %v, want 4", len(list), err)
	}
	for i := 1; i < len(list); i++ {
		if list[i].CreatedAt.Before(list[i-1].CreatedAt) {
			t.Fatal("spooled segments are not oldest first")
		}
		if !list[i].Spooled || list[i].Inline == nil {
			t.Fatalf("spooled segment without data: %+v", list[i])
		}
	}
	if two, err := s.SpooledSegments(t.Context(), 2); err != nil || len(two) != 2 || two[0].Start != list[0].Start || two[0].CommandID != list[0].CommandID {
		t.Fatalf("limit 2: %d %v", len(two), err)
	}

	// Unspool: key set, data cleared, flag cleared, idempotent for the same
	// key, false for another key.
	first := list[0]
	for range 2 {
		ok, err := s.UnspoolSegment(t.Context(), first.CommandID, first.Stream, first.Start, "logs/x/1-0-aaa")
		if err != nil || !ok {
			t.Fatalf("unspool: %v %v", ok, err)
		}
	}
	if ok, err := s.UnspoolSegment(t.Context(), first.CommandID, first.Stream, first.Start, "logs/x/1-0-other"); err != nil || ok {
		t.Fatalf("unspool with another key: %v %v, want false", ok, err)
	}
	segs, err := s.SegmentsFrom(t.Context(), a.own, a.sandbox, a.id, db.StreamStdout, 0, 0, 0)
	if err != nil || len(segs) != 3 {
		t.Fatalf("segments: %d %v", len(segs), err)
	}
	var moved db.OutputSegment
	for _, seg := range segs {
		if seg.Start == first.Start {
			moved = seg
		}
	}
	if moved.Spooled || moved.Inline != nil || moved.ObjectKey != "logs/x/1-0-aaa" || moved.EncodedBytes != 10 {
		t.Fatalf("unspooled segment = %+v", moved)
	}
	if got := outputSpoolCheck(t, s); got != 40 {
		t.Fatalf("total after unspool = %d, want 40", got)
	}
	if rest, err := s.SpooledSegments(t.Context(), 0); err != nil || len(rest) != 3 {
		t.Fatalf("spooled after unspool = %d %v, want 3", len(rest), err)
	}

	// A row deleted meanwhile: the mover is told, and the counter followed
	// the delete.
	second := list[1]
	genExec(t, s, `DELETE FROM command_output_segments WHERE command_id = $1 AND stream = $2 AND start_offset = $3`,
		second.CommandID, int16(second.Stream), second.Start)
	if got := outputSpoolCheck(t, s); got != 30 {
		t.Fatalf("total after a delete = %d, want 30", got)
	}
	if ok, err := s.UnspoolSegment(t.Context(), second.CommandID, second.Stream, second.Start, "logs/x/2-0-bbb"); err != nil || ok {
		t.Fatalf("unspool of a deleted row: %v %v, want false", ok, err)
	}
	if _, err := s.UnspoolSegment(t.Context(), a.id, db.StreamStdout, 0, ""); !errors.Is(err, db.ErrInvalidOutput) {
		t.Fatalf("empty key: %v", err)
	}
	// Deleting every remaining spooled row brings the counter to zero.
	genExec(t, s, `DELETE FROM command_output_segments WHERE spooled`)
	if got := outputSpoolCheck(t, s); got != 0 {
		t.Fatalf("total after deleting everything = %d, want 0", got)
	}
}

// TestOutputSpoolConcurrentAdmissions races accounts for the last room of the
// install: no two may both pass a limit that has room for one.
func TestOutputSpoolConcurrentAdmissions(t *testing.T) {
	t.Run("install cap", func(t *testing.T) {
		s := outputOpen(t)
		lim := db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 100, SpoolAccountCap: 1 << 30}
		const accounts, perAccount = 4, 5
		cmds := make([]*outputCmd, 0, accounts*perAccount)
		for range accounts {
			own := owner(t, s)
			sandboxID := commandSandboxFor(t, s, own)
			for range perAccount {
				cmds = append(cmds, outputStart(t, s, own, sandboxID, true))
			}
		}
		results := make([]error, len(cmds))
		var wg sync.WaitGroup
		for i, c := range cmds {
			wg.Go(func() { _, results[i] = c.add(db.StreamStdout, 10, lim, true) })
		}
		wg.Wait()
		ok := 0
		for i, err := range results {
			switch {
			case err == nil:
				ok++
			case errors.Is(err, db.ErrSpoolCapped):
			default:
				t.Fatalf("append %d: %v", i, err)
			}
		}
		if ok != 10 {
			t.Fatalf("%d spooled appends passed a cap with room for 10", ok)
		}
		if got := outputSpoolCheck(t, s); got != 100 {
			t.Fatalf("install total = %d, want 100", got)
		}
	})

	t.Run("account cap above half", func(t *testing.T) {
		s := outputOpen(t)
		// Install cap 100, account cap 20: up to 50 anyone, above only up to
		// 20 per account.
		lim := db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: 100, SpoolAccountCap: 20}
		var cmds []*outputCmd
		for range 3 {
			own := owner(t, s)
			sandboxID := commandSandboxFor(t, s, own)
			for range 10 {
				cmds = append(cmds, outputStart(t, s, own, sandboxID, true))
			}
		}
		results := make([]error, len(cmds))
		var wg sync.WaitGroup
		for i, c := range cmds {
			wg.Go(func() { _, results[i] = c.add(db.StreamStdout, 10, lim, true) })
		}
		wg.Wait()
		for i, err := range results {
			if err != nil && !errors.Is(err, db.ErrSpoolFull) && !errors.Is(err, db.ErrSpoolCapped) {
				t.Fatalf("append %d: %v", i, err)
			}
		}
		// Whatever order the appends ran in, the counters equal the spooled
		// segments, the install stays within its cap, and the first 50 bytes
		// (below half) were free for anyone, so at least that much is held.
		total := outputSpoolCheck(t, s)
		if total > 100 || total < 50 {
			t.Fatalf("install total = %d, want between 50 and 100", total)
		}
	})
}
