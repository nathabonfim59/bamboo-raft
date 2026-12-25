package db_test

import (
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// m4eSaved is a member with zero data retention on and a snapshot named "mine"
// that they saved in the org before.
func m4eSaved(t *testing.T) (accessDBOrg, db.ArchivedPage) {
	t.Helper()
	f := accessDBSetup(t)
	sandbox := f.ready(t, f.mate, db.EnvironmentChoice{})
	saved, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: f.mate, SandboxID: sandbox.ID, Name: "mine",
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshotCompleteSave(t, f.s, saved, 4096)
	zdrSet(t, f.s, f.mate, db.RetentionZDR, true)
	page, err := f.s.ZDRSavedSnapshotNames(t.Context(), f.mate, db.ArchivedPage{}, 10)
	if err != nil || len(page) != 1 || page[0].ID != "mine" {
		t.Fatalf("listed %+v (%v), want \"mine\"", page, err)
	}
	return f, page[0]
}

// TestZDRSnapshotDeletionChecksAgain: what a pass listed is deleted only while
// zero data retention still covers it.
func TestZDRSnapshotDeletionChecksAgain(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, accessDBOrg)
		want   bool
	}{
		{"unchanged", func(*testing.T, accessDBOrg) {}, true},
		{"the member left", func(t *testing.T, f accessDBOrg) {
			if err := f.s.RemoveMember(t.Context(), f.mate, f.org, f.mate); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"turned off", func(t *testing.T, f accessDBOrg) { zdrSet(t, f.s, f.mate, db.RetentionZDR, false) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, item := m4eSaved(t)
			tc.change(t, f)
			accepted, err := f.s.AcceptZDRSnapshotDeletion(t.Context(), item)
			if err != nil || accepted != tc.want {
				t.Errorf("accepted = %v, %v, want %v", accepted, err, tc.want)
			}
			m4eKept(t, f, !tc.want)
		})
	}
}

// TestZDRSnapshotDeletionWaitsForALeave: a deletion that meets a removal in
// progress waits for it, and then keeps the org's snapshot.
func TestZDRSnapshotDeletionWaitsForALeave(t *testing.T) {
	f, item := m4eSaved(t)
	tx, err := f.s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context())
	if _, err := tx.Exec(t.Context(), `DELETE FROM org_members WHERE org_id = $1 AND account_id = $2`, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	type result struct {
		accepted bool
		err      error
	}
	done := make(chan result, 1)
	go func() {
		accepted, err := f.s.AcceptZDRSnapshotDeletion(t.Context(), item)
		done <- result{accepted, err}
	}()
	zdrWaitBlocked(t, f.s, 1)
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.accepted {
			t.Errorf("accepted = %v, %v, want false", r.accepted, r.err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the deletion did not end after the removal")
	}
	m4eKept(t, f, true)
}

func m4eKept(t *testing.T, f accessDBOrg, want bool) {
	t.Helper()
	n := count(t, f.s, `SELECT count(*) FROM saved_snapshots WHERE owner_id = $1 AND name = 'mine' AND deleted_at IS NULL`, f.org)
	if (n > 0) != want {
		t.Errorf("the org's snapshot is kept: %v, want %v", n > 0, want)
	}
}

// TestCreatedByIndexes: a lookup of what one person made can use an index, in
// both tables (migration 00078).
func TestCreatedByIndexes(t *testing.T) {
	s := dbtestOpen(t)
	for _, table := range []string{"sandboxes", "saved_snapshots"} {
		tx, err := s.Pool().Begin(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(t.Context())
		// The tables are empty, and a plan would scan them.
		if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
			t.Fatal(err)
		}
		plan := ""
		rows, err := tx.Query(t.Context(), `EXPLAIN SELECT 1 FROM `+table+` WHERE created_by = '`+uuid.NewV7().String()+`' AND deleted_at IS NULL`)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan += line + "\n"
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		// The condition too: the plan may walk an index of another column.
		if !strings.Contains(plan, table+"_created_by_idx") || !strings.Contains(plan, "Index Cond: (created_by = ") {
			t.Errorf("a lookup in %s by its creator does not use its index:\n%s", table, plan)
		}
	}
}
