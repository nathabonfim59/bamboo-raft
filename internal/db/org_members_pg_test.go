package db_test

// The members extension in the store: owner and member changes, invites,
// reassigning, deleting an org, install admins, suspension, and the locks that
// keep a create or an accept out of a deleted org. They need
// BBRAFT_TEST_DATABASE_URL and skip without it. Every helper carries the
// membersDB prefix.

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// membersDBPauseKey is the advisory lock a paused statement waits for.
const membersDBPauseKey = 6606

// membersDBPause makes every statement that fires the trigger (written as
// "BEFORE INSERT ON sandboxes") wait inside its transaction until release is
// called.
func membersDBPause(t *testing.T, s *db.Store, trigger string) (release func()) {
	t.Helper()
	genExec(t, s, `CREATE FUNCTION members_db_pause() RETURNS trigger AS $$
		BEGIN PERFORM pg_advisory_xact_lock(6606); RETURN NEW; END $$ LANGUAGE plpgsql`)
	genExec(t, s, `CREATE TRIGGER members_db_pause `+trigger+` FOR EACH ROW EXECUTE FUNCTION members_db_pause()`)
	conn, err := s.Pool().Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(t.Context(), `SELECT pg_advisory_lock($1)`, membersDBPauseKey); err != nil {
		t.Fatal(err)
	}
	release = sync.OnceFunc(func() {
		if _, err := conn.Exec(t.Context(), `SELECT pg_advisory_unlock($1)`, membersDBPauseKey); err != nil {
			t.Error(err)
		}
		conn.Release()
	})
	t.Cleanup(release)
	return release
}

// membersDBWaitBlocked waits until n sessions of this database wait for a lock,
// or done receives first (the second transaction did not block at all).
func membersDBWaitBlocked(t *testing.T, s *db.Store, n int64, done <-chan error) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if len(done) > 0 {
			return
		}
		if count(t, s, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`) >= n {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fewer than %d sessions wait for a lock", n)
}

// membersDBOwners is how many owners the org has.
func membersDBOwners(t *testing.T, s *db.Store, org uuid.UUID) int64 {
	t.Helper()
	return count(t, s, `SELECT count(*) FROM org_members WHERE org_id = $1 AND role = 'owner'`, org)
}

// membersDBRole is person's role in org, "" when not a member.
func membersDBRole(t *testing.T, s *db.Store, org, person uuid.UUID) db.OrgRole {
	t.Helper()
	m, err := s.PersonOrg(t.Context(), person, org)
	if errors.Is(err, db.ErrNotFound) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return m.Role
}

// membersDBKey makes a key of person, bound to org when org is not nil.
func membersDBKey(t *testing.T, s *db.Store, person uuid.UUID, org *uuid.UUID) db.APIKey {
	t.Helper()
	key, _, err := s.CreateAPIKey(t.Context(), person, db.NewAPIKey{Name: "k", Prefix: "bmb_", Actions: []string{"*"}, OrgID: org})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func membersDBRevoked(t *testing.T, s *db.Store, key db.APIKey) bool {
	t.Helper()
	got, err := s.APIKeyByID(t.Context(), key.ID)
	if err != nil {
		t.Fatal(err)
	}
	return got.Revoked()
}

// membersDBInvite makes an invite of role by actor and returns it and its code.
func membersDBInvite(t *testing.T, s *db.Store, actor, org uuid.UUID, role db.OrgRole) (db.Invite, string) {
	t.Helper()
	invite, code, err := s.CreateInvite(t.Context(), actor, org, role)
	if err != nil {
		t.Fatalf("create invite: %v", err)
	}
	return invite, code
}

// membersDBSaved saves a snapshot of person's ready sandbox in the org under name.
func membersDBSaved(t *testing.T, f accessDBOrg, person uuid.UUID, name string) (string, db.SavedSnapshot) {
	t.Helper()
	sandbox := f.ready(t, person, db.EnvironmentChoice{}).ID
	genComplete(t, f.s, f.org, sandbox, time.Now().UTC())
	saved, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: person, SandboxID: sandbox, Name: name, GenerationBacked: true,
	})
	if err != nil {
		t.Fatalf("save %s: %v", name, err)
	}
	return sandbox, saved
}

// membersDBDrop deletes the sandbox row the way a finished deletion leaves it:
// soft-deleted, holding nothing.
func membersDBDrop(t *testing.T, s *db.Store, sandbox string) {
	t.Helper()
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sandbox)
}

// TestOrgMemberRemovalRevokes: removing a member revokes their keys of the org
// (and no other key), the invites they made and the share codes of the org
// snapshots they saved; their sandboxes stay with the org.
func TestOrgMemberRemovalRevokes(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	admin := owner(t, s)
	orgsDBMember(t, s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	orgKey := membersDBKey(t, s, admin, &f.org)
	personalKey := membersDBKey(t, s, admin, nil)
	ownerOrgKey := membersDBKey(t, s, f.creator, &f.org)
	_, leaverCode := membersDBInvite(t, s, admin, f.org, db.OrgAdmin)
	_, keptCode := membersDBInvite(t, s, f.creator, f.org, db.OrgMember)
	sandbox, _ := membersDBSaved(t, f, admin, "theirs")
	_, shareCode, err := s.CreateSnapshotShare(t.Context(), f.org, "theirs")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetActiveWallet(t.Context(), admin, &f.org); err != nil {
		t.Fatal(err)
	}

	if err := s.RemoveMember(t.Context(), f.creator, f.org, admin); err != nil {
		t.Fatalf("remove: %v", err)
	}

	if role := membersDBRole(t, s, f.org, admin); role != "" {
		t.Fatalf("removed member still has role %q", role)
	}
	if !membersDBRevoked(t, s, orgKey) {
		t.Error("the leaver's org key is not revoked")
	}
	if membersDBRevoked(t, s, personalKey) {
		t.Error("the leaver's personal key is revoked")
	}
	if membersDBRevoked(t, s, ownerOrgKey) {
		t.Error("another member's org key is revoked")
	}
	other := owner(t, s)
	if _, err := s.AcceptInvite(t.Context(), other, leaverCode); !errors.Is(err, db.ErrInviteInvalid) {
		t.Errorf("accept the leaver's invite = %v, want ErrInviteInvalid", err)
	}
	if _, err := s.AcceptInvite(t.Context(), other, keptCode); err != nil {
		t.Errorf("accept the owner's invite = %v, want it to work", err)
	}
	if _, err := s.SnapshotShareSource(t.Context(), shareCode); !errors.Is(err, db.ErrSnapshotNotFound) {
		t.Errorf("the leaver's share code = %v, want ErrSnapshotNotFound", err)
	}
	row, err := s.Sandbox(t.Context(), f.org, sandbox)
	if err != nil || row.CreatedBy != admin || row.DeletedAt != nil {
		t.Errorf("sandbox after removal = %+v (%v), want it unchanged in the org", row, err)
	}
	person, err := s.Person(t.Context(), admin)
	if err != nil || person.ActiveOrgID != nil {
		t.Errorf("active wallet after removal = %v (%v), want personal", person.ActiveOrgID, err)
	}
	// Once gone they cannot be given an org key again.
	if _, _, err := s.CreateAPIKey(t.Context(), admin, db.NewAPIKey{Name: "late", Prefix: "bmb_", OrgID: &f.org}); !errors.Is(err, db.ErrNotOrgMember) {
		t.Errorf("org key after removal = %v, want ErrNotOrgMember", err)
	}
}

// TestOrgDemotionDropsInvites: an admin turned into a member keeps no invite to
// come back with.
func TestOrgDemotionDropsInvites(t *testing.T) {
	f := accessDBSetup(t)
	admin := owner(t, f.s)
	orgsDBMember(t, f.s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	_, code := membersDBInvite(t, f.s, admin, f.org, db.OrgAdmin)
	member := db.OrgMember
	if _, err := f.s.UpdateMember(t.Context(), f.creator, f.org, admin, db.MemberPatch{Role: &member}); err != nil {
		t.Fatalf("demote: %v", err)
	}
	if _, err := f.s.AcceptInvite(t.Context(), owner(t, f.s), code); !errors.Is(err, db.ErrInviteInvalid) {
		t.Errorf("accept a demoted admin's invite = %v, want ErrInviteInvalid", err)
	}
}

// TestRemovedMemberCannotStart: a create, a batch, a fork and a save of someone
// who is not a member (a request authorized before the removal committed) write
// nothing; a teammate may still resume the sandbox they left.
func TestRemovedMemberCannotStart(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	left := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	genComplete(t, s, f.org, left, time.Now().UTC())
	if err := s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	before := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, f.org)

	calls := map[string]func() error{
		"create": func() error {
			_, err := s.CreateSandbox(t.Context(), f.params(f.mate))
			return err
		},
		"batch": func() error {
			_, err := s.CreateSandboxes(t.Context(), []db.CreateSandboxParams{f.params(f.mate), f.params(f.mate)})
			return err
		},
		"fork": func() error {
			p := f.params(f.mate)
			_, err := s.AdmitFork(t.Context(), db.ForkAdmitParams{
				ID: p.ID, Owner: f.org, CreatedBy: f.mate, SourceID: left, NodeID: "node-a", Reserve: p.Reserve,
			})
			return err
		},
		"save": func() error {
			_, err := s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
				Owner: f.org, CreatedBy: f.mate, SandboxID: left, Name: "late", GenerationBacked: true,
			})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, db.ErrNotOrgMember) {
			t.Errorf("%s by a removed member = %v, want ErrNotOrgMember", name, err)
		}
	}
	if after := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1`, f.org); after != before {
		t.Errorf("sandboxes = %d, want %d: a refused start wrote a row", after, before)
	}
	if n := count(t, s, `SELECT count(*) FROM saved_snapshots WHERE owner_id = $1`, f.org); n != 0 {
		t.Errorf("saved snapshots = %d, want 0", n)
	}
}

// TestInviteAcceptSingleUse: concurrent accepts of one code make exactly one
// member.
func TestInviteAcceptSingleUse(t *testing.T) {
	f := accessDBSetup(t)
	for round := range 10 {
		_, code := membersDBInvite(t, f.s, f.creator, f.org, db.OrgMember)
		people := []uuid.UUID{owner(t, f.s), owner(t, f.s), owner(t, f.s)}
		errs := make([]error, len(people))
		var wg sync.WaitGroup
		for i, person := range people {
			wg.Go(func() { _, errs[i] = f.s.AcceptInvite(t.Context(), person, code) })
		}
		wg.Wait()
		joined := 0
		for i, err := range errs {
			switch {
			case err == nil:
				joined++
			case !errors.Is(err, db.ErrInviteInvalid):
				t.Errorf("round %d: accept %d = %v, want ErrInviteInvalid", round, i, err)
			}
		}
		if joined != 1 {
			t.Fatalf("round %d: %d accepts succeeded, want exactly one", round, joined)
		}
	}
	if n := count(t, f.s, `SELECT count(*) FROM org_members WHERE org_id = $1`, f.org); n != 12 {
		t.Errorf("members = %d, want the two of the setup and one per round", n)
	}
}

// TestInviteRefusals: an unknown, expired, used or revoked code is one answer; a
// member is refused without using the code; the code itself is stored nowhere.
func TestInviteRefusals(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	person := owner(t, s)

	invite, code := membersDBInvite(t, s, f.creator, f.org, db.OrgAdmin)
	if !strings.HasPrefix(code, db.InviteCodePrefix) {
		t.Errorf("code prefix = %q, want %q", code[:len(db.InviteCodePrefix)], db.InviteCodePrefix)
	}
	if got := invite.ExpiresAt.Sub(invite.CreatedAt); got < db.InviteTTL-time.Minute || got > db.InviteTTL+time.Minute {
		t.Errorf("invite lives %v, want %v", got, db.InviteTTL)
	}
	digest := sha256.Sum256([]byte(code))
	var stored []byte
	var row string
	if err := s.Pool().QueryRow(t.Context(), `SELECT code_sha256, row_to_json(i)::text FROM org_invites i WHERE id = $1`,
		invite.ID).Scan(&stored, &row); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored, digest[:]) || strings.Contains(row, code) || strings.Contains(row, code[len(db.InviteCodePrefix):]) {
		t.Error("the invite row does not hold only the code's SHA-256")
	}

	// A member is refused and the code stays good.
	if _, err := s.AcceptInvite(t.Context(), f.mate, code); !errors.Is(err, db.ErrAlreadyMember) {
		t.Fatalf("a member accepts = %v, want ErrAlreadyMember", err)
	}
	if role := membersDBRole(t, s, f.org, f.mate); role != db.OrgMember {
		t.Errorf("the member's role = %q after accepting an admin invite, want member", role)
	}
	joined, err := s.AcceptInvite(t.Context(), person, code)
	if err != nil || joined.ID != f.org || joined.Role != db.OrgAdmin {
		t.Fatalf("accept = %+v (%v), want the org as admin", joined, err)
	}

	_, expired := membersDBInvite(t, s, f.creator, f.org, db.OrgMember)
	genExec(t, s, `UPDATE org_invites SET expires_at = now() - interval '1 second' WHERE code_sha256 = $1`,
		membersDBDigest(expired))
	revoked, revokedCode := membersDBInvite(t, s, f.creator, f.org, db.OrgMember)
	if err := s.RevokeInvite(t.Context(), f.creator, f.org, revoked.ID); err != nil {
		t.Fatal(err)
	}
	other := owner(t, s)
	for name, c := range map[string]string{
		"unknown": db.InviteCodePrefix + "nothing", "empty": "", "expired": expired, "used": code, "revoked": revokedCode,
	} {
		_, err := s.AcceptInvite(t.Context(), other, c)
		if !errors.Is(err, db.ErrInviteInvalid) || err.Error() != db.ErrInviteInvalid.Error() {
			t.Errorf("%s code = %v, want exactly ErrInviteInvalid", name, err)
		}
	}
	listed, err := s.Invites(t.Context(), f.creator, f.org)
	if err != nil || len(listed) != 0 {
		t.Errorf("open invites = %+v (%v), want none: used, expired and revoked are gone", listed, err)
	}
	if _, _, err := s.CreateInvite(t.Context(), f.creator, f.org, db.OrgOwner); !errors.Is(err, db.ErrInvalidMemberRole) {
		t.Errorf("an owner invite = %v, want ErrInvalidMemberRole", err)
	}
	if _, _, err := s.CreateInvite(t.Context(), f.mate, f.org, db.OrgMember); !errors.Is(err, db.ErrOrgRole) {
		t.Errorf("a member invites = %v, want ErrOrgRole", err)
	}
}

func membersDBDigest(code string) []byte {
	sum := sha256.Sum256([]byte(code))
	return sum[:]
}

// TestDeleteOrg: only an empty org, only by its owner; what it leaves behind.
func TestDeleteOrg(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	admin := owner(t, s)
	orgsDBMember(t, s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	for actor, want := range map[uuid.UUID]error{admin: db.ErrOrgRole, f.mate: db.ErrOrgRole, owner(t, s): db.ErrNotOrgMember} {
		if err := s.DeleteOrg(t.Context(), actor, f.org); !errors.Is(err, want) {
			t.Errorf("delete by a non-owner = %v, want %v", err, want)
		}
	}
	sandbox, _ := membersDBSaved(t, f, f.creator, "keep")
	if err := s.DeleteOrg(t.Context(), f.creator, f.org); !errors.Is(err, db.ErrOrgNotEmpty) {
		t.Fatalf("delete with a sandbox = %v, want ErrOrgNotEmpty", err)
	}
	membersDBDrop(t, s, sandbox)
	if err := s.DeleteOrg(t.Context(), f.creator, f.org); !errors.Is(err, db.ErrOrgNotEmpty) {
		t.Fatalf("delete with a saved snapshot = %v, want ErrOrgNotEmpty", err)
	}
	if _, err := s.AcceptSnapshotDelete(t.Context(), db.AcceptSnapshotDeleteParams{Owner: f.org, Name: "keep"}); err != nil &&
		!errors.Is(err, db.ErrSnapshotSaveInProgress) {
		t.Fatal(err)
	}
	genExec(t, s, `UPDATE saved_snapshots SET deleted_at = now(), is_current = false WHERE owner_id = $1`, f.org)
	key := membersDBKey(t, s, admin, &f.org)
	_, code := membersDBInvite(t, s, f.creator, f.org, db.OrgMember)

	if err := s.DeleteOrg(t.Context(), f.creator, f.org); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM org_members WHERE org_id = $1`, f.org); n != 0 {
		t.Errorf("members = %d, want none", n)
	}
	if n := count(t, s, `SELECT count(*) FROM org_invites WHERE org_id = $1`, f.org); n != 0 {
		t.Errorf("invites = %d, want none", n)
	}
	if !membersDBRevoked(t, s, key) {
		t.Error("the org key of a deleted org is not revoked")
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND deleted_at IS NOT NULL`, f.org); n == 0 {
		t.Error("the deleted sandbox rows are gone, want them kept")
	}
	if _, err := s.AcceptInvite(t.Context(), owner(t, s), code); !errors.Is(err, db.ErrInviteInvalid) {
		t.Errorf("accept an invite of a deleted org = %v, want ErrInviteInvalid", err)
	}
	if err := s.DeleteOrg(t.Context(), f.creator, f.org); !errors.Is(err, db.ErrNotOrgMember) {
		t.Errorf("delete twice = %v, want ErrNotOrgMember", err)
	}
	accounts, err := s.Accounts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(accounts, func(a db.AccountInfo) bool { return a.ID == f.org }) {
		t.Error("the deleted org is still listed")
	}
}

// TestDeleteOrgHoldsOutCreate: a create that is under way when the org is
// deleted keeps the org from being found empty.
func TestDeleteOrgHoldsOutCreate(t *testing.T) {
	f := accessDBSetup(t)
	release := membersDBPause(t, f.s, "BEFORE INSERT ON sandboxes")
	created, deleted := make(chan error, 1), make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := f.s.CreateSandbox(t.Context(), f.params(f.mate))
		created <- err
	})
	membersDBWaitBlocked(t, f.s, 1, created)
	wg.Go(func() { deleted <- f.s.DeleteOrg(t.Context(), f.creator, f.org) })
	membersDBWaitBlocked(t, f.s, 2, deleted)
	release()
	wg.Wait()
	if err := <-created; err != nil {
		t.Errorf("create = %v, want it to win", err)
	}
	if err := <-deleted; !errors.Is(err, db.ErrOrgNotEmpty) {
		t.Errorf("delete during a create = %v, want ErrOrgNotEmpty", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM org_members WHERE org_id = $1`, f.org); n == 0 {
		t.Error("the org was deleted with a live sandbox in it")
	}
}

// TestDeleteOrgHoldsOutAccept: an accept that is under way when the org is
// deleted leaves no member behind in the deleted org.
func TestDeleteOrgHoldsOutAccept(t *testing.T) {
	f := accessDBSetup(t)
	_, code := membersDBInvite(t, f.s, f.creator, f.org, db.OrgMember)
	person := owner(t, f.s)
	release := membersDBPause(t, f.s, "BEFORE INSERT ON org_members")
	accepted, deleted := make(chan error, 1), make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() {
		_, err := f.s.AcceptInvite(t.Context(), person, code)
		accepted <- err
	})
	membersDBWaitBlocked(t, f.s, 1, accepted)
	wg.Go(func() { deleted <- f.s.DeleteOrg(t.Context(), f.creator, f.org) })
	membersDBWaitBlocked(t, f.s, 2, deleted)
	release()
	wg.Wait()
	if err := <-accepted; err != nil {
		t.Errorf("accept = %v", err)
	}
	if err := <-deleted; err != nil {
		t.Errorf("delete = %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM org_members WHERE org_id = $1`, f.org); n != 0 {
		t.Errorf("members of the deleted org = %d, want none", n)
	}
}

// TestOneOwnerUnderConcurrency: two transfers, and a transfer against a leave
// and a demotion, leave exactly one owner.
func TestOneOwnerUnderConcurrency(t *testing.T) {
	member := db.OrgMember
	tests := []struct {
		name   string
		second func(f accessDBOrg, t *testing.T, a, b uuid.UUID) error
		// want is the second change's error.
		want error
	}{
		{"a second transfer", func(f accessDBOrg, t *testing.T, a, b uuid.UUID) error {
			return f.s.TransferOrg(t.Context(), f.creator, f.org, b)
		}, db.ErrOrgRole},
		{"the new owner leaves", func(f accessDBOrg, t *testing.T, a, b uuid.UUID) error {
			return f.s.RemoveMember(t.Context(), a, f.org, a)
		}, db.ErrOwnerCannotLeave},
		{"an admin demotes the new owner", func(f accessDBOrg, t *testing.T, a, b uuid.UUID) error {
			_, err := f.s.UpdateMember(t.Context(), b, f.org, a, db.MemberPatch{Role: &member})
			return err
		}, db.ErrOrgRole},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := accessDBSetup(t)
			a, b := f.mate, owner(t, f.s)
			orgsDBMember(t, f.s, db.Org{ID: f.org}, b, db.OrgAdmin)
			// The first transfer waits with the old owner already demoted.
			release := membersDBPause(t, f.s, "BEFORE UPDATE ON org_members")
			genExec(t, f.s, `DROP TRIGGER members_db_pause ON org_members`)
			genExec(t, f.s, `CREATE TRIGGER members_db_pause BEFORE UPDATE ON org_members FOR EACH ROW
				WHEN (NEW.role = 'owner') EXECUTE FUNCTION members_db_pause()`)
			first, second := make(chan error, 1), make(chan error, 1)
			var wg sync.WaitGroup
			wg.Go(func() { first <- f.s.TransferOrg(t.Context(), f.creator, f.org, a) })
			membersDBWaitBlocked(t, f.s, 1, first)
			wg.Go(func() { second <- tc.second(f, t, a, b) })
			membersDBWaitBlocked(t, f.s, 2, second)
			release()
			wg.Wait()
			if err := <-first; err != nil {
				t.Errorf("first transfer = %v", err)
			}
			if err := <-second; !errors.Is(err, tc.want) {
				t.Errorf("second change = %v, want %v", err, tc.want)
			}
			if n := membersDBOwners(t, f.s, f.org); n != 1 {
				t.Errorf("owners = %d, want exactly one", n)
			}
			if got := membersDBRole(t, f.s, f.org, a); got != db.OrgOwner {
				t.Errorf("new owner's role = %q", got)
			}
			if got := membersDBRole(t, f.s, f.org, f.creator); got != db.OrgAdmin {
				t.Errorf("old owner's role = %q, want admin", got)
			}
		})
	}
}

// TestReassignSandbox: only the sandbox of someone who left is handed over; the
// creator changes and nothing else; a sandbox that holds logins or memory stays;
// the target's cap applies to an active one.
func TestReassignSandbox(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	target, admin := owner(t, s), owner(t, s)
	orgsDBMember(t, s, db.Org{ID: f.org}, target, db.OrgMember)
	orgsDBMember(t, s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	sandbox := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	stopped := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	genExec(t, s, `UPDATE sandboxes SET state = 'archived' WHERE id = $1`, stopped)

	other := orgsDBOrg(t, s, f.creator, "other-org")
	for name, tc := range map[string]struct {
		actor, org uuid.UUID
		sandbox    string
		target     uuid.UUID
		want       error
	}{
		"a member":           {f.mate, f.org, sandbox, target, db.ErrOrgRole},
		"a stranger":         {owner(t, s), f.org, sandbox, target, db.ErrNotOrgMember},
		"to a non-member":    {f.creator, f.org, sandbox, owner(t, s), db.ErrNotFound},
		"of another org":     {f.creator, other.ID, sandbox, f.creator, db.ErrNotFound},
		"an unknown sandbox": {f.creator, f.org, "bx_00000000000000000000", target, db.ErrNotFound},
	} {
		if err := s.ReassignSandbox(t.Context(), tc.actor, tc.org, tc.sandbox, tc.target); !errors.Is(err, tc.want) {
			t.Errorf("reassign by/as %s = %v, want %v", name, err, tc.want)
		}
	}
	// A member's sandbox stays theirs: an admin cannot take one and read what
	// its creator did in it.
	if err := s.ReassignSandbox(t.Context(), admin, f.org, sandbox, admin); !errors.Is(err, db.ErrCreatorIsMember) {
		t.Fatalf("reassign of a current member's sandbox = %v, want ErrCreatorIsMember", err)
	}
	if err := s.ReassignSandbox(t.Context(), f.creator, f.org, sandbox, f.mate); err != nil {
		t.Errorf("reassign to the creator it has = %v, want nothing to happen", err)
	}
	if err := s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatalf("remove the creator: %v", err)
	}

	for _, column := range []string{"holds_creator_logins", "wipe_pending"} {
		genExec(t, s, `UPDATE sandboxes SET `+column+` = true WHERE id = $1`, sandbox)
		if err := s.ReassignSandbox(t.Context(), f.creator, f.org, sandbox, target); !errors.Is(err, db.ErrSandboxHoldsLogins) {
			t.Errorf("reassign with %s = %v, want ErrSandboxHoldsLogins", column, err)
		}
		genExec(t, s, `UPDATE sandboxes SET `+column+` = false WHERE id = $1`, sandbox)
	}
	genExec(t, s, `INSERT INTO memory_snapshots (memory_id, owner_id, sandbox_id, node_id, key_sealed, node_key_id, state, expires_at)
		VALUES ('mem-1', $1, $2, 'node-a', decode(repeat('00', 60), 'hex'), 'k', 'kept', now() + interval '1 hour')`, f.org, sandbox)
	if err := s.ReassignSandbox(t.Context(), f.creator, f.org, sandbox, target); !errors.Is(err, db.ErrSandboxHoldsMemory) {
		t.Errorf("reassign with a memory snapshot = %v, want ErrSandboxHoldsMemory", err)
	}
	genExec(t, s, `DELETE FROM memory_snapshots WHERE sandbox_id = $1`, sandbox)

	f.cap(t, target, 0)
	err := s.ReassignSandbox(t.Context(), f.creator, f.org, sandbox, target)
	if refusal, ok := errors.AsType[*quota.Refusal](err); !ok || refusal.Kind != quota.KindMember {
		t.Fatalf("reassign over the target's cap = %v, want a member refusal", err)
	}
	if got := f.active(t, f.mate); got != 1 {
		t.Fatalf("after a refused reassign the old creator has %d active, want 1", got)
	}
	before, err := s.Sandbox(t.Context(), f.org, sandbox)
	if err != nil {
		t.Fatal(err)
	}
	f.cap(t, target, 1)
	if err := s.ReassignSandbox(t.Context(), f.creator, f.org, sandbox, target); err != nil {
		t.Fatalf("reassign: %v", err)
	}
	after, err := s.Sandbox(t.Context(), f.org, sandbox)
	if err != nil {
		t.Fatal(err)
	}
	if after.CreatedBy != target || after.OwnerID != f.org || after.State != before.State || after.Visibility != before.Visibility {
		t.Errorf("after reassign %+v, want only the creator changed from %+v", after, before)
	}
	// An inactive sandbox counts against no cap.
	f.cap(t, target, 0)
	if err := s.ReassignSandbox(t.Context(), f.creator, f.org, stopped, target); err != nil {
		t.Errorf("reassign a stopped sandbox over the cap = %v, want it allowed", err)
	}
}

// TestLeaveSuspendedOrg: a member may leave a suspended org; every other removal
// and change there is refused.
func TestLeaveSuspendedOrg(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	admin := owner(t, s)
	orgsDBMember(t, s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	orgKey := membersDBKey(t, s, admin, &f.org)
	if _, err := s.SetSuspended(t.Context(), f.org, true); err != nil {
		t.Fatal(err)
	}

	if err := s.RemoveMember(t.Context(), admin, f.org, f.mate); !errors.Is(err, db.ErrOrgSuspended) {
		t.Errorf("a removal in a suspended org = %v, want ErrOrgSuspended", err)
	}
	member := db.OrgMember
	if _, err := s.UpdateMember(t.Context(), f.creator, f.org, admin, db.MemberPatch{Role: &member}); !errors.Is(err, db.ErrOrgSuspended) {
		t.Errorf("a role change in a suspended org = %v, want ErrOrgSuspended", err)
	}
	if err := s.RemoveMember(t.Context(), f.creator, f.org, f.creator); !errors.Is(err, db.ErrOwnerCannotLeave) {
		t.Errorf("the owner leaves a suspended org = %v, want ErrOwnerCannotLeave", err)
	}
	if err := s.RemoveMember(t.Context(), admin, f.org, admin); err != nil {
		t.Fatalf("leave a suspended org = %v, want it allowed", err)
	}
	if role := membersDBRole(t, s, f.org, admin); role != "" {
		t.Errorf("role after leaving = %q", role)
	}
	if !membersDBRevoked(t, s, orgKey) {
		t.Error("the org key of who left is not revoked")
	}
}

// TestFormerMemberSnapshots: only the snapshots of people who left are listed.
func TestFormerMemberSnapshots(t *testing.T) {
	f := accessDBSetup(t)
	membersDBSaved(t, f, f.mate, "gone")
	membersDBSaved(t, f, f.creator, "stays")
	if list, err := f.s.FormerMemberSnapshots(t.Context(), f.creator, f.org); err != nil || len(list) != 0 {
		t.Fatalf("former snapshots with every saver a member = %+v (%v)", list, err)
	}
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	list, err := f.s.FormerMemberSnapshots(t.Context(), f.creator, f.org)
	if err != nil || len(list) != 1 || list[0].Name != "gone" || list[0].CreatedBy != f.mate {
		t.Fatalf("former snapshots = %+v (%v), want the leaver's only", list, err)
	}
	other := owner(t, f.s)
	orgsDBMember(t, f.s, db.Org{ID: f.org}, other, db.OrgMember)
	if _, err := f.s.FormerMemberSnapshots(t.Context(), other, f.org); !errors.Is(err, db.ErrOrgRole) {
		t.Errorf("a member lists former snapshots = %v, want ErrOrgRole", err)
	}
}

// TestSuspensionOnKeyLookup: the key lookup reports a suspended account or org,
// for every key of the account and for the org's keys.
func TestSuspensionOnKeyLookup(t *testing.T) {
	f := accessDBSetup(t)
	s := f.s
	personal := membersDBKey(t, s, f.mate, nil)
	second := membersDBKey(t, s, f.mate, nil)
	orgKey := membersDBKey(t, s, f.creator, &f.org)
	ownerKey := membersDBKey(t, s, f.creator, nil)
	suspended := func(key db.APIKey) bool {
		t.Helper()
		byDigest, err := s.APIKeyByDigest(t.Context(), key.KeySHA256)
		if err != nil {
			t.Fatal(err)
		}
		byID, err := s.APIKeyByID(t.Context(), key.ID)
		if err != nil {
			t.Fatal(err)
		}
		if byDigest.Suspended != byID.Suspended {
			t.Fatalf("lookups disagree: %v by digest, %v by id", byDigest.Suspended, byID.Suspended)
		}
		return byDigest.Suspended
	}
	if suspended(personal) || suspended(orgKey) {
		t.Fatal("suspended before any suspension")
	}
	if _, err := s.SetSuspended(t.Context(), f.mate, true); err != nil {
		t.Fatal(err)
	}
	if !suspended(personal) || !suspended(second) || suspended(ownerKey) || suspended(orgKey) {
		t.Error("suspending an account must mark every key of it and no other")
	}
	if _, err := s.SetSuspended(t.Context(), f.mate, false); err != nil {
		t.Fatal(err)
	}
	if suspended(personal) {
		t.Error("still suspended after unsuspend")
	}
	if _, err := s.SetSuspended(t.Context(), f.org, true); err != nil {
		t.Fatal(err)
	}
	if !suspended(orgKey) || suspended(ownerKey) {
		t.Error("suspending an org must mark its keys and no personal key")
	}
	if got, err := s.AccountSuspended(t.Context(), f.org); err != nil || !got {
		t.Errorf("AccountSuspended(org) = %v, %v", got, err)
	}
	if _, err := s.SetSuspended(t.Context(), uuid.NewV7(), true); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("suspend an unknown account = %v", err)
	}
}

// TestInstallAdmins: the configured names are the install admins, both ways, an
// install admin is not suspended, and a new account comes with one key.
func TestInstallAdmins(t *testing.T) {
	s := dbtestOpen(t)
	a, err := s.EnsureAccount(t.Context(), "admin-a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.EnsureAccount(t.Context(), "admin-b")
	if err != nil {
		t.Fatal(err)
	}
	orgsDBOrg(t, s, a.ID, "admin-b") // an org of the same name is never an admin
	isAdmin := func(id uuid.UUID) bool {
		t.Helper()
		p, err := s.Person(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		return p.InstallAdmin
	}
	unknown, err := s.SyncInstallAdmins(t.Context(), []string{"admin-a", "nobody"})
	if err != nil || !slices.Equal(unknown, []string{"nobody"}) || !isAdmin(a.ID) || isAdmin(b.ID) {
		t.Fatalf("sync: unknown %v (%v), a=%v b=%v", unknown, err, isAdmin(a.ID), isAdmin(b.ID))
	}
	if n := count(t, s, `SELECT count(*) FROM accounts WHERE name = 'nobody'`); n != 0 {
		t.Error("an unknown admin name made an account")
	}
	if _, err := s.SetSuspended(t.Context(), a.ID, true); !errors.Is(err, db.ErrInstallAdminSuspend) {
		t.Errorf("suspend an install admin = %v", err)
	}
	if _, err := s.SyncInstallAdmins(t.Context(), []string{"admin-b"}); err != nil {
		t.Fatal(err)
	}
	if isAdmin(a.ID) || !isAdmin(b.ID) {
		t.Errorf("after the second sync a=%v b=%v, want only b", isAdmin(a.ID), isAdmin(b.ID))
	}
	if _, err := s.SyncInstallAdmins(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	if isAdmin(b.ID) {
		t.Error("an empty list leaves an admin")
	}

	account, key, secret, err := s.CreateAccountWithKey(t.Context(), "made-by-admin", "bmb_")
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.APIKeyByDigest(t.Context(), sha256.Sum256([]byte(secret)))
	if err != nil || got.ID != key.ID || got.AccountID != account.ID || got.OrgID != nil ||
		!slices.Equal(got.Actions, []string{"*"}) || got.CredentialLane != db.CredentialScoped {
		t.Errorf("the new account's key = %+v (%v)", got, err)
	}
	if _, _, _, err := s.CreateAccountWithKey(t.Context(), "made-by-admin", "bmb_"); !errors.Is(err, db.ErrConflict) {
		t.Errorf("the same name again = %v, want ErrConflict", err)
	}
}
