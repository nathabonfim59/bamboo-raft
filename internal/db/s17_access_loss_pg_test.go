package db_test

// Access that ends with its loss (migration 00076): a view ticket admits only
// while its person may use the sandbox, a protected hosted port's token retires
// when anyone who could read it loses the use of the sandbox, and a former
// member's saved snapshot is deleted only after the role and the leaving were
// read again inside the delete. They need BBRAFT_TEST_DATABASE_URL and skip
// without it. Every helper carries the s17 prefix.

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// s17Port is the protected hosted port of the fixture, s17PublicPort its
// public one.
const (
	s17Port       = 3000
	s17PublicPort = 3001
)

// s17Token is the hash of the made-up token of a port at an epoch: a pure
// function, as the API's is.
func s17Token(port int, epoch uint) []byte {
	sum := sha256.Sum256(fmt.Appendf(nil, "s17-token %d %d", port, epoch))
	return sum[:]
}

// s17Ticket is the hash of a made-up ticket.
func s17Ticket(name string) []byte {
	sum := sha256.Sum256([]byte("s17-ticket " + name))
	return sum[:]
}

// s17Fixture is an org with its owner (the creator), two members, a sandbox of
// the creator shared with them, with a subdomain, a protected and a public
// hosted port, and a desktop ticket of each person.
type s17Fixture struct {
	accessDBOrg
	other     uuid.UUID
	sandbox   db.Sandbox
	subdomain string
}

func s17Setup(t *testing.T) s17Fixture {
	t.Helper()
	f := s17Fixture{accessDBOrg: accessDBSetup(t)}
	f.other = owner(t, f.s)
	orgsDBMember(t, f.s, db.Org{ID: f.org}, f.other, db.OrgMember)
	f.sandbox = shareDBReady(t, f.accessDBOrg, f.creator, db.VisibilityShared, nil)
	var err error
	if f.subdomain, err = f.s.EnsureSubdomain(t.Context(), f.org, f.sandbox.ID); err != nil {
		t.Fatal(err)
	}
	for _, port := range []int{s17Port, s17PublicPort} {
		spec := db.HostedPortSpec{Port: port, Public: port == s17PublicPort,
			TokenSHA256: func(epoch uint) []byte { return s17Token(port, epoch) }}
		if _, err := f.s.HostPort(t.Context(), f.org, f.sandbox.ID, spec); err != nil {
			t.Fatalf("host %d: %v", port, err)
		}
	}
	for name, person := range f.people() {
		if err := f.s.IssueOpenTicket(t.Context(), f.org, person, f.sandbox.ID, db.ViewDesktop, s17Ticket(name)); err != nil {
			t.Fatalf("ticket of %s: %v", name, err)
		}
	}
	return f
}

func (f s17Fixture) people() map[string]uuid.UUID {
	return map[string]uuid.UUID{"creator": f.creator, "mate": f.mate, "other": f.other}
}

// s17Admits reports whether the ticket of name opens the desktop now. A store
// failure fails the test.
func (f s17Fixture) s17Admits(t *testing.T, name string) bool {
	t.Helper()
	got, err := f.s.EdgeOpenTicket(t.Context(), f.subdomain, s17Ticket(name))
	switch {
	case errors.Is(err, db.ErrNotFound):
		return false
	case err != nil:
		t.Fatalf("ticket of %s: %v", name, err)
	}
	if got.Person != f.people()[name] || got.SandboxID != f.sandbox.ID || !got.Current {
		t.Fatalf("ticket of %s = %+v", name, got)
	}
	return true
}

// s17Streams reports what the re-check of an open desktop stream of person says.
func (f s17Fixture) s17Streams(t *testing.T, person uuid.UUID) bool {
	t.Helper()
	ok, err := f.s.EdgeViewAccess(t.Context(), f.sandbox.ID, person, db.ViewDesktop, 0)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// s17Hash is the hash the edge compares a token of port with.
func (f s17Fixture) s17Hash(t *testing.T, port int) []byte {
	t.Helper()
	route, err := f.s.EdgeRoute(t.Context(), f.subdomain, port)
	if err != nil {
		t.Fatalf("route of %d: %v", port, err)
	}
	return route.TokenSHA256
}

// s17Epoch is the token epoch of a port.
func (f s17Fixture) s17Epoch(t *testing.T, port int) uint {
	t.Helper()
	return uint(count(t, f.s, `SELECT token_epoch FROM hosted_ports WHERE sandbox_id = $1 AND port = $2`, f.sandbox.ID, port))
}

// TestS17AccessLoss: each way a member loses the use of a shared sandbox ends
// their desktop ticket, the re-check of their open stream, and the protected
// hosted URL that every member could read. The creator keeps theirs, a public
// port keeps its epoch, and the next answer with URLs renews the token at the
// next epoch.
func TestS17AccessLoss(t *testing.T) {
	type loss struct {
		name string
		do   func(t *testing.T, f s17Fixture)
		// othersKeep: the third member keeps their ticket (only the mate lost).
		othersKeep bool
	}
	losses := []loss{
		{name: "removal", othersKeep: true, do: func(t *testing.T, f s17Fixture) {
			if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "suspension", othersKeep: true, do: func(t *testing.T, f s17Fixture) {
			if _, err := f.s.SetSuspended(t.Context(), f.mate, true); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "unshare", do: func(t *testing.T, f s17Fixture) {
			shareDBUnshare(t, f.accessDBOrg, f.sandbox.ID)
		}},
		{name: "wipe-share", do: func(t *testing.T, f s17Fixture) {
			shareDBShareWith(t, f.accessDBOrg, f.sandbox.ID, true)
		}},
		{name: "level drop", do: func(t *testing.T, f s17Fixture) {
			// What a start or an upgrade does when it delivers the creator's
			// logins to a shared sandbox (start_environment.go): the mark.
			genExec(t, f.s, `UPDATE sandboxes SET holds_creator_logins = true WHERE id = $1`, f.sandbox.ID)
		}},
	}
	for _, l := range losses {
		t.Run(l.name, func(t *testing.T) {
			f := s17Setup(t)
			for name := range f.people() {
				if !f.s17Admits(t, name) {
					t.Fatalf("before %s: the ticket of %s does not admit", l.name, name)
				}
			}
			if !f.s17Streams(t, f.mate) {
				t.Fatalf("before %s: the mate's stream re-check says no", l.name)
			}
			old := f.s17Hash(t, s17Port)
			if !bytes.Equal(old, s17Token(s17Port, 0)) {
				t.Fatalf("before %s: the hosted hash is not the token of epoch 0", l.name)
			}
			publicEpoch := f.s17Epoch(t, s17PublicPort)

			l.do(t, f)

			if f.s17Admits(t, "mate") {
				t.Errorf("after %s: EdgeOpenTicket admits the mate's ticket, want ErrNotFound", l.name)
			}
			if f.s17Streams(t, f.mate) {
				t.Errorf("after %s: EdgeViewAccess keeps the mate's stream, want false", l.name)
			}
			if !f.s17Admits(t, "creator") || !f.s17Streams(t, f.creator) {
				t.Errorf("after %s: the creator lost the desktop", l.name)
			}
			if got := f.s17Admits(t, "other"); got != l.othersKeep {
				t.Errorf("after %s: the other member's ticket admits = %v, want %v", l.name, got, l.othersKeep)
			}
			if got := f.s17Hash(t, s17Port); bytes.Equal(got, old) {
				t.Errorf("after %s: the old hosted token still matches", l.name)
			} else if got != nil {
				t.Errorf("after %s: the retired token has a hash before any renewal", l.name)
			}
			if got := f.s17Epoch(t, s17Port); got != 1 {
				t.Errorf("after %s: hosted token epoch = %d, want 1", l.name, got)
			}
			if got := f.s17Epoch(t, s17PublicPort); got != publicEpoch {
				t.Errorf("after %s: the public port's epoch moved from %d to %d", l.name, publicEpoch, got)
			}
			rows, err := f.s.RenewHostedPortTokens(t.Context(), f.org, f.sandbox.ID, s17Token)
			if err != nil || len(rows) != 2 {
				t.Fatalf("renew = %+v, %v", rows, err)
			}
			if got := f.s17Hash(t, s17Port); !bytes.Equal(got, s17Token(s17Port, 1)) {
				t.Errorf("after %s and a renewal: the hosted hash is not the token of epoch 1", l.name)
			}
			if got := f.s17Hash(t, s17PublicPort); got != nil {
				t.Errorf("after %s and a renewal: the public port got a hash", l.name)
			}
		})
	}
}

// TestS17LossElsewhereKeepsTokens: a member who leaves another org, that org's
// own suspension and a write of suspended_at that suspends nobody retire nothing
// of this org's sandbox.
func TestS17LossElsewhereKeepsTokens(t *testing.T) {
	f := s17Setup(t)
	elsewhere := orgsDBOrg(t, f.s, f.other, "s17-elsewhere")
	orgsDBMember(t, f.s, elsewhere, f.mate, db.OrgMember)
	if err := f.s.RemoveMember(t.Context(), f.other, elsewhere.ID, f.mate); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.SetSuspended(t.Context(), elsewhere.ID, true); err != nil {
		t.Fatal(err)
	}
	// Lifting a suspension that was never set writes suspended_at too.
	if _, err := f.s.SetSuspended(t.Context(), f.mate, false); err != nil {
		t.Fatal(err)
	}
	if got := f.s17Epoch(t, s17Port); got != 0 {
		t.Errorf("a loss in another org moved this org's token epoch to %d", got)
	}
	if !f.s17Admits(t, "mate") {
		t.Error("a loss in another org ended the mate's ticket here")
	}
}

// TestS17RoleChangeKeepsAccess guards the rule that no role takes the use of a
// sandbox away: an admin made a plain member keeps the desktop ticket and the
// hosted URL of a sandbox shared with the org. A role that limits use must join
// personUsesSandboxSQL and retire tokens; then this test changes with it.
func TestS17RoleChangeKeepsAccess(t *testing.T) {
	f := s17Setup(t)
	admin, member := db.OrgAdmin, db.OrgMember
	old := f.s17Hash(t, s17Port)
	if old == nil {
		t.Fatal("the sandbox has no protected hosted token to keep")
	}
	if _, err := f.s.UpdateMember(t.Context(), f.creator, f.org, f.mate, db.MemberPatch{Role: &admin}); err != nil {
		t.Fatal(err)
	}
	if got := f.s17Hash(t, s17Port); !bytes.Equal(got, old) {
		t.Error("a promotion retired the hosted token of a shared sandbox")
	}
	if _, err := f.s.UpdateMember(t.Context(), f.creator, f.org, f.mate, db.MemberPatch{Role: &member}); err != nil {
		t.Fatal(err)
	}
	if !f.s17Admits(t, "mate") || !f.s17Streams(t, f.mate) {
		t.Error("a demoted admin lost the desktop ticket of a shared sandbox")
	}
	if got := f.s17Hash(t, s17Port); !bytes.Equal(got, old) {
		t.Error("a demotion retired the hosted token of a shared sandbox")
	}
}

// TestS17OrgDeletionLeavesNothing: deleting an org needs no trigger of its own.
// Its sandboxes are deleted first, and the edge reads nothing of a deleted
// sandbox: neither a ticket nor a hosted route.
func TestS17OrgDeletionLeavesNothing(t *testing.T) {
	f := s17Setup(t)
	membersDBDrop(t, f.s, f.sandbox.ID)
	if err := f.s.DeleteOrg(t.Context(), f.creator, f.org); err != nil {
		t.Fatalf("delete org: %v", err)
	}
	for name := range f.people() {
		if _, err := f.s.EdgeOpenTicket(t.Context(), f.subdomain, s17Ticket(name)); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("after the org's deletion the ticket of %s = %v, want ErrNotFound", name, err)
		}
	}
	if _, err := f.s.EdgeRoute(t.Context(), f.subdomain, s17Port); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("after the org's deletion the hosted route = %v, want ErrNotFound", err)
	}
	if f.s17Streams(t, f.creator) {
		t.Error("after the org's deletion a stream re-check says yes")
	}
}

// TestS17TicketWithoutPerson: a ticket from before migration 00076 names nobody
// and admits nobody.
func TestS17TicketWithoutPerson(t *testing.T) {
	f := s17Setup(t)
	genExec(t, f.s, `INSERT INTO view_open_tickets (ticket_sha256, owner_id, sandbox_id, kind, epoch)
		VALUES ($1, $2, $3, 'desktop', 0)`, s17Ticket("old"), f.org, f.sandbox.ID)
	if _, err := f.s.EdgeOpenTicket(t.Context(), f.subdomain, s17Ticket("old")); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a ticket without a person = %v, want ErrNotFound", err)
	}
	if err := f.s.IssueOpenTicket(t.Context(), f.org, uuid.Nil(), f.sandbox.ID, db.ViewDesktop, s17Ticket("nobody")); !errors.Is(err, db.ErrNoOwner) {
		t.Errorf("issue a ticket to nobody = %v, want ErrNoOwner", err)
	}
}

// TestS17ViewAccessEpoch: the stream re-check is bound to the ticket's epoch and
// view: making the desktop public ends the protected streams.
func TestS17ViewAccessEpoch(t *testing.T) {
	f := s17Setup(t)
	if ok, err := f.s.EdgeViewAccess(t.Context(), f.sandbox.ID, f.mate, db.ViewDesktop, 1); err != nil || ok {
		t.Errorf("re-check at another epoch = %v, %v, want false", ok, err)
	}
	if ok, err := f.s.EdgeViewAccess(t.Context(), f.sandbox.ID, f.mate, db.ViewBrowser, 0); err != nil || !ok {
		t.Errorf("re-check of the browser view at its epoch = %v, %v, want true", ok, err)
	}
	if _, err := f.s.EdgeViewAccess(t.Context(), f.sandbox.ID, f.mate, "files", 0); err == nil {
		t.Error("re-check of an unknown view passed")
	}
}

// s17Saved saves a ready snapshot of person under name in the org.
func s17Saved(t *testing.T, f accessDBOrg, person uuid.UUID, name string) {
	t.Helper()
	sandbox := f.ready(t, person, db.EnvironmentChoice{})
	saved, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: person, SandboxID: sandbox.ID, Name: name,
	})
	if err != nil {
		t.Fatalf("save %s: %v", name, err)
	}
	snapshotCompleteSave(t, f.s, saved, 4096)
}

// TestS17DeleteFormerMemberSnapshot: the delete reads the saver's leaving and
// the actor's role in its own transaction. The store call and its test were
// written together: the old handler read both before the delete, which the
// mutation controls of this round stand in for.
func TestS17DeleteFormerMemberSnapshot(t *testing.T) {
	f := accessDBSetup(t)
	admin := owner(t, f.s)
	orgsDBMember(t, f.s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	s17Saved(t, f, f.mate, "gone")
	s17Saved(t, f, f.creator, "stays")

	if _, err := f.s.DeleteFormerMemberSnapshot(t.Context(), admin, f.org, "gone"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("delete the snapshot of a member = %v, want ErrNotFound", err)
	}
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	// Came back: the snapshot is a member's again.
	orgsDBMember(t, f.s, db.Org{ID: f.org}, f.mate, db.OrgMember)
	if _, err := f.s.DeleteFormerMemberSnapshot(t.Context(), admin, f.org, "gone"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("deleted a snapshot of a member who is back: %v, want ErrNotFound", err)
	}
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	member := db.OrgMember
	if _, err := f.s.UpdateMember(t.Context(), f.creator, f.org, admin, db.MemberPatch{Role: &member}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.DeleteFormerMemberSnapshot(t.Context(), admin, f.org, "gone"); !errors.Is(err, db.ErrOrgRole) {
		t.Errorf("a demoted admin deleted a former member's snapshot: %v, want ErrOrgRole", err)
	}
	if _, err := f.s.DeleteFormerMemberSnapshot(t.Context(), f.creator, f.org, "stays"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("the owner deleted a member's snapshot as a former one: %v, want ErrNotFound", err)
	}
	if _, err := f.s.DeleteFormerMemberSnapshot(t.Context(), f.creator, f.org, "gone"); err != nil {
		t.Fatalf("the owner deletes a former member's snapshot: %v", err)
	}
	if list, err := f.s.FormerMemberSnapshots(t.Context(), f.creator, f.org); err != nil || len(list) != 0 {
		t.Errorf("former snapshots after the delete = %+v, %v", list, err)
	}
}

// TestS17SuspendTwiceRetiresOnce: suspending a person who is suspended already
// writes suspended_at again and retires nothing more.
func TestS17SuspendTwiceRetiresOnce(t *testing.T) {
	f := s17Setup(t)
	for range 2 {
		if _, err := f.s.SetSuspended(t.Context(), f.mate, true); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.s17Epoch(t, s17Port); got != 1 {
		t.Errorf("after two suspensions the hosted token epoch = %d, want 1", got)
	}
}

// TestS17WalletTicketAdmits: a personal sandbox's ticket issued to its owner,
// who is its wallet and its creator, admits, and its stream's check keeps it, as
// every ticket did before tickets named a person.
func TestS17WalletTicketAdmits(t *testing.T) {
	s := dbtestOpen(t)
	sbx, name := hostingSandbox(t, s)
	ctx := t.Context()
	if err := s.IssueOpenTicket(ctx, sbx.OwnerID, sbx.OwnerID, sbx.ID, db.ViewDesktop, s17Ticket("wallet")); err != nil {
		t.Fatal(err)
	}
	got, err := s.EdgeOpenTicket(ctx, name, s17Ticket("wallet"))
	if err != nil || !got.Current || got.Person != sbx.OwnerID || got.SandboxID != sbx.ID {
		t.Fatalf("the owner's ticket of a personal sandbox = %+v, %v, want it admitted", got, err)
	}
	if ok, err := s.EdgeViewAccess(ctx, sbx.ID, sbx.OwnerID, db.ViewDesktop, got.Epoch); err != nil || !ok {
		t.Errorf("EdgeViewAccess of the owner of a personal sandbox = %v, %v, want true", ok, err)
	}
}

// TestS17OrgTicketOpensNoPrivateSandbox: the org's own id is the wallet of its
// sandboxes but made none of them, so a ticket issued to it (no path issues
// one: a guest call reaches no view) opens no private sandbox of the org, and
// the re-check of a stream of it says no.
func TestS17OrgTicketOpensNoPrivateSandbox(t *testing.T) {
	f := s17Setup(t)
	private := shareDBReady(t, f.accessDBOrg, f.creator, db.VisibilityPrivate, nil)
	subdomain, err := f.s.EnsureSubdomain(t.Context(), f.org, private.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.IssueOpenTicket(t.Context(), f.org, f.org, private.ID, db.ViewDesktop, s17Ticket("org")); err != nil {
		t.Fatal(err)
	}
	if got, err := f.s.EdgeOpenTicket(t.Context(), subdomain, s17Ticket("org")); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a ticket issued to the org opens its private sandbox: %+v, %v, want ErrNotFound", got, err)
	}
	if ok, err := f.s.EdgeViewAccess(t.Context(), private.ID, f.org, db.ViewDesktop, 0); err != nil || ok {
		t.Errorf("EdgeViewAccess of the org on its private sandbox = %v, %v, want false", ok, err)
	}
	// Its creator still opens it.
	if err := f.s.IssueOpenTicket(t.Context(), f.org, f.creator, private.ID, db.ViewDesktop, s17Ticket("maker")); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.EdgeOpenTicket(t.Context(), subdomain, s17Ticket("maker")); err != nil {
		t.Errorf("the creator's ticket of their private sandbox = %v, want it admitted", err)
	}
}
