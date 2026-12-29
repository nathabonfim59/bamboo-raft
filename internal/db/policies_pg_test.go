package db_test

// Policies in the store: which setting decides, and what a denied port forwarding
// does to the SSH keys. They need BBRAFT_TEST_DATABASE_URL and skip without it.
// Every helper carries the policyDB prefix.

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func policyDBSet(t *testing.T, s *db.Store, account *uuid.UUID, allowed *bool) {
	t.Helper()
	if err := s.SetPolicy(t.Context(), db.PolicySSHForwarding, account, allowed); err != nil {
		t.Fatal(err)
	}
}

// policyDBAdd adds a key of person as the API does; guest is whether the guest
// honours a refusal of forwarding. It returns the claim and the store's answer.
func policyDBAdd(t *testing.T, f accessDBOrg, sbx db.Sandbox, person uuid.UUID, name string, guest bool) (db.SSHKeyClaim, error) {
	t.Helper()
	claim, err := f.s.BeginSSHKey(t.Context(), db.SSHKeyAdd{
		Owner: f.org, SandboxID: sbx.ID, Person: person, Fingerprint: shareDBFinger(name),
	})
	if err != nil {
		t.Fatalf("begin the key %s: %v", name, err)
	}
	return claim, policyDBEnd(t, f, sbx, claim, claim.DenyForwarding && guest)
}

func policyDBEnd(t *testing.T, f accessDBOrg, sbx db.Sandbox, claim db.SSHKeyClaim, denied bool) error {
	t.Helper()
	_, err := f.s.SetSandboxSSHAccess(t.Context(), db.SetSSHAccessParams{
		Owner: f.org, SandboxID: sbx.ID, NodeID: *sbx.NodeID, Generation: sbx.LifecycleGeneration,
		Endpoint: "192.0.2.1:22001", HostKey: "ssh-ed25519 AAAA", Key: &claim, ForwardingDenied: denied,
	})
	return err
}

// TestPolicyPrecedence: the person's setting wins over the organization's, that
// one over the install's, and no setting allows. The query that decides about a
// key and the one that answers people agree.
func TestPolicyPrecedence(t *testing.T) {
	f := accessDBSetup(t)
	sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil)
	yes, no := new(true), new(false)
	for _, tt := range []struct {
		name                 string
		install, org, person *bool
		want                 db.PolicyDecision
	}{
		{"nothing set", nil, nil, nil, db.PolicyDecision{Allowed: true, Source: db.PolicyFromDefault}},
		{"install denies", no, nil, nil, db.PolicyDecision{Allowed: false, Source: db.PolicyFromInstall}},
		{"organization allows", no, yes, nil, db.PolicyDecision{Allowed: true, Source: db.PolicyFromOrg}},
		{"person denies", no, yes, no, db.PolicyDecision{Allowed: false, Source: db.PolicyFromAccount}},
		{"organization denies", yes, no, nil, db.PolicyDecision{Allowed: false, Source: db.PolicyFromOrg}},
		{"person allows", no, no, yes, db.PolicyDecision{Allowed: true, Source: db.PolicyFromAccount}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policyDBSet(t, f.s, nil, tt.install)
			policyDBSet(t, f.s, &f.org, tt.org)
			policyDBSet(t, f.s, &f.mate, tt.person)
			got, err := f.s.SandboxPolicy(t.Context(), f.org, sbx.ID, f.mate, db.PolicySSHForwarding)
			if err != nil || got != tt.want {
				t.Errorf("policy = %+v, %v; want %+v", got, err, tt.want)
			}
			claim, err := policyDBAdd(t, f, sbx, f.mate, "mate", true)
			if err != nil || claim.DenyForwarding == tt.want.Allowed {
				t.Errorf("a key: deny forwarding %t, %v; want %t", claim.DenyForwarding, err, !tt.want.Allowed)
			}
		})
	}
	stranger := owner(t, f.s)
	policyDBSet(t, f.s, nil, no)
	policyDBSet(t, f.s, &stranger, no)
	policies, err := f.s.Policies(t.Context())
	if err != nil || len(policies) != len(db.PolicyFeatures()) || policies[0].Install == nil || *policies[0].Install {
		t.Fatalf("policies = %+v, %v", policies, err)
	}
	if n := len(policies[0].Accounts); n != 3 {
		t.Errorf("%d accounts have a setting, want 3", n)
	}
	if _, err := f.s.SandboxPolicy(t.Context(), stranger, sbx.ID, stranger, db.PolicySSHForwarding); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("another wallet's sandbox = %v, want ErrNotFound", err)
	}
}

// TestPolicyEndsForwarding: denying makes the keys that allow forwarding due and
// queues their removal, for those the setting covers alone. A key that was added
// with the refusal stays.
func TestPolicyEndsForwarding(t *testing.T) {
	for name, scope := range map[string]struct {
		account func(accessDBOrg) *uuid.UUID
		due     []string
	}{
		"install":      {func(accessDBOrg) *uuid.UUID { return nil }, []string{"creator", "mate"}},
		"organization": {func(f accessDBOrg) *uuid.UUID { return &f.org }, []string{"creator", "mate"}},
		"person":       {func(f accessDBOrg) *uuid.UUID { return &f.mate }, []string{"mate"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := accessDBSetup(t)
			sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil)
			for who, person := range map[string]uuid.UUID{"creator": f.creator, "mate": f.mate} {
				if _, err := policyDBAdd(t, f, sbx, person, who, true); err != nil {
					t.Fatal(err)
				}
			}
			if due := shareDBDue(t, f, sbx.ID).Fingerprints; len(due) != 0 {
				t.Fatalf("control: %v are due before", due)
			}
			jobs := shareDBAccessJobs(t, f.s, sbx.ID)
			policyDBSet(t, f.s, scope.account(f), new(false))
			if n := shareDBAccessJobs(t, f.s, sbx.ID) - jobs; n != 1 {
				t.Errorf("%d jobs were queued, want 1", n)
			}
			due := shareDBDue(t, f, sbx.ID)
			var want []string
			for _, who := range scope.due {
				want = append(want, shareDBFinger(who))
			}
			slices.Sort(want)
			if got := slices.Sorted(slices.Values(due.Fingerprints)); !slices.Equal(got, want) {
				t.Errorf("due = %v, want %v", got, want)
			}
			if err := f.s.SSHKeysRemoved(t.Context(), f.org, sbx.ID, due, false); err != nil {
				t.Fatal(err)
			}
			if _, err := policyDBAdd(t, f, sbx, f.mate, "mate", true); err != nil {
				t.Fatalf("add the key again: %v", err)
			}
			if due := shareDBDue(t, f, sbx.ID).Fingerprints; len(due) != 0 {
				t.Errorf("%v are due though their lines refuse forwarding", due)
			}
			// An older disk can hold the line that allowed it.
			genExec(t, f.s, `UPDATE sandbox_ssh_keys SET forwarding = true WHERE added_by = $1`, f.mate)
			if due := shareDBDue(t, f, sbx.ID).Fingerprints; len(due) != 1 {
				t.Errorf("%v are due after an older disk came back, want the mate's key", due)
			}
		})
	}
}

// TestPolicyForwardingNotDenied: a key whose line allows a denied forwarding is
// refused and due at once, when the guest cannot refuse forwarding and when the
// policy changed while the key was on its way.
func TestPolicyForwardingNotDenied(t *testing.T) {
	f := accessDBSetup(t)
	sbx := shareDBReady(t, f, f.creator, db.VisibilityShared, nil)
	claim, err := f.s.BeginSSHKey(t.Context(), db.SSHKeyAdd{
		Owner: f.org, SandboxID: sbx.ID, Person: f.mate, Fingerprint: shareDBFinger("late"),
	})
	if err != nil {
		t.Fatal(err)
	}
	policyDBSet(t, f.s, &f.org, new(false))
	if due := shareDBDue(t, f, sbx.ID).Fingerprints; len(due) != 0 {
		t.Errorf("%v are due while the call may be on its way", due)
	}
	if err := policyDBEnd(t, f, sbx, claim, false); !errors.Is(err, db.ErrSSHForwardingNotDenied) {
		t.Errorf("the policy changed meanwhile: %v, want ErrSSHForwardingNotDenied", err)
	}
	if _, err := policyDBAdd(t, f, sbx, f.mate, "old guest", false); !errors.Is(err, db.ErrSSHForwardingNotDenied) {
		t.Errorf("an old guest: %v, want ErrSSHForwardingNotDenied", err)
	}
	if due := shareDBDue(t, f, sbx.ID).Fingerprints; len(due) != 2 {
		t.Errorf("due = %v, want both keys", due)
	}
	if n := shareDBAccessJobs(t, f.s, sbx.ID); n < 2 {
		t.Errorf("%d jobs were queued, want one for each", n)
	}
}

// TestPolicyMigrationDown: the policies cannot be rolled back while one denies.
func TestPolicyMigrationDown(t *testing.T) {
	f := accessDBSetup(t)
	provider := phase1Provider(t, f.s)
	policyDBSet(t, f.s, nil, new(false))
	if _, err := provider.DownTo(t.Context(), 78); err == nil || !strings.Contains(err.Error(), "feature_policies denies") {
		t.Fatalf("down with a denial = %v, want a refusal", err)
	}
	policyDBSet(t, f.s, nil, new(true))
	if _, err := provider.DownTo(t.Context(), 78); err != nil {
		t.Fatalf("down: %v", err)
	}
	if _, err := provider.UpTo(t.Context(), 79); err != nil {
		t.Fatalf("up: %v", err)
	}
}
