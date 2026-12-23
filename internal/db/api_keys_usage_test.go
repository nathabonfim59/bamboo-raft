package db_test

// Key usage reads, the sandboxes a key created, and the revoke of the keys
// limited to a deleted sandbox. They need BBRAFT_TEST_DATABASE_URL; without it
// dbtest skips them (and fails them under BBRAFT_TEST_REQUIRE_ALL=1).

import (
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAPIKeyUsagesAndCreated: the request total counts the current UTC day and
// the 29 before it, the created sandboxes are the ones that still exist, and a
// key of another account has no entry.
func TestAPIKeyUsagesAndCreated(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	other := owner(t, s)
	node(t, s, "node-usage", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})

	key, _ := apiKeysCreate(t, s, own, db.NewAPIKey{Name: "usage", Actions: []string{"*"}})
	foreign, _ := apiKeysCreate(t, s, other, db.NewAPIKey{Name: "foreign", Actions: []string{"*"}})
	now := time.Now().UTC()
	for _, use := range []struct {
		daysAgo  int
		requests int64
	}{
		{0, 3},
		{29, 5}, // the oldest day inside the window
		{30, 7}, // one day outside it
		{45, 11},
	} {
		if err := s.RecordKeyUse(t.Context(), map[uuid.UUID]db.KeyUse{
			key.ID: {LastUsed: now.AddDate(0, 0, -use.daysAgo), Requests: use.requests},
		}); err != nil {
			t.Fatalf("record use %d days ago: %v", use.daysAgo, err)
		}
	}

	made := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-usage", CreatedByKeyID: &key.ID})
	// A sandbox made without a key, and one made by another key, are not this
	// key's.
	create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-usage"})
	create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-usage", CreatedByKeyID: &foreign.ID})
	gone := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-usage", CreatedByKeyID: &key.ID})
	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, gone.Sandbox.ID, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}

	usages, err := s.APIKeyUsages(t.Context(), own, []uuid.UUID{key.ID, foreign.ID})
	if err != nil {
		t.Fatalf("APIKeyUsages: %v", err)
	}
	if got, want := usages[key.ID], (db.APIKeyUsage{Requests: 8, Sandboxes: 1}); got != want {
		t.Fatalf("usage = %+v, want %+v", got, want)
	}
	if _, ok := usages[foreign.ID]; ok {
		t.Fatal("the usage of another account's key was returned")
	}
	if usages, err := s.APIKeyUsages(t.Context(), own, nil); err != nil || len(usages) != 0 {
		t.Fatalf("no ids: %v, %v", usages, err)
	}

	created, err := s.APIKeyCreated(t.Context(), own, key.ID)
	if err != nil {
		t.Fatalf("APIKeyCreated: %v", err)
	}
	if len(created) != 1 || created[0].ID != made.Sandbox.ID {
		t.Fatalf("created = %+v, want only %s", created, made.Sandbox.ID)
	}
	if created, err := s.APIKeyCreated(t.Context(), other, key.ID); err != nil || len(created) != 0 {
		t.Fatalf("another account read the created sandboxes: %+v, %v", created, err)
	}
}

// TestDeleteSandboxRevokesItsOwnKeys: deleting a sandbox revokes the keys
// limited to that sandbox alone, in the deleting transaction, and leaves a key
// that reaches another sandbox, an unlimited key, and a key of another sandbox.
// Without the revoke in acceptSandboxDeletionLockedTx the first assertion
// fails.
func TestDeleteSandboxRevokesItsOwnKeys(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-revoke", db.Resources{VCPUs: 8, MemoryMiB: 8192, DiskGiB: 100})
	a := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-revoke"}).Sandbox.ID
	b := create(t, s, db.CreateSandboxParams{Owner: own, NodeID: "node-revoke"}).Sandbox.ID

	keys := map[string]db.APIKey{}
	for name, sandboxes := range map[string][]string{
		"only-a":  {a},
		"a-and-b": {a, b},
		"only-b":  {b},
		"all":     nil,
	} {
		keys[name], _ = apiKeysCreate(t, s, own, db.NewAPIKey{Name: name, Actions: []string{"exec"}, SandboxIDs: sandboxes})
	}

	if _, _, err := s.AcceptSandboxDeletion(t.Context(), own, a, db.DeletionExplicit); err != nil {
		t.Fatal(err)
	}
	for name, wantRevoked := range map[string]bool{"only-a": true, "a-and-b": false, "only-b": false, "all": false} {
		key, err := s.APIKeyByID(t.Context(), keys[name].ID)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if key.Revoked() != wantRevoked {
			t.Errorf("key %s: revoked = %v, want %v", name, key.Revoked(), wantRevoked)
		}
	}
}
