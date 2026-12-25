package server

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestAPIKeySuspendedAccount: the next request with a key of a suspended
// account is 403 org_suspended, without a restart and without the handler.
func TestAPIKeySuspendedAccount(t *testing.T) {
	store := newAPIKeyTestStore()
	a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{})
	store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"*"}})
	if response, _ := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret); response.Code != http.StatusNoContent {
		t.Fatalf("before the suspension: status %d", response.Code)
	}
	store.update(apiKeyTestSecret, func(k *db.APIKey) { k.Suspended = true })
	response, seen := apiKeyTestDo(t, a, "Bearer "+apiKeyTestSecret)
	if response.Code != http.StatusForbidden || !strings.Contains(response.Body.String(), `"`+apierr.CodeOrgSuspended+`"`) {
		t.Fatalf("a suspended account's key: status %d, body %s", response.Code, response.Body)
	}
	if seen != nil {
		t.Fatal("the handler ran for a suspended account")
	}
}

// TestAPIKeyCheckWallet: the stream re-check ends for a person who left the org
// the request acts for, and for a suspended account or org. A failed read ends
// nothing.
func TestAPIKeyCheckWallet(t *testing.T) {
	org := uuid.NewV7()
	member := map[uuid.UUID]db.OrgMembership{org: {Org: db.Org{ID: org}, Role: db.OrgMember}}
	suspended := map[uuid.UUID]db.OrgMembership{
		org: {Org: db.Org{ID: org, SuspendedAt: new(time.Now())}, Role: db.OrgMember},
	}
	for _, tc := range []struct {
		name      string
		suspended bool
		own       bool // the request acts for the key's own account
		orgs      map[uuid.UUID]db.OrgMembership
		orgErr    error
		want      error
	}{
		{name: "a member", orgs: member},
		{name: "the own account needs no membership", own: true},
		{name: "left the org", want: auth.ErrMembershipEnded},
		{name: "suspended org", orgs: suspended, want: auth.ErrSuspended},
		{name: "suspended account", own: true, suspended: true, want: auth.ErrSuspended},
		{name: "membership unreadable", orgErr: errors.New("password=hunter2")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newAPIKeyTestStore()
			a := apiKeyTestAuth(t, store, &apiKeyTestLog{}, APIKeyTiming{})
			key := store.put(apiKeyTestSecret, db.APIKey{CredentialLane: db.CredentialScoped, Actions: []string{"exec"}})
			store.update(apiKeyTestSecret, func(k *db.APIKey) { k.Suspended = tc.suspended })
			store.orgs, store.orgErr = tc.orgs, tc.orgErr
			wallet := org
			if tc.own {
				wallet = key.AccountID
			}
			err := a.CheckKey(t.Context(), key.ID.String(), wallet.String())
			switch {
			case tc.orgErr != nil:
				if err == nil || errors.Is(err, auth.ErrMembershipEnded) || errors.Is(err, auth.ErrSuspended) {
					t.Fatalf("a failed read = %v, want an error that ends nothing", err)
				}
				if strings.Contains(err.Error(), "hunter2") {
					t.Fatal("the error holds driver text")
				}
			case !errors.Is(err, tc.want) || (tc.want == nil && err != nil):
				t.Fatalf("CheckKey = %v, want %v", err, tc.want)
			}
		})
	}
}
