package db_test

// Real-Postgres tests of the AI credential profiles (credential_profiles.go,
// migrations 00048 and 00049): one default per owner under concurrent first
// use, exactly one active account under concurrent switches, copyFrom, the
// delete rules and their race with an environment edit, the AAD binding and
// the rule that a value never prints. Gated by BBRAFT_TEST_DATABASE_URL.
// Helpers carry the credTest prefix. Values are fakes, planted so that a test
// can look for them in what must never hold them.

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

const (
	credTestKeyA = "sk-planted-credential-AAAA-0001"
	credTestKeyB = "sk-planted-credential-BBBB-0002"
	credTestKeyC = "sk-planted-credential-CCCC-0003"
	credTestAPI  = "https://api.example.com/v1"
	credTestKind = "anthropic-api-key"
)

// credTestOwner makes an account.
func credTestOwner(t *testing.T, s *db.Store, name string) uuid.UUID {
	t.Helper()
	acc, err := s.EnsureAccount(t.Context(), name)
	if err != nil {
		t.Fatalf("ensure account: %v", err)
	}
	return acc.ID
}

// credTestView reads one profile by id or name.
func credTestView(t *testing.T, s *db.Store, owner uuid.UUID, ref string) db.CredentialProfileView {
	t.Helper()
	v, err := s.CredentialProfileByRef(t.Context(), owner, ref)
	if err != nil {
		t.Fatalf("read profile %s: %v", ref, err)
	}
	return v
}

// credTestSet sets a key and fails the test on an error.
func credTestSet(t *testing.T, s *db.Store, owner uuid.UUID, ref, credential, value string, keep bool) db.CredentialProfileView {
	t.Helper()
	v, err := s.SetCredentialKey(t.Context(), owner, ref, credential, value, keep)
	if err != nil {
		t.Fatalf("set key: %v", err)
	}
	return v
}

// credTestActive returns the value of the active key of the profile.
func credTestActive(t *testing.T, s *db.Store, owner, profile uuid.UUID, credential string) string {
	t.Helper()
	secrets, err := s.CredentialSecrets(t.Context(), owner, profile)
	if err != nil {
		t.Fatalf("open secrets: %v", err)
	}
	return secrets.Keys[credential].Reveal()
}

// TestCredentialProfileDefaultOnFirstUse: the list makes the default profile
// once; a second list changes nothing.
func TestCredentialProfileDefaultOnFirstUse(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-first")
	for range 2 {
		list, err := s.ListCredentialProfiles(t.Context(), owner)
		if err != nil {
			t.Fatal(err)
		}
		if len(list) != 1 || list[0].Name != "default" || !list[0].IsDefault {
			t.Fatalf("profiles = %+v", list)
		}
	}
}

// TestCredentialProfileConcurrentFirstUse: many first uses at once of the same
// account make one profile, and it is the default.
func TestCredentialProfileConcurrentFirstUse(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-race-first")
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 16 {
		wg.Go(func() {
			var err error
			switch i % 3 {
			case 0:
				_, err = s.ListCredentialProfiles(t.Context(), owner)
			case 1:
				_, err = s.SetCredentialKey(t.Context(), owner, "default", credTestKind, credTestKeyA, false)
			default:
				_, err = s.CreateCredentialProfile(t.Context(), owner, fmt.Sprintf("p%d", i), "")
			}
			errs <- err
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("a first use failed: %v", err)
		}
	}
	if n := count(t, s, `SELECT count(*) FROM credential_profiles WHERE owner_id = $1 AND is_default`, owner); n != 1 {
		t.Fatalf("defaults = %d, want exactly 1", n)
	}
	if n := count(t, s, `SELECT count(*) FROM credential_profiles WHERE owner_id = $1 AND name = 'default'`, owner); n != 1 {
		t.Fatalf("profiles named default = %d, want 1", n)
	}
}

// TestCredentialSetKeyKeepCurrent: a new key replaces the active one, or with
// keepCurrent leaves it as another account whose id does not change.
func TestCredentialSetKeyKeepCurrent(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-keep")
	v := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	first := v.Accounts[credTestKind]
	if len(first) != 1 || !first[0].Active || first[0].Label != "…0001" {
		t.Fatalf("accounts = %+v", first)
	}
	v = credTestSet(t, s, owner, "default", credTestKind, credTestKeyB, true)
	two := v.Accounts[credTestKind]
	if len(two) != 2 || two[0].ID != first[0].ID || two[0].Active || !two[1].Active {
		t.Fatalf("keepCurrent accounts = %+v", two)
	}
	if got := credTestActive(t, s, owner, v.ID, credTestKind); got != credTestKeyB {
		t.Fatalf("active key is not the new one")
	}
	v = credTestSet(t, s, owner, "default", credTestKind, credTestKeyC, false)
	replaced := v.Accounts[credTestKind]
	if len(replaced) != 2 || replaced[0].ID != first[0].ID || replaced[0].Active || !replaced[1].Active || replaced[1].Label != "…0003" {
		t.Fatalf("replaced accounts = %+v", replaced)
	}
	if got := credTestActive(t, s, owner, v.ID, credTestKind); got != credTestKeyC {
		t.Fatalf("active key is not the replacement")
	}
}

// TestCredentialLabelOfShortKey: a key of under 12 characters has the ellipsis
// alone as its label, in the view and in the row.
func TestCredentialLabelOfShortKey(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-short")
	v := credTestSet(t, s, owner, "default", credTestKind, "short-key-1", false)
	if got := v.Accounts[credTestKind][0].Label; got != "…" {
		t.Fatalf("label = %q, want only the ellipsis", got)
	}
	if n := count(t, s, `SELECT count(*) FROM credential_accounts WHERE label = '…'`); n != 1 {
		t.Fatalf("rows with the short label = %d", n)
	}
}

// TestCredentialNotAnAPIKey: a sign-in, a Bedrock id and an id outside the enum
// are refused by every write of a key, and never connect.
func TestCredentialNotAnAPIKey(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-notkey")
	for _, id := range append(credprofiles.IDs()[len(credprofiles.APIKeyIDs()):], "gemini-nope", "") {
		if _, err := s.SetCredentialKey(t.Context(), owner, "default", id, credTestKeyA, false); !errors.Is(err, db.ErrNotAnAPIKey) {
			t.Errorf("set %q: %v, want ErrNotAnAPIKey", id, err)
		}
		if _, _, err := s.AddCredentialAccount(t.Context(), owner, "default", id, credTestKeyA); !errors.Is(err, db.ErrNotAnAPIKey) {
			t.Errorf("add %q: %v, want ErrNotAnAPIKey", id, err)
		}
	}
	if got := credTestView(t, s, owner, "default").ConnectedCredentials(); len(got) != 0 {
		t.Fatalf("connected = %v, want none", got)
	}
	if n := count(t, s, `SELECT count(*) FROM credential_accounts`); n != 0 {
		t.Fatalf("rows = %d, want 0", n)
	}
}

// TestCredentialValueRules: a bad value is refused with the error of
// credprofiles, which never holds the value.
func TestCredentialValueRules(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-rules")
	for name, value := range map[string]string{
		"empty":   "",
		"space":   "sk-planted with space",
		"tab":     "sk-planted\tvalue",
		"control": "sk-planted\x01value",
		"long":    strings.Repeat("k", credprofiles.MaxValueLen+1),
	} {
		_, err := s.SetCredentialKey(t.Context(), owner, "default", credTestKind, value, false)
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		if value != "" && strings.Contains(err.Error(), value) {
			t.Errorf("%s: the error holds the value", name)
		}
	}
	if _, err := s.SetCredentialKey(t.Context(), owner, "default", credTestKind, strings.Repeat("k", credprofiles.MaxValueLen), false); err != nil {
		t.Fatalf("a value of the limit: %v", err)
	}
}

// TestCredentialActiveUniqueUnderConcurrentSwitches: switches at once, and adds
// and deletes among them, always leave exactly one active account.
func TestCredentialActiveUniqueUnderConcurrentSwitches(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-switch")
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	for _, v := range []string{credTestKeyB, credTestKeyC, credTestKeyA + "x", credTestKeyB + "x"} {
		if _, _, err := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, v); err != nil {
			t.Fatal(err)
		}
	}
	accounts := credTestView(t, s, owner, "default").Accounts[credTestKind]
	if len(accounts) != 5 || !accounts[0].Active {
		t.Fatalf("accounts = %+v", accounts)
	}
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			target := accounts[i%len(accounts)].ID
			if _, _, err := s.SwitchCredentialAccount(t.Context(), owner, "default", credTestKind, target); err != nil {
				t.Errorf("switch %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	if n := count(t, s, `SELECT count(*) FROM credential_accounts WHERE owner_id = $1 AND active`, owner); n != 1 {
		t.Fatalf("active accounts = %d, want exactly 1", n)
	}
	if n := count(t, s, `SELECT count(*) FROM credential_accounts WHERE owner_id = $1`, owner); n != 5 {
		t.Fatalf("accounts = %d, want 5", n)
	}
}

// TestCredentialSwitchChangesTheActiveKey: a switch changes the key a sandbox
// gets, the previous one stays, and an unknown account is not found.
func TestCredentialSwitchChangesTheActiveKey(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-switch-key")
	v := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	profile, accounts, err := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, credTestKeyB)
	if err != nil || len(accounts) != 2 || accounts[1].Active {
		t.Fatalf("add: %v %+v", err, accounts)
	}
	if got := credTestActive(t, s, owner, profile, credTestKind); got != credTestKeyA {
		t.Fatal("the first key is not the one in use")
	}
	if _, _, err := s.SwitchCredentialAccount(t.Context(), owner, v.ID.String(), credTestKind, accounts[1].ID); err != nil {
		t.Fatal(err)
	}
	if got := credTestActive(t, s, owner, profile, credTestKind); got != credTestKeyB {
		t.Fatal("the switch did not change the key in use")
	}
	if _, _, err := s.SwitchCredentialAccount(t.Context(), owner, "default", credTestKind, uuid.NewV7()); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown account: %v", err)
	}
	// An account of another credential is not found under this one.
	if _, _, err := s.SwitchCredentialAccount(t.Context(), owner, "default", "openai-api-key", accounts[0].ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("account of another credential: %v", err)
	}
}

// TestCredentialDeleteAccount: forgetting the active account switches to the
// earliest of the others first; the last one removes the credential.
func TestCredentialDeleteAccount(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-forget")
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	profile, _, _ := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, credTestKeyB)
	_, accounts, _ := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, credTestKeyC)
	if len(accounts) != 3 {
		t.Fatalf("accounts = %+v", accounts)
	}
	_, left, err := s.DeleteCredentialAccount(t.Context(), owner, "default", credTestKind, accounts[0].ID)
	if err != nil || len(left) != 2 || left[0].ID != accounts[1].ID || !left[0].Active || left[1].Active {
		t.Fatalf("forget the active: %v %+v", err, left)
	}
	if got := credTestActive(t, s, owner, profile, credTestKind); got != credTestKeyB {
		t.Fatal("the credential did not switch to the earliest of the others")
	}
	_, left, err = s.DeleteCredentialAccount(t.Context(), owner, "default", credTestKind, accounts[2].ID)
	if err != nil || len(left) != 1 || !left[0].Active {
		t.Fatalf("forget an inactive: %v %+v", err, left)
	}
	_, left, err = s.DeleteCredentialAccount(t.Context(), owner, "default", credTestKind, accounts[1].ID)
	if err != nil || len(left) != 0 {
		t.Fatalf("forget the last: %v %+v", err, left)
	}
	if got := credTestView(t, s, owner, "default").ConnectedCredentials(); len(got) != 0 {
		t.Fatalf("connected = %v after the last account", got)
	}
	if _, _, err := s.DeleteCredentialAccount(t.Context(), owner, "default", credTestKind, accounts[1].ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("forget twice: %v", err)
	}
}

// TestCredentialDeleteKey: removing a credential removes every account of it
// and is not an error for one the profile does not hold.
func TestCredentialDeleteKey(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-delkey")
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyB, true)
	credTestSet(t, s, owner, "default", "openai-api-key", credTestKeyC, false)
	v, err := s.DeleteCredentialKey(t.Context(), owner, "default", credTestKind)
	if err != nil || len(v.Accounts[credTestKind]) != 0 || len(v.Accounts["openai-api-key"]) != 1 {
		t.Fatalf("delete: %v %+v", err, v.Accounts)
	}
	if _, err := s.DeleteCredentialKey(t.Context(), owner, "default", "claude-subscription"); err != nil {
		t.Fatalf("a sign-in that is not there: %v", err)
	}
}

// TestCredentialAccountLimit: a credential holds at most
// credprofiles.MaxAccountsPerCredential accounts.
func TestCredentialAccountLimit(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-limit")
	for i := range credprofiles.MaxAccountsPerCredential {
		if _, _, err := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, fmt.Sprintf("sk-planted-limit-%04d", i)); err != nil {
			t.Fatalf("add %d: %v", i, err)
		}
	}
	if _, _, err := s.AddCredentialAccount(t.Context(), owner, "default", credTestKind, "sk-planted-limit-over"); !errors.Is(err, db.ErrCredentialLimit) {
		t.Fatalf("over the limit: %v", err)
	}
	if _, err := s.SetCredentialKey(t.Context(), owner, "default", credTestKind, "sk-planted-limit-keep", true); !errors.Is(err, db.ErrCredentialLimit) {
		t.Fatalf("keepCurrent over the limit: %v", err)
	}
	// Replacing without keeping stays within it.
	if _, err := s.SetCredentialKey(t.Context(), owner, "default", credTestKind, "sk-planted-limit-swap", false); err != nil {
		t.Fatalf("replace at the limit: %v", err)
	}
}

// TestCredentialCustomAPIs: set, replace, delete, the rules of the name and of
// the URL; the names are listed and the values stay out of the view.
func TestCredentialCustomAPIs(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-custom")
	v, err := s.SetCustomAPI(t.Context(), owner, "default", "STRIPE_KEY", "sk_live_planted_1", "https://API.Example.com/v1")
	if err != nil || len(v.CustomAPIs) != 1 || v.CustomAPIs[0] != "STRIPE_KEY" {
		t.Fatalf("set: %v %+v", err, v.CustomAPIs)
	}
	if _, err := s.SetCustomAPI(t.Context(), owner, "default", "STRIPE_KEY", "sk_live_planted_2", credTestAPI); err != nil {
		t.Fatal(err)
	}
	secrets, err := s.CredentialSecrets(t.Context(), owner, v.ID)
	if err != nil || len(secrets.CustomAPIs) != 1 || secrets.CustomAPIs[0].Value.Reveal() != "sk_live_planted_2" ||
		secrets.CustomAPIs[0].BaseURL != credTestAPI {
		t.Fatalf("secrets: %v %+v", err, secrets.CustomAPIs)
	}
	if n := count(t, s, `SELECT count(*) FROM custom_apis WHERE owner_id = $1`, owner); n != 1 {
		t.Fatalf("rows = %d, replacing must not add one", n)
	}
	for _, name := range []string{"lower", "1BAD", "ANTHROPIC_X", "OPENAI_API_KEY", "AWS_REGION", "FOO_BASE_URL", strings.Repeat("A", 65), ""} {
		if _, err := s.SetCustomAPI(t.Context(), owner, "default", name, "sk_live_planted_3", credTestAPI); err == nil {
			t.Errorf("name %q accepted", name)
		}
	}
	for _, u := range []string{
		"http://api.example.com/v1", "https://api.example.com:8443/v1", "https://127.0.0.1/v1", "https://203.0.113.7/v1",
		"https://localhost/v1", "https://user:pw@api.example.com/", "https://api.example.com/v1#frag", "https://api.example.com/v1?q=1", "",
	} {
		if _, err := s.SetCustomAPI(t.Context(), owner, "default", "OTHER_KEY", "sk_live_planted_4", u); err == nil {
			t.Errorf("baseUrl %q accepted", u)
		}
	}
	if _, err := s.DeleteCustomAPI(t.Context(), owner, "default", "STRIPE_KEY"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteCustomAPI(t.Context(), owner, "default", "STRIPE_KEY"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
}

// TestCredentialCreateCopyFrom: a copy holds every API key account (the active
// mark kept) and every custom API, under new ids, and opens to the same values;
// changing the copy does not change the source.
func TestCredentialCreateCopyFrom(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-copy")
	src := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyB, true)
	credTestSet(t, s, owner, "default", "openai-api-key", credTestKeyC, false)
	if _, err := s.SetCustomAPI(t.Context(), owner, "default", "STRIPE_KEY", "sk_live_planted_1", credTestAPI); err != nil {
		t.Fatal(err)
	}
	cp, err := s.CreateCredentialProfile(t.Context(), owner, "work", "default")
	if err != nil {
		t.Fatal(err)
	}
	if cp.IsDefault || cp.Name != "work" || len(cp.Accounts[credTestKind]) != 2 || len(cp.Accounts["openai-api-key"]) != 1 ||
		len(cp.CustomAPIs) != 1 {
		t.Fatalf("copy = %+v", cp)
	}
	srcView := credTestView(t, s, owner, "default")
	for credential, accounts := range srcView.Accounts {
		for i, a := range accounts {
			b := cp.Accounts[credential][i]
			if a.ID == b.ID || a.Active != b.Active || a.Label != b.Label {
				t.Fatalf("%s account %d: %+v vs %+v", credential, i, a, b)
			}
		}
	}
	if got := credTestActive(t, s, owner, cp.ID, credTestKind); got != credTestKeyB {
		t.Fatal("the copy's active key differs")
	}
	secrets, err := s.CredentialSecrets(t.Context(), owner, cp.ID)
	if err != nil || len(secrets.CustomAPIs) != 1 || secrets.CustomAPIs[0].Value.Reveal() != "sk_live_planted_1" {
		t.Fatalf("copy's custom api: %v", err)
	}
	credTestSet(t, s, owner, cp.ID.String(), credTestKind, credTestKeyC, false)
	if got := credTestActive(t, s, owner, src.ID, credTestKind); got != credTestKeyB {
		t.Fatal("changing the copy changed the source")
	}
	if _, err := s.CreateCredentialProfile(t.Context(), owner, "x", "no-such-profile"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("copyFrom unknown: %v", err)
	}
	if _, err := s.CreateCredentialProfile(t.Context(), owner, "work", ""); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("name taken: %v", err)
	}
	if _, err := s.CreateCredentialProfile(t.Context(), owner, "bad name!", ""); !errors.Is(err, credprofiles.ErrProfileName) {
		t.Fatalf("bad name: %v", err)
	}
}

// TestCredentialProfilesAreOwnerScoped: another account's profile is unknown in
// every operation, by id and by name.
func TestCredentialProfilesAreOwnerScoped(t *testing.T) {
	s := dbtest.Open(t)
	a := credTestOwner(t, s, "cred-scope-a")
	b := credTestOwner(t, s, "cred-scope-b")
	va := credTestSet(t, s, a, "default", credTestKind, credTestKeyA, false)
	credTestView(t, s, b, "default") // b has a default of its own
	ref := va.ID.String()
	if _, err := s.CredentialProfileByRef(t.Context(), b, ref); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("read: %v", err)
	}
	if _, err := s.SetCredentialKey(t.Context(), b, ref, credTestKind, credTestKeyB, false); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("set: %v", err)
	}
	if err := s.DeleteCredentialProfile(t.Context(), b, ref); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete: %v", err)
	}
	if _, err := s.CreateCredentialProfile(t.Context(), b, "copy", ref); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("copyFrom: %v", err)
	}
	if _, err := s.CredentialSecrets(t.Context(), b, va.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("secrets: %v", err)
	}
	// The same name is two profiles.
	if got := credTestView(t, s, b, "default"); got.ID == va.ID {
		t.Fatal("two accounts share a profile")
	}
}

// TestCredentialUpdateProfile: a rename, the name taken, and the default moving
// to another profile, which leaves exactly one default also when two profiles
// ask at once.
func TestCredentialUpdateProfile(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-update")
	one, err := s.CreateCredentialProfile(t.Context(), owner, "one", "")
	if err != nil {
		t.Fatal(err)
	}
	two, err := s.CreateCredentialProfile(t.Context(), owner, "two", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateCredentialProfile(t.Context(), owner, "one", new("two"), false); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("rename onto a name in use: %v", err)
	}
	renamed, err := s.UpdateCredentialProfile(t.Context(), owner, one.ID.String(), new("uno"), false)
	if err != nil || renamed.Name != "uno" || renamed.IsDefault {
		t.Fatalf("rename: %v %+v", err, renamed)
	}
	var wg sync.WaitGroup
	for _, ref := range []string{"uno", "two", "uno", "two", "default", "two"} {
		wg.Go(func() {
			if _, err := s.UpdateCredentialProfile(t.Context(), owner, ref, nil, true); err != nil {
				t.Errorf("make %s the default: %v", ref, err)
			}
		})
	}
	wg.Wait()
	if n := count(t, s, `SELECT count(*) FROM credential_profiles WHERE owner_id = $1 AND is_default`, owner); n != 1 {
		t.Fatalf("defaults = %d, want exactly 1", n)
	}
	got, err := s.UpdateCredentialProfile(t.Context(), owner, two.ID.String(), nil, true)
	if err != nil || !got.IsDefault {
		t.Fatalf("make default: %v %+v", err, got)
	}
	// False is not a way to unset the default: nothing asks for it here.
	if def, err := s.DefaultCredentialProfile(t.Context(), owner); err != nil || def.ID != two.ID {
		t.Fatalf("default = %+v %v", def, err)
	}
	if _, err := s.UpdateCredentialProfile(t.Context(), owner, "nope", nil, true); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("unknown: %v", err)
	}
}

// credTestEnvironment returns the owner's base environment.
func credTestEnvironment(t *testing.T, s *db.Store, owner uuid.UUID) db.Environment {
	t.Helper()
	list, err := s.ListEnvironments(t.Context(), owner)
	if err != nil || len(list) == 0 {
		t.Fatalf("list environments: %v", err)
	}
	return list[0]
}

// credTestNameProfile points the environment at the profile (nil: the default).
func credTestNameProfile(ctx context.Context, s *db.Store, owner, env, profile uuid.UUID) error {
	_, err := s.EditEnvironment(ctx, owner, env, db.EnvironmentEdit{
		Config: func(c *environments.Config) error { c.CredentialProfileID = profile; return nil },
	})
	return err
}

// TestCredentialDeleteRules: the default profile and one that a live
// environment names are refused; after the environment names another profile,
// or is deleted, the delete goes through and takes the keys with it.
func TestCredentialDeleteRules(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-delete")
	if err := s.DeleteCredentialProfile(t.Context(), owner, "default"); !errors.Is(err, db.ErrProfileIsDefault) {
		t.Fatalf("delete the default: %v", err)
	}
	work, err := s.CreateCredentialProfile(t.Context(), owner, "work", "")
	if err != nil {
		t.Fatal(err)
	}
	credTestSet(t, s, owner, "work", credTestKind, credTestKeyA, false)
	if _, err := s.SetCustomAPI(t.Context(), owner, "work", "STRIPE_KEY", "sk_live_planted_1", credTestAPI); err != nil {
		t.Fatal(err)
	}
	base := credTestEnvironment(t, s, owner)
	if err := credTestNameProfile(t.Context(), s, owner, base.ID, work.ID); err != nil {
		t.Fatalf("name the profile: %v", err)
	}
	if err := s.DeleteCredentialProfile(t.Context(), owner, "work"); !errors.Is(err, db.ErrProfileInUse) {
		t.Fatalf("delete while named: %v", err)
	}
	// Only the latest version counts: pointing the environment elsewhere frees it.
	if err := credTestNameProfile(t.Context(), s, owner, base.ID, uuid.Nil()); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCredentialProfile(t.Context(), owner, work.ID.String()); err != nil {
		t.Fatalf("delete after the environment left: %v", err)
	}
	for _, table := range []string{"credential_accounts", "custom_apis"} {
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE owner_id = $1`, owner); n != 0 {
			t.Errorf("%s rows after the delete = %d, want 0", table, n)
		}
	}
	if err := s.DeleteCredentialProfile(t.Context(), owner, "work"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
	// A deleted environment does not hold a profile.
	p2, err := s.CreateCredentialProfile(t.Context(), owner, "p2", "")
	if err != nil {
		t.Fatal(err)
	}
	env2, err := s.CreateEnvironment(t.Context(), owner, "other")
	if err != nil {
		t.Fatal(err)
	}
	if err := credTestNameProfile(t.Context(), s, owner, env2.ID, p2.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCredentialProfile(t.Context(), owner, "p2"); !errors.Is(err, db.ErrProfileInUse) {
		t.Fatalf("delete while named by the second: %v", err)
	}
	if _, err := s.DeleteEnvironment(t.Context(), owner, env2.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCredentialProfile(t.Context(), owner, "p2"); err != nil {
		t.Fatalf("delete after the environment was deleted: %v", err)
	}
}

// TestCredentialEnvironmentNamesOnlyOwnProfiles: an edit that names a profile
// that is gone, or another account's, fails with ErrCredentialProfileGone and
// writes nothing; the version that names one reads back.
func TestCredentialEnvironmentNamesOnlyOwnProfiles(t *testing.T) {
	s := dbtest.Open(t)
	a := credTestOwner(t, s, "cred-env-a")
	b := credTestOwner(t, s, "cred-env-b")
	pa := credTestView(t, s, a, "default")
	pb := credTestView(t, s, b, "default")
	env := credTestEnvironment(t, s, a)
	before := env.LatestVersionNumber
	for name, id := range map[string]uuid.UUID{"missing": uuid.NewV7(), "foreign": pb.ID} {
		if err := credTestNameProfile(t.Context(), s, a, env.ID, id); !errors.Is(err, db.ErrCredentialProfileGone) {
			t.Errorf("%s: %v, want ErrCredentialProfileGone", name, err)
		}
	}
	if after := credTestEnvironment(t, s, a); after.LatestVersionNumber != before {
		t.Fatalf("a refused edit wrote a version: %d -> %d", before, after.LatestVersionNumber)
	}
	if err := credTestNameProfile(t.Context(), s, a, env.ID, pa.ID); err != nil {
		t.Fatal(err)
	}
	latest := credTestEnvironment(t, s, a)
	_, cfg, err := s.EnvironmentVersionConfig(t.Context(), a, latest.LatestVersionID)
	if err != nil || cfg.CredentialProfileID != pa.ID {
		t.Fatalf("version config: %v profile %v", err, cfg.CredentialProfileID)
	}
}

// credTestWaitBlocked waits until some session waits for a lock.
func credTestWaitBlocked(t *testing.T, s *db.Store) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if count(t, s, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'`) > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no session waits for a lock")
}

// TestCredentialDeleteRacesEnvironmentEditDeleteFirst: the delete holds the
// profile's row; an edit that names it waits, then finds it gone: no version is
// written and the environment names nothing.
func TestCredentialDeleteRacesEnvironmentEditDeleteFirst(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-race-del")
	work, err := s.CreateCredentialProfile(t.Context(), owner, "work", "")
	if err != nil {
		t.Fatal(err)
	}
	env := credTestEnvironment(t, s, owner)
	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // no-op after the commit
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM credential_profiles WHERE id = $1 FOR UPDATE`, work.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- credTestNameProfile(t.Context(), s, owner, env.ID, work.ID) }()
	credTestWaitBlocked(t, s)
	// The delete wins: the row is gone when the commit lets the edit go on.
	if _, err := tx.Exec(t.Context(), `DELETE FROM credential_profiles WHERE id = $1`, work.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, db.ErrCredentialProfileGone) {
		t.Fatalf("edit after the delete: %v, want ErrCredentialProfileGone", err)
	}
	if after := credTestEnvironment(t, s, owner); after.LatestVersionNumber != env.LatestVersionNumber {
		t.Fatalf("the refused edit wrote a version")
	}
}

// TestCredentialDeleteRacesEnvironmentEditEditFirst: an edit that names the
// profile holds its row FOR SHARE and writes the version; a delete that starts
// meanwhile waits, then finds the version and answers in use.
func TestCredentialDeleteRacesEnvironmentEditEditFirst(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-race-edit")
	work, err := s.CreateCredentialProfile(t.Context(), owner, "work", "")
	if err != nil {
		t.Fatal(err)
	}
	env := credTestEnvironment(t, s, owner)
	tx, err := s.Pool().Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // no-op after the commit
	// What insertVersionTx does: the row FOR SHARE, then the version.
	if _, err := tx.Exec(t.Context(), `SELECT 1 FROM credential_profiles WHERE id = $1 FOR SHARE`, work.ID); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.DeleteCredentialProfile(t.Context(), owner, "work") }()
	credTestWaitBlocked(t, s)
	sealed := `decode(repeat('00', 40), 'hex')`
	if _, err := tx.Exec(t.Context(), `
		INSERT INTO environment_versions (id, environment_id, owner_id, number,
			safe_for_third_parties, pass_github, pass_secrets, pass_sandbox_credentials, pass_agents_credentials,
			credential_profile_id, env_contents_sealed, secret_files_sealed, repositories_sealed,
			env_bytes, file_count, repo_count)
		VALUES ($1, $2, $3, $4, false, true, true, true, true, $5, `+sealed+`, `+sealed+`, `+sealed+`, 0, 0, 0)`,
		uuid.NewV7(), env.ID, owner, env.LatestVersionNumber+1, work.ID); err != nil {
		t.Fatalf("insert version: %v", err)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, db.ErrProfileInUse) {
		t.Fatalf("delete after the edit: %v, want ErrProfileInUse", err)
	}
	if n := count(t, s, `SELECT count(*) FROM credential_profiles WHERE id = $1`, work.ID); n != 1 {
		t.Fatal("the profile is gone although an environment names it")
	}
}

// TestCredentialDeleteVersusEditStress: edits and deletes at once never leave
// an environment that names a profile that does not exist.
func TestCredentialDeleteVersusEditStress(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-stress")
	env := credTestEnvironment(t, s, owner)
	for i := range 12 {
		name := fmt.Sprintf("p%d", i)
		p, err := s.CreateCredentialProfile(t.Context(), owner, name, "")
		if err != nil {
			t.Fatal(err)
		}
		var editErr, delErr error
		var wg sync.WaitGroup
		wg.Go(func() { editErr = credTestNameProfile(t.Context(), s, owner, env.ID, p.ID) })
		wg.Go(func() { delErr = s.DeleteCredentialProfile(t.Context(), owner, name) })
		wg.Wait()
		switch {
		case editErr == nil && errors.Is(delErr, db.ErrProfileInUse):
		case errors.Is(editErr, db.ErrCredentialProfileGone) && delErr == nil:
		case editErr == nil && delErr == nil:
			t.Fatalf("round %d: the edit and the delete both won", i)
		default:
			t.Fatalf("round %d: edit %v, delete %v", i, editErr, delErr)
		}
		if n := count(t, s, `
			SELECT count(*) FROM environment_versions v
			WHERE v.environment_id = $1 AND v.credential_profile_id IS NOT NULL
			  AND NOT EXISTS (SELECT 1 FROM credential_profiles p WHERE p.id = v.credential_profile_id)
			  AND v.number = (SELECT max(number) FROM environment_versions WHERE environment_id = v.environment_id)`, env.ID); n != 0 {
			t.Fatalf("round %d: the environment names a profile that is gone", i)
		}
		// Free the environment for the next round.
		if err := credTestNameProfile(t.Context(), s, owner, env.ID, uuid.Nil()); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCredentialAADBindsEveryValue: a sealed value moved to another account,
// another credential, another profile or another custom API does not open, and
// the error holds no value.
func TestCredentialAADBindsEveryValue(t *testing.T) {
	cases := []struct {
		name string
		// setup makes two rows and returns the SQL that moves the value of the
		// first onto the second, and the profile to read.
		move func(t *testing.T, s *db.Store, owner uuid.UUID) (sql string, profile uuid.UUID)
	}{
		{"account to account", func(t *testing.T, s *db.Store, owner uuid.UUID) (string, uuid.UUID) {
			v := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
			credTestSet(t, s, owner, "default", credTestKind, credTestKeyB, true)
			return `UPDATE credential_accounts SET value_sealed = (SELECT value_sealed FROM credential_accounts WHERE label = '…0001')
				WHERE label = '…0002'`, v.ID
		}},
		{"credential to credential", func(t *testing.T, s *db.Store, owner uuid.UUID) (string, uuid.UUID) {
			v := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
			return `UPDATE credential_accounts SET credential = 'openai-api-key'`, v.ID
		}},
		{"profile to profile", func(t *testing.T, s *db.Store, owner uuid.UUID) (string, uuid.UUID) {
			credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
			other, err := s.CreateCredentialProfile(t.Context(), owner, "other", "")
			if err != nil {
				t.Fatal(err)
			}
			return fmt.Sprintf(`UPDATE credential_accounts SET profile_id = '%s'`, other.ID), other.ID
		}},
		{"custom api to custom api", func(t *testing.T, s *db.Store, owner uuid.UUID) (string, uuid.UUID) {
			v, err := s.SetCustomAPI(t.Context(), owner, "default", "ONE_KEY", "sk_live_planted_1", credTestAPI)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.SetCustomAPI(t.Context(), owner, "default", "TWO_KEY", "sk_live_planted_2", credTestAPI); err != nil {
				t.Fatal(err)
			}
			return `UPDATE custom_apis SET value_sealed = (SELECT value_sealed FROM custom_apis WHERE name = 'ONE_KEY')
				WHERE name = 'TWO_KEY'`, v.ID
		}},
		{"custom api renamed", func(t *testing.T, s *db.Store, owner uuid.UUID) (string, uuid.UUID) {
			v, err := s.SetCustomAPI(t.Context(), owner, "default", "ONE_KEY", "sk_live_planted_1", credTestAPI)
			if err != nil {
				t.Fatal(err)
			}
			return `UPDATE custom_apis SET name = 'RENAMED_KEY'`, v.ID
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := dbtest.Open(t)
			owner := credTestOwner(t, s, "cred-aad-"+strings.ReplaceAll(tc.name, " ", "-"))
			sql, profile := tc.move(t, s, owner)
			if _, err := s.CredentialSecrets(t.Context(), owner, profile); err != nil {
				t.Fatalf("before the move: %v", err)
			}
			if _, err := s.Pool().Exec(t.Context(), sql); err != nil {
				t.Fatalf("move: %v", err)
			}
			_, err := s.CredentialSecrets(t.Context(), owner, profile)
			if err == nil {
				t.Fatal("a moved value opened")
			}
			for _, planted := range []string{credTestKeyA, credTestKeyB, "sk_live_planted"} {
				if strings.Contains(err.Error(), planted) {
					t.Fatalf("the error holds a value: %v", err)
				}
			}
		})
	}
}

// TestCredentialSecretsNeverPrint: a SecretValue prints a placeholder with
// every verb, in slog and in JSON, and the secrets struct holds nothing else
// that does.
func TestCredentialSecretsNeverPrint(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-print")
	v := credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	if _, err := s.SetCustomAPI(t.Context(), owner, "default", "STRIPE_KEY", "sk_live_planted_1", credTestAPI); err != nil {
		t.Fatal(err)
	}
	secrets, err := s.CredentialSecrets(t.Context(), owner, v.ID)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	logger.Info("secrets", "keys", secrets.Keys, "apis", secrets.CustomAPIs, "one", secrets.Keys[credTestKind])
	shown := fmt.Sprintf("%v|%+v|%#v|%s|%q", secrets, secrets, secrets, secrets.Keys, secrets.CustomAPIs)
	shown += logs.String()
	// The methods themselves, not only the verbs: fmt prefers Format over
	// String and GoString, so a mutation of those two would not show above.
	key := secrets.Keys[credTestKind]
	shown += key.String() + key.GoString()
	for _, planted := range []string{credTestKeyA, "sk_live_planted_1"} {
		if strings.Contains(shown, planted) {
			t.Fatalf("a printed form holds %q", planted[:8])
		}
	}
	if _, err := json.Marshal(secrets.Keys[credTestKind]); err == nil {
		t.Fatal("a secret value marshaled to JSON")
	}
	// The views and the rows hold only labels.
	if got := fmt.Sprintf("%+v", credTestView(t, s, owner, "default")); strings.Contains(got, credTestKeyA) {
		t.Fatal("a view holds the key")
	}
	if n := count(t, s, `SELECT count(*) FROM credential_accounts WHERE position($1::bytea in value_sealed) > 0`, []byte(credTestKeyA)); n != 0 {
		t.Fatal("a key is stored in clear")
	}
}

// TestCredentialProfileOwnersEverywhere: every row of these tables has the
// owner of its profile.
func TestCredentialProfileOwnersEverywhere(t *testing.T) {
	s := dbtest.Open(t)
	owner := credTestOwner(t, s, "cred-owner")
	credTestSet(t, s, owner, "default", credTestKind, credTestKeyA, false)
	if _, err := s.SetCustomAPI(t.Context(), owner, "default", "STRIPE_KEY", "sk_live_planted_1", credTestAPI); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"credential_profiles", "credential_accounts", "custom_apis"} {
		if n := count(t, s, `SELECT count(*) FROM `+table+` WHERE owner_id IS NULL OR owner_id <> $1`, owner); n != 0 {
			t.Errorf("%s: %d rows of another or no owner", table, n)
		}
		if n := count(t, s, `SELECT count(*) FROM `+table); n == 0 {
			t.Errorf("%s: no rows", table)
		}
	}
}
