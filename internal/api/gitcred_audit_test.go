package api

// The audit records of the git credential routes: a record (audit=true) when a
// credential is saved, replaced or deleted, with the account, the credential id,
// the host and what happened; never the token, the user name or an error's text;
// none for a change that failed.

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"strings"
	"testing"

	"uuid"
)

// gcAuditUser is a planted user name: no log line may show it.
const gcAuditUser = "planted-user-name-7731"

// gcAuditLines returns the audit records of the logs.
func gcAuditLines(t *testing.T, logs *gcLogs) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(strings.NewReader(logs.String()))
	for sc.Scan() {
		var rec map[string]any
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			t.Fatalf("a log line is not JSON: %v", err)
		}
		if rec["audit"] == true {
			out = append(out, rec)
		}
	}
	return out
}

func TestGitCredentialChangesAreAudited(t *testing.T) {
	h := newGCHarness(t)
	body := func(host, token string) string {
		return `{"host":"` + host + `","username":"` + gcAuditUser + `","token":"` + token + `"}`
	}
	var saved struct {
		GitCredential GitCredentialEntry `json:"gitCredential"`
	}
	rec := h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, body("GitHub.com:443", gcTestToken), coreTestOwner)
	if rec.Code != 200 {
		t.Fatalf("save: %d %s", rec.Code, rec.Body)
	}
	json.Unmarshal(rec.Body.Bytes(), &saved)
	id := saved.GitCredential.ID
	if rec := h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, body("github.com", gcTestToken+"-2"), coreTestOwner); rec.Code != 200 {
		t.Fatalf("replace: %d %s", rec.Code, rec.Body)
	}
	if rec := h.do(t, "bbraftDeleteGitCredential", "DELETE", PathGitCredentials+"/"+id, "", coreTestOwner); rec.Code != 200 {
		t.Fatalf("delete: %d %s", rec.Code, rec.Body)
	}
	lines := gcAuditLines(t, h.logs)
	if len(lines) != 3 {
		t.Fatalf("%d audit records, want 3: %s", len(lines), h.logs.String())
	}
	for i, want := range []string{"git_credential.save", "git_credential.replace", "git_credential.delete"} {
		l := lines[i]
		if l["change"] != want || l["owner"] != coreTestOwner.String() || l["credential"] != id || l["host"] != "github.com" {
			t.Fatalf("record %d = %v, want %s of credential %s on github.com", i, l, want, id)
		}
	}
	noToken(t, "the logs", h.logs.String())
	if strings.Contains(h.logs.String(), gcAuditUser) || strings.Contains(h.logs.String(), gcTestToken+"-2") {
		t.Fatalf("the logs show the user name or a token: %s", h.logs.String())
	}
}

func TestGitCredentialFailedChangesAreNotAudited(t *testing.T) {
	h := newGCHarness(t)
	other := uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")
	h.do(t, "bbraftPutGitCredential", "POST", PathGitCredentials, `{"host":"github.com","token":"first-token"}`, other)
	foreign := h.store.creds[other]["github.com"].ID.String()
	h.logs.mu.Lock()
	h.logs.buf.Reset()
	h.logs.mu.Unlock()

	for _, tc := range []struct{ name, method, path, body string }{
		{"a bad host", "POST", PathGitCredentials, `{"host":"bad host","token":"` + gcTestToken + `"}`},
		{"a bad token", "POST", PathGitCredentials, `{"host":"github.com","token":"a b"}`},
		{"a bad user name", "POST", PathGitCredentials, `{"host":"github.com","username":"a\nb","token":"` + gcTestToken + `"}`},
		{"a body that is not an object", "POST", PathGitCredentials, `[1]`},
		{"an id that is not a credential", "DELETE", PathGitCredentials + "/" + uuid.NewV7().String(), ""},
		{"an id of another account", "DELETE", PathGitCredentials + "/" + foreign, ""},
		{"an id that is not an id", "DELETE", PathGitCredentials + "/nope", ""},
	} {
		if rec := h.do(t, "", tc.method, tc.path, tc.body, coreTestOwner); rec.Code < 400 {
			t.Fatalf("%s: %d", tc.name, rec.Code)
		}
	}
	// A store that fails: the save and the delete answer 500 and leave no record.
	h.store.err = context.DeadlineExceeded
	if rec := h.do(t, "", "POST", PathGitCredentials, `{"host":"github.com","token":"`+gcTestToken+`"}`, coreTestOwner); rec.Code != 500 {
		t.Fatalf("a failing store: %d", rec.Code)
	}
	if rec := h.do(t, "", "DELETE", PathGitCredentials+"/"+foreign, "", other); rec.Code != 500 {
		t.Fatalf("a failing store, delete: %d", rec.Code)
	}
	if lines := gcAuditLines(t, h.logs); len(lines) != 0 {
		t.Fatalf("%d audit records for changes that failed: %v", len(lines), lines)
	}
	noToken(t, "the logs", h.logs.String())
	// The credential of the other account is still there.
	h.store.err = nil
	if _, _, err := h.store.ForHost(other, "github.com"); err != nil {
		t.Fatalf("the credential of the other account: %v", err)
	}
}
