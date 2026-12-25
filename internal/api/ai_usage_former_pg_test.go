package api_test

// What GET /ai-usage says to a payer of an organization's sandbox after they
// leave the organization: their own usage, and of the sandbox its id and
// nothing else. It skips without BBRAFT_TEST_DATABASE_URL. Helpers carry the
// m3API prefix.

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// m3APIUsageEntries writes each sandbox of an answer as
// id|name|blocked|requests, with "-" for null, sorted.
func m3APIUsageEntries(got aiUseAPIUsage) []string {
	orDash := func(s *string) string {
		if s == nil {
			return "-"
		}
		return *s
	}
	out := make([]string, len(got.Sandboxes))
	for i, s := range got.Sandboxes {
		out[i] = fmt.Sprintf("%s|%s|%t|%d", orDash(s.SandboxID), orDash(s.Name), s.Blocked, s.Totals.Requests)
	}
	slices.Sort(out)
	return out
}

// TestAccountAIUsageAfterLeaving: the payer reads the sandbox's name and whether
// it is blocked while they are in its organization. After they leave they read
// their lines with its id, a null name and blocked false, the same whether it
// was renamed or deleted since. Joining again reads as a member again.
func TestAccountAIUsageAfterLeaving(t *testing.T) {
	f := aiUseAPIOrgNew(t)
	h := f.h
	pool := h.store.Pool()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(t.Context(), sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	var org uuid.UUID
	if err := pool.QueryRow(t.Context(), `SELECT owner_id FROM sandboxes WHERE id = $1`, f.sandbox).Scan(&org); err != nil {
		t.Fatal(err)
	}
	payer, owner := uuid.MustParse(f.creator), uuid.MustParse(f.owner)
	exec(`UPDATE sandboxes SET name = 'm3-org-secret', ai_blocked = true WHERE id = $1`, f.sandbox)

	// A deleted sandbox of the payer's own, which stays in the null entry
	// throughout.
	own := aiUseAPISandbox(t, h, f.creator, "m3-own-gone")
	aiUseAPIAdd(t, h, f.creator, own, uuid.NewV7(), aiUseAPINow, "openai-api-key", "gpt-x", db.AIUsageCounters{Requests: 4})
	exec(`UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, own)

	// The creator paid for 10 requests of the organization's sandbox.
	const ownGone = "-|-|false|4"
	named := func(name string) []string { return []string{ownGone, f.sandbox + "|" + name + "|true|10"} }
	former := []string{ownGone, f.sandbox + "|-|false|10"}

	var lines []string
	read := func(stage string, want []string, unread ...string) {
		t.Helper()
		body := h.do(f.creator, "getAiUsage", http.MethodGet, "/api/v1/ai-usage", "", http.StatusOK).Body.Bytes()
		got := aiUseAPIDecode[aiUseAPIUsage](t, body)
		slices.Sort(want)
		if entries := m3APIUsageEntries(got); !slices.Equal(entries, want) {
			t.Errorf("%s: the payer reads %q, want %q", stage, entries, want)
		}
		for _, secret := range unread {
			if strings.Contains(string(body), secret) {
				t.Errorf("%s: the payer reads %q: %s", stage, secret, body)
			}
		}
		// Their own usage does not change with any of it.
		if now := aiUseAPILines(got.Usage); lines == nil {
			lines = now
		} else if !slices.Equal(now, lines) || got.Totals.Requests != 14 {
			t.Errorf("%s: the payer's lines = %q (%d requests), want %q (14)", stage, now, got.Totals.Requests, lines)
		}
	}
	// The read by profile names sandboxes too.
	readProfile := func(stage, want string) {
		t.Helper()
		body := h.do(f.creator, "getAiUsage", http.MethodGet, "/api/v1/ai-usage?profile=named", "", http.StatusOK).Body.Bytes()
		if entries := m3APIUsageEntries(aiUseAPIDecode[aiUseAPIUsage](t, body)); !slices.Equal(entries, []string{want}) {
			t.Errorf("%s: the profile's usage reads %q, want %q", stage, entries, want)
		}
	}
	leave := func() {
		t.Helper()
		if err := h.store.RemoveMember(t.Context(), owner, org, payer); err != nil {
			t.Fatal(err)
		}
	}
	rejoin := func() {
		t.Helper()
		if err := h.store.AddMember(t.Context(), org, payer, db.OrgMember); err != nil {
			t.Fatal(err)
		}
	}

	read("a member", named("m3-org-secret"))
	readProfile("a member", f.sandbox+"|m3-org-secret|true|10")

	leave()
	exec(`UPDATE sandboxes SET name = 'm3-org-renamed' WHERE id = $1`, f.sandbox)
	read("after leaving", former, "m3-org-secret", "m3-org-renamed", org.String())
	readProfile("after leaving", f.sandbox+"|-|false|10")

	rejoin()
	read("after joining again", named("m3-org-renamed"))

	leave()
	exec(`UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, f.sandbox)
	read("deleted after they left", former, "m3-org-renamed", org.String())
	readProfile("deleted after they left", f.sandbox+"|-|false|10")

	// A member sees a deleted sandbox only in the null entry.
	rejoin()
	read("a member again, deleted", []string{"-|-|false|14"})

	// One deleted while they were a member reads the same once they left.
	leave()
	read("left after the delete", former, "m3-org-renamed", org.String())
}
