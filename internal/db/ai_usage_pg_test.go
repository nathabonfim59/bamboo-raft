package db_test

// Usage of the AI credentials proxy (ai_usage.go): the upserts, the reads, the
// proxy switch and the block of a sandbox. They need BBRAFT_TEST_DATABASE_URL
// and skip without it. Every helper carries the aiUse prefix.

import (
	"errors"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// aiUseKey is a row key of a sandbox for one day.
func aiUseKey(day time.Time, sbx string, own, profile uuid.UUID, credential, model string) db.AIUsageKey {
	return db.AIUsageKey{Day: day, SandboxID: sbx, Owner: own, WalletOwner: own, Profile: profile, Credential: credential, Model: model}
}

func aiUseAdd(t *testing.T, s *db.Store, adds ...db.AIUsageAdd) {
	t.Helper()
	if err := s.AddAIUsage(t.Context(), adds); err != nil {
		t.Fatalf("add ai usage: %v", err)
	}
}

func aiUseRead(t *testing.T, s *db.Store, r db.AIUsageRead) []db.AIUsageSandbox {
	t.Helper()
	out, err := s.ReadAIUsage(t.Context(), r)
	if err != nil {
		t.Fatalf("read ai usage: %v", err)
	}
	return out
}

var aiUseDay = time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)

func TestAIUsageAddsUp(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	profile := uuid.NewV7()
	key := aiUseKey(aiUseDay, sbx.ID, own, profile, "anthropic-api-key", "claude-x")

	aiUseAdd(t, s, db.AIUsageAdd{AIUsageKey: key, AIUsageCounters: db.AIUsageCounters{Requests: 2, Errors: 1, InputTokens: 10, OutputTokens: 20, CacheReadTokens: 30, CacheWriteTokens: 40}})
	// The same key in a second write, and twice in one write, adds up.
	aiUseAdd(t, s,
		db.AIUsageAdd{AIUsageKey: key, AIUsageCounters: db.AIUsageCounters{Requests: 1, InputTokens: 5}},
		db.AIUsageAdd{AIUsageKey: key, AIUsageCounters: db.AIUsageCounters{Requests: 1, OutputTokens: 7}},
	)
	got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: own})
	if len(got) != 1 || len(got[0].Lines) != 1 || got[0].SandboxID != sbx.ID {
		t.Fatalf("read: %+v", got)
	}
	want := db.AIUsageCounters{Requests: 4, Errors: 1, InputTokens: 15, OutputTokens: 27, CacheReadTokens: 30, CacheWriteTokens: 40}
	if c := got[0].Lines[0].AIUsageCounters; c != want {
		t.Fatalf("counters = %+v, want %+v", c, want)
	}

	// Another model, another credential and another day are other rows.
	aiUseAdd(t, s,
		db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay, sbx.ID, own, profile, "anthropic-api-key", "claude-y"), AIUsageCounters: db.AIUsageCounters{Requests: 1}},
		db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay, sbx.ID, own, profile, "custom:ACME", ""), AIUsageCounters: db.AIUsageCounters{Requests: 1}},
		db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay.AddDate(0, 0, -1), sbx.ID, own, profile, "anthropic-api-key", "claude-x"), AIUsageCounters: db.AIUsageCounters{Requests: 1}},
	)
	got = aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay.AddDate(0, 0, -1), Wallet: own})
	if len(got) != 1 || len(got[0].Lines) != 4 {
		t.Fatalf("lines: %+v", got)
	}
	if first := got[0].Lines[0]; !first.Day.Equal(aiUseDay.AddDate(0, 0, -1)) {
		t.Fatalf("lines are not ordered by day: first %v", first.Day)
	}
	// The window starts at its first day.
	got = aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: own})
	if len(got[0].Lines) != 3 {
		t.Fatalf("since: %d lines, want 3", len(got[0].Lines))
	}
	// Nothing in the window is no entry at all.
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay.AddDate(0, 0, 1), Wallet: own}); len(got) != 0 {
		t.Fatalf("an empty window: %+v", got)
	}

	// A negative count is a bug of the caller and writes nothing.
	if err := s.AddAIUsage(t.Context(), []db.AIUsageAdd{{AIUsageKey: key, AIUsageCounters: db.AIUsageCounters{Requests: -1}}}); err == nil {
		t.Fatal("a negative count was accepted")
	}
	if err := s.AddAIUsage(t.Context(), []db.AIUsageAdd{{AIUsageKey: aiUseKey(aiUseDay, "", own, profile, "x", ""), AIUsageCounters: db.AIUsageCounters{Requests: 1}}}); err == nil {
		t.Fatal("a row without a sandbox was accepted")
	}
}

func TestAIUsageDayIsUTC(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	profile := uuid.NewV7()
	// 20:00 on the 17th in UTC-8 is 04:00 on the 18th UTC; 23:30 on the 18th in
	// UTC+9 is 14:30 on the 18th UTC.
	west := time.FixedZone("west", -8*3600)
	east := time.FixedZone("east", 9*3600)
	for _, at := range []time.Time{time.Date(2026, 12, 17, 20, 0, 0, 0, west), time.Date(2026, 12, 18, 23, 30, 0, 0, east)} {
		aiUseAdd(t, s, db.AIUsageAdd{AIUsageKey: aiUseKey(at, sbx.ID, own, profile, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 1}})
	}
	got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: own})
	if len(got) != 1 || len(got[0].Lines) != 1 || got[0].Lines[0].Requests != 2 || !got[0].Lines[0].Day.Equal(aiUseDay) {
		t.Fatalf("both belong to the UTC day of the 18th: %+v", got)
	}
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay.AddDate(0, 0, 1), Wallet: own}); len(got) != 0 {
		t.Fatalf("nothing is on the 19th: %+v", got)
	}
	if d := db.UTCDay(time.Date(2026, 12, 17, 20, 0, 0, 0, west)); !d.Equal(aiUseDay) || d.Location() != time.UTC {
		t.Fatalf("UTCDay = %v", d)
	}
}

func TestAIUsageTenantScoping(t *testing.T) {
	s, a := genStore(t)
	b := owner(t, s)
	sa := genSandbox(t, s, a, db.StateReady)
	pa, err := s.CreateCredentialProfile(t.Context(), a, "work", "")
	if err != nil {
		t.Fatal(err)
	}
	aiUseAdd(t, s, db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay, sa.ID, a, pa.ID, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 3}})

	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: b}); len(got) != 0 {
		t.Fatalf("another account's wallet read: %+v", got)
	}
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: b, Sandbox: sa.ID}); len(got) != 0 {
		t.Fatalf("another account's sandbox read: %+v", got)
	}
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: b, Profile: pa.ID}); len(got) != 0 {
		t.Fatalf("another account's profile read: %+v", got)
	}
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: a, Profile: pa.ID}); len(got) != 1 || got[0].Lines[0].Requests != 3 {
		t.Fatalf("the profile's manager read: %+v", got)
	}
	if got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: a, Sandbox: sa.ID}); len(got) != 1 {
		t.Fatalf("own sandbox read: %+v", got)
	}
	if _, err := s.ReadAIUsage(t.Context(), db.AIUsageRead{Since: aiUseDay}); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("a read without an account: %v", err)
	}
}

func TestAIUsageDeletedSandboxStays(t *testing.T) {
	s, own := genStore(t)
	live := genSandbox(t, s, own, db.StateReady)
	gone1 := genSandbox(t, s, own, db.StateReady)
	gone2 := genSandbox(t, s, own, db.StateReady)
	profile := uuid.NewV7()
	for _, id := range []string{live.ID, gone1.ID, gone2.ID} {
		aiUseAdd(t, s, db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay, id, own, profile, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 2}})
	}
	genExec(t, s, `UPDATE sandboxes SET deleted_at = now() WHERE id = ANY ($1)`, []string{gone1.ID, gone2.ID})
	genExec(t, s, `UPDATE sandboxes SET ai_blocked = true WHERE id = $1`, live.ID)

	got := aiUseRead(t, s, db.AIUsageRead{Since: aiUseDay, Wallet: own})
	if len(got) != 2 {
		t.Fatalf("%d entries, want the live sandbox and one for the deleted: %+v", len(got), got)
	}
	var liveEntry, goneEntry *db.AIUsageSandbox
	for i := range got {
		if got[i].Deleted {
			goneEntry = &got[i]
		} else {
			liveEntry = &got[i]
		}
	}
	if liveEntry == nil || goneEntry == nil {
		t.Fatalf("entries: %+v", got)
	}
	if liveEntry.SandboxID != live.ID || !liveEntry.Blocked || liveEntry.Name != live.Name {
		t.Fatalf("live entry: %+v", liveEntry)
	}
	if goneEntry.SandboxID != "" || goneEntry.Name != "" || len(goneEntry.Lines) != 1 || goneEntry.Lines[0].Requests != 4 {
		t.Fatalf("the deleted sandboxes are one entry without an id, summed: %+v", goneEntry)
	}
}

func TestAIUsageRetentionSweep(t *testing.T) {
	s, own := genStore(t)
	sbx := genSandbox(t, s, own, db.StateReady)
	profile := uuid.NewV7()
	old := aiUseDay.AddDate(0, 0, -400)
	aiUseAdd(t, s,
		db.AIUsageAdd{AIUsageKey: aiUseKey(old, sbx.ID, own, profile, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 1}},
		db.AIUsageAdd{AIUsageKey: aiUseKey(aiUseDay, sbx.ID, own, profile, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 1}},
	)
	n, err := s.DeleteAIUsageBefore(t.Context(), aiUseDay.AddDate(0, 0, -db.AIUsageMaxDays))
	if err != nil || n != 1 {
		t.Fatalf("sweep: %d rows, %v; want 1", n, err)
	}
	got := aiUseRead(t, s, db.AIUsageRead{Since: old, Wallet: own})
	if len(got) != 1 || len(got[0].Lines) != 1 || !got[0].Lines[0].Day.Equal(aiUseDay) {
		t.Fatalf("after the sweep: %+v", got)
	}
}

func TestAIProxySettingSwitch(t *testing.T) {
	s, own := genStore(t)
	if v, err := s.AIProxySetting(t.Context(), own); err != nil || v.Enabled || v.EnabledAt != nil {
		t.Fatalf("a new account: %+v, %v", v, err)
	}
	on, err := s.SetAIProxyEnabled(t.Context(), own, true)
	if err != nil || !on.Enabled || on.EnabledAt == nil {
		t.Fatalf("on: %+v, %v", on, err)
	}
	again, err := s.SetAIProxyEnabled(t.Context(), own, true)
	if err != nil || again.EnabledAt == nil || !again.EnabledAt.Equal(*on.EnabledAt) {
		t.Fatalf("on again keeps the time: %+v, %v", again, err)
	}
	off, err := s.SetAIProxyEnabled(t.Context(), own, false)
	if err != nil || off.Enabled || off.EnabledAt != nil {
		t.Fatalf("off: %+v, %v", off, err)
	}
	if got, _ := s.AIProxySetting(t.Context(), own); got.Enabled {
		t.Fatal("off was not stored")
	}
	if _, err := s.SetAIProxyEnabled(t.Context(), uuid.Nil(), true); !errors.Is(err, db.ErrNoOwner) {
		t.Fatalf("no account: %v", err)
	}
	// Another account's switch is its own.
	other := owner(t, s)
	if v, _ := s.AIProxySetting(t.Context(), other); v.Enabled {
		t.Fatal("a switch leaked to another account")
	}
	if s.AIProxyMode() || s.AIProxyGuestURL() != "" {
		t.Fatal("proxy mode is on without a key")
	}
	s.SetAIProxy(aiPhGuest, aiPhKey(1))
	if !s.AIProxyMode() || s.AIProxyGuestURL() != aiPhGuest {
		t.Fatal("proxy mode is off with a url and a key")
	}
}

func TestSandboxAIAccess(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	other := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-aiuse-00001")
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	ph := plan.Env["OPENAI_API_KEY"]
	aiPhValid(t, f.s, sbx, ph, "openai-api-key")

	st, err := f.s.SandboxAIState(t.Context(), own, sbx.ID)
	if err != nil || st.Blocked || !st.Proxied || st.Profile != uuid.Nil() {
		t.Fatalf("state: %+v, %v", st, err)
	}

	// Another account's sandbox is not found, and nothing changes.
	if err := f.s.SetSandboxAIBlocked(t.Context(), other, sbx.ID, true); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a foreign sandbox: %v", err)
	}
	if _, err := f.s.SandboxAIState(t.Context(), other, sbx.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a foreign sandbox's state: %v", err)
	}
	aiPhValid(t, f.s, sbx, ph, "openai-api-key")
	if err := f.s.SetSandboxAIBlocked(t.Context(), own, "bx_nonexist0", true); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("an unknown sandbox: %v", err)
	}

	// Blocked: the proxy's lookup answers it, with the grant.
	if err := f.s.SetSandboxAIBlocked(t.Context(), own, sbx.ID, true); err != nil {
		t.Fatal(err)
	}
	g, err := f.s.AIPlaceholder(t.Context(), ph)
	if !errors.Is(err, db.ErrAIBlocked) || g.SandboxID != sbx.ID {
		t.Fatalf("blocked lookup: %v %s", err, g.SandboxID)
	}
	if st, _ := f.s.SandboxAIState(t.Context(), own, sbx.ID); !st.Blocked {
		t.Fatal("state does not say blocked")
	}
	// Twice is the same; unblocked, the placeholder works again.
	if err := f.s.SetSandboxAIBlocked(t.Context(), own, sbx.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := f.s.SetSandboxAIBlocked(t.Context(), own, sbx.ID, false); err != nil {
		t.Fatal(err)
	}
	aiPhValid(t, f.s, sbx, ph, "openai-api-key")

	// A deleted sandbox cannot be blocked.
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now() WHERE id = $1`, sbx.ID)
	if err := f.s.SetSandboxAIBlocked(t.Context(), own, sbx.ID, true); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a deleted sandbox: %v", err)
	}
}
