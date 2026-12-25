package api_test

// Machine time past the retention of usage periods: after the prune, a window
// that reaches back is measured from the stored cutoff and says so. They need
// BBRAFT_TEST_DATABASE_URL and skip without it.

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// m3KeepCutoff is where a prune of the default 365 days reaches at m3APINow.
var m3KeepCutoff = m3APINow.Add(-365 * 24 * time.Hour)

func TestSandboxUsageOlderThanRetention(t *testing.T) {
	f := m3APIWalletNew(t, 100)
	id := m3APISandbox(t, f.h, f.owner, "aged", "default")
	m3APIExec(t, f.h, `UPDATE sandboxes SET created_at = $2 WHERE id = $1`, id, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	// One stretch long over, one across the cutoff and one of this month.
	m3APIPeriod(t, f.h, id, time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC), 500*time.Second)
	m3APIPeriod(t, f.h, id, m3KeepCutoff.Add(-100*time.Second), 300*time.Second)
	m3APIPeriod(t, f.h, id, m3APIMonth.Add(24*time.Hour), 40*time.Second)

	read := func(query string) string {
		t.Helper()
		r := aiUseAPIDecode[api.SandboxUsageResponse](t, f.h.do(f.owner, "usage", http.MethodGet,
			"/api/v1/sandboxes/"+id+"/usage"+query, "", http.StatusOK).Body.Bytes())
		return fmt.Sprintf("%s..%s %ds $%v", r.Since.Format(time.RFC3339), r.Until.Format(time.RFC3339), r.Seconds, r.Dollars)
	}
	// Nothing is deleted yet, so nothing is raised.
	if got, want := read(""), "2025-01-01T00:00:00Z..2026-12-23T12:00:00Z 840s $8.4"; got != want {
		t.Fatalf("before the prune: %s, want %s", got, want)
	}
	if n, err := f.h.store.PruneUsagePeriods(t.Context(), m3KeepCutoff, 0); err != nil || n != 1 {
		t.Fatalf("PruneUsagePeriods = %d, %v, want 1", n, err)
	}
	for _, tc := range []struct{ name, query, want string }{
		{"since the creation", "", "2025-12-23T12:00:00Z..2026-12-23T12:00:00Z 240s $2.4"},
		{"an older since", "?since=2025-03-01", "2025-12-23T12:00:00Z..2026-12-23T12:00:00Z 240s $2.4"},
		{"a newer since", "?since=2026-12-01", "2026-12-01T00:00:00Z..2026-12-23T12:00:00Z 40s $0.4"},
		{"wholly before the cutoff", "?since=2025-01-15&until=2025-06-01", "2025-06-01T00:00:00Z..2025-06-01T00:00:00Z 0s $0"},
		{"until before the cutoff", "?until=2025-06-01", "2025-06-01T00:00:00Z..2025-06-01T00:00:00Z 0s $0"},
	} {
		if got := read(tc.query); got != tc.want {
			t.Errorf("%s: usage = %s, want %s", tc.name, got, tc.want)
		}
	}
	// The order of since and until is judged on what was asked.
	f.h.refuse(f.owner, "usage", http.MethodGet, "/api/v1/sandboxes/"+id+"/usage?since=2025-06-01&until=2025-01-15", "",
		http.StatusBadRequest, "invalid_query")
}

func TestOrgUsageOlderThanRetention(t *testing.T) {
	f := m3OrgNew(t)
	f.period(f.org, f.mia, "default", m3KeepCutoff.Add(-100*time.Second), 300*time.Second, false)
	f.period(f.org, f.mia, "default", time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC), 500*time.Second, false)
	if n, err := f.store.PruneUsagePeriods(t.Context(), m3KeepCutoff, 0); err != nil || n != 1 {
		t.Fatalf("PruneUsagePeriods = %d, %v, want 1", n, err)
	}
	read := func(query string) string {
		t.Helper()
		got, entries, _ := f.read(f.mia, query)
		return fmt.Sprintf("%s..%s %v", got.Since.Format(time.RFC3339), got.Until.Format(time.RFC3339), entries)
	}
	for _, tc := range []struct{ name, query, want string }{
		// 570 s from the fixture (100 and 70 of a default sandbox, 200 of a large
		// one twice over) and the 200 s after the cutoff of the stretch across it.
		{"an older since", "?since=2025-01-01", "2025-12-23T12:00:00Z..2026-12-23T12:00:00Z [mia 770 7.7]"},
		{"an older since again", "?since=2025-01-01&until=2025-12-23T12:01:00Z", "2025-12-23T12:00:00Z..2025-12-23T12:01:00Z [mia 60 0.6]"},
		{"wholly before the cutoff", "?since=2025-01-01&until=2025-06-01", "2025-06-01T00:00:00Z..2025-06-01T00:00:00Z [mia 0 0]"},
	} {
		if got := read(tc.query); got != tc.want {
			t.Errorf("%s: usage = %s, want %s", tc.name, got, tc.want)
		}
	}
}
