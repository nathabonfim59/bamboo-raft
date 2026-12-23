package guestcalls

import (
	"net/http"
	"testing"
)

// gcStamped and gcForeign are well-formed sandbox ids.
const (
	gcStamped = "bx_stmpd234"
	gcForeign = "bx_frgn5678"
)

// TestMatchAllowlist covers every allowlisted route with "self" and the
// stamped id, foreign ids, routes the api has but the allowlist lacks,
// wrong methods, port shapes and a bad stamped id.
func TestMatchAllowlist(t *testing.T) {
	tests := []struct {
		name    string
		stamped string
		method  string
		path    string
		status  int
		pattern string
		want    string // rewritten path when allowed
		allow   string // Allow on 405
	}{
		{"host self", gcStamped, "POST", "/api/v1/sandboxes/self/host", 0, "POST /api/v1/sandboxes/{S}/host", "/api/v1/sandboxes/" + gcStamped + "/host", ""},
		{"host stamped", gcStamped, "POST", "/api/v1/sandboxes/" + gcStamped + "/host", 0, "POST /api/v1/sandboxes/{S}/host", "/api/v1/sandboxes/" + gcStamped + "/host", ""},
		{"get self", gcStamped, "GET", "/api/v1/sandboxes/self", 0, "GET /api/v1/sandboxes/{S}", "/api/v1/sandboxes/" + gcStamped, ""},
		{"get stamped", gcStamped, "GET", "/api/v1/sandboxes/" + gcStamped, 0, "GET /api/v1/sandboxes/{S}", "/api/v1/sandboxes/" + gcStamped, ""},
		{"hosts self", gcStamped, "GET", "/api/bbraft/sandboxes/self/hosts", 0, "GET /api/bbraft/sandboxes/{S}/hosts", "/api/bbraft/sandboxes/" + gcStamped + "/hosts", ""},
		{"hosts stamped", gcStamped, "GET", "/api/bbraft/sandboxes/" + gcStamped + "/hosts", 0, "GET /api/bbraft/sandboxes/{S}/hosts", "/api/bbraft/sandboxes/" + gcStamped + "/hosts", ""},
		{"unhost self", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/8080", 0, "DELETE /api/bbraft/sandboxes/{S}/hosts/{port}", "/api/bbraft/sandboxes/" + gcStamped + "/hosts/8080", ""},
		{"unhost stamped 1 digit", gcStamped, "DELETE", "/api/bbraft/sandboxes/" + gcStamped + "/hosts/1", 0, "DELETE /api/bbraft/sandboxes/{S}/hosts/{port}", "/api/bbraft/sandboxes/" + gcStamped + "/hosts/1", ""},
		{"git credential self", gcStamped, "POST", "/api/bbraft/sandboxes/self/git-credential", 0, "POST /api/bbraft/sandboxes/{S}/git-credential", "/api/bbraft/sandboxes/" + gcStamped + "/git-credential", ""},
		{"git credential stamped", gcStamped, "POST", "/api/bbraft/sandboxes/" + gcStamped + "/git-credential", 0, "POST /api/bbraft/sandboxes/{S}/git-credential", "/api/bbraft/sandboxes/" + gcStamped + "/git-credential", ""},
		{"git credential foreign", gcStamped, "POST", "/api/bbraft/sandboxes/" + gcForeign + "/git-credential", 404, "", "", ""},
		{"git credential with a query", gcStamped, "POST", "/api/bbraft/sandboxes/self/git-credential?x=1", 404, "", "", ""},
		{"git credential trailing slash", gcStamped, "POST", "/api/bbraft/sandboxes/self/git-credential/", 404, "", "", ""},
		{"git credential on v1", gcStamped, "POST", "/api/v1/sandboxes/self/git-credential", 404, "", "", ""},
		{"git credential wrong method", gcStamped, "GET", "/api/bbraft/sandboxes/self/git-credential", 405, "POST /api/bbraft/sandboxes/{S}/git-credential", "", "POST"},
		{"agent hello self", gcStamped, "POST", "/api/bbraft/sandboxes/self/agent/hello", 0, "POST /api/bbraft/sandboxes/{S}/agent/hello", "/api/bbraft/sandboxes/" + gcStamped + "/agent/hello", ""},
		{"agent events stamped", gcStamped, "POST", "/api/bbraft/sandboxes/" + gcStamped + "/agent/events", 0, "POST /api/bbraft/sandboxes/{S}/agent/events", "/api/bbraft/sandboxes/" + gcStamped + "/agent/events", ""},
		{"agent hello foreign", gcStamped, "POST", "/api/bbraft/sandboxes/" + gcForeign + "/agent/hello", 404, "", "", ""},
		{"agent events foreign", gcStamped, "POST", "/api/bbraft/sandboxes/" + gcForeign + "/agent/events", 404, "", "", ""},
		{"agent other route", gcStamped, "POST", "/api/bbraft/sandboxes/self/agent/commands", 404, "", "", ""},
		{"agent hello wrong method", gcStamped, "GET", "/api/bbraft/sandboxes/self/agent/hello", 405, "POST /api/bbraft/sandboxes/{S}/agent/hello", "", "POST"},
		{"unhost 5 digits", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/65535", 0, "DELETE /api/bbraft/sandboxes/{S}/hosts/{port}", "/api/bbraft/sandboxes/" + gcStamped + "/hosts/65535", ""},

		// foreign ids, on every route
		{"host foreign", gcStamped, "POST", "/api/v1/sandboxes/" + gcForeign + "/host", 404, "", "", ""},
		{"get foreign", gcStamped, "GET", "/api/v1/sandboxes/" + gcForeign, 404, "", "", ""},
		{"hosts foreign", gcStamped, "GET", "/api/bbraft/sandboxes/" + gcForeign + "/hosts", 404, "", "", ""},
		{"unhost foreign", gcStamped, "DELETE", "/api/bbraft/sandboxes/" + gcForeign + "/hosts/80", 404, "", "", ""},
		{"self spelled SELF", gcStamped, "GET", "/api/v1/sandboxes/SELF", 404, "", "", ""},
		{"stamped prefix only", gcStamped, "GET", "/api/v1/sandboxes/bx_stmpd23", 404, "", "", ""},
		{"stamped plus suffix", gcStamped, "GET", "/api/v1/sandboxes/" + gcStamped + "x", 404, "", "", ""},

		// routes the api has, not allowlisted
		{"list sandboxes", gcStamped, "GET", "/api/v1/sandboxes", 404, "", "", ""},
		{"exec", gcStamped, "POST", "/api/v1/sandboxes/self/exec", 404, "", "", ""},
		{"files", gcStamped, "GET", "/api/v1/sandboxes/self/files", 404, "", "", ""},
		{"ssh key", gcStamped, "POST", "/api/v1/sandboxes/self/ssh-key", 404, "", "", ""},
		{"info", gcStamped, "GET", "/api/v1/info", 404, "", "", ""},
		{"bbraft host extra segment", gcStamped, "GET", "/api/bbraft/sandboxes/self/hosts/80/x", 404, "", "", ""},
		{"v1 hosts", gcStamped, "GET", "/api/v1/sandboxes/self/hosts", 404, "", "", ""},

		// wrong methods on allowlisted paths
		{"delete sandbox", gcStamped, "DELETE", "/api/v1/sandboxes/self", 405, "GET /api/v1/sandboxes/{S}", "", "GET"},
		{"patch sandbox", gcStamped, "PATCH", "/api/v1/sandboxes/self", 405, "GET /api/v1/sandboxes/{S}", "", "GET"},
		{"get host", gcStamped, "GET", "/api/v1/sandboxes/self/host", 405, "POST /api/v1/sandboxes/{S}/host", "", "POST"},
		{"post hosts", gcStamped, "POST", "/api/bbraft/sandboxes/self/hosts", 405, "GET /api/bbraft/sandboxes/{S}/hosts", "", "GET"},
		{"get one host", gcStamped, "GET", "/api/bbraft/sandboxes/self/hosts/80", 405, "DELETE /api/bbraft/sandboxes/{S}/hosts/{port}", "", "DELETE"},
		{"lowercase method", gcStamped, "get", "/api/v1/sandboxes/self", 405, "GET /api/v1/sandboxes/{S}", "", "GET"},
		{"empty method", gcStamped, "", "/api/v1/sandboxes/self", 405, "GET /api/v1/sandboxes/{S}", "", "GET"},
		{"wrong method foreign id", gcStamped, "DELETE", "/api/v1/sandboxes/" + gcForeign, 404, "", "", ""},

		// port shapes
		{"port empty", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/", 404, "", "", ""},
		{"port 6 digits", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/123456", 404, "", "", ""},
		{"port letters", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/8a", 404, "", "", ""},
		{"port sign", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/+80", 404, "", "", ""},
		{"port negative", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/-1", 404, "", "", ""},
		{"port unicode digit", gcStamped, "DELETE", "/api/bbraft/sandboxes/self/hosts/٨", 404, "", "", ""},

		// the stamped id itself
		{"empty stamped", "", "GET", "/api/v1/sandboxes/self", 404, "", "", ""},
		{"empty stamped empty segment", "", "GET", "/api/v1/sandboxes/", 404, "", "", ""},
		{"stamped with slash", "bx_ab/cdefg", "GET", "/api/v1/sandboxes/self", 404, "", "", ""},
		{"stamped is self", "self", "GET", "/api/v1/sandboxes/self", 404, "", "", ""},
		{"stamped malformed", "bx_ABCDEFGH", "GET", "/api/v1/sandboxes/bx_ABCDEFGH", 404, "", "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := match(tc.stamped, tc.method, tc.path)
			if got.status != tc.status || got.pattern != tc.pattern || got.path != tc.want || got.allow != tc.allow {
				t.Fatalf("match(%q, %q, %q) = %+v, want status %d pattern %q path %q allow %q",
					tc.stamped, tc.method, tc.path, got, tc.status, tc.pattern, tc.want, tc.allow)
			}
		})
	}
}

// TestMatchPathTricks: anything a router could reinterpret is refused
// before matching, never normalized, with the method right and the id
// "self".
func TestMatchPathTricks(t *testing.T) {
	paths := map[string]string{
		"dotdot":               "/api/v1/sandboxes/self/../" + gcForeign,
		"dotdot to foreign":    "/api/v1/sandboxes/" + gcForeign + "/../self",
		"dotdot segment end":   "/api/v1/sandboxes/self/..",
		"dot segment":          "/api/v1/./sandboxes/self",
		"double slash":         "/api/v1//sandboxes/self",
		"leading double slash": "//api/v1/sandboxes/self",
		"percent slash":        "/api/v1/sandboxes/self%2Fhost",
		"percent dot":          "/api/v1/sandboxes/%2e%2e/self",
		"percent self":         "/api/v1/sandboxes/%73elf",
		"query":                "/api/v1/sandboxes/self?x=1",
		"empty query":          "/api/v1/sandboxes/self?",
		"fragment":             "/api/v1/sandboxes/self#x",
		"backslash":            "/api/v1/sandboxes\\self",
		"semicolon":            "/api/v1/sandboxes/self;x",
		"nul":                  "/api/v1/sandboxes/self\x00",
		"newline":              "/api/v1/sandboxes/self\n",
		"tab":                  "/api/v1/sandboxes/\tself",
		"del":                  "/api/v1/sandboxes/self\x7f",
		"non-ascii":            "/api/v1/sandboxes/sélf",
		"trailing slash":       "/api/v1/sandboxes/self/",
		"relative":             "api/v1/sandboxes/self",
		"absolute url":         "http://example.com/api/v1/sandboxes/self",
		"empty":                "",
		"root":                 "/",
		"space":                "/api/v1/sandboxes/self ",
	}
	for name, p := range paths {
		t.Run(name, func(t *testing.T) {
			if got := match(gcStamped, "GET", p); got.status != http.StatusNotFound || got.path != "" || got.pattern != "" {
				t.Fatalf("match(GET %q) = %+v, want a bare 404", p, got)
			}
		})
	}
	// The tricks are what refuses them: the clean form of the same request
	// is allowed.
	if got := match(gcStamped, "GET", "/api/v1/sandboxes/self"); got.status != 0 {
		t.Fatalf("clean control path refused: %+v", got)
	}
}

// TestCleanPath checks the pre-match filter on its own. The exact segment
// matcher would refuse most of these paths anyway; this keeps each rule
// of the filter (defense in depth) covered by a failing test if removed.
func TestCleanPath(t *testing.T) {
	tests := []struct {
		path string
		ok   bool
	}{
		{"/api/v1/sandboxes/self", true},
		{"/api/bbraft/sandboxes/bx_stmpd234/hosts/80", true},
		{"/a", true},
		{"", false},
		{"/", false},
		{"a/b", false},
		{"/a/", false},
		{"/a/../b", false},
		{"/a..b", false},
		{"/a//b", false},
		{"/a%2Fb", false},
		{"/a?b", false},
		{"/a#b", false},
		{"/a\\b", false},
		{"/a;b", false},
		{"/a\x00b", false},
		{"/a\x1fb", false},
		{"/a\x7fb", false},
		{"/a\x80b", false},
		{"/aéb", false},
	}
	for _, tc := range tests {
		if got := cleanPath(tc.path); got != tc.ok {
			t.Errorf("cleanPath(%q) = %v, want %v", tc.path, got, tc.ok)
		}
	}
}

// TestTelemetryNotAllowlisted: a guest call to the telemetry destination of the account, with any
// method and any shape of the path, is not found: the headers of a destination are the
// account's, never a sandbox's.
func TestTelemetryNotAllowlisted(t *testing.T) {
	for _, method := range []string{"GET", "PUT", "DELETE", "POST", "PATCH"} {
		for _, path := range []string{
			"/api/v1/telemetry", "/api/v1/telemetry/", "/api/v1/telemetry/test",
			"/api/v1/sandboxes/self/telemetry", "/api/bbraft/telemetry",
		} {
			if got := match(gcStamped, method, path); got.status != http.StatusNotFound || got.pattern != "" {
				t.Errorf("%s %s: status %d pattern %q, want 404", method, path, got.status, got.pattern)
			}
		}
	}
}
