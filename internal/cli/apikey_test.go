package cli

import (
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

const (
	apiKeyCLITestID     = "sak_0123456789abcdefghjkmnpqrs"
	apiKeyCLITestSecret = "bmb_apikeyclitestvalue0123456789"
	apiKeyCLITestBox    = "bx_abcd2345"
)

// apiKeyCLITestKey is the key every fake answer carries: limited to one
// sandbox, five actions, 42 requests, one sandbox created.
func apiKeyCLITestKey() api.APIKey {
	var key api.APIKey
	key.ID = apiKeyCLITestID
	key.Name = "ci-runner"
	key.CredentialLane = "scoped-v1"
	key.KeyPrefix = "bmb_"
	key.KeyLastFour = "6789"
	key.CreatedAt = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	key.ExpiresAt = new(time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC))
	key.Usage = api.APIKeyRequestUsage{Requests: 42, WindowDays: 30}
	key.Resources = api.APIKeyResources{Total: 1, Sandboxes: 1}
	key.Scope.Actions = []string{"sandbox.read", "file.read", "snapshot.read", "environment.read", "account.read"}
	key.Scope.Sandboxes = []string{apiKeyCLITestBox}
	key.Scope.Environments = "*"
	key.Scope.Restriction = "limited"
	return key
}

// apiKeyCLITestServer answers the five requests the commands make.
func apiKeyCLITestServer(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key := apiKeyCLITestKey()
		secret := func(status int, typ string) {
			var out api.APIKeySecretResponse
			out.OK, out.Type = true, typ
			out.APIKey = key
			out.Secret = apiKeyCLITestSecret
			out.APIKeys = []api.APIKey{key}
			cliTestWriteJSON(t, w, status, out)
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /api/v1/api-keys/scoped":
			secret(http.StatusCreated, api.TypeAPIKeyCreated)
		case "POST /api/v1/api-keys/" + apiKeyCLITestID + "/rotate":
			secret(http.StatusOK, api.TypeAPIKeyRotated)
		case "GET /api/v1/api-keys":
			// A secret the listing must not have: it is not passed on.
			list := map[string]any{}
			list["ok"] = true
			list["type"] = api.TypeAPIKeyList
			list["secret"] = apiKeyCLITestSecret
			list["apiKeys"] = []any{key}
			list["catalog"] = map[string]any{"actions": []string{"exec"}}
			cliTestWriteJSON(t, w, http.StatusOK, list)
		case "DELETE /api/v1/api-keys/" + apiKeyCLITestID:
			var out api.APIKeyRevokeResponse
			out.OK, out.Type = true, api.TypeAPIKeyRevoked
			out.APIKeys = []api.APIKey{}
			cliTestWriteJSON(t, w, http.StatusOK, out)
		case "GET /api/v1/api-keys/" + apiKeyCLITestID + "/usage":
			var out api.APIKeyUsageResponse
			out.OK, out.Type = true, api.TypeAPIKeyUsage
			out.APIKey = key
			out.CreatedResources = []api.APIKeyCreatedResource{
				{Kind: "sandbox", ID: apiKeyCLITestBox, Name: "build", State: "ready", CreatedAt: key.CreatedAt},
			}
			cliTestWriteJSON(t, w, http.StatusOK, out)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "not found"))
		}
	}
}

func TestAPIKeyCreateSendsBody(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want map[string]any
	}{
		{
			"a preset, a ttl and a sandbox",
			[]string{"api-key", "create", "ci-runner", "--preset", "ci", "--ttl", "90d", "--sandbox", apiKeyCLITestBox},
			map[string]any{"name": "ci-runner", "preset": "ci", "ttl": "90d", "sandboxIds": []any{apiKeyCLITestBox}},
		},
		{
			"actions and two environments",
			[]string{"api-key", "create", "custom", "--actions", "sandbox.read,exec", "--environment", "e1", "--environment", "e2"},
			map[string]any{"name": "custom", "actions": []any{"sandbox.read", "exec"}, "environmentIds": []any{"e1", "e2"}},
		},
		{
			"only a preset: no ttl and no limits in the body",
			[]string{"api-key", "create", "readonly", "--preset", "read-only"},
			map[string]any{"name": "readonly", "preset": "read-only"},
		},
		{
			"never",
			[]string{"api-key", "create", "forever", "--actions", "exec", "--ttl", "never"},
			map[string]any{"name": "forever", "actions": []any{"exec"}, "ttl": "never"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serve := apiKeyCLITestServer(t)
			env := cliTestNew(t, func(w http.ResponseWriter, r *http.Request) {
				if body := cliTestRequestBody(t, r); !reflect.DeepEqual(body, tc.want) {
					t.Errorf("body = %v, want %v", body, tc.want)
				}
				serve(w, r)
			}, nil)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
		})
	}
}

func TestAPIKeyHumanOutput(t *testing.T) {
	const warning = "Store the secret now: it is not shown again.\n"
	const note = "note: without --sandbox and --environment the key works on every sandbox and environment of the account\n"
	for _, tc := range []struct {
		name       string
		args       []string
		wantStdout string
		wantStderr string
	}{
		{
			"create with a limit",
			[]string{"api-key", "create", "ci-runner", "--preset", "ci", "--sandbox", apiKeyCLITestBox},
			"created " + apiKeyCLITestID + "\nsecret: " + apiKeyCLITestSecret + "\n" + warning, "",
		},
		{
			"create without a limit says so on stderr",
			[]string{"api-key", "create", "ci-runner", "--preset", "ci"},
			"created " + apiKeyCLITestID + "\nsecret: " + apiKeyCLITestSecret + "\n" + warning, note,
		},
		{
			"rotate",
			[]string{"api-key", "rotate", apiKeyCLITestID},
			"rotated " + apiKeyCLITestID + "\nsecret: " + apiKeyCLITestSecret + "\n" + warning, "",
		},
		{"revoke", []string{"api-key", "revoke", apiKeyCLITestID}, "revoked " + apiKeyCLITestID + "\n", ""},
		{
			"usage",
			[]string{"api-key", "usage", apiKeyCLITestID},
			apiKeyCLITestID + "  ci-runner\nrequests (last 30 days): 42\ncreated and still existing: 1\n", "",
		},
		{
			"usage, verbose",
			[]string{"api-key", "usage", apiKeyCLITestID, "--verbose"},
			apiKeyCLITestID + "  ci-runner\nrequests (last 30 days): 42\ncreated and still existing: 1\n" +
				"sandboxes: 1\nagents: 0\nsandbox " + apiKeyCLITestBox + "  ready  build\n", "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, apiKeyCLITestServer(t), eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if got := env.stdout.String(); got != tc.wantStdout {
				t.Fatalf("stdout = %q, want %q", got, tc.wantStdout)
			}
			if got := env.stderr.String(); got != tc.wantStderr {
				t.Errorf("stderr = %q, want %q", got, tc.wantStderr)
			}
		})
	}
}

func TestAPIKeyJSONOutput(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		typ     string
		secrets int
	}{
		{"create", []string{"api-key", "create", "ci-runner", "--preset", "ci", "--json"}, api.TypeAPIKeyCreated, 1},
		{"rotate", []string{"api-key", "rotate", apiKeyCLITestID, "--json"}, api.TypeAPIKeyRotated, 1},
		{"list", []string{"api-key", "list", "--json"}, api.TypeAPIKeyList, 0},
		{"usage", []string{"api-key", "usage", apiKeyCLITestID, "--json"}, api.TypeAPIKeyUsage, 0},
		{"revoke", []string{"api-key", "revoke", apiKeyCLITestID, "--json"}, api.TypeAPIKeyRevoked, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, apiKeyCLITestServer(t), eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if n := strings.Count(env.stdout.String()+env.stderr.String(), apiKeyCLITestSecret); n != tc.secrets {
				t.Fatalf("the secret appears %d times, want %d", n, tc.secrets)
			}
			if env.stderr.Len() != 0 {
				t.Errorf("stderr = %q, want nothing in JSON mode", env.stderr)
			}
			lines := cliTestJSONLines(t, env.stdout)
			if len(lines) != 1 || lines[0]["type"] != tc.typ {
				t.Fatalf("lines = %v", lines)
			}
		})
	}
}

func TestAPIKeyListNeverPrintsASecret(t *testing.T) {
	env := cliTestNew(t, apiKeyCLITestServer(t), eventsTestTTY)
	if status := env.run(t, "api-key", "list"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	out := env.stdout.String()
	if strings.Contains(out+env.stderr.String(), apiKeyCLITestSecret) {
		t.Fatal("the listing printed a secret")
	}
	rows := strings.Split(strings.TrimSpace(out), "\n")
	if len(rows) != 2 {
		t.Fatalf("stdout = %q, want a header and one row", out)
	}
	if got, want := strings.Join(strings.Fields(rows[0]), " "), "ID NAME SCOPE EXPIRES REQUESTS(30D) RESOURCES"; got != want {
		t.Errorf("header = %q, want %q", got, want)
	}
	if got, want := strings.Join(strings.Fields(rows[1]), " "), apiKeyCLITestID+" ci-runner 5 actions, limited 2026-12-31 42 1"; got != want {
		t.Errorf("row = %q, want %q", got, want)
	}
}

func TestAPIKeyUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"api-key"},
		{"api-key", "create"},
		{"api-key", "create", "ci-runner"},
		{"api-key", "create", "ci-runner", "--sandbox", apiKeyCLITestBox},
		{"api-key", "create", "ci-runner", "--preset", "ci", "--actions", "exec"},
		{"api-key", "create", "one", "two", "--preset", "ci"},
		{"api-key", "list", "extra"},
		{"api-key", "usage"},
		{"api-key", "rotate"},
		{"api-key", "revoke"},
		{"api-key", "revoke", apiKeyCLITestID, "extra"},
	} {
		var hits atomic.Int64
		env := cliTestNew(t, func(http.ResponseWriter, *http.Request) { hits.Add(1) }, nil)
		if status := env.run(t, args...); status != 2 {
			t.Fatalf("args %v: exit status = %d, want 2", args, status)
		}
		if hits.Load() != 0 {
			t.Fatalf("args %v: server received %d requests, want 0", args, hits.Load())
		}
	}
}

func TestAPIKeyRefusalIsReported(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		cliTestWriteJSON(t, w, http.StatusForbidden,
			cliTestErrorEnvelope(http.StatusForbidden, "api_key_action_forbidden", "a key can hold only actions the key making it holds"))
	}, eventsTestTTY)
	if status := env.run(t, "api-key", "create", "ci-runner", "--preset", "admin"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if env.stdout.Len() != 0 || !strings.Contains(env.stderr.String(), "api_key_action_forbidden") {
		t.Errorf("stdout = %q, stderr = %q", env.stdout, env.stderr)
	}
}

// apiKeyCLITestEvil is text a terminal would obey: a clear-screen escape, a
// bidi override, a line separator, a newline and a tab.
const apiKeyCLITestEvil = "x\x1b[2Jy\u202ez\u2028w\nv\tu"

// apiKeyCLITestEvilEscaped is the same text as the commands print it.
const apiKeyCLITestEvilEscaped = `x\x1b[2Jy\u{202e}z\u{2028}w\nv\tu`

// TestAPIKeyOutputEscapesServerText: every string the server supplies (key
// name and id, created resource kind, id, state and name) is printed with its
// control characters written as escapes, in every human output.
func TestAPIKeyOutputEscapesServerText(t *testing.T) {
	serve := func(w http.ResponseWriter, r *http.Request) {
		key := apiKeyCLITestKey()
		key.ID = apiKeyCLITestEvil + "id"
		key.Name = apiKeyCLITestEvil
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/api-keys":
			var out api.APIKeyListResponse
			out.OK, out.Type = true, api.TypeAPIKeyList
			out.APIKeys = []api.APIKey{key}
			cliTestWriteJSON(t, w, http.StatusOK, out)
		case "POST /api/v1/api-keys/scoped":
			var out api.APIKeySecretResponse
			out.OK, out.Type = true, api.TypeAPIKeyCreated
			out.APIKey = key
			out.Secret = apiKeyCLITestSecret
			cliTestWriteJSON(t, w, http.StatusCreated, out)
		default:
			var out api.APIKeyUsageResponse
			out.OK, out.Type = true, api.TypeAPIKeyUsage
			out.APIKey = key
			out.CreatedResources = []api.APIKeyCreatedResource{
				{Kind: apiKeyCLITestEvil + "k", ID: apiKeyCLITestEvil + "i", Name: apiKeyCLITestEvil + "n", State: apiKeyCLITestEvil + "s"},
			}
			cliTestWriteJSON(t, w, http.StatusOK, out)
		}
	}
	for _, tc := range []struct {
		name string
		args []string
		want []string
	}{
		{"list", []string{"api-key", "list"}, []string{apiKeyCLITestEvilEscaped + "id", apiKeyCLITestEvilEscaped}},
		{"create", []string{"api-key", "create", "n", "--preset", "ci", "--sandbox", apiKeyCLITestBox}, []string{apiKeyCLITestEvilEscaped + "id"}},
		{
			"usage, verbose",
			[]string{"api-key", "usage", apiKeyCLITestID, "--verbose"},
			[]string{apiKeyCLITestEvilEscaped + "id", apiKeyCLITestEvilEscaped + "k", apiKeyCLITestEvilEscaped + "i", apiKeyCLITestEvilEscaped + "n", apiKeyCLITestEvilEscaped + "s"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, serve, eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			out := env.stdout.String()
			for _, want := range tc.want {
				if !strings.Contains(out, want) {
					t.Errorf("output lacks %q:\n%s", want, out)
				}
			}
			for _, raw := range []string{"\x1b", "\u202e", "\u2028", "\t" + "u"} {
				if strings.Contains(out, raw) {
					t.Errorf("output holds the raw %q:\n%q", raw, out)
				}
			}
		})
	}
}
