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
	webhookTestID     = "wh_0123456789abcdef01234567"
	webhookTestSecret = "whsec_clitestvalue"
	webhookTestURL    = "https://example.com/hooks"
)

// webhookTestHook is the webhook every fake answer carries.
var webhookTestHook = api.Webhook{
	ID:        webhookTestID,
	Name:      new("Production"),
	URL:       webhookTestURL,
	Events:    []string{"sandbox.ready", "sandbox.error"},
	CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
	UpdatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
}

// webhookTestServer answers the four requests the commands make.
func webhookTestServer(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		secret := func(status int, typ string) {
			cliTestWriteJSON(t, w, status, api.WebhookSecretResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: typ},
				Webhook:     webhookTestHook,
				Secret:      webhookTestSecret,
			})
		}
		switch r.Method + " " + r.URL.Path {
		case "POST /api/v1/webhooks":
			secret(http.StatusCreated, api.TypeWebhookCreated)
		case "POST /api/v1/webhooks/" + webhookTestID + "/rotate":
			secret(http.StatusOK, api.TypeWebhookSecretRotated)
		case "GET /api/v1/webhooks":
			// A secret the listing must not have: it is not passed on.
			cliTestWriteJSON(t, w, http.StatusOK, map[string]any{
				"ok": true, "type": api.TypeWebhookList, "secret": webhookTestSecret,
				"webhooks": []map[string]any{{
					"id": webhookTestID, "name": "Production", "url": webhookTestURL,
					"events": webhookTestHook.Events, "secret": webhookTestSecret,
					"createdAt": webhookTestHook.CreatedAt, "updatedAt": webhookTestHook.UpdatedAt,
				}},
			})
		case "DELETE /api/v1/webhooks/" + webhookTestID:
			cliTestWriteJSON(t, w, http.StatusOK, api.WebhookDeleteResponse{
				SuccessBase: api.SuccessBase{OK: true, Type: api.TypeWebhookDeleted},
				ID:          webhookTestID,
			})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			cliTestWriteJSON(t, w, http.StatusNotFound, cliTestErrorEnvelope(http.StatusNotFound, "not_found", "not found"))
		}
	}
}

func TestWebhookCreateSendsBody(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want map[string]any
	}{
		{
			"named, two events",
			[]string{"webhook", "create", webhookTestURL, "--event", "sandbox.ready", "--event", "sandbox.error", "--name", "Production"},
			map[string]any{"url": webhookTestURL, "events": []any{"sandbox.ready", "sandbox.error"}, "name": "Production"},
		},
		{
			"no name",
			[]string{"webhook", "create", webhookTestURL, "--event", "sandbox.ready"},
			map[string]any{"url": webhookTestURL, "events": []any{"sandbox.ready"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			serve := webhookTestServer(t)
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

func TestWebhookHumanOutput(t *testing.T) {
	const warning = "Store the secret now: it is not shown again.\n"
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{
			"create",
			[]string{"webhook", "create", webhookTestURL, "--event", "sandbox.ready"},
			"created " + webhookTestID + "\nsecret: " + webhookTestSecret + "\n" + warning,
		},
		{
			"rotate",
			[]string{"webhook", "rotate", webhookTestID},
			"rotated " + webhookTestID + "\nsecret: " + webhookTestSecret + "\n" + warning,
		},
		{"remove", []string{"webhook", "remove", webhookTestID}, "removed " + webhookTestID + "\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, webhookTestServer(t), eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if got := env.stdout.String(); got != tc.want {
				t.Fatalf("stdout = %q, want %q", got, tc.want)
			}
			if env.stderr.Len() != 0 {
				t.Errorf("stderr = %q", env.stderr)
			}
		})
	}
}

func TestWebhookJSONOutput(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		typ     string
		secrets int
	}{
		{"create", []string{"webhook", "create", webhookTestURL, "--event", "sandbox.ready", "--json"}, api.TypeWebhookCreated, 1},
		{"rotate", []string{"webhook", "rotate", webhookTestID, "--json"}, api.TypeWebhookSecretRotated, 1},
		{"list", []string{"webhook", "list", "--json"}, api.TypeWebhookList, 0},
		{"remove", []string{"webhook", "remove", webhookTestID, "--json"}, api.TypeWebhookDeleted, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := cliTestNew(t, webhookTestServer(t), eventsTestTTY)
			if status := env.run(t, tc.args...); status != 0 {
				t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
			}
			if n := strings.Count(env.stdout.String()+env.stderr.String(), webhookTestSecret); n != tc.secrets {
				t.Fatalf("the secret appears %d times, want %d", n, tc.secrets)
			}
			lines := cliTestJSONLines(t, env.stdout)
			if len(lines) != 1 || lines[0]["type"] != tc.typ {
				t.Fatalf("lines = %v", lines)
			}
		})
	}
}

func TestWebhookListNeverPrintsASecret(t *testing.T) {
	env := cliTestNew(t, webhookTestServer(t), eventsTestTTY)
	if status := env.run(t, "webhook", "list"); status != 0 {
		t.Fatalf("exit status = %d, stderr = %s", status, env.stderr)
	}
	out := env.stdout.String()
	if strings.Contains(out+env.stderr.String(), webhookTestSecret) {
		t.Fatal("the listing printed a secret")
	}
	rows := strings.Split(strings.TrimSpace(out), "\n")
	if len(rows) != 2 {
		t.Fatalf("stdout = %q, want a header and one row", out)
	}
	want := []string{webhookTestID, "Production", "sandbox.ready,sandbox.error", webhookTestURL}
	if got := strings.Fields(rows[1]); !reflect.DeepEqual(got, want) {
		t.Errorf("row = %q, want %q", got, want)
	}
}

func TestWebhookUsageErrorsMakeNoRequest(t *testing.T) {
	for _, args := range [][]string{
		{"webhook"},
		{"webhook", "create"},
		{"webhook", "create", webhookTestURL},
		{"webhook", "create", webhookTestURL, "extra", "--event", "sandbox.ready"},
		{"webhook", "list", "extra"},
		{"webhook", "rotate"},
		{"webhook", "remove"},
		{"events"},
		{"events", cliTestSandboxID, "extra"},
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

func TestWebhookRefusalIsReported(t *testing.T) {
	env := cliTestNew(t, func(w http.ResponseWriter, _ *http.Request) {
		cliTestWriteJSON(t, w, http.StatusConflict,
			cliTestErrorEnvelope(http.StatusConflict, "limit_reached", "an account can register at most 10 webhooks"))
	}, eventsTestTTY)
	if status := env.run(t, "webhook", "create", webhookTestURL, "--event", "sandbox.ready"); status != 1 {
		t.Fatalf("exit status = %d, want 1", status)
	}
	if env.stdout.Len() != 0 || !strings.Contains(env.stderr.String(), "limit_reached") {
		t.Errorf("stdout = %q, stderr = %q", env.stdout, env.stderr)
	}
}
