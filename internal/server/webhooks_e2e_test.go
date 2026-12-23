package server

import (
	"encoding/json/v2"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

var webhooksE2EDeliveryRE = regexp.MustCompile(`^evt_[a-f0-9]{32}$`)

// webhooksE2ERequest is one request the receiver got.
type webhooksE2ERequest struct {
	header http.Header
	body   []byte
}

// webhooksE2EReceiver is an HTTPS endpoint that answers 500 twice, then 200.
type webhooksE2EReceiver struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests []webhooksE2ERequest
}

func newWebhooksE2EReceiver(t *testing.T) *webhooksE2EReceiver {
	t.Helper()
	r := &webhooksE2EReceiver{}
	r.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.requests = append(r.requests, webhooksE2ERequest{header: req.Header.Clone(), body: body})
		if len(r.requests) < 3 {
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// caFile writes the receiver's certificate where -webhooks.ca-file can read it.
func (r *webhooksE2EReceiver) caFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "receiver-ca.pem")
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: r.srv.Certificate().Raw})
	if err := os.WriteFile(path, block, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (r *webhooksE2EReceiver) received() []webhooksE2ERequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]webhooksE2ERequest(nil), r.requests...)
}

// TestRunWebhookDeliveredAfterRetries runs nodehub, lifecycle, api and
// webhooks as separate Run instances. A webhook registered through the API for
// sandbox.ready gets that event when a sandbox boots; its receiver fails twice,
// and the third attempt of the same delivery succeeds, each attempt signed
// with the secret create returned. The waits between attempts (10 s and 40 s)
// are skipped by making the delivery due in the database. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunWebhookDeliveredAfterRetries(t *testing.T) {
	env := newRunEnv(t)
	receiver := newWebhooksE2EReceiver(t)
	// The receiver is on loopback with a certificate of its own.
	env.cfg.Webhooks = config.Webhooks{AllowPrivateTargets: true, CAFile: receiver.caFile(t)}
	for _, role := range []config.Role{config.RoleNodeHub, config.RoleLifecycle, config.RoleAPI, config.RoleWebhooks} {
		env.start(config.Roles{role: true})
	}
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()

	registered := env.do(http.MethodPost, "/api/v1/webhooks", env.key,
		`{"url":"`+receiver.srv.URL+`/hook","events":["sandbox.ready"]}`, nil)
	if registered.status != http.StatusCreated {
		t.Fatalf("create webhook: status = %d, want 201", registered.status)
	}
	var webhook struct {
		Secret  string `json:"secret"`
		Webhook struct {
			ID string `json:"id"`
		} `json:"webhook"`
	}
	if err := json.Unmarshal(registered.body, &webhook); err != nil || webhook.Secret == "" || webhook.Webhook.ID == "" {
		t.Fatal("create webhook: no readable id and secret")
	}

	sandboxID := env.createSandbox(`{}`)
	env.waitReady(sandboxID)

	for attempt := 1; attempt <= 2; attempt++ {
		env.waitFor(20*time.Second, "failed attempt "+strconv.Itoa(attempt)+" recorded", func() bool {
			var n int
			err := env.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM webhook_deliveries
				WHERE webhook_id = $1 AND attempt = $2 AND status = 'pending'
				AND lease_owner IS NULL AND last_status = 500`, webhook.Webhook.ID, attempt).Scan(&n)
			return err == nil && n == 1
		})
		if _, err := env.store.Pool().Exec(t.Context(),
			`UPDATE webhook_deliveries SET next_attempt_at = now() WHERE webhook_id = $1`, webhook.Webhook.ID); err != nil {
			t.Fatalf("make the delivery due: %v", err)
		}
	}
	env.waitFor(20*time.Second, "third attempt delivered", func() bool {
		var n int
		err := env.store.Pool().QueryRow(t.Context(), `SELECT count(*) FROM webhook_deliveries
			WHERE webhook_id = $1 AND attempt = 3 AND status = 'delivered' AND last_status = 200`, webhook.Webhook.ID).Scan(&n)
		return err == nil && n == 1
	})

	requests := receiver.received()
	if len(requests) != 3 {
		t.Fatalf("the receiver got %d requests, want 3", len(requests))
	}
	id := requests[0].header.Get("X-Ascii-Delivery")
	if !webhooksE2EDeliveryRE.MatchString(id) {
		t.Fatalf("delivery id = %q", id)
	}
	for i, request := range requests {
		h := request.header
		if got := h.Get("X-Ascii-Delivery"); got != id {
			t.Errorf("attempt %d: delivery id = %q, want %q", i+1, got, id)
		}
		if got := h.Get("X-Ascii-Attempt"); got != strconv.Itoa(i+1) {
			t.Errorf("attempt %d: X-Ascii-Attempt = %q", i+1, got)
		}
		if got := h.Get("X-Ascii-Event"); got != webhooks.TypeSandboxReady {
			t.Errorf("attempt %d: X-Ascii-Event = %q", i+1, got)
		}
		timestamp, err := strconv.ParseInt(h.Get("X-Ascii-Timestamp"), 10, 64)
		if err != nil {
			t.Fatalf("attempt %d: timestamp = %q", i+1, h.Get("X-Ascii-Timestamp"))
		}
		if h.Get("X-Ascii-Signature") != webhooks.Sign(webhook.Secret, id, timestamp, request.body) {
			t.Errorf("attempt %d: the signature does not verify", i+1)
		}
		var event webhooks.Event
		if err := json.Unmarshal(request.body, &event); err != nil {
			t.Fatalf("attempt %d: body does not decode: %v", i+1, err)
		}
		if event.ID != id || event.Type != webhooks.TypeSandboxReady || event.Data.Sandbox.ID != sandboxID {
			t.Errorf("attempt %d: event id %q, type %q, sandbox %q", i+1, event.ID, event.Type, event.Data.Sandbox.ID)
		}
	}
	if strings.Contains(env.logs.String(), webhook.Secret) {
		t.Error("the server log carries the webhook secret")
	}
}
