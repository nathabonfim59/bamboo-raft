package server

import (
	"encoding/json/v2"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

const telE2EKey = "PLANTED-E2E-TELEMETRY-KEY-5a9"

// telE2EReceiver is an HTTPS receiver that takes everything and keeps the requests.
type telE2EReceiver struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests []telE2ERequest
}

type telE2ERequest struct {
	path   string
	header http.Header
	body   string
}

func newTelE2EReceiver(t *testing.T) *telE2EReceiver {
	t.Helper()
	r := &telE2EReceiver{}
	r.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(req.Body, 2<<20))
		r.mu.Lock()
		r.requests = append(r.requests, telE2ERequest{path: req.URL.Path, header: req.Header.Clone(), body: string(body)})
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

func (r *telE2EReceiver) caFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "receiver-ca.pem")
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: r.srv.Certificate().Raw})
	if err := os.WriteFile(path, block, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// got returns the requests to path whose body contains every text.
func (r *telE2EReceiver) got(path string, texts ...string) []telE2ERequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []telE2ERequest
next:
	for _, req := range r.requests {
		if req.path != path {
			continue
		}
		for _, text := range texts {
			if !strings.Contains(req.body, text) {
				continue next
			}
		}
		out = append(out, req)
	}
	return out
}

// TestRunTelemetryDelivered runs nodehub, lifecycle, api and webhooks as separate Run
// instances. A destination set through the API gets the test export at once (with the
// header the request gave), the sandbox.ready of a sandbox that boots as a log record,
// and, once its time has come, the metrics tick with the account's counts. After a DELETE
// nothing of it is left in the database. The header value is in no server log. It needs
// BBRAFT_TEST_DATABASE_URL and skips without it.
func TestRunTelemetryDelivered(t *testing.T) {
	env := newRunEnv(t)
	receiver := newTelE2EReceiver(t)
	env.cfg.Telemetry = config.Telemetry{AllowPrivateTargets: true, CAFile: receiver.caFile(t)}
	for _, role := range []config.Role{config.RoleNodeHub, config.RoleLifecycle, config.RoleAPI, config.RoleWebhooks} {
		env.start(config.Roles{role: true})
	}
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()

	put := env.do(http.MethodPut, "/api/v1/telemetry", env.key,
		`{"endpoint":"`+receiver.srv.URL+`/v1/logs","headers":{"X-Api-Key":"`+telE2EKey+`"}}`, nil)
	if put.status != http.StatusOK {
		t.Fatalf("PUT telemetry: status %d", put.status)
	}
	var set struct {
		Telemetry struct {
			Endpoint string   `json:"endpoint"`
			Headers  []string `json:"headers"`
		} `json:"telemetry"`
		Test struct {
			OK bool `json:"ok"`
		} `json:"test"`
	}
	if err := json.Unmarshal(put.body, &set); err != nil || !set.Test.OK || set.Telemetry.Endpoint != receiver.srv.URL ||
		len(set.Telemetry.Headers) != 1 || set.Telemetry.Headers[0] != "x-api-key" {
		t.Fatalf("PUT telemetry answer: %v %s", err, put.body)
	}
	if strings.Contains(string(put.body), telE2EKey) {
		t.Fatal("the answer carries the header value")
	}
	test := receiver.got("/v1/metrics")
	if len(test) != 1 || test[0].header.Get("X-Api-Key") != telE2EKey || test[0].header.Get("Content-Type") != "application/json" {
		t.Fatalf("the test export: %d requests", len(test))
	}

	sandboxID := env.createSandbox(`{}`)
	env.waitReady(sandboxID)
	env.waitFor(30*time.Second, "sandbox.ready as a log record", func() bool {
		return len(receiver.got("/v1/logs", `"sandbox.ready"`, sandboxID)) > 0
	})
	if logs := receiver.got("/v1/logs", sandboxID); logs[0].header.Get("X-Api-Key") != telE2EKey {
		t.Error("the log request did not carry the header")
	}

	if _, err := env.store.Pool().Exec(t.Context(), `UPDATE telemetry_targets SET metrics_due_at = now()`); err != nil {
		t.Fatalf("make the metrics due: %v", err)
	}
	env.waitFor(30*time.Second, "the metrics tick with the account's counts", func() bool {
		return len(receiver.got("/v1/metrics", `"bbraft.sandboxes"`)) > 1 // the test export is the first
	})

	if del := env.do(http.MethodDelete, "/api/v1/telemetry", env.key, "", nil); del.status != http.StatusOK {
		t.Fatalf("DELETE telemetry: status %d", del.status)
	}
	var left int
	if err := env.store.Pool().QueryRow(t.Context(),
		`SELECT (SELECT count(*) FROM telemetry_targets) + (SELECT count(*) FROM telemetry_deliveries)`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("after DELETE: %d rows left, %v", left, err)
	}
	if strings.Contains(env.logs.String(), telE2EKey) {
		t.Error("the server log carries the header value")
	}
}
