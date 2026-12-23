package main

import (
	"bytes"
	"crypto/x509"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

const (
	testSecret  = "whsec_webhookrecv_test_secret_value"
	testSandbox = "bx_test"
	testID      = "0190c0de-0000-7000-8000-000000000001"
)

func testBody(eventType, sandboxID string) []byte {
	return []byte(`{"id":"` + testID + `","type":"` + eventType + `","createdAt":"2026-01-02T03:04:05Z",` +
		`"data":{"sandbox":{"id":"` + sandboxID + `","name":"n"},"state":"ready","reason":null}}`)
}

// testRecorder returns a TLS receiver recording into a fresh directory, and the
// buffer its log goes to.
func testRecorder(t *testing.T) (*httptest.Server, string, *bytes.Buffer) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	logs := &bytes.Buffer{}
	srv := httptest.NewTLSServer(newRecorder(root, slog.New(slog.NewTextHandler(logs, nil))).mux())
	t.Cleanup(srv.Close)
	return srv, dir, logs
}

// send delivers one event with the server's own sender.
func send(t *testing.T, srv *httptest.Server, eventType, sandboxID string) {
	t.Helper()
	if got := sendTo(t, srv, "/hook", testSecret, eventType, sandboxID, 1); !got.Delivered {
		t.Fatalf("not delivered: %+v", got)
	}
}

// sendTo sends one attempt to path and returns the sender's result.
func sendTo(t *testing.T, srv *httptest.Server, path, secret, eventType, sandboxID string, attempt int) webhooks.Outcome {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	sender := webhooks.NewSender(webhooks.SenderOptions{AllowPrivateTargets: true, RootCAs: roots})
	return sender.Send(t.Context(), webhooks.Attempt{
		DeliveryID: testID,
		EventType:  eventType,
		Attempt:    attempt,
		URL:        srv.URL + path,
		Secret:     secret,
		Body:       testBody(eventType, sandboxID),
		Time:       time.Now(),
	})
}

// onHook selects deliveries on the default path.
func onHook(eventType, sandboxID string) query {
	return query{path: "/hook", eventType: eventType, sandboxID: sandboxID}
}

func TestServerDeliveryVerifies(t *testing.T) {
	srv, dir, _ := testRecorder(t)
	send(t, srv, webhooks.TypeSandboxReady, testSandbox)
	send(t, srv, webhooks.TypeSandboxArchived, testSandbox)

	lines, err := check(dir, testSecret, onHook(webhooks.TypeSandboxReady, testSandbox))
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	want := "verified event=sandbox.ready sandbox=bx_test attempt=1 state=ready reason= id=" + testID + " status=204"
	if len(lines) != 1 || lines[0] != want {
		t.Fatalf("lines = %q, want [%q]", lines, want)
	}
}

func TestCheckFindsNothing(t *testing.T) {
	srv, dir, _ := testRecorder(t)
	send(t, srv, webhooks.TypeSandboxReady, testSandbox)
	tests := []struct {
		name, path, event, sandbox string
	}{
		{"another event", "/hook", webhooks.TypeSandboxArchived, testSandbox},
		{"another sandbox", "/hook", webhooks.TypeSandboxReady, "bx_other"},
		{"another path", "/rotate", webhooks.TypeSandboxReady, testSandbox},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := check(dir, testSecret, query{path: tt.path, eventType: tt.event, sandboxID: tt.sandbox}); !errors.Is(err, errNone) {
				t.Fatalf("check = %v, want errNone", err)
			}
		})
	}
}

// signed builds the headers of a good delivery of body.
func signed(body []byte, at time.Time) http.Header {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("User-Agent", webhooks.UserAgent)
	ts := at.Unix()
	for _, prefix := range webhooks.HeaderPrefixes {
		h.Set(prefix+"Event", webhooks.TypeSandboxReady)
		h.Set(prefix+"Delivery", testID)
		h.Set(prefix+"Timestamp", strconv.FormatInt(ts, 10))
		h.Set(prefix+"Signature", webhooks.Sign(testSecret, testID, ts, body))
		h.Set(prefix+"Attempt", "1")
	}
	return h
}

func TestCheckRefusesBadDelivery(t *testing.T) {
	body := testBody(webhooks.TypeSandboxReady, testSandbox)
	now := time.Now()
	setBoth := func(h http.Header, name, value string) {
		for _, prefix := range webhooks.HeaderPrefixes {
			h.Set(prefix+name, value)
		}
	}
	tests := []struct {
		name   string
		change func(d *delivery)
		secret string
		want   string
	}{
		{"wrong secret", func(*delivery) {}, "whsec_other", "signature does not verify"},
		{"changed body", func(d *delivery) { d.Body = append(bytes.Clone(d.Body), ' ') }, testSecret, "signature does not verify"},
		{"first family missing", func(d *delivery) { d.Header.Del("X-Ascii-Signature") }, testSecret, "X-Ascii-Signature is missing"},
		{"second family missing", func(d *delivery) { d.Header.Del("X-Bbraft-Attempt") }, testSecret, "X-Bbraft-Attempt is missing"},
		{"families differ", func(d *delivery) { d.Header.Set("X-Bbraft-Attempt", "2") }, testSecret, "two Attempt headers differ"},
		{"event header", func(d *delivery) { setBoth(d.Header, "Event", "sandbox.error") }, testSecret, "does not match the body type"},
		{"delivery header", func(d *delivery) { setBoth(d.Header, "Delivery", "other") }, testSecret, "does not match the body id"},
		{"stale timestamp", func(d *delivery) { d.Received = d.Received.Add(time.Hour) }, testSecret, "from the time of receipt"},
		{"attempt zero", func(d *delivery) { setBoth(d.Header, "Attempt", "0") }, testSecret, "not a positive number"},
		{"user agent", func(d *delivery) { d.Header.Set("User-Agent", "curl") }, testSecret, "User-Agent"},
		{"content type", func(d *delivery) { d.Header.Del("Content-Type") }, testSecret, "Content-Type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			d := delivery{Received: now, Path: "/hook", Status: http.StatusNoContent, Header: signed(body, now), Body: body}
			tt.change(&d)
			if err := newRecorder(root, slog.New(slog.DiscardHandler)).record(d); err != nil {
				t.Fatal(err)
			}
			_, err = check(dir, tt.secret, onHook(webhooks.TypeSandboxReady, testSandbox))
			if err == nil || errors.Is(err, errNone) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("check = %v, want an error containing %q", err, tt.want)
			}
		})
	}
}

func TestRunCheckExitStatusAndNoSecretOutput(t *testing.T) {
	srv, dir, logs := testRecorder(t)
	send(t, srv, webhooks.TypeSandboxReady, testSandbox)
	secretFile := filepath.Join(t.TempDir(), "secret")
	wrongFile := filepath.Join(t.TempDir(), "wrong")
	if err := os.WriteFile(secretFile, []byte(testSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wrongFile, []byte("whsec_wrong_value\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, secretFile, event string
		want                    int
	}{
		{"verified", secretFile, webhooks.TypeSandboxReady, 0},
		{"none yet", secretFile, webhooks.TypeSandboxArchived, exitNone},
		{"wrong secret", wrongFile, webhooks.TypeSandboxReady, 1},
		{"no secret file", secretFile + ".absent", webhooks.TypeSandboxReady, 1},
	}
	var output bytes.Buffer
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := runCheck(&output, &output, dir, tt.secretFile, onHook(tt.event, testSandbox)); got != tt.want {
				t.Fatalf("exit status %d, want %d", got, tt.want)
			}
		})
	}
	all := output.String() + logs.String()
	for _, leak := range []string{testSecret, "whsec_", "v1="} {
		if strings.Contains(all, leak) {
			t.Errorf("output or log contains %q:\n%s", leak, all)
		}
	}
}

func TestFlakyPathFailsTwicePerDelivery(t *testing.T) {
	srv, dir, _ := testRecorder(t)
	q := query{path: "/flaky", eventType: webhooks.TypeSandboxReady, sandboxID: testSandbox, retried: true}
	for i, want := range []int{500, 500, 204} {
		if i > 0 {
			if _, err := check(dir, testSecret, q); !errors.Is(err, errUnfinished) {
				t.Fatalf("check after %d requests = %v, want errUnfinished", i, err)
			}
		}
		got := sendTo(t, srv, "/flaky", testSecret, webhooks.TypeSandboxReady, testSandbox, i+1)
		if got.Delivered != (want == 204) {
			t.Fatalf("attempt %d: %+v, want status %d", i+1, got, want)
		}
	}
	lines, err := check(dir, testSecret, q)
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if len(lines) != 3 || !strings.Contains(lines[0], "attempt=1 ") || !strings.HasSuffix(lines[0], "status=500") ||
		!strings.Contains(lines[2], "attempt=3 ") || !strings.HasSuffix(lines[2], "status=204") {
		t.Fatalf("lines = %q", lines)
	}
	// One more request of an accepted delivery is a duplicate.
	sendTo(t, srv, "/flaky", testSecret, webhooks.TypeSandboxReady, testSandbox, 4)
	if _, err := check(dir, testSecret, q); err == nil || !strings.Contains(err.Error(), "after the delivery was accepted") {
		t.Fatalf("check after a duplicate = %v", err)
	}
}

func TestCheckRetried(t *testing.T) {
	tests := []struct {
		name string
		got  []verified
		want string // "" for no error
	}{
		{"complete", []verified{{"a", 1, 500}, {"a", 2, 500}, {"a", 3, 204}}, ""},
		{"a number skipped", []verified{{"a", 1, 500}, {"a", 2, 500}, {"a", 4, 204}}, ""},
		{"unfinished", []verified{{"a", 1, 500}, {"a", 2, 500}}, errUnfinished.Error()},
		{"another id", []verified{{"a", 1, 500}, {"b", 2, 500}, {"a", 3, 204}}, "has delivery id b"},
		{"accepted too early", []verified{{"a", 1, 500}, {"a", 2, 204}}, "answered 204, want 500"},
		{"first attempt lost", []verified{{"a", 2, 500}}, "the first request is attempt 2"},
		{"attempt repeated", []verified{{"a", 1, 500}, {"a", 1, 500}, {"a", 2, 204}}, "attempt 1, after attempt 1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkRetried(tt.got)
			if tt.want == "" {
				if err != nil {
					t.Fatalf("checkRetried = %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("checkRetried = %v, want %q", err, tt.want)
			}
		})
	}
}

// A delivery after a rotation verifies with the new secret only, and one on
// another path with another secret does not disturb the check.
func TestCheckTellsRotatedSecrets(t *testing.T) {
	srv, dir, _ := testRecorder(t)
	const rotated = "whsec_webhookrecv_rotated_value"
	send(t, srv, webhooks.TypeSandboxArchived, testSandbox)
	if got := sendTo(t, srv, "/rotate", rotated, webhooks.TypeSandboxArchived, testSandbox, 1); !got.Delivered {
		t.Fatalf("not delivered: %+v", got)
	}
	q := query{path: "/rotate", eventType: webhooks.TypeSandboxArchived, sandboxID: testSandbox}
	if _, err := check(dir, rotated, q); err != nil {
		t.Errorf("the new secret: %v", err)
	}
	if _, err := check(dir, testSecret, q); err == nil || !strings.Contains(err.Error(), "signature does not verify") {
		t.Errorf("the old secret: %v", err)
	}
	if _, err := check(dir, testSecret, onHook(webhooks.TypeSandboxArchived, testSandbox)); err != nil {
		t.Errorf("the other path: %v", err)
	}
}
