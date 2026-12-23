package telemetry

import (
	"context"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// plant is a text that a receiver writes into its answers and that must never
// come back out of the exporter: in a result, a message or a failure.
const plant = "PLANTED-RECEIVER-TEXT-7f3a"

// tlsReceiver starts a TLS receiver and an exporter that trusts it.
func tlsReceiver(t *testing.T, h http.HandlerFunc) (*httptest.Server, *Exporter) {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return srv, NewExporter(ExporterOptions{AllowPrivate: true, RootCAs: pool, Timeout: 2 * time.Second})
}

func auth(pairs ...string) db.TelemetryAuth {
	var list []db.TelemetryHeader
	for i := 0; i+1 < len(pairs); i += 2 {
		list = append(list, db.TelemetryHeader{Name: pairs[i], Value: pairs[i+1]})
	}
	return db.NewTelemetryAuth(list)
}

// TestPostClasses: every answer of a receiver is a class, a status and a fixed
// text; the planted text the receiver puts in its body and in its headers is nowhere
// in the result, whatever the class.
func TestPostClasses(t *testing.T) {
	tests := []struct {
		name     string
		status   int
		header   map[string]string
		body     string
		class    Class
		retry    bool
		rejected int
		after    time.Duration
	}{
		{name: "ok empty", status: 200, class: ClassOK},
		{name: "ok object", status: 202, body: `{}`, class: ClassOK},
		{name: "ok garbage", status: 200, body: plant, class: ClassOK},
		{name: "partial logs", status: 200, body: `{"partialSuccess":{"rejectedLogRecords":"3","errorMessage":"` + plant + `"}}`, class: ClassRejected, rejected: 3},
		{name: "partial points number", status: 200, body: `{"partialSuccess":{"rejectedDataPoints":7}}`, class: ClassRejected, rejected: 7},
		{name: "partial zero", status: 200, body: `{"partialSuccess":{"rejectedLogRecords":0,"errorMessage":"` + plant + `"}}`, class: ClassOK},
		{name: "partial not a number", status: 200, body: `{"partialSuccess":{"rejectedLogRecords":"` + plant + `"}}`, class: ClassOK},
		{name: "401", status: 401, body: plant, class: ClassAuth},
		{name: "403", status: 403, body: plant, class: ClassAuth},
		{name: "400", status: 400, body: plant, class: ClassClient},
		{name: "404", status: 404, body: plant, class: ClassClient},
		{name: "413", status: 413, body: plant, class: ClassClient},
		{name: "408", status: 408, body: plant, class: ClassTimeout, retry: true},
		{name: "429", status: 429, body: plant, class: ClassRateLimited, retry: true},
		{name: "429 after", status: 429, header: map[string]string{"Retry-After": "7"}, class: ClassRateLimited, retry: true, after: 7 * time.Second},
		{name: "503", status: 503, body: plant, class: ClassServer, retry: true},
		{name: "503 after capped", status: 503, header: map[string]string{"Retry-After": "10800"}, class: ClassServer, retry: true, after: RetryCap},
		{name: "502", status: 502, class: ClassServer, retry: true},
		{name: "504", status: 504, class: ClassServer, retry: true},
		{name: "500", status: 500, body: plant, class: ClassServerError},
		{name: "301", status: 301, header: map[string]string{"Location": "https://example.com/" + plant}, class: ClassRedirect},
		{name: "307", status: 307, header: map[string]string{"Location": "https://203.0.113.9/"}, class: ClassRedirect},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv, exp := tlsReceiver(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Planted", plant)
				w.Header().Set("Www-Authenticate", plant)
				for k, v := range tt.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			})
			res := exp.Post(t.Context(), srv.URL, PathLogs, auth(), []byte(`{}`))
			if res.Class != tt.class || res.Status != tt.status || res.Retry() != tt.retry || res.Rejected != tt.rejected {
				t.Fatalf("%+v, want class %s status %d retry %v rejected %d", res, tt.class, tt.status, tt.retry, tt.rejected)
			}
			if tt.after != 0 && res.RetryAfter != tt.after {
				t.Fatalf("retry after %v, want %v", res.RetryAfter, tt.after)
			}
			shown := res.Message()
			if f := res.Failure(); f != nil {
				shown += " " + f.Message
			}
			if strings.Contains(shown, plant) || strings.Contains(shown, srv.URL) {
				t.Fatalf("the result shows the receiver's text or its address: %q", shown)
			}
			if res.Accepted() != (res.Failure() == nil) {
				t.Fatalf("accepted %v but failure %v", res.Accepted(), res.Failure())
			}
		})
	}
}

// TestPostRetryAfterForms: seconds, an HTTP date and rubbish.
func TestPostRetryAfterForms(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		header string
		want   time.Duration
	}{
		{"", 0}, {"0", 0}, {"-5", 0}, {"7", 7 * time.Second}, {"  30 ", 30 * time.Second},
		{"86400", RetryCap}, {"99999999999999999999", 0},
		{now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second},
		{now.Add(-time.Minute).Format(http.TimeFormat), 0},
		{now.Add(3 * time.Hour).Format(http.TimeFormat), RetryCap},
		{"soon", 0},
	}
	for _, tt := range tests {
		if got := retryAfter(tt.header, now); got != tt.want {
			t.Errorf("Retry-After %q = %v, want %v", tt.header, got, tt.want)
		}
	}
}

// TestPostSendsHeadersAndPath: the request goes to endpoint+path with the
// account's headers and the fixed ones; a header the account set cannot replace
// the content type.
func TestPostSendsHeadersAndPath(t *testing.T) {
	var got http.Header
	var path, method, body string
	srv, exp := tlsReceiver(t, func(w http.ResponseWriter, r *http.Request) {
		got, path, method = r.Header.Clone(), r.URL.Path, r.Method
		b := make([]byte, 64)
		n, _ := r.Body.Read(b)
		body = string(b[:n])
		w.WriteHeader(200)
	})
	res := exp.Post(t.Context(), srv.URL, PathMetrics, auth("x-api-key", "k-123", "authorization", "Bearer abc"), []byte(`{"a":1}`))
	if !res.Accepted() || path != "/v1/metrics" || method != http.MethodPost || body != `{"a":1}` {
		t.Fatalf("%+v %s %s %q", res, method, path, body)
	}
	if got.Get("X-Api-Key") != "k-123" || got.Get("Authorization") != "Bearer abc" ||
		got.Get("Content-Type") != "application/json" || got.Get("User-Agent") != "bbraft-telemetry" {
		t.Fatalf("headers %v", got)
	}
}

// TestPostReadsAtMost64KiB: an answer of 100 MiB is read only to the limit, and the
// request does not hang on it.
func TestPostReadsAtMost64KiB(t *testing.T) {
	var written atomic.Int64
	srv, exp := tlsReceiver(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		chunk := []byte(strings.Repeat("x", 32<<10))
		for range 3200 { // 100 MiB
			n, err := w.Write(chunk)
			written.Add(int64(n))
			if err != nil {
				return
			}
		}
	})
	start := time.Now()
	res := exp.Post(t.Context(), srv.URL, PathLogs, auth(), []byte(`{}`))
	if !res.Accepted() || time.Since(start) > 2*time.Second {
		t.Fatalf("%+v after %v", res, time.Since(start))
	}
	if written.Load() >= 100<<20 {
		t.Fatalf("the receiver could write all of its %d bytes", written.Load())
	}
}

// TestPostRefusedDestinations: a private address, a port that is not 443 or 4318, and a
// name that does not resolve are classes of their own, with no address in the text.
func TestPostRefusedDestinations(t *testing.T) {
	exp := NewExporter(ExporterOptions{Timeout: time.Second})
	tests := []struct {
		endpoint string
		class    Class
	}{
		{"https://127.0.0.1", ClassAddress},
		{"https://10.0.0.7", ClassAddress},
		{"https://[::1]", ClassAddress},
		{"https://203.0.113.5:80", ClassPort},
		{"https://203.0.113.5:22", ClassPort},
		{"https://203.0.113.5:4317", ClassPort},
	}
	for _, tt := range tests {
		res := exp.Post(t.Context(), tt.endpoint, PathLogs, auth(), []byte(`{}`))
		if res.Class != tt.class || res.Retry() || strings.Contains(res.Message(), "203.0.113") {
			t.Errorf("%s: %+v (%q)", tt.endpoint, res, res.Message())
		}
	}
}

// TestPostCanceledAndTimeout: a context that ends is "canceled" (nothing known), a
// receiver that does not answer in time is a timeout, and one that closes the
// connection is a connection failure.
func TestPostCanceledAndTimeout(t *testing.T) {
	release := make(chan struct{})
	srv, exp := tlsReceiver(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/logs" {
			<-release
		}
		hj, _ := w.(http.Hijacker)
		c, _, _ := hj.Hijack()
		c.Close()
	})
	t.Cleanup(func() { close(release) })
	exp.client.Timeout = 200 * time.Millisecond
	if res := exp.Post(t.Context(), srv.URL, PathLogs, auth(), []byte(`{}`)); res.Class != ClassTimeout || !res.Retry() {
		t.Fatalf("hanging receiver: %+v", res)
	}
	exp.client.Timeout = 2 * time.Second
	if res := exp.Post(t.Context(), srv.URL, PathMetrics, auth(), []byte(`{}`)); res.Class != ClassConnection || !res.Retry() {
		t.Fatalf("closed connection: %+v", res)
	}
	canceled, stop := withCancel(t.Context())
	stop()
	if res := exp.Post(canceled, srv.URL, PathMetrics, auth(), []byte(`{}`)); res.Class != ClassCanceled {
		t.Fatalf("canceled: %+v", res)
	}
}

// TestPostTLS: a certificate the exporter does not trust is a TLS failure, not retried.
func TestPostTLS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	t.Cleanup(srv.Close)
	exp := NewExporter(ExporterOptions{AllowPrivate: true, Timeout: time.Second}) // system roots only
	res := exp.Post(t.Context(), srv.URL, PathLogs, auth(), []byte(`{}`))
	if res.Class != ClassTLS || res.Retry() {
		t.Fatalf("%+v", res)
	}
}

// TestPostNames: a name that does not resolve is a DNS failure (retried: DNS comes
// back), and one that resolves to a private address is refused at the dial, whatever
// the URL check saw.
func TestPostNames(t *testing.T) {
	lookup := func(answer []netip.Addr, err error) func(context.Context, string) ([]netip.Addr, error) {
		return func(context.Context, string) ([]netip.Addr, error) { return answer, err }
	}
	gone := NewExporter(ExporterOptions{Timeout: time.Second, Lookup: lookup(nil, errors.New("no such host "+plant))})
	res := gone.Post(t.Context(), "https://otlp.example.com", PathLogs, auth(), []byte(`{}`))
	if res.Class != ClassDNS || !res.Retry() || strings.Contains(res.Message(), plant) {
		t.Fatalf("unresolvable: %+v (%q)", res, res.Message())
	}
	private := NewExporter(ExporterOptions{Timeout: time.Second, Lookup: lookup([]netip.Addr{netip.MustParseAddr("10.1.2.3")}, nil)})
	res = private.Post(t.Context(), "https://otlp.example.com", PathLogs, auth(), []byte(`{}`))
	if res.Class != ClassAddress || res.Retry() {
		t.Fatalf("private answer: %+v", res)
	}
}

// TestPostRequestThatCannotBeBuilt: a URL that Go cannot make a request of is our fault, not the receiver's:
// class internal, nothing retried, nothing of the URL in the text.
func TestPostRequestThatCannotBeBuilt(t *testing.T) {
	exp := NewExporter(ExporterOptions{AllowPrivate: true, Timeout: time.Second})
	res := exp.Post(t.Context(), "https://exa mple.com", PathLogs, auth(), []byte(`{}`))
	if res.Class != ClassInternal || res.Retry() || strings.Contains(res.Message(), "exa mple") {
		t.Fatalf("%+v (%q)", res, res.Message())
	}
}
