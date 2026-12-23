package webhooks_test

import (
	"context"
	"crypto/hmac"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/testport"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// TestSignVector checks Sign against a value computed independently
// (Python's hmac module) for the same inputs.
func TestSignVector(t *testing.T) {
	got := webhooks.Sign("whsec_test_secret", "evt_0123456789abcdef0123456789abcdef", 1700000000,
		[]byte(`{"type":"sandbox.ready"}`))
	const want = "v1=1f12b0c298434780ce30e3168bde5d68469794cd4cb32fdd0a2958bae1e88f74"
	if got != want {
		t.Fatalf("Sign = %s, want %s", got, want)
	}
	if webhooks.Sign("whsec_other", "evt_0123456789abcdef0123456789abcdef", 1700000000, []byte(`{"type":"sandbox.ready"}`)) == want {
		t.Fatal("the signature does not depend on the secret")
	}
}

func TestRetryDelay(t *testing.T) {
	want := []time.Duration{10 * time.Second, 40 * time.Second, 160 * time.Second, 640 * time.Second,
		2560 * time.Second, time.Hour, time.Hour, time.Hour, time.Hour}
	for i, w := range want {
		if got := webhooks.RetryDelay(i + 1); got != w {
			t.Errorf("RetryDelay(%d) = %v, want %v", i+1, got, w)
		}
	}
}

// sendTestReceiver is a TLS receiver reachable as https://example.com:<port>
// through the sender's lookup; example.com is in httptest's certificate.
type sendTestReceiver struct {
	srv  *httptest.Server
	url  string
	port int
	hits atomic.Int64
}

func newSendTestReceiver(t *testing.T, h http.HandlerFunc) *sendTestReceiver {
	t.Helper()
	r := &sendTestReceiver{}
	r.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.hits.Add(1)
		h(w, req)
	}))
	t.Cleanup(r.srv.Close)
	u, err := url.Parse(r.srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	r.port, err = strconv.Atoi(u.Port())
	if err != nil {
		t.Fatal(err)
	}
	r.url = "https://example.com:" + u.Port() + "/hook?token=sendtestquery"
	return r
}

// sendTestLookup answers every name with addrs.
func sendTestLookup(addrs ...string) func(context.Context, string) ([]netip.Addr, error) {
	return func(context.Context, string) ([]netip.Addr, error) {
		out := make([]netip.Addr, 0, len(addrs))
		for _, a := range addrs {
			out = append(out, netip.MustParseAddr(a))
		}
		return out, nil
	}
}

// options returns sender options that reach the receiver with private
// targets allowed.
func (r *sendTestReceiver) options() webhooks.SenderOptions {
	pool := r.srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	return webhooks.SenderOptions{AllowPrivateTargets: true, RootCAs: pool, Lookup: sendTestLookup("127.0.0.1")}
}

func sendTestAttempt(u string) webhooks.Attempt {
	return webhooks.Attempt{
		DeliveryID: "evt_0123456789abcdef0123456789abcdef",
		EventType:  "sandbox.ready",
		Attempt:    3,
		URL:        u,
		Secret:     "whsec_sendtestsecret",
		Body:       []byte(`{"id":"evt_0123456789abcdef0123456789abcdef","type":"sandbox.ready"}`),
		Time:       time.Unix(1700000123, 0),
	}
}

// TestSenderRequest: one POST with the stored body, both header families
// with equal values, a signature that verifies, and our User-Agent.
func TestSenderRequest(t *testing.T) {
	var (
		mu     sync.Mutex
		header http.Header
		body   []byte
		method string
		path   string
	)
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		header, method, path = req.Header.Clone(), req.Method, req.URL.RequestURI()
		body, _ = io.ReadAll(req.Body)
		w.WriteHeader(http.StatusAccepted)
	})
	a := sendTestAttempt(r.url)
	out := webhooks.NewSender(r.options()).Send(t.Context(), a)
	if !out.Delivered || out.HTTPStatus != http.StatusAccepted || out.Error != "" {
		t.Fatalf("outcome = %+v", out)
	}
	mu.Lock()
	defer mu.Unlock()
	if method != http.MethodPost || path != "/hook?token=sendtestquery" || string(body) != string(a.Body) {
		t.Fatalf("request %s %s %s", method, path, body)
	}
	if header.Get("Content-Type") != "application/json" || header.Get("User-Agent") != "bbraft-webhooks" {
		t.Fatalf("content type %q, user agent %q", header.Get("Content-Type"), header.Get("User-Agent"))
	}
	want := map[string]string{
		"Event":     "sandbox.ready",
		"Delivery":  a.DeliveryID,
		"Timestamp": "1700000123",
		"Signature": webhooks.Sign(a.Secret, a.DeliveryID, 1700000123, a.Body),
		"Attempt":   "3",
	}
	for _, prefix := range []string{"X-Ascii-", "X-Bbraft-"} {
		for name, value := range want {
			if got := header.Values(prefix + name); len(got) != 1 || got[0] != value {
				t.Errorf("%s%s = %q, want %q", prefix, name, got, value)
			}
		}
	}
	// The receiver's check: recompute over what arrived.
	sig := webhooks.Sign(a.Secret, header.Get("X-Ascii-Delivery"), 1700000123, body)
	if !hmac.Equal([]byte(sig), []byte(header.Get("X-Ascii-Signature"))) {
		t.Fatal("the signature does not verify over the received body")
	}
}

// TestSenderStatuses: 2xx delivers; anything else, redirects included, is a
// failure named by its status, and a redirect is never followed.
func TestSenderStatuses(t *testing.T) {
	tests := []struct {
		status    int
		delivered bool
	}{
		{200, true}, {204, true}, {299, true},
		{301, false}, {302, false}, {307, false}, {308, false},
		{400, false}, {404, false}, {500, false}, {503, false},
	}
	for _, tt := range tests {
		t.Run(strconv.Itoa(tt.status), func(t *testing.T) {
			var followed atomic.Int64
			r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/elsewhere" {
					followed.Add(1)
					return
				}
				if tt.status >= 300 && tt.status < 400 {
					w.Header().Set("Location", "/elsewhere")
				}
				w.WriteHeader(tt.status)
			})
			out := webhooks.NewSender(r.options()).Send(t.Context(), sendTestAttempt(r.url))
			if out.Delivered != tt.delivered || out.HTTPStatus != tt.status {
				t.Fatalf("outcome = %+v", out)
			}
			if wantErr := "status " + strconv.Itoa(tt.status); !tt.delivered && out.Error != wantErr {
				t.Fatalf("error = %q, want %q", out.Error, wantErr)
			}
			if followed.Load() != 0 || r.hits.Load() != 1 {
				t.Fatalf("followed %d times, %d requests", followed.Load(), r.hits.Load())
			}
		})
	}
}

// TestSenderTimeout: a receiver slower than the timeout is a "timeout".
func TestSenderTimeout(t *testing.T) {
	release := make(chan struct{})
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-release:
		case <-req.Context().Done():
		}
	})
	defer close(release)
	opts := r.options()
	opts.Timeout = 200 * time.Millisecond
	start := time.Now()
	out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url))
	if out.Delivered || out.Error != webhooks.OutcomeTimeout || out.HTTPStatus != 0 {
		t.Fatalf("outcome = %+v", out)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("took %v with a 200ms timeout", elapsed)
	}
}

// TestSenderDefaultTimeoutIsFiveSeconds: without the option a stalled
// receiver is given up on after 5 s.
func TestSenderDefaultTimeoutIsFiveSeconds(t *testing.T) {
	if testing.Short() {
		t.Skip("waits 5 s")
	}
	release := make(chan struct{})
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		select {
		case <-release:
		case <-req.Context().Done():
		}
	})
	defer close(release)
	start := time.Now()
	out := webhooks.NewSender(r.options()).Send(t.Context(), sendTestAttempt(r.url))
	elapsed := time.Since(start)
	if out.Error != webhooks.OutcomeTimeout || elapsed < 4900*time.Millisecond || elapsed > 8*time.Second {
		t.Fatalf("outcome %+v after %v, want a timeout after 5 s", out, elapsed)
	}
}

// TestSenderReadsAtMost4KiB: the receiver sends 4 KiB and then stalls without
// ending the body. A sender that read further would wait for the timeout.
func TestSenderReadsAtMost4KiB(t *testing.T) {
	release := make(chan struct{})
	r := newSendTestReceiver(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Length", "1048576")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 4<<10))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-req.Context().Done():
		}
	})
	defer close(release)
	opts := r.options()
	opts.Timeout = 3 * time.Second
	start := time.Now()
	out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url))
	if !out.Delivered {
		t.Fatalf("outcome = %+v", out)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %v: the body was read past 4 KiB", elapsed)
	}
}

// TestSenderRefusesNonPublicAddresses: the address a name resolves to is
// checked when it is dialed, so a name registered as public that now
// resolves to a private address (DNS rebinding) is refused, and so is a
// literal one. Nothing reaches the receiver.
func TestSenderRefusesNonPublicAddresses(t *testing.T) {
	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	if _, err := webhooks.NormalizeURL("https://rebind.example.com/hook", false); err != nil {
		t.Fatalf("the name is not accepted at registration: %v", err)
	}
	for _, addr := range []string{
		"127.0.0.1", "10.1.2.3", "172.16.0.9", "192.168.1.1", "::1", "169.254.169.254", "100.64.0.1",
		"0.0.0.0", "::", "fc00::1", "fe80::1", "224.0.0.1", "::ffff:127.0.0.1", "::ffff:169.254.169.254",
		// IPv6 wrappings of non-public IPv4 addresses: NAT64, 6to4, Teredo.
		"64:ff9b::a9fe:a9fe", "64:ff9b::7f00:1", "64:ff9b:1::a01:203", "2002:a01:203::1", "2002:7f00:1::1",
		"2001:0:4136:e378:8000:63bf:3fff:fdd2",
	} {
		t.Run(addr, func(t *testing.T) {
			opts := r.options()
			opts.AllowPrivateTargets = false
			opts.Lookup = sendTestLookup(addr)
			opts.Timeout = 2 * time.Second
			sender := webhooks.NewSender(opts)
			for _, u := range []string{"https://rebind.example.com/hook", "https://example.com:" + strconv.Itoa(r.port) + "/hook"} {
				out := sender.Send(t.Context(), sendTestAttempt(u))
				if out.Delivered || out.Error != webhooks.OutcomeAddressNotAllowed {
					t.Fatalf("%s: outcome = %+v", u, out)
				}
			}
			literal := netip.MustParseAddr(addr)
			host := literal.String()
			if literal.Is6() {
				host = "[" + host + "]"
			}
			if out := sender.Send(t.Context(), sendTestAttempt("https://"+host+"/hook")); out.Error != webhooks.OutcomeAddressNotAllowed {
				t.Fatalf("literal address: outcome = %+v", out)
			}
		})
	}
	if r.hits.Load() != 0 {
		t.Fatalf("the receiver got %d requests", r.hits.Load())
	}
}

// TestSenderRebindingAmongAnswers: when a name answers a public and a private
// address, only the public one may be dialed.
func TestSenderRebindingAmongAnswers(t *testing.T) {
	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	opts := r.options()
	opts.AllowPrivateTargets = false
	// A documentation address on port 8443: refused for its port before any
	// packet leaves, then the loopback answer is refused for its address.
	opts.Lookup = sendTestLookup("203.0.113.10", "127.0.0.1")
	out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url))
	if out.Delivered || (out.Error != webhooks.OutcomePortNotAllowed && out.Error != webhooks.OutcomeAddressNotAllowed) {
		t.Fatalf("outcome = %+v", out)
	}
	if r.hits.Load() != 0 {
		t.Fatalf("the receiver got %d requests", r.hits.Load())
	}
}

// TestSenderPortRule: a public address on a port other than 443 is refused
// at connect time unless private targets are allowed.
func TestSenderPortRule(t *testing.T) {
	opts := webhooks.SenderOptions{Lookup: sendTestLookup("203.0.113.10"), Timeout: 2 * time.Second}
	start := time.Now()
	out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt("https://example.com:8443/hook"))
	if out.Error != webhooks.OutcomePortNotAllowed {
		t.Fatalf("outcome = %+v", out)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("took %v: the refusal came after a connect attempt", elapsed)
	}
}

// TestSenderAllowsPrivateWithTheFlag: the same loopback receiver is reached
// once private targets are allowed, through a name, a literal address and an
// IPv4-mapped answer.
func TestSenderAllowsPrivateWithTheFlag(t *testing.T) {
	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	for _, lookup := range []string{"127.0.0.1", "::ffff:127.0.0.1"} {
		opts := r.options()
		opts.Lookup = sendTestLookup(lookup)
		if out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url)); !out.Delivered {
			t.Fatalf("lookup %s: outcome = %+v", lookup, out)
		}
	}
	// The literal address is not in httptest's certificate for example.com,
	// but 127.0.0.1 is.
	if out := webhooks.NewSender(r.options()).Send(t.Context(), sendTestAttempt(r.srv.URL+"/hook")); !out.Delivered {
		t.Fatalf("literal address: outcome = %+v", out)
	}
}

// TestSenderFailureCategories: refused connections, unknown names,
// untrusted certificates and bad URLs get their own short category.
func TestSenderFailureCategories(t *testing.T) {
	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	// A port nothing listens on.
	port := strconv.Itoa(testport.Reserve(t, 1)[0])

	noRoots := r.options()
	noRoots.RootCAs = nil
	noName := r.options()
	noName.Lookup = func(context.Context, string) ([]netip.Addr, error) { return nil, nil }

	tests := []struct {
		name string
		opts webhooks.SenderOptions
		url  string
		want string
	}{
		{"connect refused", r.options(), "https://example.com:" + port + "/", webhooks.OutcomeConnectRefused},
		{"tls", noRoots, r.url, webhooks.OutcomeTLS},
		{"dns", noName, r.url, webhooks.OutcomeDNS},
		{"http", r.options(), "http://example.com/", webhooks.OutcomeInvalidURL},
		{"garbage", r.options(), "https://exa mple.com/", webhooks.OutcomeInvalidURL},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := webhooks.NewSender(tt.opts).Send(t.Context(), sendTestAttempt(tt.url))
			if out.Delivered || out.Error != tt.want {
				t.Fatalf("outcome = %+v, want %q", out, tt.want)
			}
		})
	}
}

// TestSenderIgnoresProxyEnvironment: HTTPS_PROXY is not used.
func TestSenderIgnoresProxyEnvironment(t *testing.T) {
	var proxied atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxied.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("https_proxy", proxy.URL)
	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	if out := webhooks.NewSender(r.options()).Send(t.Context(), sendTestAttempt(r.url)); !out.Delivered {
		t.Fatalf("outcome = %+v", out)
	}
	if proxied.Load() != 0 {
		t.Fatal("the request went through the proxy")
	}
}

// TestLoadRootCAs: no path is the system roots; a missing, empty or
// certificate-less file is an error; a PEM file makes its CA trusted.
func TestLoadRootCAs(t *testing.T) {
	if pool, err := webhooks.LoadRootCAs(""); pool != nil || err != nil {
		t.Fatalf("empty path = %v, %v", pool, err)
	}
	dir := t.TempDir()
	write := func(name string, data []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for name, path := range map[string]string{
		"missing":  filepath.Join(dir, "missing.pem"),
		"empty":    write("empty.pem", nil),
		"not pem":  write("junk.pem", []byte("not a certificate")),
		"bad cert": write("bad.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte{1, 2, 3}})),
	} {
		if _, err := webhooks.LoadRootCAs(path); err == nil {
			t.Errorf("%s: no error", name)
		}
	}

	r := newSendTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	caFile := write("ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: r.srv.Certificate().Raw}))
	pool, err := webhooks.LoadRootCAs(caFile)
	if err != nil {
		t.Fatal(err)
	}
	opts := r.options()
	opts.RootCAs = pool
	if out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url)); !out.Delivered {
		t.Fatalf("with the CA file: outcome = %+v", out)
	}
	opts.RootCAs = nil
	if out := webhooks.NewSender(opts).Send(t.Context(), sendTestAttempt(r.url)); out.Error != webhooks.OutcomeTLS {
		t.Fatalf("without it: outcome = %+v", out)
	}
}
