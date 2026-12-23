package outbound_test

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// outboundTestReceiver is a TLS receiver on loopback reachable as
// https://example.com:<port> through a client's lookup; example.com is in
// httptest's certificate.
type outboundTestReceiver struct {
	srv  *httptest.Server
	url  string
	port int
	hits atomic.Int64
}

func newOutboundTestReceiver(t *testing.T, h http.HandlerFunc) *outboundTestReceiver {
	t.Helper()
	r := &outboundTestReceiver{}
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
	r.url = "https://example.com:" + u.Port() + "/hook"
	return r
}

// options reach the receiver: private targets allowed, its certificate trusted.
func (r *outboundTestReceiver) options() outbound.Options {
	pool := r.srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	return outbound.Options{
		Rules:   outbound.Rules{AllowPrivate: true},
		RootCAs: pool,
		Lookup:  outboundTestLookup("127.0.0.1"),
	}
}

// outboundTestLookup answers every name with addrs.
func outboundTestLookup(addrs ...string) func(context.Context, string) ([]netip.Addr, error) {
	return func(context.Context, string) ([]netip.Addr, error) {
		out := make([]netip.Addr, 0, len(addrs))
		for _, a := range addrs {
			out = append(out, netip.MustParseAddr(a))
		}
		return out, nil
	}
}

func outboundTestGet(ctx context.Context, c *http.Client, u string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	return c.Do(req)
}

// TestClientReaches: the client reaches a receiver once private targets are
// allowed, through a name and through a literal address.
func TestClientReaches(t *testing.T) {
	r := newOutboundTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {})
	c := outbound.NewClient(r.options())
	for _, u := range []string{r.url, r.srv.URL + "/hook"} {
		resp, err := outboundTestGet(t.Context(), c, u)
		if err != nil {
			t.Fatalf("GET %s: %v", u, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s: status %d", u, resp.StatusCode)
		}
	}
}

// TestClientDefaults: the timeout is 5 s without the option, the proxy hook is
// off and TLS 1.1 and older is refused.
func TestClientDefaults(t *testing.T) {
	c := outbound.NewClient(outbound.Options{})
	if c.Timeout != 5*time.Second {
		t.Fatalf("default timeout = %v", c.Timeout)
	}
	if got := outbound.NewClient(outbound.Options{Timeout: time.Second}).Timeout; got != time.Second {
		t.Fatalf("timeout option = %v", got)
	}
	tr := c.Transport.(*http.Transport)
	if tr.Proxy != nil {
		t.Fatal("the transport has a proxy hook")
	}
	if tr.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("min TLS version = %#x", tr.TLSClientConfig.MinVersion)
	}
}

// outboundTestProtocols runs f against a receiver that speaks HTTP/1.1 and one
// that speaks HTTP/2, and checks that each request came that way.
func outboundTestProtocols(t *testing.T, h http.HandlerFunc, f func(t *testing.T, c *http.Client, u string)) {
	t.Helper()
	for _, tt := range []struct {
		name  string
		http2 bool
		proto int
	}{{"HTTP/1.1", false, 1}, {"HTTP/2", true, 2}} {
		t.Run(tt.name, func(t *testing.T) {
			var other atomic.Int64
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.ProtoMajor != tt.proto {
					other.Add(1)
				}
				h(w, req)
			}))
			srv.EnableHTTP2 = tt.http2
			srv.StartTLS()
			t.Cleanup(srv.Close)
			f(t, outbound.NewClient(outbound.Options{
				Rules:   outbound.Rules{AllowPrivate: true},
				RootCAs: srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs,
			}), srv.URL)
			if n := other.Load(); n != 0 {
				t.Fatalf("%d requests did not come over %s", n, tt.name)
			}
		})
	}
}

// TestClientHeaderLimit: a response whose header is larger than 64 KiB is an
// error; one with a large but allowed header is returned.
func TestClientHeaderLimit(t *testing.T) {
	outboundTestProtocols(t, func(w http.ResponseWriter, req *http.Request) {
		n, err := strconv.Atoi(req.URL.Query().Get("kib"))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for i := range n {
			w.Header().Set("X-Filler-"+strconv.Itoa(i), strings.Repeat("a", 1<<10))
		}
	}, func(t *testing.T, c *http.Client, u string) {
		resp, err := outboundTestGet(t.Context(), c, u+"/?kib=32")
		if err != nil {
			t.Fatalf("a header of 32 KiB: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || len(resp.Header.Get("X-Filler-31")) != 1<<10 {
			t.Fatalf("a header of 32 KiB: status %d, %d header lines", resp.StatusCode, len(resp.Header))
		}
		for _, kib := range []string{"80", "4096"} {
			resp, err := outboundTestGet(t.Context(), c, u+"/?kib="+kib)
			if err == nil {
				_ = resp.Body.Close()
				t.Errorf("a header of %s KiB was accepted (status %d, %d header lines)", kib, resp.StatusCode, len(resp.Header))
			}
		}
	})
}

// TestClientNoCompression: the client does not ask for a compressed answer, and
// one that comes compressed anyway is handed over as it was sent.
func TestClientNoCompression(t *testing.T) {
	var packed bytes.Buffer
	zw := gzip.NewWriter(&packed)
	if _, err := zw.Write(make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	outboundTestProtocols(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("X-Asked-For", req.Header.Get("Accept-Encoding"))
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(packed.Bytes())
	}, func(t *testing.T, c *http.Client, u string) {
		resp, err := outboundTestGet(t.Context(), c, u)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if asked := resp.Header.Get("X-Asked-For"); asked != "" {
			t.Errorf("the request asked for %q", asked)
		}
		if resp.Uncompressed || resp.Header.Get("Content-Encoding") != "gzip" || !bytes.Equal(body, packed.Bytes()) {
			t.Errorf("the body was decoded: %d bytes, %d were sent", len(body), packed.Len())
		}
	})
}

// TestClientRefusesOldTLS: a receiver that speaks TLS 1.1 at most is not
// reached.
func TestClientRefusesOldTLS(t *testing.T) {
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	opts := outbound.Options{
		Rules:   outbound.Rules{AllowPrivate: true},
		RootCAs: srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs,
		Timeout: 2 * time.Second,
	}
	resp, err := outboundTestGet(t.Context(), outbound.NewClient(opts), srv.URL)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("reached a TLS 1.1 receiver")
	}
}

// TestClientNoRedirects: a 3xx answer is returned as it is; the target of the
// redirect is never requested, whatever it is.
func TestClientNoRedirects(t *testing.T) {
	elsewhere := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	for _, status := range []int{301, 302, 307, 308} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			r := newOutboundTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", elsewhere.srv.URL+"/private")
				w.WriteHeader(status)
			})
			before := elsewhere.hits.Load()
			resp, err := outboundTestGet(t.Context(), outbound.NewClient(r.options()), r.url)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != status || resp.Header.Get("Location") == "" {
				t.Fatalf("status %d, location %q", resp.StatusCode, resp.Header.Get("Location"))
			}
			if r.hits.Load() != 1 || elsewhere.hits.Load() != before {
				t.Fatalf("receiver %d requests, redirect target %d new ones", r.hits.Load(), elsewhere.hits.Load()-before)
			}
		})
	}
}

// TestClientRedirectToPrivateAddress: a receiver that answers 302 to a private
// address (the metadata address) is not followed: the client returns the 302.
// The client here may reach the loopback receiver (AllowPrivate), so the test
// shows that the redirect is not followed, not that the dial would refuse it;
// TestClientRefusesAtDial shows the dial refusing that address.
func TestClientRedirectToPrivateAddress(t *testing.T) {
	r := newOutboundTestReceiver(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "https://169.254.169.254/latest/meta-data/")
		w.WriteHeader(http.StatusFound)
	})
	resp, err := outboundTestGet(t.Context(), outbound.NewClient(r.options()), r.url)
	if err != nil {
		t.Fatalf("a redirect was followed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

// TestClientIgnoresProxyEnvironment: HTTPS_PROXY and https_proxy, set to a
// local server, have no effect.
func TestClientIgnoresProxyEnvironment(t *testing.T) {
	var proxied atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxied.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxy.Close()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("https_proxy", proxy.URL)
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("ALL_PROXY", proxy.URL)
	t.Setenv("NO_PROXY", "")
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	resp, err := outboundTestGet(t.Context(), outbound.NewClient(r.options()), r.url)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if proxied.Load() != 0 || r.hits.Load() != 1 {
		t.Fatalf("%d requests through the proxy, %d at the receiver", proxied.Load(), r.hits.Load())
	}
}

// TestClientRefusesAtDial: every refusal is found with errors.Is on the error
// the client returns, and nothing reaches the receiver. The addresses are
// answers to a name that passes the URL check, so only the dial can stop them.
func TestClientRefusesAtDial(t *testing.T) {
	tests := []struct {
		name   string
		rules  outbound.Rules
		lookup []string
		port   string // empty: the receiver's
		want   error
	}{
		{"loopback", outbound.Rules{}, []string{"127.0.0.1"}, "", outbound.ErrAddressNotAllowed},
		{"private", outbound.Rules{}, []string{"10.1.2.3"}, "443", outbound.ErrAddressNotAllowed},
		{"metadata", outbound.Rules{}, []string{"169.254.169.254"}, "443", outbound.ErrAddressNotAllowed},
		{"private with the option", outbound.Rules{Ports: []uint16{443, 4318}}, []string{"10.1.2.3"}, "4318", outbound.ErrAddressNotAllowed},
		// Several answers: a private one anywhere in the list never gets a connection.
		{"private first", outbound.Rules{}, []string{"10.1.2.3", "127.0.0.1"}, "443", outbound.ErrAddressNotAllowed},
		// IPv4 inside IPv6.
		{"mapped", outbound.Rules{}, []string{"::ffff:127.0.0.1"}, "443", outbound.ErrAddressNotAllowed},
		{"mapped metadata", outbound.Rules{}, []string{"::ffff:169.254.169.254"}, "443", outbound.ErrAddressNotAllowed},
		{"nat64", outbound.Rules{}, []string{"64:ff9b::a9fe:a9fe"}, "443", outbound.ErrAddressNotAllowed},
		{"nat64 local-use", outbound.Rules{}, []string{"64:ff9b:1::a01:203"}, "443", outbound.ErrAddressNotAllowed},
		{"6to4", outbound.Rules{}, []string{"2002:7f00:1::1"}, "443", outbound.ErrAddressNotAllowed},
		{"6to4 private", outbound.Rules{}, []string{"2002:a01:203::1"}, "443", outbound.ErrAddressNotAllowed},
		{"teredo", outbound.Rules{}, []string{"2001:0:4136:e378:8000:63bf:3fff:fdd2"}, "443", outbound.ErrAddressNotAllowed},
		{"teredo around a public address", outbound.Rules{}, []string{"2001:0:808:808::1"}, "443", outbound.ErrAddressNotAllowed},
		// Ports, refused before any packet leaves.
		{"4318 without the option", outbound.Rules{}, []string{"203.0.113.10"}, "4318", outbound.ErrPortNotAllowed},
		{"80", outbound.Rules{Ports: []uint16{443, 4318}}, []string{"203.0.113.10"}, "80", outbound.ErrPortNotAllowed},
		{"22", outbound.Rules{Ports: []uint16{443, 4318}}, []string{"203.0.113.10"}, "22", outbound.ErrPortNotAllowed},
		{"4317", outbound.Rules{Ports: []uint16{443, 4318}}, []string{"203.0.113.10"}, "4317", outbound.ErrPortNotAllowed},
		// The option is the whole list: it replaces 443.
		{"443 not listed", outbound.Rules{Ports: []uint16{4318}}, []string{"203.0.113.10"}, "443", outbound.ErrPortNotAllowed},
		{"no answer", outbound.Rules{}, nil, "443", outbound.ErrLookup},
	}
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := outbound.Options{
				Rules:   tt.rules,
				RootCAs: r.options().RootCAs,
				Lookup:  outboundTestLookup(tt.lookup...),
				Timeout: 2 * time.Second,
			}
			port := cmp.Or(tt.port, strconv.Itoa(r.port))
			start := time.Now()
			resp, err := outboundTestGet(t.Context(), outbound.NewClient(opts), "https://example.com:"+port+"/hook")
			if err == nil {
				_ = resp.Body.Close()
				t.Fatalf("status %d: the request was made", resp.StatusCode)
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want %v", err, tt.want)
			}
			if elapsed := time.Since(start); elapsed > time.Second {
				t.Fatalf("took %v: the refusal came after a connect attempt", elapsed)
			}
		})
	}
	if r.hits.Load() != 0 {
		t.Fatalf("the receiver got %d requests", r.hits.Load())
	}
}

// TestClientRebinding: a name that passes the URL check and resolves to a
// public address when it is registered resolves to a private one when it is
// dialed; the dial is refused and nothing reaches the receiver. The check is on
// the address dialed, not on the answer the URL was accepted for.
func TestClientRebinding(t *testing.T) {
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	rules := outbound.Rules{}
	if _, err := rules.NormalizeURL("https://rebind.example.com/hook"); err != nil {
		t.Fatalf("the name is not accepted at registration: %v", err)
	}
	var calls atomic.Int64
	lookup := func(context.Context, string) ([]netip.Addr, error) {
		if calls.Add(1) == 1 {
			return []netip.Addr{netip.MustParseAddr("203.0.113.10")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
	}
	// The registration-time answer: public.
	if got, _ := lookup(t.Context(), "rebind.example.com"); !outbound.PublicAddr(got[0]) {
		t.Fatalf("the first answer %s is not public", got[0])
	}
	opts := r.options()
	opts.Rules = rules
	opts.Lookup = lookup
	opts.Timeout = 2 * time.Second
	_, err := outboundTestGet(t.Context(), outbound.NewClient(opts), r.url)
	if !errors.Is(err, outbound.ErrAddressNotAllowed) {
		t.Fatalf("error = %v, want %v", err, outbound.ErrAddressNotAllowed)
	}
	if calls.Load() != 2 || r.hits.Load() != 0 {
		t.Fatalf("%d lookups, %d requests at the receiver", calls.Load(), r.hits.Load())
	}
}

// TestClientAllowsPrivateWithTheRules: with AllowPrivate any port reaches a
// loopback receiver, including an IPv4-mapped answer.
func TestClientAllowsPrivateWithTheRules(t *testing.T) {
	r := newOutboundTestReceiver(t, func(http.ResponseWriter, *http.Request) {})
	opts := r.options()
	opts.Lookup = outboundTestLookup("::ffff:127.0.0.1")
	resp, err := outboundTestGet(t.Context(), outbound.NewClient(opts), r.url)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
}

// TestNormalizeURLAllowedPorts: the URL check with the ports option.
func TestNormalizeURLAllowedPorts(t *testing.T) {
	telemetry := outbound.Rules{Ports: []uint16{443, 4318}}
	tests := []struct {
		name  string
		rules outbound.Rules
		url   string
		want  string // empty: refused
		text  string // the error's text when refused
	}{
		{"default refuses 4318", outbound.Rules{}, "https://example.com:4318/v1/logs", "", "url must use port 443"},
		{"option allows 4318 and keeps it", telemetry, "https://Example.com:4318/v1/logs", "https://example.com:4318/v1/logs", ""},
		{"option allows 443 and drops it", telemetry, "https://example.com:443/v1/logs", "https://example.com/v1/logs", ""},
		{"option allows no port", telemetry, "https://example.com/v1/logs", "https://example.com/v1/logs", ""},
		{"option refuses 80", telemetry, "https://example.com:80/", "", "url must use port 443 or 4318"},
		{"option refuses 22", telemetry, "https://example.com:22/", "", "url must use port 443 or 4318"},
		{"option refuses 4317", telemetry, "https://example.com:4317/", "", "url must use port 443 or 4318"},
		{"option refuses 8443", telemetry, "https://example.com:8443/", "", "url must use port 443 or 4318"},
		{"option refuses a leading zero", telemetry, "https://example.com:04318/", "", "url must use port 443 or 4318"},
		{"option alone refuses the default", outbound.Rules{Ports: []uint16{4318}}, "https://example.com/", "", "url must use port 4318"},
		{"option alone refuses 443", outbound.Rules{Ports: []uint16{4318}}, "https://example.com:443/", "", "url must use port 4318"},
		{"three ports", outbound.Rules{Ports: []uint16{4318, 9000, 443}}, "https://example.com:80/", "", "url must use port 443, 4318 or 9000"},
		{"option does not allow private hosts", telemetry, "https://10.0.0.1:4318/", "", "url must point to a public address"},
		// Plain http is refused on every port.
		{"http 80", telemetry, "http://example.com:80/", "", "url must use https"},
		{"http 4318", telemetry, "http://example.com:4318/", "", "url must use https"},
		{"http default", telemetry, "http://example.com/", "", "url must use https"},
		{"http with private targets", outbound.Rules{AllowPrivate: true, Ports: []uint16{4318}}, "http://example.com:4318/", "", "url must use https"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.rules.NormalizeURL(tt.url)
			if tt.want == "" {
				if err == nil || err.Error() != tt.text {
					t.Fatalf("NormalizeURL(%q) = %q, %v; want the error %q", tt.url, got, err, tt.text)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("NormalizeURL(%q) = %q, %v; want %q", tt.url, got, err, tt.want)
			}
		})
	}
}

// TestNormalizeURLPortErrorMatches: a refused port matches ErrURLPort whatever
// its text, so callers can tell it from the other refusals.
func TestNormalizeURLPortErrorMatches(t *testing.T) {
	for _, rules := range []outbound.Rules{{}, {Ports: []uint16{443, 4318}}} {
		_, err := rules.NormalizeURL("https://example.com:80/")
		if !errors.Is(err, outbound.ErrURLPort) {
			t.Fatalf("rules %+v: %v does not match ErrURLPort", rules, err)
		}
		if _, err := rules.NormalizeURL("http://example.com/"); errors.Is(err, outbound.ErrURLPort) {
			t.Fatalf("rules %+v: a scheme refusal matches ErrURLPort", rules)
		}
	}
}

// TestImportsNothingOfOurs: the package imports no other package of this
// module, so every caller can use it without a cycle and no role's state can
// leak into it.
func TestImportsNothingOfOurs(t *testing.T) {
	const module = "github.com/nathabonfim59/bamboo-raft"
	files, err := filepath.Glob("*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source files: %v", err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imp := range f.Imports {
			if path, _ := strconv.Unquote(imp.Path.Value); strings.HasPrefix(path, module) {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
}
