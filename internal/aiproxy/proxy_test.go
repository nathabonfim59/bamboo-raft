package aiproxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/llmmock"
	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// The proxy tests run the proxy in front of a recording upstream (httptest
// with TLS) that stands for every provider; a fake store answers the
// placeholder lookups and holds the keys.

const (
	aiproxySandbox   = "bx_aiproxytest01"
	aiproxySandbox2  = "bx_aiproxytest02"
	aiproxyCustomAPI = "MY_API"
	// aiproxyCustomSecret needs escaping in a query.
	aiproxyCustomSecret = "cs-secret+/=value"
)

var (
	aiproxyOwner   = uuid.NewV7()
	aiproxyProfile = uuid.NewV7()
	// aiproxyProfileOwner owns the profile: in an organization's sandbox it is
	// not the sandbox's owner.
	aiproxyProfileOwner = uuid.NewV7()
)

// aiproxyRealKey is the key of a credential in the fake store.
func aiproxyRealKey(credential string) string { return "sk-real-" + credential + "-0123456789" }

// aiproxyPlaceholder derives a placeholder of the shape the server gives.
func aiproxyPlaceholder(t *testing.T, sandbox, credential string) string {
	t.Helper()
	nonce := sha256.Sum256([]byte(sandbox + "/" + credential))
	ph, err := credprofiles.Placeholder(bytes.Repeat([]byte{7}, 32), aiproxyOwner, sandbox, 1, credential, nonce[:16])
	if err != nil {
		t.Fatal(err)
	}
	return ph
}

type aiproxyGrantAnswer struct {
	grant db.AIPlaceholderGrant
	err   error
}

// aiproxyFakeStore is the store of the tests.
type aiproxyFakeStore struct {
	mu      sync.Mutex
	answers map[string]aiproxyGrantAnswer
	keys    map[string]string
	apis    []db.CustomAPISecret
	lookups int
}

func (s *aiproxyFakeStore) AIPlaceholder(_ context.Context, ph string) (db.AIPlaceholderGrant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lookups++
	a, ok := s.answers[ph]
	if !ok {
		return db.AIPlaceholderGrant{}, db.ErrNotFound
	}
	return a.grant, a.err
}

func (s *aiproxyFakeStore) CredentialSecrets(_ context.Context, owner, profile uuid.UUID) (db.CredentialSecrets, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner != aiproxyProfileOwner {
		return db.CredentialSecrets{}, db.ErrNotFound
	}
	cs := db.CredentialSecrets{Profile: profile, Keys: map[string]db.SecretValue{}, CustomAPIs: slices.Clone(s.apis)}
	for k, v := range s.keys {
		cs.Keys[k] = db.SecretValue(v)
	}
	return cs, nil
}

func (s *aiproxyFakeStore) update(f func(s *aiproxyFakeStore)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

func (s *aiproxyFakeStore) lookupCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lookups
}

// aiproxyClock is a clock the tests move.
type aiproxyClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *aiproxyClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *aiproxyClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// aiproxyLogBuffer collects the proxy's log lines.
type aiproxyLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *aiproxyLogBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *aiproxyLogBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// aiproxyRecorded is one request the upstream received.
type aiproxyRecorded struct {
	method, path, query string
	header              http.Header
	body                []byte
}

// aiproxyHarness is the proxy in front of the recording upstream.
type aiproxyHarness struct {
	t     *testing.T
	store *aiproxyFakeStore
	sink  *MemorySink
	logs  *aiproxyLogBuffer
	clock *aiproxyClock
	proxy *Proxy
	front *httptest.Server
	up    *httptest.Server

	mu   sync.Mutex
	recs []aiproxyRecorded
}

// newAIProxyHarness starts the upstream (answering with respond, by default
// a small JSON body) and the proxy. opt may change the options; the clock is
// the real one unless it sets o.Now = h.clock.now.
func newAIProxyHarness(t *testing.T, respond http.HandlerFunc, opt func(h *aiproxyHarness, o *Options)) *aiproxyHarness {
	t.Helper()
	h := &aiproxyHarness{
		t:     t,
		store: &aiproxyFakeStore{answers: map[string]aiproxyGrantAnswer{}, keys: map[string]string{}},
		sink:  &MemorySink{},
		logs:  &aiproxyLogBuffer{},
		clock: &aiproxyClock{t: time.Unix(1_800_000_000, 0)},
	}
	if respond == nil {
		respond = func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	}
	h.up = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.recs = append(h.recs, aiproxyRecorded{method: r.Method, path: r.URL.EscapedPath(), query: r.URL.RawQuery,
			header: r.Header.Clone(), body: body})
		h.mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(body))
		respond(w, r)
	}))
	t.Cleanup(h.up.Close)
	transport := h.up.Client().Transport.(*http.Transport).Clone()
	transport.DisableCompression = true
	t.Cleanup(transport.CloseIdleConnections)
	origins := map[string]string{}
	for prefix := range providers {
		origins[prefix] = h.up.URL
	}
	h.store.apis = []db.CustomAPISecret{{Name: aiproxyCustomAPI, Value: db.SecretValue(aiproxyCustomSecret), BaseURL: h.up.URL + "/base"}}
	o := Options{
		Store:             h.store,
		Sink:              h.sink,
		Logger:            slog.New(slog.NewJSONHandler(h.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		ProviderTransport: transport,
		CustomTransport:   transport,
		Origins:           origins,
	}
	if opt != nil {
		opt(h, &o)
	}
	p, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	h.proxy = p
	h.front = httptest.NewServer(p)
	t.Cleanup(h.front.Close)
	return h
}

// grant makes a placeholder of the sandbox valid for the credential, and
// gives a provider credential its key.
func (h *aiproxyHarness) grant(sandbox, credential string) string {
	ph := aiproxyPlaceholder(h.t, sandbox, credential)
	h.store.update(func(s *aiproxyFakeStore) {
		s.answers[ph] = aiproxyGrantAnswer{grant: db.AIPlaceholderGrant{SandboxID: sandbox, Owner: aiproxyOwner,
			Profile: aiproxyProfile, ProfileOwner: aiproxyProfileOwner, Credential: credential}}
		if !strings.HasPrefix(credential, credprofiles.CustomCredentialPrefix) {
			s.keys[credential] = aiproxyRealKey(credential)
		}
	})
	return ph
}

// client is the harness's HTTP client: it adds no compression and follows
// no redirect.
func (h *aiproxyHarness) client() *http.Client {
	tr := &http.Transport{DisableCompression: true}
	h.t.Cleanup(tr.CloseIdleConnections)
	return &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// request builds a request to the proxy.
func (h *aiproxyHarness) request(method, path string, header http.Header, body string) *http.Request {
	h.t.Helper()
	var rd io.Reader = http.NoBody
	if body != "" {
		rd = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(h.t.Context(), method, h.front.URL+path, rd)
	if err != nil {
		h.t.Fatal(err)
	}
	maps.Copy(req.Header, header)
	return req
}

// do sends a request and reads the whole answer.
func (h *aiproxyHarness) do(method, path string, header http.Header, body string) (*http.Response, []byte) {
	h.t.Helper()
	res, err := h.client().Do(h.request(method, path, header, body))
	if err != nil {
		h.t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		h.t.Fatalf("reading the answer: %v", err)
	}
	return res, b
}

// ok sends a request that must be answered with a 2xx status, and fails the
// test with the status and the proxy's answer otherwise.
func (h *aiproxyHarness) ok(method, path string, header http.Header, body string) []byte {
	h.t.Helper()
	res, answer := h.do(method, path, header, body)
	if res.StatusCode/100 != 2 {
		h.t.Fatalf("%s %s: status %d: %s", method, path, res.StatusCode, answer)
	}
	return answer
}

// forwarded sends a request that must be answered with a 2xx status and
// reach the upstream, and returns what the upstream received.
func (h *aiproxyHarness) forwarded(method, path string, header http.Header, body string) aiproxyRecorded {
	h.t.Helper()
	n := len(h.records())
	h.ok(method, path, header, body)
	recs := h.records()
	if len(recs) != n+1 {
		h.t.Fatalf("%s %s: the upstream received %d requests, want 1", method, path, len(recs)-n)
	}
	return recs[n]
}

// waitRecords waits for the sink to hold n usage records and returns them.
// A request's usage is recorded after the client has its answer (all of a
// non-streamed one), so the test waits for it.
func (h *aiproxyHarness) waitRecords(n int) []Usage {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		recs := h.sink.Records()
		if len(recs) >= n || time.Now().After(deadline) {
			if len(recs) != n {
				h.t.Fatalf("%d usage records, want %d", len(recs), n)
			}
			return recs
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (h *aiproxyHarness) records() []aiproxyRecorded {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.recs)
}

// last returns the last request the upstream received.
func (h *aiproxyHarness) last() aiproxyRecorded {
	h.t.Helper()
	recs := h.records()
	if len(recs) == 0 {
		h.t.Fatal("the upstream received no request")
	}
	return recs[len(recs)-1]
}

func aiproxyBearer(ph string) http.Header {
	return http.Header{"Authorization": {"Bearer " + ph}, "Content-Type": {"application/json"}}
}

func aiproxyXAPIKey(ph string) http.Header {
	return http.Header{"X-Api-Key": {ph}, "Content-Type": {"application/json"}}
}

func aiproxySharedPrefix(a, b []byte) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

// Two turns of one conversation per wire shape. The parts are joined as
// head + messages + tail; turn 2 has more messages. Odd whitespace, escapes
// and member order are on purpose: none may change on the way.
var aiproxyTurns = []struct {
	name, prefix, credential, path string
	header                         func(string) http.Header
	head, tail                     string
	messages1, messages2           string
	// splice is what the proxy adds before the closing brace; key is
	// replaced by the sandbox's prompt_cache_key.
	splice string
}{
	{
		name: "anthropic messages", prefix: "anthropic", credential: "anthropic-api-key", path: "/anthropic/v1/messages",
		header: aiproxyXAPIKey,
		head: `{"model":"claude-test", "max_tokens":1024,"system":[{"type":"text","text":"Be terse.\u00e9 \"q\"",` +
			`"cache_control":{"type":"ephemeral"}}],"tools":[{"name":"bash","input_schema":{"type":"object",` +
			`"properties":{"z":{"type":"string"},"a":{"type":"number"}},"required":["z"]}}],` +
			`"metadata":{"user_id":"u-1"},"messages":[`,
		messages1: `{"role":"user","content":[{"type":"text","text":"first","cache_control":{"type":"ephemeral"}}]}`,
		messages2: `{"role":"user","content":[{"type":"text","text":"first"}]},{"role":"assistant","content":"ok"},` +
			`{"role":"user","content":[{"type":"text","text":"second","cache_control":{"type":"ephemeral"}}]}`,
		tail: "],\n  \"stream\": true}",
	},
	{
		name: "openai chat stream", prefix: "openai", credential: "openai-api-key", path: "/openai/v1/chat/completions",
		header: aiproxyBearer,
		head: `{"model":"gpt-test","tools":[{"type":"function","function":{"name":"bash","parameters":{"type":"object",` +
			`"properties":{"z":{},"a":{}}}}}],"user":"u-1","messages":[{"role":"system","content":"Be terse."},`,
		messages1: `{"role":"user","content":"first"}`,
		messages2: `{"role":"user","content":"first"},{"role":"assistant","content":"ok"},{"role":"user","content":"second"}`,
		tail:      `],"stream":true}`,
		splice:    `,"stream_options":{"include_usage":true},"prompt_cache_key":"KEY"`,
	},
	{
		name: "openai responses", prefix: "openai", credential: "openai-api-key", path: "/openai/v1/responses",
		header: aiproxyBearer,
		head: `{"model":"gpt-test","instructions":"Be terse.","prompt_cache_retention":"24h","safety_identifier":"s",` +
			`"tools":[{"type":"function","name":"bash","parameters":{}}],"input":[`,
		messages1: `{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]}`,
		messages2: `{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]},` +
			`{"type":"function_call_output","call_id":"c1","output":"done"}`,
		tail:   `],"stream":true,"store":false}`,
		splice: `,"prompt_cache_key":"KEY"`,
	},
	{
		// As the recorded Codex requests: the client's own key, left as
		// sent.
		name: "openai responses with the client's key", prefix: "openai", credential: "openai-api-key", path: "/openai/v1/responses",
		header:    aiproxyBearer,
		head:      `{"model":"gpt-test","prompt_cache_key":"01a2828f-922c-7c63-b772-523c37304d1c","input":[`,
		messages1: `{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]}`,
		messages2: `{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]},` +
			`{"type":"message","role":"user","content":[{"type":"input_text","text":"second"}]}`,
		tail: `],"stream":true}`,
	},
	{
		name: "deepseek chat stream", prefix: "deepseek", credential: "deepseek-api-key", path: "/deepseek/chat/completions",
		header:    aiproxyBearer,
		head:      `{"model":"deepseek-chat","messages":[`,
		messages1: `{"role":"user","content":"first"}`,
		messages2: `{"role":"user","content":"first"},{"role":"assistant","content":"ok"},{"role":"user","content":"second"}`,
		tail:      `],"stream":true}`,
		splice:    `,"stream_options":{"include_usage":true}`,
	},
}

// TestProxyTwoTurnsByteForByte: for each wire shape, two consecutive turns
// reach the provider byte for byte as the client sent them, but for the
// splice before the closing brace; the prefix the two turns share stays
// shared; the path is the provider's own.
func TestProxyTwoTurnsByteForByte(t *testing.T) {
	for _, tt := range aiproxyTurns {
		t.Run(tt.name, func(t *testing.T) {
			h := newAIProxyHarness(t, nil, nil)
			ph := h.grant(aiproxySandbox, tt.credential)
			splice := strings.ReplaceAll(tt.splice, "KEY", promptCacheKey(aiproxySandbox, ""))
			var client, forwarded [2][]byte
			for i, msgs := range []string{tt.messages1, tt.messages2} {
				body := tt.head + msgs + tt.tail
				res, _ := h.do(http.MethodPost, tt.path, tt.header(ph), body)
				if res.StatusCode != http.StatusOK {
					t.Fatalf("turn %d: status %d", i+1, res.StatusCode)
				}
				rec := h.last()
				want := body[:len(body)-1] + splice + "}"
				if string(rec.body) != want {
					t.Fatalf("turn %d forwarded\n%s\nwant\n%s", i+1, rec.body, want)
				}
				if wantPath := strings.TrimPrefix(tt.path, "/"+tt.prefix); rec.path != wantPath {
					t.Fatalf("turn %d: path %q, want %q", i+1, rec.path, wantPath)
				}
				if got := rec.header.Get("Content-Length"); got != "" && got != strconv.Itoa(len(want)) {
					t.Fatalf("turn %d: Content-Length %s, want %d", i+1, got, len(want))
				}
				client[i], forwarded[i] = []byte(body), rec.body
			}
			shared := aiproxySharedPrefix(client[0], client[1])
			if shared < len(tt.head) {
				t.Fatalf("the test's turns share only %d bytes", shared)
			}
			if !bytes.Equal(forwarded[0][:shared], forwarded[1][:shared]) || !bytes.Equal(forwarded[1][:shared], client[1][:shared]) {
				t.Fatal("the forwarded turns do not keep the client's shared prefix")
			}
		})
	}
}

// TestProxyHeadersUnchangedExceptAuth: every end-to-end header arrives as
// the client sent it, the auth header with the real key; hop-by-hop headers
// and those Connection names do not; nothing is added.
func TestProxyHeadersUnchangedExceptAuth(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	ph := h.grant(aiproxySandbox, "anthropic-api-key")
	sent := http.Header{
		"X-Api-Key":               {ph},
		"Anthropic-Version":       {"2023-06-01"},
		"Anthropic-Beta":          {"prompt-caching-2024-07-31,interleaved-thinking-2025-05-14"},
		"Content-Type":            {"application/json"},
		"User-Agent":              {"claude-cli/2.0.0 (external, cli)"},
		"Accept-Encoding":         {"br, gzip"},
		"Accept":                  {"text/event-stream"},
		"X-Session-Id":            {"s-1"},
		"Session_id":              {"s-2"},
		"Thread-Id":               {"t-1"},
		"X-Codex-Turn-State":      {"opaque-state"},
		"X-Codex-Turn-Metadata":   {`{"turn":1}`},
		"X-Client-Request-Id":     {"r-1"},
		"X-Stainless-Retry-Count": {"0"},
		"Connection":              {"keep-alive, X-Drop-Me"},
		"X-Drop-Me":               {"1"},
		"Proxy-Authorization":     {"Basic eA=="},
	}
	res, _ := h.do(http.MethodPost, "/anthropic/v1/messages", sent, `{"model":"m","messages":[]}`)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	got := h.last().header
	for name, vs := range sent {
		switch name {
		case "X-Api-Key":
			if g := got.Values(name); len(g) != 1 || g[0] != aiproxyRealKey("anthropic-api-key") {
				t.Errorf("x-api-key upstream is not the real key alone")
			}
		case "Connection", "X-Drop-Me", "Proxy-Authorization":
			if _, ok := got[name]; ok {
				t.Errorf("hop-by-hop header %s was forwarded", name)
			}
		default:
			if !slices.Equal(got.Values(name), vs) {
				t.Errorf("header %s = %q, want %q", name, got.Values(name), vs)
			}
		}
	}
	for name := range got {
		if _, ok := sent[name]; !ok && name != "Content-Length" {
			t.Errorf("header %s was added upstream", name)
		}
	}

	// The Bearer form, on a path that is not one of the three shapes.
	ph = h.grant(aiproxySandbox, "openai-api-key")
	rec := h.forwarded(http.MethodGet, "/openai/v1/models?limit=5", http.Header{"Authorization": {"bearer " + ph}, "User-Agent": {"pi/1"}}, "")
	if rec.header.Get("Authorization") != "bearer "+aiproxyRealKey("openai-api-key") || rec.path != "/v1/models" || rec.query != "limit=5" {
		t.Fatalf("bearer request forwarded as %s %s?%s", rec.method, rec.path, rec.query)
	}
}

// TestProxyPlaceholderOnlyInAuthHeader: the real key replaces the
// placeholder in the auth header only; elsewhere the placeholder stays, and
// the key appears nowhere else.
func TestProxyPlaceholderOnlyInAuthHeader(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	for _, tt := range []struct {
		name, credential, path string
		authName, authValue    string
	}{
		// A route and a body the proxy splices nothing into.
		{"bearer", "deepseek-api-key", "/deepseek/chat/completions", "Authorization", "Bearer "},
		{"x-api-key", "anthropic-api-key", "/anthropic/v1/messages", "X-Api-Key", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ph := h.grant(aiproxySandbox, tt.credential)
			key := aiproxyRealKey(tt.credential)
			header := http.Header{tt.authName: {tt.authValue + ph}, "X-Echo": {ph}, "X-Other": {"token " + ph}}
			if tt.authName == "X-Api-Key" {
				header["Authorization"] = []string{"Bearer not-a-placeholder"}
			}
			body := `{"model":"m","messages":[{"role":"user","content":"my key is ` + ph + `"}]}`
			rec := h.forwarded(http.MethodPost, tt.path+"?echo="+ph, header, body)
			if got := rec.header.Get(tt.authName); got != tt.authValue+key {
				t.Fatalf("auth header is not the real key")
			}
			if rec.header.Get("X-Echo") != ph || rec.header.Get("X-Other") != "token "+ph {
				t.Fatal("the placeholder in another header was changed")
			}
			if tt.authName == "X-Api-Key" && rec.header.Get("Authorization") != "Bearer not-a-placeholder" {
				t.Fatal("the other auth header was changed")
			}
			if rec.query != "echo="+ph {
				t.Fatal("the placeholder in the query was changed")
			}
			if string(rec.body) != body {
				t.Fatal("the body was changed")
			}
			for name, vs := range rec.header {
				for _, v := range vs {
					if strings.Contains(v, key) && name != tt.authName {
						t.Fatalf("the real key is in header %s", name)
					}
				}
			}
			if strings.Contains(rec.query, key) || bytes.Contains(rec.body, []byte(key)) {
				t.Fatal("the real key left the auth header")
			}
		})
	}
}

// TestProxyCustomAPI: the custom API's secret replaces its placeholder in
// headers and the query, never in the path or the body; the base URL is the
// registered one.
func TestProxyCustomAPI(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	ph := h.grant(aiproxySandbox, credprofiles.CustomCredential(aiproxyCustomAPI))
	body := `{"echo":"` + ph + `"}`
	res, _ := h.do(http.MethodPost, "/custom/"+aiproxyCustomAPI+"/v1/items/"+ph+"?key="+ph+"&x=1",
		http.Header{"X-Goog-Api-Key": {ph}, "X-Note": {"a " + ph + " b"}}, body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	rec := h.last()
	if rec.path != "/base/v1/items/"+ph {
		t.Fatalf("path %q: the placeholder in the path must stay", rec.path)
	}
	if rec.query != "key="+url.QueryEscape(aiproxyCustomSecret)+"&x=1" {
		t.Fatalf("query %q", rec.query)
	}
	if rec.header.Get("X-Goog-Api-Key") != aiproxyCustomSecret || rec.header.Get("X-Note") != "a "+aiproxyCustomSecret+" b" {
		t.Fatal("the secret is not in the headers")
	}
	if string(rec.body) != body {
		t.Fatal("the body was changed")
	}

	// The placeholder of a provider key does not open a custom API.
	other := h.grant(aiproxySandbox, "openai-api-key")
	n := len(h.records())
	res, _ = h.do(http.MethodGet, "/custom/"+aiproxyCustomAPI+"/v1", aiproxyBearer(other), "")
	if res.StatusCode != http.StatusUnauthorized || len(h.records()) != n {
		t.Fatalf("another credential's placeholder: status %d", res.StatusCode)
	}
}

// TestProxyCustomAPIDialChecked: without a test transport, a custom API is
// dialed through internal/outbound, which refuses a loopback address at
// dial time.
func TestProxyCustomAPIDialChecked(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) { o.CustomTransport = nil })
	ph := h.grant(aiproxySandbox, credprofiles.CustomCredential(aiproxyCustomAPI))
	res, body := h.do(http.MethodGet, "/custom/"+aiproxyCustomAPI+"/v1", http.Header{"X-Api-Key": {ph}}, "")
	if res.StatusCode != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", res.StatusCode)
	}
	if len(h.records()) != 0 {
		t.Fatal("the loopback upstream was reached")
	}
	if !strings.Contains(h.logs.String(), `"outcome":"address_not_allowed"`) {
		t.Fatal("the refusal is not logged as address_not_allowed")
	}
	if strings.Contains(string(body), "allow-private-custom-apis") {
		t.Fatalf("loopback is refused with the flag on too, yet the answer names it: %s", body)
	}
}

// TestProxyCustomAPIPrivateAddressNeedsTheFlag: a custom API whose name
// resolves to a private-network address is refused at dial time with the
// reason that names the flag, counted as an error; an address the flag never
// allows keeps the plain refusal, with the flag on or off; with the flag on a
// private address passes the dial check (the connect itself fails here).
func TestProxyCustomAPIPrivateAddressNeedsTheFlag(t *testing.T) {
	tests := []struct {
		name, addr string
		flag       bool
		outcome    string
		needsFlag  bool
	}{
		{"private flag off", "10.1.2.3", false, "private_not_allowed", true},
		{"unique local flag off", "fd12:3456::1", false, "private_not_allowed", true},
		{"cgnat flag off", "100.64.0.7", false, "private_not_allowed", true},
		{"loopback flag off", "127.0.0.1", false, "address_not_allowed", false},
		{"metadata flag off", "169.254.169.254", false, "address_not_allowed", false},
		{"loopback flag on", "127.0.0.1", true, "address_not_allowed", false},
		{"private flag on", "10.1.2.3", true, "upstream_error", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newAIProxyHarness(t, nil, func(h *aiproxyHarness, o *Options) {
				h.store.apis[0].BaseURL = "https://lan.example"
				o.AllowPrivateCustomAPIs = tt.flag
				o.CustomTransport = outbound.NewClient(outbound.Options{
					Rules:   outbound.Rules{AllowPrivateNetworks: tt.flag},
					Timeout: 300 * time.Millisecond,
					Lookup: func(context.Context, string) ([]netip.Addr, error) {
						return []netip.Addr{netip.MustParseAddr(tt.addr)}, nil
					},
				}).Transport
			})
			ph := h.grant(aiproxySandbox, credprofiles.CustomCredential(aiproxyCustomAPI))
			res, body := h.do(http.MethodGet, "/custom/"+aiproxyCustomAPI+"/v1", http.Header{"X-Api-Key": {ph}}, "")
			if res.StatusCode != http.StatusBadGateway {
				t.Fatalf("status %d, want 502", res.StatusCode)
			}
			if !strings.Contains(h.logs.String(), `"outcome":"`+tt.outcome+`"`) {
				t.Fatalf("outcome is not %s: %s", tt.outcome, h.logs.String())
			}
			if named := strings.Contains(string(body), "-aiproxy.allow-private-custom-apis"); named != tt.needsFlag {
				t.Fatalf("the answer names the flag = %v, want %v: %s", named, tt.needsFlag, body)
			}
			if recs := h.sink.Records(); len(recs) != 1 || !recs[0].Error {
				t.Fatalf("usage %+v: want one error", recs)
			}
		})
	}
}

// aiproxyErrorBody is both error shapes.
type aiproxyErrorBody struct {
	Type  string `json:"type"`
	Error struct {
		Type    string  `json:"type"`
		Message string  `json:"message"`
		Code    *string `json:"code"`
	} `json:"error"`
}

// TestProxyRefusalShapes: the proxy's own answers in the provider's shape,
// and none of them reaches the upstream.
func TestProxyRefusalShapes(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	anthropic := h.grant(aiproxySandbox, "anthropic-api-key")
	openai := h.grant(aiproxySandbox, "openai-api-key")
	blocked := h.grant(aiproxySandbox2, "openai-api-key")
	h.store.update(func(s *aiproxyFakeStore) {
		a := s.answers[blocked]
		a.err = db.ErrAIBlocked
		s.answers[blocked] = a
	})
	unknown := aiproxyPlaceholder(t, "bx_nobody", "openai-api-key")
	tests := []struct {
		name, method, path string
		header             http.Header
		status             int
		anthropic          bool
		errType, code      string
	}{
		{"unknown on anthropic", "POST", "/anthropic/v1/messages", aiproxyXAPIKey(unknown), 401, true, "authentication_error", ""},
		{"unknown on openai", "POST", "/openai/v1/chat/completions", aiproxyBearer(unknown), 401, false, "invalid_request_error", "invalid_api_key"},
		{"unknown on openrouter messages", "POST", "/openrouter/api/v1/messages", aiproxyBearer(unknown), 401, true, "authentication_error", ""},
		{"unknown on openrouter chat", "POST", "/openrouter/api/v1/chat/completions", aiproxyBearer(unknown), 401, false, "invalid_request_error", "invalid_api_key"},
		{"no placeholder", "POST", "/openai/v1/chat/completions", aiproxyBearer("sk-not-ours"), 401, false, "invalid_request_error", "invalid_api_key"},
		{"another credential's placeholder", "POST", "/anthropic/v1/messages", aiproxyXAPIKey(openai), 401, true, "authentication_error", ""},
		{"blocked on openai", "POST", "/openai/v1/responses", aiproxyBearer(blocked), 403, false, "invalid_request_error", "ai_access_blocked"},
		{"unknown route", "GET", "/nowhere/v1/models", aiproxyBearer(openai), 404, false, "invalid_request_error", "not_found"},
		{"custom name not valid", "GET", "/custom/lower/v1", aiproxyBearer(openai), 404, false, "invalid_request_error", "not_found"},
		{"dot segment", "GET", "/openai/v1/../admin", aiproxyBearer(openai), 400, false, "invalid_request_error", ""},
		{"escaped dot segment", "GET", "/openai/v1/%2e%2E/admin", aiproxyBearer(openai), 400, false, "invalid_request_error", ""},
		{"upgrade", "GET", "/anthropic/v1/messages", http.Header{"X-Api-Key": {anthropic}, "Upgrade": {"websocket"}, "Connection": {"Upgrade"}}, 400, true, "invalid_request_error", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n := len(h.records())
			res, body := h.do(tt.method, tt.path, tt.header, "")
			if res.StatusCode != tt.status {
				t.Fatalf("status %d, want %d: %s", res.StatusCode, tt.status, body)
			}
			var e aiproxyErrorBody
			if err := json.Unmarshal(body, &e); err != nil {
				t.Fatalf("body %s: %v", body, err)
			}
			if tt.anthropic != (e.Type == "error") || e.Error.Type != tt.errType || e.Error.Message == "" {
				t.Fatalf("body %s: want type %q in the %s shape", body, tt.errType, map[bool]string{true: "Anthropic", false: "OpenAI"}[tt.anthropic])
			}
			if !tt.anthropic && (tt.code == "") != (e.Error.Code == nil) || e.Error.Code != nil && *e.Error.Code != tt.code {
				t.Fatalf("body %s: want code %q", body, tt.code)
			}
			if len(h.records()) != n {
				t.Fatal("a refused request reached the upstream")
			}
		})
	}
}

// TestProxyLimitShapes: a limit answers 429 in the provider's shape with
// Retry-After, whichever limit it is.
func TestProxyLimitShapes(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) {
		o.Limits = Limits{PlaceholderBurst: 1, PlaceholderRate: 1e-9}
	})
	ph := h.grant(aiproxySandbox, "anthropic-api-key")
	if res, _ := h.do(http.MethodGet, "/anthropic/v1/models", aiproxyXAPIKey(ph), ""); res.StatusCode != 200 {
		t.Fatalf("first request: %d", res.StatusCode)
	}
	res, body := h.do(http.MethodGet, "/anthropic/v1/models", aiproxyXAPIKey(ph), "")
	var e aiproxyErrorBody
	_ = json.Unmarshal(body, &e)
	if res.StatusCode != 429 || res.Header.Get("Retry-After") == "" || e.Type != "error" || e.Error.Type != "rate_limit_error" {
		t.Fatalf("second request: %d %s", res.StatusCode, body)
	}
	ph2 := h.grant(aiproxySandbox, "openai-api-key")
	h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(ph2), "")
	res, body = h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(ph2), "")
	e = aiproxyErrorBody{}
	_ = json.Unmarshal(body, &e)
	if res.StatusCode != 429 || e.Error.Code == nil || *e.Error.Code != "rate_limit_exceeded" {
		t.Fatalf("openai shape: %d %s", res.StatusCode, body)
	}
}

// TestProxyAccountSwitchWithin5s: the key is read again after at most 5
// seconds, so a switch of the active account reaches the next request then.
func TestProxyAccountSwitchWithin5s(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(h *aiproxyHarness, o *Options) { o.Now = h.clock.now })
	ph := h.grant(aiproxySandbox, "openai-api-key")
	auth := func() string {
		return h.forwarded(http.MethodGet, "/openai/v1/models", aiproxyBearer(ph), "").header.Get("Authorization")
	}
	if got := auth(); got != "Bearer "+aiproxyRealKey("openai-api-key") {
		t.Fatal("first request: not the active key")
	}
	h.store.update(func(s *aiproxyFakeStore) { s.keys["openai-api-key"] = "sk-switched-account" })
	h.clock.advance(4 * time.Second)
	if got := auth(); got != "Bearer "+aiproxyRealKey("openai-api-key") {
		t.Fatal("within the cache: the key changed early")
	}
	h.clock.advance(time.Second)
	if got := auth(); got != "Bearer sk-switched-account" {
		t.Fatal("5 seconds after the switch: still the old key")
	}
}

// TestProxyLookupCacheExpires: a revoked placeholder works for at most 5
// seconds more; a block takes effect within 5 seconds too.
func TestProxyLookupCacheExpires(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(h *aiproxyHarness, o *Options) { o.Now = h.clock.now })
	ph := h.grant(aiproxySandbox, "openai-api-key")
	status := func() int {
		res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(ph), "")
		return res.StatusCode
	}
	if s := status(); s != 200 {
		t.Fatalf("valid: %d", s)
	}
	lookups := h.store.lookupCount()
	h.store.update(func(s *aiproxyFakeStore) {
		a := s.answers[ph]
		a.err = db.ErrAIBlocked
		s.answers[ph] = a
	})
	h.clock.advance(4900 * time.Millisecond)
	if s := status(); s != 200 || h.store.lookupCount() != lookups {
		t.Fatalf("within the cache: %d, %d lookups", s, h.store.lookupCount()-lookups)
	}
	h.clock.advance(200 * time.Millisecond)
	if s := status(); s != 403 {
		t.Fatalf("blocked after 5 s: %d", s)
	}
	h.store.update(func(s *aiproxyFakeStore) { delete(s.answers, ph) })
	h.clock.advance(5 * time.Second)
	if s := status(); s != 401 {
		t.Fatalf("revoked after 5 s: %d", s)
	}
}

// TestProxyStreamsUnbuffered: a chunk reaches the client before the
// provider sends the next.
func TestProxyStreamsUnbuffered(t *testing.T) {
	got1 := make(chan struct{})
	late := make(chan bool, 1)
	respond := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"n\":1}\n\n")
		http.NewResponseController(w).Flush()
		select {
		case <-got1:
			late <- false
		case <-time.After(5 * time.Second):
			late <- true
		case <-r.Context().Done():
			late <- true
			return
		}
		_, _ = io.WriteString(w, "data: {\"n\":2}\n\ndata: [DONE]\n\n")
	}
	h := newAIProxyHarness(t, respond, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	res, err := h.client().Do(h.request(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), `{"model":"m","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	br := bufio.NewReader(res.Body)
	var first string
	for !strings.HasSuffix(first, "\n\n") {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("reading the first event: %v", err)
		}
		first += line
	}
	close(got1)
	rest, err := io.ReadAll(br)
	if err != nil {
		t.Fatal(err)
	}
	if <-late {
		t.Fatal("the first chunk reached the client only after the provider sent the next")
	}
	if first+string(rest) != "data: {\"n\":1}\n\ndata: {\"n\":2}\n\ndata: [DONE]\n\n" {
		t.Fatalf("stream %q", first+string(rest))
	}
}

// TestProxyParserGarbageKeepsStream: an answer the parser cannot read
// reaches the client byte for byte, and its counts are absent.
func TestProxyParserGarbageKeepsStream(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	garbage := make([]byte, 200_000)
	for i := range garbage {
		garbage[i] = byte(rng.UintN(256))
	}
	garbage = append(garbage, "\n\ndata: {\"usage\":{\"prompt_tokens\":\"x\"}}\n\ndata: {bad\n\n"...)
	garbage = append(garbage, bytes.Repeat([]byte("z"), maxEventData+1)...)
	respond := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for chunk := range slices.Chunk(garbage, 4096) {
			_, _ = w.Write(chunk)
		}
	}
	h := newAIProxyHarness(t, respond, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	res, body := h.do(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), `{"model":"m","stream":true}`)
	if res.StatusCode != 200 || !bytes.Equal(body, garbage) {
		t.Fatalf("status %d, %d bytes of %d, equal %v", res.StatusCode, len(body), len(garbage), bytes.Equal(body, garbage))
	}
	u := h.waitRecords(1)[0]
	if u.Error || u.Input != nil || u.Output != nil || u.CacheRead != nil || u.CacheWrite != nil || u.Model != "m" {
		t.Fatalf("usage %+v", u)
	}
}

// TestProxyUsageThroughProxy: the counts of each wire shape, streamed and
// not, from the scripted provider through the proxy, with the request's
// model. A Chat stream without include_usage gets it spliced on the OpenAI
// route, so its counts arrive.
func TestProxyUsageThroughProxy(t *testing.T) {
	mock := llmmock.New(aiproxyMockScript(), llmmock.Options{})
	h := newAIProxyHarness(t, mock.Handler().ServeHTTP, func(h *aiproxyHarness, o *Options) {
		o.Origins["anthropic"] = h.up.URL + "/anthropic"
		o.Origins["openai"] = h.up.URL + "/openai"
	})
	phA := h.grant(aiproxySandbox, "anthropic-api-key")
	phO := h.grant(aiproxySandbox, "openai-api-key")
	for _, w := range aiproxyWires {
		for _, stream := range []bool{false, true} {
			t.Run(w.String()+map[bool]string{true: "/stream", false: "/body"}[stream], func(t *testing.T) {
				path, body := aiproxyMockRequest(w, stream)
				header := aiproxyBearer(phO)
				if w == wireMessages {
					header = aiproxyXAPIKey(phA)
				}
				if w == wireChat {
					body = strings.Replace(body, `"stream_options":{"include_usage":true},`, "", 1)
				}
				before := len(h.sink.Records())
				res, answer := h.do(http.MethodPost, path, header, body)
				if res.StatusCode != 200 {
					t.Fatalf("status %d: %s", res.StatusCode, answer)
				}
				recs := h.waitRecords(before + 1)
				u := recs[len(recs)-1]
				want := map[wire]string{wireMessages: "anthropic-api-key", wireChat: "openai-api-key", wireResponses: "openai-api-key"}[w]
				if u.Error || u.SandboxID != aiproxySandbox || u.Owner != aiproxyOwner || u.Profile != aiproxyProfile || u.ProfileOwner != aiproxyProfileOwner || u.Credential != want {
					t.Fatalf("usage %+v", u)
				}
				aiproxyCheckCounts(t, w, counts{model: u.Model, input: u.Input, output: u.Output, cacheRead: u.CacheRead, cacheWrite: u.CacheWrite})
			})
		}
	}
	// An HTTP error of the provider counts as an error.
	before := len(h.sink.Records())
	res, _ := h.do(http.MethodPost, "/anthropic/v1/nothing", aiproxyXAPIKey(phA), `{}`)
	recs := h.waitRecords(before + 1)
	if res.StatusCode != 404 || !recs[len(recs)-1].Error {
		t.Fatalf("a 404 of the provider: status %d, usage %+v", res.StatusCode, recs[len(recs)-1])
	}
}

// TestProxyRedirectNotFollowed: a redirect goes back to the client as it
// came; the proxy does not follow it.
func TestProxyRedirectNotFollowed(t *testing.T) {
	respond := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			http.Redirect(w, r, "/v1/elsewhere", http.StatusFound)
			return
		}
		_, _ = io.WriteString(w, "followed")
	}
	h := newAIProxyHarness(t, respond, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(ph), "")
	if res.StatusCode != http.StatusFound || res.Header.Get("Location") != "/v1/elsewhere" {
		t.Fatalf("status %d, location %q", res.StatusCode, res.Header.Get("Location"))
	}
	if n := len(h.records()); n != 1 {
		t.Fatalf("the upstream received %d requests: the redirect was followed", n)
	}
}

const (
	aiproxyIdleTimeout     = 2 * time.Second
	aiproxyIdleHeaderDelay = 400 * time.Millisecond
)

// TestProxyIdleTimeout: a stream the provider stops feeding ends after the
// idle timeout, cut, and counts as an error.
func TestProxyIdleTimeout(t *testing.T) {
	tests := []struct {
		name        string
		headerDelay time.Duration
	}{
		{name: "immediate_headers"},
		{name: "delayed_headers", headerDelay: aiproxyIdleHeaderDelay},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			respond := func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-time.After(tt.headerDelay):
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {}\n\n")
				http.NewResponseController(w).Flush()
				select {
				case <-r.Context().Done():
				case <-time.After(10 * time.Second):
				}
			}
			h := newAIProxyHarness(t, respond, func(_ *aiproxyHarness, o *Options) {
				o.Limits = Limits{IdleTimeout: aiproxyIdleTimeout}
			})
			ph := h.grant(aiproxySandbox, "openai-api-key")
			start := time.Now()
			res, err := h.client().Do(h.request(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), `{"stream":true}`))
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != http.StatusOK {
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil {
					t.Errorf("read the refusal body: %v", err)
				}
				t.Fatalf("proxy refused before the stream started: status %d, body %q", res.StatusCode, body)
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err == nil {
				t.Fatal("the cut stream ended as if complete")
			}
			if string(body) != "data: {}\n\n" {
				t.Fatalf("body %q", body)
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Fatalf("the idle stream lasted %s", d)
			}
			if recs := h.waitRecords(1); !recs[0].Error {
				t.Fatalf("usage %+v", recs)
			}
		})
	}
}

// TestProxyOpenLimits: the requests of a placeholder, and of a sandbox, in
// flight are bounded; a finished one makes room.
func TestProxyOpenLimits(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 4)
	respond := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/hold" {
			w.Header().Set("Content-Type", "text/event-stream")
			http.NewResponseController(w).Flush()
			started <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		_, _ = io.WriteString(w, "{}")
	}
	h := newAIProxyHarness(t, respond, func(_ *aiproxyHarness, o *Options) {
		o.Limits = Limits{PlaceholderOpen: 1, SandboxOpen: 2}
	})
	a := h.grant(aiproxySandbox, "openai-api-key")
	b := h.grant(aiproxySandbox, "anthropic-api-key")
	c := h.grant(aiproxySandbox, "mistral-api-key")
	var wg sync.WaitGroup
	hold := func(path string, header http.Header) {
		wg.Go(func() {
			res, err := h.client().Do(h.request(http.MethodGet, path, header, ""))
			if err == nil {
				_, _ = io.Copy(io.Discard, res.Body)
				res.Body.Close()
			}
		})
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("the held request did not start")
		}
	}
	hold("/openai/v1/hold", aiproxyBearer(a))
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(a), ""); res.StatusCode != 429 {
		t.Fatalf("a second request of the placeholder: %d", res.StatusCode)
	}
	hold("/anthropic/v1/hold", aiproxyXAPIKey(b))
	if res, _ := h.do(http.MethodGet, "/mistral/v1/models", aiproxyBearer(c), ""); res.StatusCode != 429 {
		t.Fatalf("a third request of the sandbox: %d", res.StatusCode)
	}
	other := h.grant(aiproxySandbox2, "openai-api-key")
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(other), ""); res.StatusCode != 200 {
		t.Fatalf("another sandbox: %d", res.StatusCode)
	}
	close(release)
	wg.Wait()
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(a), ""); res.StatusCode != 200 {
		t.Fatalf("after the held request ended: %d", res.StatusCode)
	}
}

// TestProxyFailureLimit: failed lookups from one address are bounded; once
// the bucket is empty an unknown placeholder is refused without a lookup,
// and a placeholder seen valid still works.
func TestProxyFailureLimit(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) {
		o.Limits = Limits{FailureBurst: 2, FailureRate: 1e-9}
	})
	good := h.grant(aiproxySandbox, "openai-api-key")
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(good), ""); res.StatusCode != 200 {
		t.Fatalf("valid: %d", res.StatusCode)
	}
	for i := range 2 {
		bad := aiproxyPlaceholder(t, "bx_guess", "guess-"+strconv.Itoa(i))
		if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(bad), ""); res.StatusCode != 401 {
			t.Fatalf("unknown %d: %d", i, res.StatusCode)
		}
	}
	lookups := h.store.lookupCount()
	bad := aiproxyPlaceholder(t, "bx_guess", "guess-x")
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(bad), ""); res.StatusCode != 429 {
		t.Fatalf("over the failure limit: %d", res.StatusCode)
	}
	if h.store.lookupCount() != lookups {
		t.Fatal("a placeholder over the failure limit was looked up")
	}
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(good), ""); res.StatusCode != 200 {
		t.Fatalf("a known placeholder over the failure limit: %d", res.StatusCode)
	}
}

// TestProxyNonObjectBodyForwardedUntouched: a body that is not one JSON
// object goes upstream as it came, and is counted.
func TestProxyNonObjectBodyForwardedUntouched(t *testing.T) {
	h := newAIProxyHarness(t, nil, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	for _, body := range []string{`[{"stream":true}]`, `{"stream":true,"stream":true}`} {
		if got := string(h.forwarded(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), body).body); got != body {
			t.Fatalf("forwarded %q, want %q", got, body)
		}
	}
	if s := h.proxy.Stats().SpliceSkipped; s != 2 {
		t.Fatalf("SpliceSkipped = %d, want 2", s)
	}
}

// TestProxyBodyLimit: a body over the limit is refused, not forwarded.
func TestProxyBodyLimit(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) { o.Limits = Limits{MaxBody: 64} })
	ph := h.grant(aiproxySandbox, "openai-api-key")
	res, _ := h.do(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), `{"model":"`+strings.Repeat("m", 100)+`"}`)
	if res.StatusCode != http.StatusRequestEntityTooLarge || len(h.records()) != 0 {
		t.Fatalf("status %d, %d forwarded", res.StatusCode, len(h.records()))
	}
	// Other paths stream their body through unread, whatever its size.
	res, _ = h.do(http.MethodPost, "/openai/v1/files", aiproxyBearer(ph), strings.Repeat("f", 1000))
	if res.StatusCode != 200 || len(h.last().body) != 1000 {
		t.Fatalf("files: status %d", res.StatusCode)
	}
}

// TestProxyLogsNoSecrets: the log lines hold the route, status, bytes,
// duration and sandbox, and nothing of placeholders, keys, headers, queries
// or bodies, whatever the outcome.
func TestProxyLogsNoSecrets(t *testing.T) {
	hijack := func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/drop") {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"answer":"RESPONSE-MARKER"}`)
	}
	h := newAIProxyHarness(t, hijack, nil)
	ph := h.grant(aiproxySandbox, "openai-api-key")
	phc := h.grant(aiproxySandbox, credprofiles.CustomCredential(aiproxyCustomAPI))
	unknown := aiproxyPlaceholder(t, "bx_nobody", "openai-api-key")
	marked := http.Header{"X-Marker": {"HEADER-MARKER"}}
	for _, r := range []struct {
		path   string
		header http.Header
	}{
		{"/openai/v1/chat/completions?q=QUERY-MARKER", aiproxyBearer(ph)},
		{"/openai/v1/chat/completions?q=QUERY-MARKER", aiproxyBearer(unknown)},
		{"/custom/" + aiproxyCustomAPI + "/v1?key=" + phc, marked},
		{"/custom/" + aiproxyCustomAPI + "/drop?key=" + phc, marked},
		{"/openai/v1/drop?q=QUERY-MARKER", aiproxyBearer(ph)},
		{"/openai/v1/../x", aiproxyBearer(ph)},
	} {
		header := maps.Clone(r.header)
		header["X-Marker"] = []string{"HEADER-MARKER"}
		req := h.request(http.MethodPost, r.path, header, `{"model":"m","messages":[{"content":"BODY-MARKER `+ph+`"}],"stream":true}`)
		if res, err := h.client().Do(req); err == nil {
			_, _ = io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
	}
	logs := h.logs.String()
	for _, secret := range []string{ph, phc, unknown, aiproxyRealKey("openai-api-key"), aiproxyCustomSecret,
		url.QueryEscape(aiproxyCustomSecret), "BODY-MARKER", "HEADER-MARKER", "QUERY-MARKER", "RESPONSE-MARKER", credprofiles.PlaceholderPrefix} {
		if strings.Contains(logs, secret) {
			t.Errorf("the logs hold %q", secret)
		}
	}
	for _, want := range []string{`"sandbox":"` + aiproxySandbox + `"`, `"route":"openai"`, `"route":"custom"`, `"outcome":"upstream_error"`, `"outcome":"unknown_placeholder"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("the logs lack %s:\n%s", want, logs)
		}
	}
}

// TestProxySplicePanicForwardsUntouched: a splice that panics costs the
// splice, not the request: the body goes as it came, and it is counted.
func TestProxySplicePanicForwardsUntouched(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) {
		o.splice = func([]byte, route, wire, string, http.Header) ([]byte, string) { panic("a bug in the splice") }
	})
	ph := h.grant(aiproxySandbox, "openai-api-key")
	body := `{"model":"m","stream":true,"messages":[]}`
	res, _ := h.do(http.MethodPost, "/openai/v1/chat/completions", aiproxyBearer(ph), body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status %d", res.StatusCode)
	}
	if got := string(h.last().body); got != body {
		t.Fatalf("forwarded %q, want %q", got, body)
	}
	if s := h.proxy.Stats().SpliceSkipped; s != 1 {
		t.Fatalf("SpliceSkipped = %d, want 1", s)
	}
}

// TestProxyKeyAddedAfterCache: a key added to the profile after its keys
// were cached is read at once for the new credential's placeholder, not 5
// seconds later (the clock does not move here).
func TestProxyKeyAddedAfterCache(t *testing.T) {
	h := newAIProxyHarness(t, nil, func(h *aiproxyHarness, o *Options) { o.Now = h.clock.now })
	openai := h.grant(aiproxySandbox, "openai-api-key")
	h.ok(http.MethodGet, "/openai/v1/models", aiproxyBearer(openai), "")
	anthropic := h.grant(aiproxySandbox, "anthropic-api-key")
	rec := h.forwarded(http.MethodGet, "/anthropic/v1/models", aiproxyXAPIKey(anthropic), "")
	if rec.header.Get("X-Api-Key") != aiproxyRealKey("anthropic-api-key") {
		t.Fatal("the added key is not the one forwarded")
	}
	// The credential already cached keeps its cache.
	h.store.update(func(s *aiproxyFakeStore) { s.keys["openai-api-key"] = "sk-switched-account" })
	rec = h.forwarded(http.MethodGet, "/openai/v1/models", aiproxyBearer(openai), "")
	if rec.header.Get("Authorization") != "Bearer "+aiproxyRealKey("openai-api-key") {
		t.Fatal("a cached key was read again within 5 seconds")
	}
}

// aiproxyTargetRecorder is a transport that records the URL each request
// was sent to and answers 200 with no body.
type aiproxyTargetRecorder struct {
	mu      sync.Mutex
	targets []string
}

func (r *aiproxyTargetRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.targets = append(r.targets, req.URL.Scheme+"://"+req.URL.Host+req.URL.Path)
	r.mu.Unlock()
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
}

// TestProxyOriginsOnlyForTheirPrefix: an entry of Origins redirects its own
// route prefix and no other: a route without an entry still goes to the
// provider's real origin.
func TestProxyOriginsOnlyForTheirPrefix(t *testing.T) {
	rec := &aiproxyTargetRecorder{}
	h := newAIProxyHarness(t, nil, func(_ *aiproxyHarness, o *Options) {
		o.Origins = map[string]string{"openai": "http://127.0.0.1:18090"}
		o.ProviderTransport = rec
	})
	phO := h.grant(aiproxySandbox, "openai-api-key")
	phA := h.grant(aiproxySandbox, "anthropic-api-key")
	if res, _ := h.do(http.MethodGet, "/openai/v1/models", aiproxyBearer(phO), ""); res.StatusCode != http.StatusOK {
		t.Fatalf("openai: status %d", res.StatusCode)
	}
	if res, _ := h.do(http.MethodGet, "/anthropic/v1/models", aiproxyXAPIKey(phA), ""); res.StatusCode != http.StatusOK {
		t.Fatalf("anthropic: status %d", res.StatusCode)
	}
	want := []string{"http://127.0.0.1:18090/v1/models", providers["anthropic"].origin + "/v1/models"}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !slices.Equal(rec.targets, want) {
		t.Fatalf("targets %v, want %v", rec.targets, want)
	}
}

// TestProxyCustomAPISavedWithTheFlagOn: a custom API saved as plain http while
// -aiproxy.allow-private-custom-apis was on is refused once it is off, with a
// reason that names the flag but not the URL or the secret, counted as an
// error in usage, and never forwarded; with the flag on it goes through.
func TestProxyCustomAPISavedWithTheFlagOn(t *testing.T) {
	const lan = "http://192.168.1.20:11434/v1"
	for _, on := range []bool{false, true} {
		t.Run(map[bool]string{false: "flag_off", true: "flag_on"}[on], func(t *testing.T) {
			rec := &aiproxyTargetRecorder{}
			h := newAIProxyHarness(t, nil, func(h *aiproxyHarness, o *Options) {
				h.store.apis[0].BaseURL = lan
				o.CustomTransport = rec
				o.AllowPrivateCustomAPIs = on
			})
			ph := h.grant(aiproxySandbox, credprofiles.CustomCredential(aiproxyCustomAPI))
			res, body := h.do(http.MethodGet, "/custom/"+aiproxyCustomAPI+"/models", http.Header{"X-Api-Key": {ph}}, "")
			rec.mu.Lock()
			targets := slices.Clone(rec.targets)
			rec.mu.Unlock()
			if on {
				if res.StatusCode != http.StatusOK || !slices.Equal(targets, []string{"http://192.168.1.20:11434/v1/models"}) {
					t.Fatalf("flag on: status %d, targets %v", res.StatusCode, targets)
				}
				return
			}
			if res.StatusCode != http.StatusBadGateway || len(targets) != 0 {
				t.Fatalf("flag off: status %d, targets %v", res.StatusCode, targets)
			}
			text := string(body)
			if !strings.Contains(text, "-aiproxy.allow-private-custom-apis") {
				t.Fatalf("the answer does not name the flag: %s", text)
			}
			for _, secret := range []string{"192.168.1.20", aiproxyCustomSecret, ph} {
				if strings.Contains(text, secret) || strings.Contains(h.logs.String(), secret) {
					t.Fatalf("the answer or the log holds %q", secret)
				}
			}
			recs := h.sink.Records()
			if len(recs) != 1 || !recs[0].Error {
				t.Fatalf("usage %+v: want one error", recs)
			}
		})
	}
}
