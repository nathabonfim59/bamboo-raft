package api

// The credential route of a sandbox's git: the exact answer, every refusal
// alike, the per-sandbox limit, and the token's absence from logs and errors.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const (
	gcrSandbox = "bx_23456789"
	gcrOther   = "bx_rrrrrrrr"
)

var gcrForeign = uuid.MustParse("018f4b1c-7e2d-7a3b-9c4d-0000000000ff")

// gcrPin is pinned to a version that passes git, and so does the latest.
func gcrPin() db.GitPin {
	return db.GitPin{
		Pinned: db.EnvironmentVersion{OwnerID: coreTestOwner, Number: 1, PassGithub: true},
		Latest: db.EnvironmentVersion{OwnerID: coreTestOwner, Number: 2, PassGithub: true},
	}
}

// gcrPins is the fake of GitCredentialPins.
type gcrPins struct {
	mu   sync.Mutex
	pins map[string]db.GitPin // by "owner/sandbox"
	err  error
}

func (p *gcrPins) SandboxGitPin(_ context.Context, owner uuid.UUID, sandboxID string) (db.GitPin, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return db.GitPin{}, p.err
	}
	pin, ok := p.pins[owner.String()+"/"+sandboxID]
	if !ok {
		return db.GitPin{}, db.ErrNotFound
	}
	return pin, nil
}

// gcrStore is the fake of GitCredentialRouteStore over the credential fake.
type gcrStore struct {
	*gcFakeStore
	err error
}

func (s *gcrStore) GitCredentialForHost(_ context.Context, owner uuid.UUID, host string) (db.GitCredential, string, error) {
	if s.err != nil {
		return db.GitCredential{}, "", s.err
	}
	return s.ForHost(owner, host)
}

type gcrHarness struct {
	t     *testing.T
	store *gcrStore
	pins  *gcrPins
	route *GitCredentialRoute
	mux   *http.ServeMux
	logs  *gcLogs
	ext   *compat.Validator
	now   time.Time
	cred  db.GitCredential
}

func newGCRHarness(t *testing.T) *gcrHarness {
	t.Helper()
	h := &gcrHarness{t: t, logs: &gcLogs{}, now: time.Unix(1_800_000_000, 0)}
	h.store = &gcrStore{gcFakeStore: newGCFakeStore()}
	var err error
	if h.cred, err = h.store.PutGitCredential(t.Context(), coreTestOwner, "github.com", "x-access-token", gcTestToken); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.PutGitCredential(t.Context(), gcrForeign, "github.com", "theirs", "their-token-1"); err != nil {
		t.Fatal(err)
	}
	h.pins = &gcrPins{pins: map[string]db.GitPin{coreTestOwner.String() + "/" + gcrSandbox: gcrPin()}}
	h.route, err = NewGitCredentialRoute(GitCredentialRouteOptions{
		Pins: h.pins, Store: h.store, Logger: slog.New(slog.NewJSONHandler(h.logs, nil)),
		Now: func() time.Time { return h.now },
	})
	if err != nil {
		t.Fatal(err)
	}
	h.mux = http.NewServeMux()
	RegisterGitCredentialRoute(h.mux, h.route)
	h.ext = compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
	return h
}

// call is one request to the route. keyID "" means a guest call; another is an
// API key's identity.
func (h *gcrHarness) call(sandbox, keyID string, owner uuid.UUID, body string) *httptest.ResponseRecorder {
	h.t.Helper()
	req := httptest.NewRequest("POST", "/api/bbraft/sandboxes/"+sandbox+"/git-credential", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if owner != uuid.Nil() {
		id := auth.Identity{Owner: owner.String(), KeyID: keyID}
		req = req.WithContext(auth.WithIdentity(req.Context(), id))
	}
	rec := httptest.NewRecorder()
	h.mux.ServeHTTP(rec, req)
	return rec
}

func (h *gcrHarness) guest(body string) *httptest.ResponseRecorder {
	h.t.Helper()
	return h.call(gcrSandbox, GuestCallKeyID, coreTestOwner, body)
}

const gcrGood = `{"protocol":"https","host":"github.com"}`

func TestGitCredentialRouteAnswer(t *testing.T) {
	h := newGCRHarness(t)
	for _, body := range []string{
		gcrGood,
		`{"protocol":"https","host":"github.com","path":"acme/web.git"}`,
		`{"protocol":"https","host":"GitHub.COM"}`,     // the same host
		`{"protocol":"https","host":"github.com:443"}`, // the default port is dropped
		`{"host":"github.com","protocol":"https","username":"ignored","extra":[1,2]}`,
	} {
		rec := h.guest(body)
		if rec.Code != 200 {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
		var got map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{"ok": true, "type": "git_credential", "username": "x-access-token", "password": gcTestToken}
		if len(got) != len(want) {
			t.Fatalf("%s: members = %v", body, got)
		}
		for k, v := range want {
			if got[k] != v {
				t.Fatalf("%s: %s = %v, want %v", body, k, got[k], v)
			}
		}
		if rec.Header().Get("Cache-Control") != "no-store" || !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("headers = %v", rec.Header())
		}
		if err := h.ext.Response("bbraftGitCredential", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
			t.Errorf("compat: %v", err)
		}
	}
	// "self" is rewritten by the pump to the stamped id; the handler also takes the id itself.
	if rec := h.call("self", GuestCallKeyID, coreTestOwner, gcrGood); rec.Code != 404 {
		t.Fatalf("a literal self reached the handler as a sandbox id: %d", rec.Code)
	}

	// The audit line: sandbox, host, credential id; never the token.
	logs := h.logs.String()
	noToken(t, "the logs", logs)
	var audits int
	for line := range strings.SplitSeq(strings.TrimSpace(logs), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if m["msg"] != "git credential handed out" {
			continue
		}
		audits++
		if m["sandbox_id"] != gcrSandbox || m["host"] != "github.com" || m["credential_id"] != h.cred.ID.String() || m["level"] != "INFO" {
			t.Fatalf("audit line = %v", m)
		}
		if len(m) != 6 { // time, level, msg, sandbox_id, host, credential_id
			t.Fatalf("audit line has more than it should: %v", m)
		}
	}
	if audits != 5 {
		t.Fatalf("%d audit lines for 5 handed out credentials", audits)
	}
}

// TestGitCredentialRouteEnvironmentOwner: the credential is the one of the
// environment's owner, not of the sandbox's wallet, which has one for the same
// host.
func TestGitCredentialRouteEnvironmentOwner(t *testing.T) {
	h := newGCRHarness(t)
	h.pins.pins[gcrForeign.String()+"/"+gcrOther] = gcrPin()
	rec := h.call(gcrOther, GuestCallKeyID, gcrForeign, gcrGood)
	var got struct {
		Username string `json:"username"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 200 || got.Username != "x-access-token" {
		t.Fatalf("%d with the credential of %q, %v; want the environment's owner's", rec.Code, got.Username, err)
	}
}

// refusal is one case of TestGitCredentialRouteRefusals: the state to set up on
// a fresh harness, and the call. Every case must get the one refusal.
type refusal struct {
	name  string
	setup func(h *gcrHarness)
	call  func(h *gcrHarness) *httptest.ResponseRecorder
}

// guestBody is a refusal that only differs in the body of a guest call.
func guestBody(name, body string) refusal {
	return refusal{name: name, call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.guest(body) }}
}

func withPin(name string, fn func(p *db.GitPin)) refusal {
	return refusal{name: name, setup: func(h *gcrHarness) {
		p := gcrPin()
		fn(&p)
		h.pins.pins[coreTestOwner.String()+"/"+gcrSandbox] = p
	}, call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.guest(gcrGood) }}
}

func asCaller(name, sandbox, keyID string, owner uuid.UUID) refusal {
	return refusal{name: name, call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.call(sandbox, keyID, owner, gcrGood) }}
}

// Every refusal is the same answer: one status, one message, one code.
func TestGitCredentialRouteRefusals(t *testing.T) {
	tests := []refusal{
		guestBody("another protocol", `{"protocol":"http","host":"github.com"}`),
		guestBody("ssh", `{"protocol":"ssh","host":"github.com"}`),
		guestBody("no protocol", `{"host":"github.com"}`),
		guestBody("protocol in capitals", `{"protocol":"HTTPS","host":"github.com"}`),
		guestBody("another host", `{"protocol":"https","host":"gitlab.example.test"}`),
		guestBody("a subdomain", `{"protocol":"https","host":"api.github.com"}`),
		guestBody("a suffix", `{"protocol":"https","host":"github.com.evil.test"}`),
		guestBody("the host with another port", `{"protocol":"https","host":"github.com:444"}`),
		guestBody("a host stored with a port, asked without it", `{"protocol":"https","host":"git.example.test"}`),
		guestBody("a trailing dot", `{"protocol":"https","host":"github.com."}`),
		guestBody("user info", `{"protocol":"https","host":"user@github.com"}`),
		guestBody("user info that names another host", `{"protocol":"https","host":"github.com@gitlab.example.test"}`),
		guestBody("a leading blank", `{"protocol":"https","host":" github.com"}`),
		guestBody("a blank inside", `{"protocol":"https","host":"github .com"}`),
		guestBody("a path in the host", `{"protocol":"https","host":"github.com/x"}`),
		guestBody("a newline", `{"protocol":"https","host":"github.com\n"}`),
		guestBody("an empty host", `{"protocol":"https","host":""}`),
		guestBody("no host", `{"protocol":"https"}`),
		guestBody("a host that is not a string", `{"protocol":"https","host":5}`),
		guestBody("a path that is not a string", `{"protocol":"https","host":"github.com","path":5}`),
		guestBody("not json", `protocol=https`),
		guestBody("an array", `[]`),
		guestBody("an empty body", ``),
		guestBody("a body over the limit", `{"protocol":"https","host":"github.com","path":"`+strings.Repeat("a", 9<<10)+`"}`),
		withPin("the pinned version withholds git", func(p *db.GitPin) { p.Pinned.PassGithub = false }),
		withPin("the latest version withholds git", func(p *db.GitPin) { p.Latest.PassGithub = false }),
		withPin("the pinned version is safe for third parties", func(p *db.GitPin) { p.Pinned.SafeForThirdParties = true }),
		withPin("the latest version is safe for third parties", func(p *db.GitPin) { p.Latest.SafeForThirdParties = true }),
		withPin("no versions", func(p *db.GitPin) { *p = db.GitPin{} }),
		{name: "a deleted credential", setup: func(h *gcrHarness) {
			if err := h.store.DeleteGitCredential(t.Context(), coreTestOwner, h.cred.ID); err != nil {
				t.Fatal(err)
			}
		}, call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.guest(gcrGood) }},
		{name: "the pin cannot be read", setup: func(h *gcrHarness) { h.pins.err = errors.New("boom") },
			call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.guest(gcrGood) }},
		{name: "the credential cannot be read", setup: func(h *gcrHarness) { h.store.err = errors.New("boom") },
			call: func(h *gcrHarness) *httptest.ResponseRecorder { return h.guest(gcrGood) }},
		asCaller("a sandbox of another account", gcrSandbox, GuestCallKeyID, gcrForeign),
		asCaller("an unknown sandbox", gcrOther, GuestCallKeyID, coreTestOwner),
		asCaller("an API key of the owner", gcrSandbox, "key-1", coreTestOwner),
		asCaller("an identity without a key id", gcrSandbox, "", coreTestOwner),
		asCaller("an identity that only looks like a guest call", gcrSandbox, "Guest-Call", coreTestOwner),
		asCaller("no identity", gcrSandbox, "", uuid.Nil()),
	}
	// The reference refusal.
	ref := newGCRHarness(t).guest(`{"protocol":"http","host":"github.com"}`)
	type shape struct {
		Status  int    `json:"status"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	var want shape
	json.Unmarshal(ref.Body.Bytes(), &want)
	if ref.Code != 404 || want.Status != 404 || want.Code != "not_found" || want.Message != "not found" {
		t.Fatalf("reference refusal = %d %+v", ref.Code, want)
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGCRHarness(t)
			h.store.PutGitCredential(t.Context(), coreTestOwner, "git.example.test:8443", "u", "other-token-2")
			if tc.setup != nil {
				tc.setup(h)
			}
			rec := tc.call(h)
			var got shape
			json.Unmarshal(rec.Body.Bytes(), &got)
			if rec.Code != 404 || got != want {
				t.Fatalf("%d %s, want the reference refusal", rec.Code, rec.Body)
			}
			if err := h.ext.Response("bbraftGitCredential", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
				t.Errorf("compat: %v", err)
			}
			for _, secret := range []string{gcTestToken, "other-token-2", "their-token-1", "boom"} {
				if strings.Contains(rec.Body.String(), secret) {
					t.Fatalf("the refusal shows %q", secret)
				}
			}
			noToken(t, "the logs", h.logs.String())
			if strings.Contains(h.logs.String(), "git credential handed out") {
				t.Fatalf("a refused call was audited as handed out:\n%s", h.logs.String())
			}
		})
	}
}

// The route is absent when nothing is wired: no Pins, no route.
func TestGitCredentialRouteAbsentWithoutPins(t *testing.T) {
	route, err := NewGitCredentialRoute(GitCredentialRouteOptions{Store: &gcrStore{gcFakeStore: newGCFakeStore()}})
	if err != nil || route != nil {
		t.Fatalf("route = %v, err = %v; want none", route, err)
	}
	mux := http.NewServeMux()
	RegisterGitCredentialRoute(mux, route)
	req := httptest.NewRequest("POST", "/api/bbraft/sandboxes/"+gcrSandbox+"/git-credential", strings.NewReader(gcrGood))
	if _, pattern := mux.Handler(req); pattern != "" {
		t.Fatalf("the route %q is registered", pattern)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != 404 {
		t.Fatalf("status %d", rec.Code)
	}
	// With Pins, it is there; without a store it is a programmer's error.
	if _, err := NewGitCredentialRoute(GitCredentialRouteOptions{Pins: &gcrPins{}}); err == nil {
		t.Fatal("no error for Pins without a store")
	}
	if h := newGCRHarness(t); true {
		if _, pattern := h.mux.Handler(req); pattern == "" {
			t.Fatal("the route is not registered although Pins is set")
		}
	}
}

// Every error and answer but the 200 of the route (the control) is free of the
// token, whatever is asked, and so are the logs.
func TestGitCredentialRouteTokenOnlyInTheControl(t *testing.T) {
	h := newGCRHarness(t)
	if rec := h.guest(gcrGood); !strings.Contains(rec.Body.String(), gcTestToken) {
		t.Fatal("control: the 200 does not carry the token")
	}
	for _, body := range []string{
		`{"protocol":"https","host":"` + gcTestToken + `"}`,
		`{"protocol":"` + gcTestToken + `","host":"github.com"}`,
		gcTestToken,
	} {
		rec := h.guest(body)
		if strings.Contains(rec.Body.String(), gcTestToken) {
			t.Fatalf("%s: the answer shows the token", body)
		}
	}
	h.pins.err = errors.New("db: " + gcTestToken) // an error that carries it is never copied out
	if rec := h.guest(gcrGood); strings.Contains(rec.Body.String(), gcTestToken) {
		t.Fatal("an error of the pin reached the answer")
	}
	noToken(t, "the logs", h.logs.String())
}

func TestGitCredentialRouteLimit(t *testing.T) {
	h := newGCRHarness(t)
	for i := range DefaultGitCredentialBurst {
		if rec := h.guest(gcrGood); rec.Code != 200 {
			t.Fatalf("call %d of the burst: %d", i, rec.Code)
		}
	}
	rec := h.guest(gcrGood)
	if rec.Code != 429 || rec.Header().Get("Retry-After") != "1" || !strings.Contains(rec.Body.String(), `"rate_limited"`) {
		t.Fatalf("over the burst: %d %v %s", rec.Code, rec.Header(), rec.Body)
	}
	if err := h.ext.Response("bbraftGitCredential", rec.Code, rec.Header(), rec.Body.Bytes()); err != nil {
		t.Errorf("compat: %v", err)
	}
	noToken(t, "the 429", rec.Body.String())
	var limited struct {
		Error struct {
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &limited); err != nil || limited.Error.Details["retryAfterSeconds"] != float64(1) {
		t.Errorf("the 429's details = %v, %v; a guest call sees no header", limited.Error.Details, err)
	}
	// Refused calls count too: a prober spends its tokens on them.
	h.now = h.now.Add(time.Second) // 5 tokens
	for range 5 {
		if rec := h.guest(`{"protocol":"http","host":"x"}`); rec.Code != 404 {
			t.Fatalf("refusal: %d", rec.Code)
		}
	}
	if rec := h.guest(gcrGood); rec.Code != 429 {
		t.Fatalf("after five refusals: %d", rec.Code)
	}
	// Another sandbox has its own bucket; an API key's 404 spends nothing.
	h.pins.pins[coreTestOwner.String()+"/"+gcrOther] = gcrPin()
	if rec := h.call(gcrOther, GuestCallKeyID, coreTestOwner, gcrGood); rec.Code != 200 {
		t.Fatalf("another sandbox: %d", rec.Code)
	}
	for range 200 {
		h.call(gcrSandbox, "key-1", coreTestOwner, gcrGood)
	}
	h.now = h.now.Add(time.Second)
	if rec := h.guest(gcrGood); rec.Code != 200 {
		t.Fatalf("after a second: %d", rec.Code)
	}
}

func TestGitCredentialLimiterIsBounded(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	lim := &gitcredLimiter{burst: 2, rate: 1, now: func() time.Time { return now }, buckets: map[string]*gitcredBucket{}}
	for i := range gitCredentialMaxSandboxes {
		if !lim.allow("bx_" + strconv.Itoa(i)) {
			t.Fatalf("sandbox %d refused", i)
		}
	}
	// Every bucket has spent a token and none is full again: a new sandbox is refused (fail closed).
	if lim.allow("bx_new") {
		t.Fatal("a sandbox past the table limit was admitted")
	}
	// Known sandboxes still work.
	if !lim.allow("bx_" + strconv.Itoa(0)) {
		t.Fatal("a known sandbox was refused")
	}
	// After the buckets refill, idle ones are forgotten and a new sandbox fits.
	now = now.Add(10 * time.Second)
	if !lim.allow("bx_new") {
		t.Fatal("a new sandbox is still refused after the table went idle")
	}
	if n := len(lim.buckets); n > gitCredentialMaxSandboxes {
		t.Fatalf("%d buckets", n)
	}
}

func TestSandboxLimiterRace(t *testing.T) {
	lim := &gitcredLimiter{burst: 50, rate: 1, now: time.Now, buckets: map[string]*gitcredBucket{}}
	var wg sync.WaitGroup
	var allowed sync.Map
	for i := range 20 {
		wg.Go(func() {
			n := 0
			for range 20 {
				if lim.allow("bx_one") {
					n++
				}
			}
			allowed.Store(i, n)
		})
	}
	wg.Wait()
	total := 0
	allowed.Range(func(_, v any) bool { total += v.(int); return true })
	if total < 50 || total > 52 { // the burst, plus what a slow machine refills
		t.Fatalf("%d calls allowed of a burst of 50", total)
	}
}
