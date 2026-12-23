package dns

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

const dnsimpleTestToken = "dnsimple-test-token-must-not-leak"

// dnsimpleRequest is one request the fake API received.
type dnsimpleRequest struct {
	method, path, nameLike, body string
	header                       http.Header
}

// dnsimpleFake replays the documented DNSimple API v2 responses for account
// 1010.
type dnsimpleFake struct {
	zones   []string
	perPage int // 0 means everything on one page
	// fail, if it returns a status other than 0, answers the request with it
	// and a body that repeats the Authorization header.
	fail func(*http.Request) (status int, retryAfter string)

	mu       sync.Mutex
	requests []dnsimpleRequest
	nextID   int
}

func newDNSimpleFake(t *testing.T, f *dnsimpleFake) (*dnsimpleFake, *DNSimple, *bytes.Buffer) {
	t.Helper()
	if f.zones == nil {
		f.zones = []string{"example.com", "on.example.com"}
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	logs := new(bytes.Buffer)
	p, err := NewDNSimple(DNSimpleOptions{
		Token:   dnsimpleTestToken,
		BaseURL: srv.URL + "/",
		Logger:  slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	})
	if err != nil {
		t.Fatalf("NewDNSimple: %v", err)
	}
	return f, p, logs
}

func (f *dnsimpleFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, dnsimpleRequest{
		method:   r.Method,
		path:     r.URL.Path,
		nameLike: r.URL.Query().Get("name_like"),
		body:     string(body),
		header:   r.Header.Clone(),
	})
	if f.fail != nil {
		if status, retryAfter := f.fail(r); status != 0 {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(status)
			fmt.Fprintf(w, `{"message":"body-marker %s"}`, r.Header.Get("Authorization"))
			return
		}
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/v2/whoami":
		io.WriteString(w, `{"data":{"user":null,"account":{"id":1010,"email":"example-account@example.com",`+
			`"plan_identifier":"teams-v1-monthly","created_at":"2015-09-18T23:04:37Z","updated_at":"2016-06-09T20:03:39Z"}}}`)
	case r.Method == http.MethodGet && r.URL.Path == "/v2/1010/zones":
		f.listZones(w, r)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v2/1010/zones/") && strings.HasSuffix(r.URL.Path, "/records"):
		f.nextID++
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"data":{"id":%d,"zone_id":"example.com","parent_id":null,"name":"_acme-challenge",`+
			`"content":"v","ttl":60,"priority":null,"type":"TXT","regions":["global"],"system_record":false,`+
			`"created_at":"2016-01-07T17:45:13Z","updated_at":"2016-01-07T17:45:13Z"}}`, 63+f.nextID)
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v2/1010/zones/"):
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"message":"Not found"}`)
	}
}

func (f *dnsimpleFake) listZones(w http.ResponseWriter, r *http.Request) {
	var matches []string
	for _, z := range f.zones {
		if strings.Contains(z, r.URL.Query().Get("name_like")) {
			matches = append(matches, z)
		}
	}
	perPage := f.perPage
	if perPage == 0 {
		perPage = max(len(matches), 1)
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	page = max(page, 1)
	total := (len(matches) + perPage - 1) / perPage
	start := min((page-1)*perPage, len(matches))
	var data []string
	for i, z := range matches[start:min(start+perPage, len(matches))] {
		data = append(data, fmt.Sprintf(`{"id":%d,"account_id":1010,"name":%q,"reverse":false,"secondary":false,"active":true}`, i+1, z))
	}
	fmt.Fprintf(w, `{"data":[%s],"pagination":{"current_page":%d,"per_page":%d,"total_entries":%d,"total_pages":%d}}`,
		strings.Join(data, ","), page, perPage, len(matches), total)
}

// seen returns the requests as "METHOD path[?name_like=x]".
func (f *dnsimpleFake) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, r := range f.requests {
		s := r.method + " " + r.path
		if r.nameLike != "" {
			s += "?name_like=" + r.nameLike
		}
		out = append(out, s)
	}
	return out
}

func assertNoToken(t *testing.T, what, s string) {
	t.Helper()
	if strings.Contains(s, dnsimpleTestToken) {
		t.Errorf("%s contains the token", what)
	}
}

func TestDNSimplePresentAndCleanup(t *testing.T) {
	f, p, logs := newDNSimpleFake(t, &dnsimpleFake{})
	cleanup, err := p.Present(t.Context(), "_acme-challenge.on.example.com.", "value-one")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	if err := cleanup(t.Context()); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	want := []string{
		"GET /v2/whoami",
		"GET /v2/1010/zones?name_like=_acme-challenge.on.example.com",
		"GET /v2/1010/zones?name_like=on.example.com",
		"POST /v2/1010/zones/on.example.com/records",
		"DELETE /v2/1010/zones/on.example.com/records/64",
	}
	if got := f.seen(); !slices.Equal(got, want) {
		t.Fatalf("requests:\n got %q\nwant %q", got, want)
	}
	for _, r := range f.requests {
		if got := r.header.Get("Authorization"); got != "Bearer "+dnsimpleTestToken {
			t.Errorf("%s %s: wrong Authorization header", r.method, r.path)
		}
		if got := r.header.Get("Accept"); got != "application/json" {
			t.Errorf("%s %s: Accept = %q", r.method, r.path, got)
		}
		if got := r.header.Get("User-Agent"); got != "bbraft-edge" {
			t.Errorf("%s %s: User-Agent = %q", r.method, r.path, got)
		}
	}
	post := f.requests[3]
	if got := post.header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q", got)
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(post.body), &body); err != nil {
		t.Fatalf("request body: %v", err)
	}
	wantBody := map[string]any{"name": "_acme-challenge", "type": "TXT", "content": "value-one", "ttl": float64(60)}
	if fmt.Sprint(body) != fmt.Sprint(wantBody) {
		t.Errorf("body = %v, want %v", body, wantBody)
	}
	if !strings.Contains(logs.String(), "record_id=64") {
		t.Errorf("logs lack the record id: %s", logs)
	}
	assertNoToken(t, "log", logs.String())
}

func TestDNSimpleZoneSelection(t *testing.T) {
	tests := []struct {
		name, fqdn, zone, record, wantErr string
	}{
		{name: "longest suffix", fqdn: "_acme-challenge.on.example.com.", zone: "on.example.com", record: "_acme-challenge"},
		{name: "parent zone", fqdn: "_acme-challenge.api.example.com.", zone: "example.com", record: "_acme-challenge.api"},
		{name: "no trailing dot, upper case", fqdn: "_acme-challenge.API.Example.Com", zone: "example.com", record: "_acme-challenge.api"},
		{name: "apex", fqdn: "example.com.", zone: "example.com", record: ""},
		{name: "label boundary", fqdn: "_acme-challenge.myexample.com.", wantErr: "no zone"},
		{name: "unknown", fqdn: "_acme-challenge.example.test.", wantErr: "no zone"},
		{name: "empty", fqdn: ".", wantErr: "invalid record name"},
		{name: "empty label", fqdn: "a..example.com.", wantErr: "invalid record name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, p, _ := newDNSimpleFake(t, &dnsimpleFake{})
			_, err := p.Present(t.Context(), tt.fqdn, "v")
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Present: %v", err)
			}
			last := f.requests[len(f.requests)-1]
			if want := "/v2/1010/zones/" + tt.zone + "/records"; last.path != want {
				t.Errorf("path = %q, want %q", last.path, want)
			}
			var body struct {
				Name *string `json:"name"`
			}
			if err := json.Unmarshal([]byte(last.body), &body); err != nil {
				t.Fatalf("request body: %v", err)
			}
			if body.Name == nil || *body.Name != tt.record {
				t.Errorf("body %s, want name %q", last.body, tt.record)
			}
		})
	}
}

func TestDNSimpleZonePagination(t *testing.T) {
	// name_like matches all three; the exact one comes on the last page.
	f, p, _ := newDNSimpleFake(t, &dnsimpleFake{
		zones:   []string{"a-example.com", "b-example.com", "example.com"},
		perPage: 1,
	})
	if _, err := p.Present(t.Context(), "example.com.", "v"); err != nil {
		t.Fatalf("Present: %v", err)
	}
	want := []string{
		"GET /v2/whoami",
		"GET /v2/1010/zones?name_like=example.com",
		"GET /v2/1010/zones?name_like=example.com",
		"GET /v2/1010/zones?name_like=example.com",
		"POST /v2/1010/zones/example.com/records",
	}
	if got := f.seen(); !slices.Equal(got, want) {
		t.Fatalf("requests:\n got %q\nwant %q", got, want)
	}
}

func TestDNSimpleConcurrentValues(t *testing.T) {
	f, p, _ := newDNSimpleFake(t, &dnsimpleFake{})
	var (
		wg       sync.WaitGroup
		cleanups [8]func(context.Context) error
	)
	for i := range cleanups {
		wg.Go(func() {
			var err error
			cleanups[i], err = p.Present(t.Context(), "_acme-challenge.on.example.com.", strconv.Itoa(i))
			if err != nil {
				t.Errorf("Present: %v", err)
			}
		})
	}
	wg.Wait()
	for _, cleanup := range cleanups {
		if cleanup == nil {
			t.Fatal("a Present failed")
		}
		if err := cleanup(t.Context()); err != nil {
			t.Fatalf("cleanup: %v", err)
		}
	}
	deleted := map[string]bool{}
	for _, s := range f.seen() {
		if strings.HasPrefix(s, "DELETE ") {
			deleted[s] = true
		}
	}
	if len(deleted) != len(cleanups) {
		t.Errorf("%d distinct records deleted, want %d", len(deleted), len(cleanups))
	}
}

func TestDNSimpleDeleteNotFound(t *testing.T) {
	_, p, _ := newDNSimpleFake(t, &dnsimpleFake{fail: func(r *http.Request) (int, string) {
		if r.Method == http.MethodDelete {
			return http.StatusNotFound, ""
		}
		return 0, ""
	}})
	cleanup, err := p.Present(t.Context(), "_acme-challenge.example.com.", "v")
	if err != nil {
		t.Fatalf("Present: %v", err)
	}
	if err := cleanup(t.Context()); err != nil {
		t.Fatalf("cleanup of a record already gone: %v", err)
	}
}

func TestDNSimpleStatusErrors(t *testing.T) {
	statuses := []struct {
		name       string
		status     int
		retryAfter string
		want       string
		notWant    string
	}{
		{name: "401", status: 401, want: "token was refused (HTTP 401)"},
		{name: "403", status: 403, want: "token was refused (HTTP 403)"},
		{name: "429", status: 429, retryAfter: "30", want: "rate limit exceeded (HTTP 429), Retry-After: 30"},
		{name: "429 date", status: 429, retryAfter: "Fri, 11 Dec 2026 10:00:00 GMT", want: "Retry-After: Fri, 11 Dec 2026"},
		{name: "429 bare", status: 429, want: "rate limit exceeded (HTTP 429)", notWant: "Retry-After"},
		{name: "429 junk header", status: 429, retryAfter: "junk-header", want: "rate limit", notWant: "junk-header"},
		{name: "500", status: 500, want: "unexpected HTTP status 500"},
		{name: "400", status: 400, want: "unexpected HTTP status 400"},
	}
	steps := []struct {
		op    string
		match func(*http.Request) bool
	}{
		{"whoami", func(r *http.Request) bool { return r.URL.Path == "/v2/whoami" }},
		{"list zones", func(r *http.Request) bool { return r.URL.Path == "/v2/1010/zones" }},
		{"create record", func(r *http.Request) bool { return r.Method == http.MethodPost }},
		{"delete record", func(r *http.Request) bool { return r.Method == http.MethodDelete }},
	}
	for _, st := range statuses {
		for _, step := range steps {
			t.Run(st.name+"/"+step.op, func(t *testing.T) {
				_, p, logs := newDNSimpleFake(t, &dnsimpleFake{fail: func(r *http.Request) (int, string) {
					if step.match(r) {
						return st.status, st.retryAfter
					}
					return 0, ""
				}})
				cleanup, err := p.Present(t.Context(), "_acme-challenge.example.com.", "v")
				if step.op == "delete record" {
					if err != nil {
						t.Fatalf("Present: %v", err)
					}
					err = cleanup(t.Context())
				}
				if err == nil {
					t.Fatal("no error")
				}
				msg := fmt.Sprintf("%v %+v %#v", err, err, err)
				assertNoToken(t, "error", msg)
				assertNoToken(t, "log", logs.String())
				if strings.Contains(err.Error(), "body-marker") {
					t.Errorf("error echoes the response body: %v", err)
				}
				if !strings.Contains(err.Error(), step.op) || !strings.Contains(err.Error(), st.want) {
					t.Errorf("err = %q, want %q and %q", err, step.op, st.want)
				}
				if st.notWant != "" && strings.Contains(err.Error(), st.notWant) {
					t.Errorf("err = %q, must not contain %q", err, st.notWant)
				}
			})
		}
	}
}

func TestDNSimpleBadResponses(t *testing.T) {
	tests := []struct {
		name, whoami, want string
	}{
		{"not JSON", "body-marker " + dnsimpleTestToken, "invalid response body"},
		{"wrong type", `{"data":{"account":{"id":"body-marker"}}}`, "invalid response body"},
		{"user token", `{"data":{"user":{"id":1},"account":null}}`, "account access token"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, tt.whoami)
			}))
			defer srv.Close()
			p, err := NewDNSimple(DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: srv.URL})
			if err != nil {
				t.Fatalf("NewDNSimple: %v", err)
			}
			_, err = p.Present(t.Context(), "_acme-challenge.example.com.", "v")
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			assertNoToken(t, "error", err.Error())
			if strings.Contains(err.Error(), "body-marker") {
				t.Errorf("error echoes the response body: %v", err)
			}
		})
	}
}

func TestDNSimpleAccountCache(t *testing.T) {
	failed := false
	f, p, _ := newDNSimpleFake(t, &dnsimpleFake{fail: func(r *http.Request) (int, string) {
		if r.URL.Path == "/v2/whoami" && !failed {
			failed = true
			return http.StatusInternalServerError, ""
		}
		return 0, ""
	}})
	if _, err := p.Present(t.Context(), "example.com.", "a"); err == nil {
		t.Fatal("first Present succeeded although whoami failed")
	}
	for _, v := range []string{"b", "c"} {
		if _, err := p.Present(t.Context(), "example.com.", v); err != nil {
			t.Fatalf("Present: %v", err)
		}
	}
	whoami := 0
	for _, s := range f.seen() {
		if s == "GET /v2/whoami" {
			whoami++
		}
	}
	if whoami != 2 {
		t.Errorf("whoami asked %d times, want 2 (one failure, one cached success)", whoami)
	}
}

func TestDNSimpleNoRedirect(t *testing.T) {
	hit := false
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	defer other.Close()
	srv := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	defer srv.Close()
	client := srv.Client()
	p, err := NewDNSimple(DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: srv.URL, HTTPClient: client})
	if err != nil {
		t.Fatalf("NewDNSimple: %v", err)
	}
	_, err = p.Present(t.Context(), "example.com.", "v")
	if err == nil || !strings.Contains(err.Error(), "unexpected HTTP status 307") {
		t.Fatalf("err = %v, want status 307", err)
	}
	if hit {
		t.Error("the redirect was followed")
	}
	if client.CheckRedirect != nil {
		t.Error("the caller's client was modified")
	}
}

func TestDNSimpleTransportError(t *testing.T) {
	closed := fmt.Sprintf("http://127.0.0.1:%d", testport.Reserve(t, 1)[0])
	p, err := NewDNSimple(DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: closed})
	if err != nil {
		t.Fatalf("NewDNSimple: %v", err)
	}
	_, err = p.Present(t.Context(), "example.com.", "v")
	if err == nil {
		t.Fatal("no error")
	}
	assertNoToken(t, "error", err.Error())
}

func TestDNSimpleTokenRedacted(t *testing.T) {
	opts := DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: "https://api.example.com"}
	p, err := NewDNSimple(opts)
	if err != nil {
		t.Fatalf("NewDNSimple: %v", err)
	}
	values := map[string]any{
		"options":          opts,
		"options pointer":  &opts,
		"options nested":   struct{ O DNSimpleOptions }{opts},
		"provider":         p,
		"provider value":   struct{ P Provider }{p},
		"provider private": struct{ p *DNSimple }{p},
	}
	for name, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%d"} {
			assertNoToken(t, name+" "+verb, fmt.Sprintf(verb, v))
		}
		var text, jsonLog bytes.Buffer
		slog.New(slog.NewTextHandler(&text, nil)).Info("x", "v", v)
		slog.New(slog.NewJSONHandler(&jsonLog, nil)).Info("x", "v", v)
		assertNoToken(t, name+" text log", text.String())
		assertNoToken(t, name+" JSON log", jsonLog.String())
	}
	if !strings.Contains(opts.String(), "[redacted]") {
		t.Errorf("String() = %q", opts)
	}
}

func TestNewDNSimple(t *testing.T) {
	tests := []struct {
		name string
		opts DNSimpleOptions
		ok   bool
	}{
		{"default base URL", DNSimpleOptions{Token: dnsimpleTestToken}, true},
		{"no token", DNSimpleOptions{}, false},
		{"token with newline", DNSimpleOptions{Token: dnsimpleTestToken + "\nx"}, false},
		{"base URL without scheme", DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: "api.example.com"}, false},
		{"base URL with other scheme", DNSimpleOptions{Token: dnsimpleTestToken, BaseURL: "ftp://api.example.com"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewDNSimple(tt.opts)
			if (err == nil) != tt.ok {
				t.Fatalf("err = %v, want ok = %v", err, tt.ok)
			}
			if err != nil {
				assertNoToken(t, "error", err.Error())
				return
			}
			if p.baseURL != "https://api.dnsimple.com" {
				t.Errorf("base URL = %q", p.baseURL)
			}
		})
	}
}
