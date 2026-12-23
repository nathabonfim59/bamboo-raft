package llmmock

import (
	"bytes"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
)

// mockSyncBuffer is a log sink the handler goroutines and the test can share.
type mockSyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *mockSyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *mockSyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRecorderNeverHoldsAKey(t *testing.T) {
	const secret = "sk-secret-do-not-record-123"
	logs := &mockSyncBuffer{}
	var seen []Recorded
	var seenMu sync.Mutex
	opts := Options{
		RecordBodies: true,
		Logger:       slog.New(slog.NewTextHandler(logs, nil)),
		OnRecord: func(r Recorded) {
			seenMu.Lock()
			defer seenMu.Unlock()
			seen = append(seen, r)
		},
	}
	sc := mockScript(t, `{"steps":[{"text":"hi"}]}`)
	s, base := mockStart(t, sc, opts)

	secretHeaders := []map[string]string{
		{"X-Api-Key": secret},
		{"Authorization": "Bearer " + secret},
	}
	paths := []struct {
		path string
		body obj
	}{
		{"/anthropic/v1/messages", mockAnthropicRequest(false, 0)},
		{"/anthropic/v1/messages", mockAnthropicRequest(true, 0)},
		{"/openai/v1/chat/completions", mockChatRequest(false, false, 0)},
		{"/openai/v1/responses", mockResponsesRequest(false, 0)},
	}
	for _, hdr := range secretHeaders {
		for _, p := range paths {
			hdr["User-Agent"] = "harness/1.2"
			resp := mockPost(t, base+p.path, hdr, p.body)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("%s: status %d", p.path, resp.StatusCode)
			}
			mockDrain(resp)
		}
		mockDrain(mockDo(t, http.MethodGet, base+"/openai/v1/models", hdr, nil))
		mockDrain(mockDo(t, http.MethodGet, base+"/nowhere", hdr, nil))
	}

	recs := s.Requests()
	if len(recs) != 2*(len(paths)+2) {
		t.Fatalf("recorded %d requests, want %d", len(recs), 2*(len(paths)+2))
	}
	seenMu.Lock()
	if !slices.EqualFunc(recs, seen, func(a, b Recorded) bool { return fmt.Sprintf("%+v", a) == fmt.Sprintf("%+v", b) }) {
		t.Errorf("OnRecord saw %d requests that differ from Requests()", len(seen))
	}
	seenMu.Unlock()

	for i, r := range recs {
		for what, text := range map[string]string{"json": string(marshal(r)), "go": fmt.Sprintf("%+v %#v", r, r)} {
			if strings.Contains(text, secret) {
				t.Errorf("request %d (%s) holds the key in its %s form", i, r.Path, what)
			}
		}
	}
	if strings.Contains(logs.String(), secret) {
		t.Error("the log holds the key")
	}
	if !strings.Contains(logs.String(), "path=/anthropic/v1/messages") {
		t.Errorf("the log has no request line: %q", logs.String())
	}
	for i, r := range recs {
		want := "x-api-key"
		if i >= len(recs)/2 {
			want = "authorization"
		}
		if r.AuthHeader != want {
			t.Errorf("request %d: AuthHeader = %q, want %q", i, r.AuthHeader, want)
		}
	}
}

func TestRecorderFields(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"tool":"shell","command":"c"},{"text":"done"}]}`)
	s, base := mockStart(t, sc, Options{})
	hdr := map[string]string{"X-Api-Key": "k", "User-Agent": "claude-cli/9.9"}
	mockDrain(mockPost(t, base+"/anthropic/v1/messages?beta=true", hdr,
		mockAnthropicRequest(true, 1, mockAnthropicTool("Bash", false), mockAnthropicTool("Read", false))))

	recs := s.Requests()
	if len(recs) != 1 {
		t.Fatalf("recorded %d requests", len(recs))
	}
	got := recs[0]
	if got.Time.IsZero() {
		t.Error("no time")
	}
	want := Recorded{
		Time: got.Time, Method: "POST", Path: "/anthropic/v1/messages", Family: "anthropic",
		AuthHeader: "x-api-key", UserAgent: "claude-cli/9.9", Model: "claude-test", Stream: true,
		ToolResults: 1, Tools: []string{"Bash", "Read"}, Step: 1, Status: 200,
	}
	if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
		t.Errorf("recorded\n  %+v\nwant\n  %+v", got, want)
	}
	if got.Body != "" {
		t.Error("the body is recorded without RecordBodies")
	}

	// Mutating what Requests returns does not change the recorder.
	recs[0].Tools[0] = "changed"
	if s.Requests()[0].Tools[0] != "Bash" {
		t.Error("Requests shares its tool slice with the recorder")
	}
	s.Reset()
	if n := len(s.Requests()); n != 0 {
		t.Errorf("after Reset: %d requests", n)
	}
}

func TestRecorderBodies(t *testing.T) {
	s, base := mockStart(t, Script{}, Options{RecordBodies: true})
	mockDrain(mockPost(t, base+"/openai/v1/chat/completions", mockBearerKey, mockChatRequest(false, false, 0)))
	recs := s.Requests()
	if len(recs) != 1 || !strings.Contains(recs[0].Body, "do the task") {
		t.Errorf("recorded = %+v, want the raw body", recs)
	}
}

func TestUnknownRoutesAreRecorded(t *testing.T) {
	s, base := mockStart(t, Script{}, Options{})
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v1/messages"},
		{http.MethodPost, "/anthropic/v1/models"},
		{http.MethodGet, "/openai/v1/responses"},
		{http.MethodPost, "/openai/v1/embeddings"},
	} {
		resp := mockDo(t, tc.method, base+tc.path, mockBearerKey, nil)
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s %s: status %d, want 404", tc.method, tc.path, resp.StatusCode)
		}
	}
	recs := s.Requests()
	if len(recs) != 4 {
		t.Fatalf("recorded %d requests, want 4", len(recs))
	}
	for _, r := range recs {
		if r.Status != 404 || r.Family != "" || r.AuthHeader != "authorization" {
			t.Errorf("recorded %+v", r)
		}
	}
}

// Conversations are told apart by their own tool results alone, so parallel
// ones never see each other's progress.
func TestParallelConversations(t *testing.T) {
	sc := mockScript(t, `{"steps":[
		{"text":"step 0"},{"text":"step 1"},{"text":"step 2"},{"text":"step 3"}]}`)
	s, base := mockStart(t, sc, Options{})
	var wg sync.WaitGroup
	for n := range 4 {
		for range 5 {
			wg.Go(func() {
				resp := mockPost(t, base+"/anthropic/v1/messages", mockAnthropicKey, mockAnthropicRequest(false, n))
				got := mockObject(t, resp)
				if want := fmt.Sprintf("step %d", n); digStr(t, got, "content", 0, "text") != want {
					t.Errorf("conversation with %d tool results got %q, want %q", n, digStr(t, got, "content", 0, "text"), want)
				}
			})
		}
	}
	wg.Wait()
	if n := len(s.Requests()); n != 20 {
		t.Errorf("recorded %d requests, want 20", n)
	}
}

func mockDrain(resp *http.Response) {
	buf := make([]byte, 4096)
	for {
		if _, err := resp.Body.Read(buf); err != nil {
			return
		}
	}
}
