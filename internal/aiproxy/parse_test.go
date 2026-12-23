package aiproxy

import (
	"bytes"
	"compress/gzip"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"

	"github.com/nathabonfim59/bamboo-raft/internal/llmmock"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// aiproxyMockScript is the scripted provider of the usage tests: input 100,
// output 20, cache read 30, cache write 5.
func aiproxyMockScript() llmmock.Script {
	return llmmock.Script{
		Steps: []llmmock.Step{{Text: "hello there, friend", Chunks: 3}},
		Usage: &llmmock.Usage{Input: new(100), Output: new(20), CacheRead: new(30), CacheWrite: new(5)},
	}
}

// aiproxyMockRequest is a request of the wire shape to the scripted
// provider, at its own paths (the proxy's routes without the prefix
// replaced).
func aiproxyMockRequest(w wire, stream bool) (path, body string) {
	s := "false"
	if stream {
		s = "true"
	}
	switch w {
	case wireMessages:
		return "/anthropic/v1/messages", `{"model":"claude-test","max_tokens":10,"stream":` + s + `,"messages":[{"role":"user","content":"hi"}]}`
	case wireChat:
		return "/openai/v1/chat/completions", `{"model":"gpt-test","stream":` + s + `,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hi"}]}`
	default:
		return "/openai/v1/responses", `{"model":"gpt-test","stream":` + s + `,"input":"hi"}`
	}
}

// aiproxyMockAnswer returns the scripted provider's answer to a request of
// the wire shape: its content type and bytes.
func aiproxyMockAnswer(t *testing.T, w wire, stream bool) (string, []byte) {
	t.Helper()
	path, body := aiproxyMockRequest(w, stream)
	mock := llmmock.New(aiproxyMockScript(), llmmock.Options{})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer k")
	rec := httptest.NewRecorder()
	mock.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("mock answered %d: %s", rec.Code, rec.Body)
	}
	return rec.Header().Get("Content-Type"), rec.Body.Bytes()
}

// aiproxyWantCounts are the counts the mock's usage maps to per wire shape:
// OpenAI's input includes the cache, and Responses reports no cache write.
func aiproxyWantCounts(w wire) (model string, input, output, read int64, write *int64) {
	switch w {
	case wireMessages:
		return "claude-test", 100, 20, 30, new(int64(5))
	case wireChat:
		return "gpt-test", 100, 20, 30, new(int64(5))
	default:
		return "gpt-test", 105, 20, 30, nil
	}
}

func aiproxyCheckCounts(t *testing.T, w wire, c counts) {
	t.Helper()
	model, input, output, read, write := aiproxyWantCounts(w)
	if c.model != model {
		t.Errorf("model = %q, want %q", c.model, model)
	}
	for _, f := range []struct {
		name string
		got  *int64
		want int64
	}{{"input", c.input, input}, {"output", c.output, output}, {"cache read", c.cacheRead, read}} {
		if f.got == nil || *f.got != f.want {
			t.Errorf("%s = %v, want %d", f.name, aiproxyCount(f.got), f.want)
		}
	}
	if (write == nil) != (c.cacheWrite == nil) || write != nil && *write != *c.cacheWrite {
		t.Errorf("cache write = %v, want %v", aiproxyCount(c.cacheWrite), aiproxyCount(write))
	}
}

func aiproxyCount(p *int64) any {
	if p == nil {
		return "absent"
	}
	return *p
}

var aiproxyWires = []wire{wireMessages, wireChat, wireResponses}

// TestUsageParsersFromMock reads the usage of every wire shape, streamed and
// not, from the scripted provider's answers (the provider the harnesses ran
// against in M0), whole and in one-byte writes.
func TestUsageParsersFromMock(t *testing.T) {
	for _, w := range aiproxyWires {
		for _, stream := range []bool{false, true} {
			t.Run(w.String()+map[bool]string{true: "/stream", false: "/body"}[stream], func(t *testing.T) {
				ct, answer := aiproxyMockAnswer(t, w, stream)
				if got := strings.HasPrefix(ct, "text/event-stream"); got != stream {
					t.Fatalf("content type %q for stream %v", ct, stream)
				}
				whole := newUsageParser(w, stream, "")
				_, _ = whole.Write(answer)
				c, ok := whole.result()
				if !ok {
					t.Fatal("the parser stopped")
				}
				aiproxyCheckCounts(t, w, c)

				bytewise := newUsageParser(w, stream, "")
				for i := range answer {
					_, _ = bytewise.Write(answer[i : i+1])
				}
				c2, ok := bytewise.result()
				if !ok {
					t.Fatal("the parser stopped on one-byte writes")
				}
				aiproxyCheckCounts(t, w, c2)
			})
		}
	}
}

// TestUsageParserCRLF reads an event stream with CR LF line ends split
// between writes.
func TestUsageParserCRLF(t *testing.T) {
	_, answer := aiproxyMockAnswer(t, wireMessages, true)
	crlf := bytes.ReplaceAll(answer, []byte("\n"), []byte("\r\n"))
	p := newUsageParser(wireMessages, true, "")
	for chunk := range slices.Chunk(crlf, 7) {
		_, _ = p.Write(chunk)
	}
	c, ok := p.result()
	if !ok {
		t.Fatal("the parser stopped")
	}
	aiproxyCheckCounts(t, wireMessages, c)
}

// TestUsageAbsentIsNotZero: a stream that reports no usage has no counts,
// not counts of zero.
func TestUsageAbsentIsNotZero(t *testing.T) {
	stream := "data: {\"model\":\"m\",\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n"
	p := newUsageParser(wireChat, true, "")
	_, _ = p.Write([]byte(stream))
	c, ok := p.result()
	if !ok {
		t.Fatal("the parser stopped")
	}
	if c.model != "m" || c.input != nil || c.output != nil || c.cacheRead != nil || c.cacheWrite != nil {
		t.Fatalf("counts %+v, want the model and no counts", c)
	}
	// Anthropic without cache fields: read and write absent.
	p = newUsageParser(wireMessages, false, "")
	_, _ = p.Write([]byte(`{"model":"c","usage":{"input_tokens":7,"output_tokens":3}}`))
	c, _ = p.result()
	if c.cacheRead != nil || c.cacheWrite != nil || c.input == nil || *c.input != 7 {
		t.Fatalf("counts %+v", c)
	}
}

// TestUsageDeepSeekCache maps DeepSeek's prompt_cache_hit_tokens to the
// cache read when the OpenAI detail is absent.
func TestUsageDeepSeekCache(t *testing.T) {
	p := newUsageParser(wireChat, false, "")
	_, _ = p.Write([]byte(`{"model":"deepseek-chat","usage":{"prompt_tokens":50,"completion_tokens":4,"prompt_cache_hit_tokens":40,"prompt_cache_miss_tokens":10}}`))
	c, ok := p.result()
	if !ok || *c.input != 10 || *c.cacheRead != 40 || *c.output != 4 || c.cacheWrite != nil {
		t.Fatalf("counts %+v", c)
	}
}

// TestUsageCompressed decodes gzip and zstd answers on the copy; br loses
// the counts.
func TestUsageCompressed(t *testing.T) {
	_, answer := aiproxyMockAnswer(t, wireChat, true)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(answer)
	_ = zw.Close()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	zs := enc.EncodeAll(answer, nil)
	_ = enc.Close()
	for _, tt := range []struct {
		encoding string
		data     []byte
		ok       bool
	}{{"gzip", gz.Bytes(), true}, {"zstd", zs, true}, {"br", gz.Bytes(), false}, {"identity", answer, true}} {
		p := newUsageParser(wireChat, true, tt.encoding)
		_, _ = p.Write(tt.data)
		c, ok := p.result()
		if ok != tt.ok {
			t.Fatalf("%s: ok = %v, want %v", tt.encoding, ok, tt.ok)
		}
		if ok {
			aiproxyCheckCounts(t, wireChat, c)
		}
	}
}

// TestUsageParserGarbage: whatever the answer holds, the parser neither
// panics nor fails a write.
func TestUsageParserGarbage(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	inputs := [][]byte{
		[]byte("data: {not json\n\n"),
		[]byte("data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":\"x\"}}}\n\n"),
		[]byte("data: {\"usage\":{\"prompt_tokens\":-5}}\n\n"),
		bytes.Repeat([]byte("x"), maxEventData+10),
		[]byte("\r\r\n\n\r"),
	}
	for range 50 {
		b := make([]byte, rng.IntN(4096))
		for i := range b {
			b[i] = byte(rng.UintN(256))
		}
		inputs = append(inputs, b)
	}
	for _, w := range aiproxyWires {
		for _, stream := range []bool{true, false} {
			for _, in := range inputs {
				p := newUsageParser(w, stream, "")
				if n, err := p.Write(in); n != len(in) || err != nil {
					t.Fatalf("Write = %d, %v", n, err)
				}
				_, _ = p.result()
			}
		}
	}
	// A parser that stopped stays stopped.
	p := newUsageParser(wireChat, false, "")
	_, _ = p.Write(bytes.Repeat([]byte("y"), maxParsedBody+1))
	_, _ = p.Write([]byte(`{"usage":{"prompt_tokens":1}}`))
	if _, ok := p.result(); ok {
		t.Fatal("an answer over the bound still gave counts")
	}
	var nilParser *usageParser
	if n, err := nilParser.Write([]byte("x")); n != 1 || err != nil {
		t.Fatal("a nil parser fails writes")
	}
}

// TestUsageDocumentedSamples reads answers written by hand in each
// provider's documented shape (testdata/usage, sources.txt names the page of
// each), whole and one byte at a time. cache_read and cache_write are
// checked per sample: the real-key smoke reads them for cache hits.
func TestUsageDocumentedSamples(t *testing.T) {
	sources, err := os.ReadFile(filepath.Join("testdata", "usage", "sources.txt"))
	if err != nil {
		t.Fatal(err)
	}
	type want struct {
		model               string
		input, output, read int64
		write               *int64 // nil: the provider does not report it
	}
	tests := []struct {
		file   string
		w      wire
		stream bool
		want   want
	}{
		{"anthropic-stream.sse", wireMessages, true, want{"claude-sonnet-4-5", 25, 15, 12000, new(int64(1800))}},
		{"anthropic-stream-cumulative.sse", wireMessages, true, want{"claude-sonnet-4-5", 25, 42, 13800, new(int64(0))}},
		{"anthropic-body.json", wireMessages, false, want{"claude-sonnet-4-5", 21, 393, 0, new(int64(188086))}},
		{"chat-stream.sse", wireChat, true, want{"gpt-4.1-2025-04-14", 86, 300, 1920, nil}},
		{"chat-body.json", wireChat, false, want{"gpt-4.1-2025-04-14", 86, 300, 1920, nil}},
		{"responses-stream.sse", wireResponses, true, want{"gpt-5-2025-08-07", 86, 300, 1920, nil}},
		{"responses-body.json", wireResponses, false, want{"gpt-5-2025-08-07", 86, 300, 1920, nil}},
		{"deepseek-stream.sse", wireChat, true, want{"deepseek-chat", 24, 11, 1000, nil}},
		{"deepseek-body.json", wireChat, false, want{"deepseek-chat", 24, 11, 1000, nil}},
	}
	for _, tt := range tests {
		t.Run(tt.file, func(t *testing.T) {
			if !bytes.Contains(sources, []byte("`"+tt.file+"`")) {
				t.Fatalf("sources.txt does not name the source of %s", tt.file)
			}
			data, err := os.ReadFile(filepath.Join("testdata", "usage", tt.file))
			if err != nil {
				t.Fatal(err)
			}
			for _, step := range []int{len(data), 1} {
				p := newUsageParser(tt.w, tt.stream, "")
				for chunk := range slices.Chunk(data, step) {
					_, _ = p.Write(chunk)
				}
				c, ok := p.result()
				if !ok {
					t.Fatalf("writes of %d: the parser stopped", step)
				}
				if c.model != tt.want.model {
					t.Errorf("writes of %d: model %q, want %q", step, c.model, tt.want.model)
				}
				for _, f := range []struct {
					name string
					got  *int64
					want int64
				}{{"input", c.input, tt.want.input}, {"output", c.output, tt.want.output}, {"cache_read", c.cacheRead, tt.want.read}} {
					if f.got == nil || *f.got != f.want {
						t.Errorf("writes of %d: %s = %v, want %d", step, f.name, aiproxyCount(f.got), f.want)
					}
				}
				if (tt.want.write == nil) != (c.cacheWrite == nil) || tt.want.write != nil && *tt.want.write != *c.cacheWrite {
					t.Errorf("writes of %d: cache_write = %v, want %v", step, aiproxyCount(c.cacheWrite), aiproxyCount(tt.want.write))
				}
			}
		})
	}
}
