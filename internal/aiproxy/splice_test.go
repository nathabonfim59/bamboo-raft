package aiproxy

import (
	"strings"
	"testing"
)

// aiproxySplice runs the proxy's splice of a body for a route, as
// prepareBody does, with the session header given.
func aiproxySplice(t *testing.T, prefix string, w wire, body, sandbox, session string) string {
	t.Helper()
	p := &Proxy{logger: discardLogger()}
	h := map[string][]string{}
	if session != "" {
		h["Session-Id"] = []string{session}
	}
	out, _ := p.prepareBody([]byte(body), route{name: prefix, provider: providers[prefix]}, w, sandbox, h)
	return string(out)
}

func TestScanObject(t *testing.T) {
	tests := []struct {
		name, in string
		ok       bool
		members  []string
	}{
		{"plain", `{"a":1,"b":[1,{"c":2}]}`, true, []string{"a", "b"}},
		// Each name is read before the next value: a name taken after
		// the decoder moved on would be lost or wrong.
		{"many members", `{"model":"m","stream":true,"messages":[{"role":"user"}],"z":{"y":"x"},"last":null}`, true,
			[]string{"model", "stream", "messages", "z", "last"}},
		{"whitespace kept outside", " \n{ \"a\" : 1 ,\t\"b\":\"x\" }\n", true, []string{"a", "b"}},
		{"escaped name", `{"str\u0065am":true}`, true, []string{"stream"}},
		{"empty", `{}`, true, nil},
		{"array", `[1,2]`, false, nil},
		{"duplicate name", `{"a":1,"a":2}`, false, nil},
		{"trailing garbage", `{"a":1} x`, false, nil},
		{"two objects", `{"a":1}{"b":2}`, false, nil},
		{"invalid utf-8", "{\"a\":\"\xff\"}", false, nil},
		{"truncated", `{"a":`, false, nil},
		{"not json", `hello`, false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o, err := scanObject([]byte(tt.in))
			if (err == nil) != tt.ok {
				t.Fatalf("scanObject(%q) error = %v, want ok %v", tt.in, err, tt.ok)
			}
			if !tt.ok {
				return
			}
			if len(o.members) != len(tt.members) {
				t.Fatalf("members = %v, want %v", o.members, tt.members)
			}
			for i, m := range o.members {
				if m.name != tt.members[i] {
					t.Errorf("member %d = %q, want %q", i, m.name, tt.members[i])
				}
			}
			if tt.in[o.open] != '{' || tt.in[o.close] != '}' {
				t.Errorf("braces at %d and %d are %q %q", o.open, o.close, tt.in[o.open], tt.in[o.close])
			}
		})
	}
}

// TestSpliceIncludeUsage checks every case of the include_usage splice on
// the OpenAI route: only a stream whose include_usage is not already true is
// changed, and only by the bytes of the splice.
func TestSpliceIncludeUsage(t *testing.T) {
	const pck = `"prompt_cache_key":"` // the OpenAI route also adds its key
	tests := []struct {
		name, in, want string
	}{
		{"absent", `{"model":"m","stream":true}`,
			`{"model":"m","stream":true,"stream_options":{"include_usage":true},` + pck},
		{"absent, whitespace before the brace kept", "{\"stream\": true\n}",
			"{\"stream\": true,\"stream_options\":{\"include_usage\":true}," + pck},
		{"empty options", `{"stream":true,"stream_options":{}}`,
			`{"stream":true,"stream_options":{"include_usage":true},` + pck},
		{"options without it", `{"stream":true,"stream_options":{ "x":1 }}`,
			`{"stream":true,"stream_options":{ "x":1,"include_usage":true },` + pck},
		{"false", `{"stream":true,"stream_options":{"include_usage":false,"x":1}}`,
			`{"stream":true,"stream_options":{"include_usage":true,"x":1},` + pck},
		{"null value", `{"stream":true,"stream_options":{"include_usage":null}}`,
			`{"stream":true,"stream_options":{"include_usage":true},` + pck},
		{"null options", `{"stream":true,"stream_options":null}`,
			`{"stream":true,"stream_options":{"include_usage":true},` + pck},
		{"already true", `{"stream":true,"stream_options":{"include_usage" : true}}`,
			`{"stream":true,"stream_options":{"include_usage" : true},` + pck},
		{"not a stream", `{"stream":false}`, `{"stream":false,` + pck},
		{"stream absent", `{"model":"m"}`, `{"model":"m",` + pck},
		{"options not an object", `{"stream":true,"stream_options":"x"}`, `{"stream":true,"stream_options":"x",` + pck},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := aiproxySplice(t, "openai", wireChat, tt.in, "bx_a", "")
			if !strings.HasPrefix(got, tt.want) {
				t.Fatalf("spliced\n%s\nwant a prefix of\n%s", got, tt.want)
			}
			if !strings.HasSuffix(got, `"}`) && !strings.HasSuffix(got, "\"\n}") {
				t.Fatalf("spliced %s does not end with the key", got)
			}
		})
	}
}

// TestSpliceOnlyWhereDocumented: no include_usage and no prompt_cache_key for
// providers that do not document them, nothing on Anthropic Messages, and no
// prompt_cache_key from the proxy where the client sent one.
func TestSpliceOnlyWhereDocumented(t *testing.T) {
	stream := `{"model":"m","stream":true}`
	tests := []struct {
		name, prefix string
		w            wire
		in, want     string
	}{
		{"mistral chat untouched", "mistral", wireChat, stream, stream},
		{"llmgateway chat untouched", "llmgateway", wireChat, stream, stream},
		{"opencode chat untouched", "opencode", wireChat, stream, stream},
		{"deepseek chat: include_usage, no key", "deepseek", wireChat, stream,
			`{"model":"m","stream":true,"stream_options":{"include_usage":true}}`},
		{"openrouter responses untouched", "openrouter", wireResponses, stream, stream},
		{"anthropic messages untouched", "anthropic", wireMessages, stream, stream},
		{"openrouter messages untouched", "openrouter", wireMessages, stream, stream},
		{"openai with its own key", "openai", wireResponses,
			`{"model":"m","prompt_cache_key":"019b-own","input":[]}`,
			`{"model":"m","prompt_cache_key":"019b-own","input":[]}`},
		{"openai with a null key", "openai", wireResponses,
			`{"model":"m","prompt_cache_key":null}`, `{"model":"m","prompt_cache_key":null}`},
		{"openai chat with its own key and usage", "openai", wireChat,
			`{"stream":true,"stream_options":{"include_usage":true},"prompt_cache_key":"k"}`,
			`{"stream":true,"stream_options":{"include_usage":true},"prompt_cache_key":"k"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := aiproxySplice(t, tt.prefix, tt.w, tt.in, "bx_a", ""); got != tt.want {
				t.Fatalf("spliced\n%s\nwant\n%s", got, tt.want)
			}
		})
	}
}

// TestSpliceUntouchedBodies: a body that is not one JSON object goes as it
// came, and is counted.
func TestSpliceUntouchedBodies(t *testing.T) {
	for _, in := range []string{`[{"stream":true}]`, `{"stream":true,"stream":true}`, `{"stream":true`, "", `{"stream":true} `[:3]} {
		p := &Proxy{logger: discardLogger()}
		out, _ := p.prepareBody([]byte(in), route{name: "openai", provider: providers["openai"]}, wireChat, "bx_a", nil)
		if string(out) != in {
			t.Errorf("body %q forwarded as %q", in, out)
		}
		if p.Stats().SpliceSkipped != 1 {
			t.Errorf("body %q: SpliceSkipped = %d, want 1", in, p.Stats().SpliceSkipped)
		}
	}
}

// TestPromptCacheKeyValue: a short fixed prefix, no raw id, one key per
// sandbox and session, two sandboxes never share one.
func TestPromptCacheKeyValue(t *testing.T) {
	a := promptCacheKey("bx_aaaa", "")
	if !strings.HasPrefix(a, "bbr1_") || len(a) != len("bbr1_")+22 {
		t.Fatalf("key %q: want bbr1_ and 22 characters", a)
	}
	if strings.Contains(a, "bx_aaaa") {
		t.Fatalf("key %q holds the sandbox id", a)
	}
	if promptCacheKey("bx_aaaa", "") != a {
		t.Fatal("the key of a sandbox is not stable")
	}
	if promptCacheKey("bx_bbbb", "") == a {
		t.Fatal("two sandboxes share a key")
	}
	s1, s2 := promptCacheKey("bx_aaaa", "s-1"), promptCacheKey("bx_aaaa", "s-2")
	if s1 == s2 || s1 == a {
		t.Fatal("a sandbox's two sessions share a key")
	}
	if promptCacheKey("bx_bbbb", "s-1") == s1 {
		t.Fatal("two sandboxes with one session id share a key")
	}
	// The separator: no (sandbox, session) pair runs into another.
	if promptCacheKey("bx_a", "ab") == promptCacheKey("bx_aa", "b") {
		t.Fatal("sandbox and session run into each other")
	}
	// Through the splice: the key in the body is the one of the session
	// header.
	got := aiproxySplice(t, "openai", wireResponses, `{"model":"m"}`, "bx_aaaa", "s-1")
	if want := `{"model":"m","prompt_cache_key":"` + s1 + `"}`; got != want {
		t.Fatalf("spliced %s, want %s", got, want)
	}
}

// TestApplyEditsOrder: two members added at one place keep their order.
func TestApplyEditsOrder(t *testing.T) {
	body := `{"stream":true}`
	for range 20 {
		got := aiproxySplice(t, "openai", wireChat, body, "bx_a", "")
		want := `{"stream":true,"stream_options":{"include_usage":true},"prompt_cache_key":"` + promptCacheKey("bx_a", "") + `"}`
		if got != want {
			t.Fatalf("spliced %s, want %s", got, want)
		}
	}
}

func TestRequestModel(t *testing.T) {
	for in, want := range map[string]string{
		`{"model":"claude-x"}`:    "claude-x",
		`{"model":"a\u00e9"}`:     "aé",
		`{"model":3}`:             "",
		`{"messages":[]}`:         "",
		`{"x":{"model":"inner"}}`: "",
	} {
		o, err := scanObject([]byte(in))
		if err != nil {
			t.Fatal(err)
		}
		if got := requestModel([]byte(in), o); got != want {
			t.Errorf("requestModel(%s) = %q, want %q", in, got, want)
		}
	}
}
