package llmmock

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestPickTool(t *testing.T) {
	str := map[string]any{"properties": map[string]any{"command": map[string]any{"type": "string"}}}
	arr := map[string]any{"properties": map[string]any{"command": map[string]any{"type": "array"}}}
	cmd := map[string]any{"properties": map[string]any{"cmd": map[string]any{"type": "string"}}}
	nullable := map[string]any{"properties": map[string]any{"command": map[string]any{"type": []any{"string", "null"}}}}
	arrNull := map[string]any{"properties": map[string]any{"command": map[string]any{"type": []any{"array", "null"}}}}
	other := map[string]any{"properties": map[string]any{"path": map[string]any{"type": "string"}}}
	shell := Step{Tool: "shell", Command: "c"}

	tests := []struct {
		name     string
		tools    []offered
		step     Step
		wantName string
		wantArgs string // empty: nothing offered matches
	}{
		{"string command", []offered{{name: "Bash", schema: str}}, shell, "Bash", `{"command":"c"}`},
		{"array command", []offered{{name: "shell", schema: arr}}, shell, "shell", `{"command":["bash","-lc","c"]}`},
		{"nullable array", []offered{{name: "shell", schema: arrNull}}, shell, "shell", `{"command":["bash","-lc","c"]}`},
		{"cmd property", []offered{{name: "exec_command", schema: cmd}}, shell, "exec_command", `{"cmd":"c"}`},
		{"nullable string", []offered{{name: "execute", schema: nullable}}, shell, "execute", `{"command":"c"}`},
		{"no command property", []offered{{name: "run_command", schema: other}}, shell, "run_command", `{"command":"c"}`},
		{"no schema", []offered{{name: "terminal"}}, shell, "terminal", `{"command":"c"}`},
		{"upper case name", []offered{{name: "BASH", schema: str}}, Step{Tool: "SHELL", Command: "c"}, "BASH", `{"command":"c"}`},
		{"first match wins", []offered{{name: "Read"}, {name: "terminal", schema: cmd}, {name: "bash", schema: str}}, shell, "terminal", `{"cmd":"c"}`},
		{"no shell tool", []offered{{name: "Read", schema: other}, {name: "Edit"}}, shell, "", ""},
		{"nothing offered", nil, shell, "", ""},
		{"built-in tool is not called", []offered{{name: "shell", kind: "local_shell"}}, shell, "", ""},
		{"shell with input", []offered{{name: "bash", schema: str}}, Step{Tool: "shell", Input: map[string]any{"command": "x", "timeout": 5}}, "bash", `{"command":"x","timeout":5}`},
		{"exact name", []offered{{name: "Read"}, {name: "Edit"}}, Step{Tool: "Edit", Input: map[string]any{"path": "/f"}}, "Edit", `{"path":"/f"}`},
		{"exact name without input", []offered{{name: "Edit"}}, Step{Tool: "Edit"}, "Edit", `{}`},
		{"exact name is case sensitive", []offered{{name: "edit"}}, Step{Tool: "Edit"}, "", ""},
		{"exact name not offered", []offered{{name: "Read"}}, Step{Tool: "Edit"}, "", ""},
		{"computer mcp prefix", []offered{{name: "Read"}, {name: "mcp__computer__get_screen_size"}}, Step{Computer: "get_screen_size"}, "mcp__computer__get_screen_size", `{}`},
		{"computer double underscore", []offered{{name: "computer__type_text"}}, Step{Computer: "type_text", Input: map[string]any{"text": "a"}}, "computer__type_text", `{"text":"a"}`},
		{"computer single underscore", []offered{{name: "computer_press_key"}}, Step{Computer: "press_key"}, "computer_press_key", `{}`},
		{"computer slash", []offered{{name: "computer/click"}}, Step{Computer: "click"}, "computer/click", `{}`},
		{"computer upper case", []offered{{name: "Mcp__Computer__Click"}}, Step{Computer: "click"}, "Mcp__Computer__Click", `{}`},
		{"computer other server", []offered{{name: "mcp__other__click"}, {name: "click"}}, Step{Computer: "click"}, "", ""},
		{"computer short name only as suffix", []offered{{name: "mcp__computer__double_click"}}, Step{Computer: "click"}, "", ""},
		{"computer not offered", nil, Step{Computer: "click"}, "", ""},
		{"computer built-in kind", []offered{{name: "computer_click", kind: "local_shell"}}, Step{Computer: "click"}, "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			name, args, ok := pickTool(tc.tools, tc.step)
			if ok != (tc.wantArgs != "") {
				t.Fatalf("ok = %v, want %v", ok, tc.wantArgs != "")
			}
			if name != tc.wantName || args != tc.wantArgs {
				t.Errorf("pickTool = %q, %s; want %q, %s", name, args, tc.wantName, tc.wantArgs)
			}
		})
	}
}

func TestSplit(t *testing.T) {
	tests := []struct {
		in   string
		n    int
		want []string
	}{
		{"abcdef", 3, []string{"ab", "cd", "ef"}},
		{"abcde", 3, []string{"ab", "cd", "e"}},
		{"ab", 5, []string{"a", "b"}},
		{"", 3, nil},
		{"héllo", 2, []string{"hél", "lo"}},
		{"abc", 0, []string{"abc"}},
		{"abc", 1, []string{"abc"}},
	}
	for _, tc := range tests {
		if got := split(tc.in, tc.n); !slices.Equal(got, tc.want) {
			t.Errorf("split(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
		if got := strings.Join(split(tc.in, tc.n), ""); got != tc.in {
			t.Errorf("split(%q, %d) does not rejoin: %q", tc.in, tc.n, got)
		}
	}
}

func TestScriptSteps(t *testing.T) {
	text := func(s string) []Step { return []Step{{Text: s}} }
	tests := []struct {
		name     string
		script   Script
		lastUser string
		want     string
	}{
		{"top-level steps", Script{Steps: text("top")}, "anything", "top"},
		{"match", Script{Scripts: []Variant{{Match: "alpha", Steps: text("a")}, {Steps: text("default")}}}, "run alpha now", "a"},
		{"default", Script{Scripts: []Variant{{Match: "alpha", Steps: text("a")}, {Steps: text("default")}}}, "run beta", "default"},
		{"match after default", Script{Scripts: []Variant{{Steps: text("default")}, {Match: "alpha", Steps: text("a")}}}, "alpha", "a"},
		{"first match wins", Script{Scripts: []Variant{{Match: "al", Steps: text("one")}, {Match: "alpha", Steps: text("two")}}}, "alpha", "one"},
		{"first default wins", Script{Scripts: []Variant{{Steps: text("d1")}, {Steps: text("d2")}}}, "x", "d1"},
		{"no match falls to top-level", Script{Steps: text("top"), Scripts: []Variant{{Match: "alpha", Steps: text("a")}}}, "beta", "top"},
		{"case matters", Script{Scripts: []Variant{{Match: "Alpha", Steps: text("a")}, {Steps: text("d")}}}, "alpha", "d"},
		{"empty script", Script{}, "x", "ok"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, st := stepAt(tc.script.steps(tc.lastUser), 0)
			if st.Text != tc.want {
				t.Errorf("text = %q, want %q", st.Text, tc.want)
			}
		})
	}
}

func TestStepAt(t *testing.T) {
	steps := []Step{{Text: "a"}, {Text: "b"}, {Text: "c"}}
	for n, want := range map[int]int{-1: 0, 0: 0, 1: 1, 2: 2, 3: 2, 99: 2} {
		if i, st := stepAt(steps, n); i != want || st.Text != steps[want].Text {
			t.Errorf("stepAt(%d) = %d, %q; want %d", n, i, st.Text, want)
		}
	}
}

func TestParseScript(t *testing.T) {
	good := `{"usage":{"input":5},"steps":[
		{"tool":"shell","command":"echo hello > ~/mock-step1.txt"},
		{"text":"Done.","chunks":5,"chunkDelayMs":200,"sleepMs":10},
		{"status":429,"text":"slow"},
		{"tool":"Edit","input":{"path":"/f"},"fallbackText":"none"},
		{"computer":"get_screen_size"}],
		"scripts":[{"match":"x","steps":[{"text":"y"}]}]}`
	sc, err := ParseScript([]byte(good))
	if err != nil {
		t.Fatalf("ParseScript: %v", err)
	}
	if len(sc.Steps) != 5 || sc.Steps[1].Chunks != 5 || sc.Steps[1].ChunkDelayMs != 200 || sc.Steps[2].Status != 429 || sc.Steps[3].Input["path"] != "/f" {
		t.Errorf("steps decoded wrong: %+v", sc.Steps)
	}
	if sc.Usage == nil || *sc.Usage.Input != 5 || sc.Usage.Output != nil {
		t.Errorf("usage decoded wrong: %+v", sc.Usage)
	}
	if len(sc.Scripts) != 1 || sc.Scripts[0].Match != "x" {
		t.Errorf("scripts decoded wrong: %+v", sc.Scripts)
	}

	bad := map[string]string{
		"not json":          `{"steps":`,
		"unknown member":    `{"steps":[{"txt":"typo"}]}`,
		"unknown top level": `{"step":[]}`,
		"negative chunks":   `{"steps":[{"text":"a","chunks":-1}]}`,
		"negative delay":    `{"steps":[{"text":"a","chunkDelayMs":-1}]}`,
		"negative sleep":    `{"steps":[{"text":"a","sleepMs":-5}]}`,
		"ok status":         `{"steps":[{"status":200}]}`,
		"status and tool":   `{"steps":[{"status":500,"tool":"shell"}]}`,
		"tool and text":     `{"steps":[{"tool":"shell","text":"a"}]}`,
		"tool and computer": `{"steps":[{"tool":"shell","computer":"click"}]}`,
		"computer and text": `{"steps":[{"computer":"click","text":"a"}]}`,
		"computer, status":  `{"steps":[{"computer":"click","status":500}]}`,
		"negative usage":    `{"steps":[{"text":"a","usage":{"output":-1}}]}`,
		"bad in a variant":  `{"scripts":[{"match":"a","steps":[{"status":99}]}]}`,
		"negative script":   `{"usage":{"cacheRead":-1},"steps":[]}`,
	}
	for name, text := range bad {
		if _, err := ParseScript([]byte(text)); err == nil {
			t.Errorf("%s: ParseScript accepted %s", name, text)
		}
	}
}

func TestTokensOver(t *testing.T) {
	one, two := 1, 2
	got := defaultTokens().over(&Usage{Input: &one}).over(nil).over(&Usage{CacheWrite: &two})
	if want := (tokens{input: 1, output: 20, cacheWrite: 2}); got != want {
		t.Errorf("tokens = %+v, want %+v", got, want)
	}
}

// Delays and sleeps are honored but kept short; a cancelled request stops.
func TestPacing(t *testing.T) {
	sc := mockScript(t, `{"steps":[{"text":"abcdef","chunks":3,"chunkDelayMs":2,"sleepMs":2}]}`)
	_, base := mockStart(t, sc, Options{})
	for _, path := range []string{"/anthropic/v1/messages", "/openai/v1/chat/completions", "/openai/v1/responses"} {
		start := time.Now()
		events := mockSSE(t, mockPost(t, base+path, mockBearerKey, obj{"model": "m", "stream": true, "messages": []any{obj{"role": "user", "content": "x"}}, "input": "x"}))
		if len(events) == 0 {
			t.Errorf("%s: no events", path)
		}
		// sleepMs, plus two gaps between three deltas.
		if d := time.Since(start); d < 6*time.Millisecond {
			t.Errorf("%s: took %v, want at least the 6ms of scripted delays", path, d)
		}
	}
}

func TestPacerStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pc := &pacer{ctx: ctx, delay: time.Hour}
	if !pc.wait() {
		t.Fatal("the first wait must not block")
	}
	done := make(chan bool, 1)
	go func() { done <- pc.wait() }()
	cancel()
	select {
	case ok := <-done:
		if ok {
			t.Error("wait reported success after cancel")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("wait did not return after cancel")
	}
}
