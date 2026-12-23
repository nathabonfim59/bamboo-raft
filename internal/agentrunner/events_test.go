package agentrunner

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

func TestUTF16Len(t *testing.T) {
	tests := []struct {
		s    string
		want int64
	}{
		{"", 0},
		{"abc", 3},
		{"é", 1},
		{"中文", 2},
		{"😀", 2},
		{"a😀b", 4},
		{"𝄞𝄞", 4},
		{"\uFFFD", 1},
	}
	for _, tt := range tests {
		if got := utf16Len(tt.s); got != tt.want {
			t.Errorf("utf16Len(%q) = %d, want %d", tt.s, got, tt.want)
		}
	}
}

func TestCleanText(t *testing.T) {
	tests := []struct{ in, want string }{
		{"plain", "plain"},
		{"a\x00b", "a\uFFFDb"},
		{"bad \xff byte", "bad \uFFFD byte"},
		{"😀", "😀"},
	}
	for _, tt := range tests {
		if got := cleanText(tt.in); got != tt.want {
			t.Errorf("cleanText(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
	if got := cleanLabel("model\nx\x01y", 100); got != "modelxy" {
		t.Errorf("cleanLabel = %q", got)
	}
	if got := cutBytes("aé", 2); got != "a" {
		t.Errorf("cutBytes cut inside a character: %q", got)
	}
}

// TestDeltaOffsets streams text with characters outside the BMP through a
// turn's events and checks the UTF-16 offsets and the splitting of long
// text.
func TestDeltaOffsets(t *testing.T) {
	r, err := New(Options{StateDir: t.TempDir(), Home: "/home/user", Caller: newFakeControlPlane()})
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	conv := coreConv()
	te := newTurnEvents(r, conv, "p1", "m")
	for _, s := range []string{"Hé", "😀😀", "", "x\x00", strings.Repeat("ab", maxDeltaBytes)} {
		te.delta(te.message("m1"), s)
	}
	lines, err := r.out.pending(1000, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	var offsets []int64
	var end int64
	events := 0
	for _, l := range lines {
		var it agentwire.Item
		mustUnmarshal(t, l, &it)
		switch it.Kind {
		case agentwire.ItemDelta:
			if it.Delta.EventID != "m1" || it.Delta.ConversationID != conv || len(it.Delta.Text) > maxDeltaBytes {
				t.Fatalf("delta = %+v", it.Delta)
			}
			offsets = append(offsets, it.Delta.Offset)
			end = it.Delta.Offset + utf16Len(it.Delta.Text)
		case agentwire.ItemEvent:
			events++
		}
	}
	want := []int64{0, 2, 6, 8, 8 + maxDeltaBytes}
	if fmt.Sprint(offsets) != fmt.Sprint(want) {
		t.Fatalf("offsets = %v, want %v", offsets, want)
	}
	if end != 8+2*maxDeltaBytes || events != 1 {
		t.Fatalf("end offset %d, open events %d", end, events)
	}
}

// TestToolResultTrimming cuts long results with a marker and replaces big
// images by a marker with their size.
func TestToolResultTrimming(t *testing.T) {
	long := strings.Repeat("x", agentwire.MaxToolResultBytes+1000)
	r := toolResultOf("c1", &ToolResult{Content: long})
	if len(r.Text) > agentwire.MaxToolResultBytes+64 || !strings.Contains(r.Text, "[cut: 1000 bytes not shown]") {
		t.Fatalf("cut result: %d bytes, tail %q", len(r.Text), r.Text[len(r.Text)-40:])
	}
	if r.Blocks != nil {
		t.Fatal("a result without images has blocks")
	}

	big := make([]byte, agentwire.MaxImageBytes+1)
	small := []byte{0x89, 'P', 'N', 'G'}
	r = toolResultOf("c2", &ToolResult{Content: "shot", Images: []Image{{MediaType: "image/png", Data: big}, {MediaType: "image/png", Data: small}}})
	if len(r.Blocks) != 3 {
		t.Fatalf("blocks = %+v", r.Blocks)
	}
	if r.Blocks[0].Text != "shot" {
		t.Errorf("text block = %+v", r.Blocks[0])
	}
	if want := fmt.Sprintf("[image omitted: %d bytes]", len(big)); r.Blocks[1].Type != "text" || r.Blocks[1].Text != want {
		t.Errorf("big image block = %+v, want %q", r.Blocks[1], want)
	}
	if b := r.Blocks[2]; b.Type != "image" || b.Source == nil || b.Source.Data != "iVBORw==" || b.Source.MediaType != "image/png" {
		t.Errorf("small image block = %+v", b)
	}
	d := &responseData{Tools: []toolEntry{{Use: toolUse{ID: "c2", Type: "tool_use", Name: "screenshot"}, Result: r}}}
	ev := responseEvent("m-tools", "p1", "", 1, d)
	var back struct {
		Tools []struct {
			Result struct {
				Content []contentBlock `json:"content"`
			} `json:"result"`
		} `json:"tools"`
	}
	mustUnmarshal(t, ev.Data, &back)
	if len(back.Tools) != 1 || len(back.Tools[0].Result.Content) != 3 {
		t.Fatalf("encoded blocks: %s", ev.Data)
	}
}

// TestEventSizeCap cuts the biggest parts of an event until it fits.
func TestEventSizeCap(t *testing.T) {
	tests := []struct {
		name string
		keep int // the least the event keeps
		data func() *responseData
	}{
		{"long text", agentwire.MaxEventBytes / 2, func() *responseData {
			return &responseData{Content: strings.Repeat("t", 2*agentwire.MaxEventBytes)}
		}},
		{"text that escapes", agentwire.MaxEventBytes / 4, func() *responseData {
			return &responseData{Content: strings.Repeat("\x01\"", agentwire.MaxEventBytes/2)}
		}},
		{"many results", agentwire.MaxEventBytes / 4, func() *responseData {
			d := &responseData{}
			for i := range 8 {
				d.Tools = append(d.Tools, toolEntry{
					Use:    toolUse{ID: fmt.Sprint("c", i), Type: "tool_use", Name: "Read", Input: jsontext.Value(`{"path":"` + strings.Repeat("p", 50<<10) + `"}`)},
					Result: toolResultOf(fmt.Sprint("c", i), &ToolResult{Content: strings.Repeat("r", agentwire.MaxToolResultBytes)}),
				})
			}
			return d
		}},
		{"many images", agentwire.MaxEventBytes / 4, func() *responseData {
			d := &responseData{}
			var imgs []Image
			for range 6 {
				imgs = append(imgs, Image{MediaType: "image/png", Data: make([]byte, agentwire.MaxImageBytes)})
			}
			d.Tools = []toolEntry{{Use: toolUse{ID: "c", Type: "tool_use"}, Result: toolResultOf("c", &ToolResult{Images: imgs})}}
			return d
		}},
		{"thousands of tools", 0, func() *responseData {
			d := &responseData{}
			for i := range 20000 {
				d.Tools = append(d.Tools, toolEntry{Use: toolUse{ID: fmt.Sprint("c", i), Type: "tool_use", Name: "Bash",
					Input: jsontext.Value(`{"command":"` + strings.Repeat("e", 40) + `"}`)}})
			}
			return d
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev := responseEvent("m1-tools", "p1", "", 1, tt.data())
			n, err := ev.EncodedSize()
			if err != nil || n > agentwire.MaxEventBytes {
				t.Fatalf("event of %d bytes (limit %d), %v", n, agentwire.MaxEventBytes, err)
			}
			if err := ev.Validate(); err != nil {
				t.Fatalf("cut event invalid: %v", err)
			}
			if n < tt.keep {
				t.Errorf("cut far too much: %d bytes left, want at least %d", n, tt.keep)
			}
		})
	}
}

// TestPromptEventCap cuts a prompt that escapes badly enough to break the
// event limit.
func TestPromptEventCap(t *testing.T) {
	prompt := strings.Repeat("\x02", agentwire.MaxPromptBytes)
	ev := promptEvent("p1", "", 1, prompt, agentwire.PromptRunning, "")
	if n, _ := ev.EncodedSize(); n > agentwire.MaxEventBytes {
		t.Fatalf("prompt event of %d bytes", n)
	}
	var d promptData
	mustUnmarshal(t, ev.Data, &d)
	if !strings.Contains(d.Prompt, "bytes not shown]") || !utf8.ValidString(d.Prompt) {
		t.Fatal("the cut prompt has no marker")
	}
	short := promptEvent("p1", "", 1, "hi", agentwire.PromptFailed, "boom")
	mustUnmarshal(t, short.Data, &d)
	if d.Prompt != "hi" || d.Status != agentwire.PromptFailed || d.Error != "boom" {
		t.Fatalf("prompt data = %+v", d)
	}
}

// TestCleanJSON drops what is not JSON and cleans NUL out of strings.
func TestCleanJSON(t *testing.T) {
	if cleanJSON(jsontext.Value(`{"a":`)) != nil {
		t.Error("invalid JSON kept")
	}
	got := cleanJSON(jsontext.Value(`{"k\u0000":"v\u0000"}`))
	var m map[string]string
	if err := json.Unmarshal(got, &m); err != nil || m["k\uFFFD"] != "v\uFFFD" {
		t.Errorf("cleaned %s, %v", got, err)
	}
	if string(objectData(jsontext.Value(`[1]`))) != `{}` || string(objectData(nil)) != `{}` {
		t.Error("objectData kept a non-object")
	}
}

// TestMessageIDs replaces ids an event cannot use.
func TestMessageIDs(t *testing.T) {
	te := newTurnEvents(nil, "", "p1", "")
	for _, id := range []string{"msg_01", "has space", strings.Repeat("a", agentwire.MaxIDLen), ""} {
		m := te.message(id)
		if !usableID(m.id+toolsSuffix, agentwire.MaxIDLen) {
			t.Errorf("message id %q became %q, unusable with its suffix", id, m.id)
		}
		if id == "msg_01" && m.id != id {
			t.Errorf("a good id was replaced: %q", m.id)
		}
	}
}

// TestCleanError keeps the first non-empty line of an error, cut to 512
// bytes.
func TestCleanError(t *testing.T) {
	long := strings.Repeat("é", 400) // 800 bytes
	tests := []struct{ in, want string }{
		{"exit status 1", "exit status 1"},
		{"exit status 1\nSECRET_KEY=s3cr3t-value", "exit status 1"},
		{"\n\n  exit status 2  \r\nmore", "exit status 2"},
		{long, strings.Repeat("é", 256)},
		{"", ""},
	}
	for _, tt := range tests {
		if got := cleanError(tt.in); got != tt.want {
			t.Errorf("cleanError(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// TestTextAfterDoneMessage starts a new message for text without a message
// id after the last message's final event: given to the done message, the
// text would be lost.
func TestTextAfterDoneMessage(t *testing.T) {
	te := newTurnEvents(nil, "", "p1", "")
	first := te.message("")
	if again := te.message(""); again != first {
		t.Fatal("text without an id did not go to the open message")
	}
	first.done = true
	second := te.message("")
	if second == first || second.id == first.id {
		t.Fatalf("text after a done message went to it (id %q)", second.id)
	}
	named := te.message("msg_1")
	named.done = true
	if next := te.message(""); next == named {
		t.Fatal("text without an id went to a done named message")
	}
}
