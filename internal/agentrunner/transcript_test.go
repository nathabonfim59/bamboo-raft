package agentrunner

import (
	"bufio"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestTranscripts keeps conversations on disk, lists them newest first
// within the limit, skips what is not a conversation, and appends events.
func TestTranscripts(t *testing.T) {
	dir := t.TempDir()
	ts, err := openTranscripts(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer ts.close()
	t0 := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	var ids []string
	for i := range 3 {
		id := coreConv()
		m, err := ts.create(id, t0.Add(time.Duration(i)*time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		if i == 0 {
			m.LastPromptAt = t0.Add(time.Hour) // the oldest was prompted last
			m.Prompts = 2
			if err := ts.save(m); err != nil {
				t.Fatal(err)
			}
		}
	}
	os.Mkdir(filepath.Join(dir, "not-a-uuid"), 0o700)
	os.Mkdir(filepath.Join(dir, coreConv()), 0o700) // no meta

	got := ts.list(10)
	if len(got) != 3 || got[0].ID != ids[0] || got[1].ID != ids[2] || got[2].ID != ids[1] {
		t.Fatalf("list = %+v", got)
	}
	if got[0].Prompts != 2 {
		t.Fatalf("counters lost: %+v", got[0])
	}
	if got := ts.list(2); len(got) != 2 {
		t.Fatalf("limit: %d", len(got))
	}
	if again, err := ts.create(ids[0], t0); err != nil || again.Prompts != 2 {
		t.Fatalf("create of an existing conversation: %+v, %v", again, err)
	}
	if ts.exists(coreConv()) || !ts.exists(ids[1]) || ts.exists("../x") {
		t.Fatal("exists")
	}

	ev := promptEvent("p1", ids[1], 1, "hello", agentwire.PromptFinished, "")
	for range 2 {
		if err := ts.appendEvent(&ev); err != nil {
			t.Fatal(err)
		}
	}
	f, err := os.Open(filepath.Join(dir, ids[1], transcriptName))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	n := 0
	for sc := bufio.NewScanner(f); sc.Scan(); n++ {
		var back agentwire.SandboxEvent
		mustUnmarshal(t, sc.Bytes(), &back)
		if back.ID != "p1" {
			t.Fatalf("transcript line %d: %+v", n, back)
		}
	}
	if n != 2 {
		t.Fatalf("transcript lines = %d", n)
	}
}

func TestPreview(t *testing.T) {
	long := strings.Repeat("é", 200)
	tests := []struct{ in, want string }{
		{"Fix the test.", "Fix the test."},
		{"two\nlines\t here", "two lines here"},
		{"nul\x00here", "nul\uFFFDhere"},
		{long, strings.Repeat("é", agentwire.PreviewChars-1) + "…"},
	}
	for _, tt := range tests {
		got := preview(tt.in)
		if got != tt.want {
			t.Errorf("preview(%.20q) = %q, want %q", tt.in, got, tt.want)
		}
		if utf8.RuneCountInString(got) > agentwire.PreviewChars {
			t.Errorf("preview over %d characters", agentwire.PreviewChars)
		}
	}
}
