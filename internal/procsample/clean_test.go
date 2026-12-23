package procsample_test

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/procsample"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestTextN3 cleans what a guest sends: valid UTF-8, no NUL, at most the
// characters asked, and no copy of a huge string.
func TestTextN3(t *testing.T) {
	cases := []struct {
		name string
		in   string
		max  int
		want string
	}{
		{"plain", "sleep 100", 120, "sleep 100"},
		{"empty", "", 120, ""},
		{"zero limit", "abc", 0, ""},
		{"nul removed", "a\x00b\x00", 120, "ab"},
		{"invalid byte replaced", "a\xffb", 120, "a�b"},
		{"truncated sequence replaced", "caf\xc3", 120, "caf�"},
		{"cut at characters not bytes", strings.Repeat("é", 200), 120, strings.Repeat("é", 120)},
		{"cut keeps a whole character", strings.Repeat("日", 10), 3, "日日日"},
		{"a run of invalid bytes is one replacement", strings.Repeat("\xff", 300), 120, "\uFFFD"},
		{"exactly the limit", strings.Repeat("x", 120), 120, strings.Repeat("x", 120)},
		{"one over", strings.Repeat("x", 121), 120, strings.Repeat("x", 120)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := procsample.Text(tc.in, tc.max)
			if got != tc.want {
				t.Fatalf("Text(%q, %d) = %q, want %q", tc.in, tc.max, got, tc.want)
			}
			if !utf8.ValidString(got) || strings.ContainsRune(got, 0) {
				t.Fatalf("result is not clean: %q", got)
			}
		})
	}
	// A huge string with a multi-byte character across the byte cut.
	huge := strings.Repeat("a", 479) + "日" + strings.Repeat("b", 10_000_000)
	got := procsample.Text(huge, 120)
	if utf8.RuneCountInString(got) != 120 || !utf8.ValidString(got) {
		t.Fatalf("huge string: %d characters, valid %v", utf8.RuneCountInString(got), utf8.ValidString(got))
	}
}

// TestNumberN3: only finite, not negative numbers pass, bounded.
func TestNumberN3(t *testing.T) {
	for _, tc := range []struct{ in, hi, want float64 }{
		{12.5, 100, 12.5}, {0, 100, 0}, {-1, 100, 0}, {math.NaN(), 100, 0}, {math.Inf(1), 100, 0},
		{math.Inf(-1), 100, 0}, {1e300, 100, 100}, {100, 100, 100}, {math.Copysign(0, -1), 100, 0},
	} {
		if got := procsample.Number(tc.in, tc.hi); got != tc.want || math.IsNaN(got) || math.Signbit(got) && got != 0 {
			t.Errorf("Number(%v, %v) = %v, want %v", tc.in, tc.hi, got, tc.want)
		}
	}
	if procsample.Bytes(math.MaxUint64) != math.MaxInt64 || procsample.Bytes(7) != 7 {
		t.Error("Bytes does not clamp to the column")
	}
}

var cleanNow = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

func cleanSample(id string) *nodev1.SandboxSample {
	return &nodev1.SandboxSample{
		SandboxId: id, SampledAtUnixMs: cleanNow.Add(-5 * time.Second).UnixMilli(),
		Vcpus: 2, CpuPercent: 40, MemoryUsedBytes: 1 << 20, MemoryTotalBytes: 2 << 20,
		DiskUsedBytes: 5, DiskTotalBytes: 10, IoPressurePercent: 3, ProcessesTotal: 30,
		Processes: []*nodev1.ProcessInfo{{Pid: 1, CpuPercent: 10, MemoryBytes: 100, Command: "init", User: "root"}},
	}
}

// TestCleanN3 bounds a whole sample from the guest.
func TestCleanN3(t *testing.T) {
	id := ids.Sandbox()

	t.Run("good sample", func(t *testing.T) {
		got, ok := procsample.Clean(cleanSample(id), cleanNow)
		if !ok || got.SandboxID != id || got.ProcessesTotal != 30 || len(got.Processes) != 1 || got.VCPUs != 2 ||
			got.Processes[0].PID != 1 || got.Processes[0].Command != "init" || got.CPUPercent != 40 {
			t.Fatalf("%+v %v", got, ok)
		}
		if !got.SampledAt.Equal(cleanNow.Add(-5 * time.Second)) {
			t.Fatalf("time %v", got.SampledAt)
		}
	})
	t.Run("10000 processes keep the first 12", func(t *testing.T) {
		s := cleanSample(id)
		s.Processes = nil
		for i := range 10000 {
			s.Processes = append(s.Processes, &nodev1.ProcessInfo{Pid: int32(i + 1), Command: "p"})
		}
		s.ProcessesTotal = 10000
		got, ok := procsample.Clean(s, cleanNow)
		if !ok || len(got.Processes) != 12 || got.ProcessesTotal != 10000 || got.Processes[11].PID != 12 {
			t.Fatalf("%d processes, total %d, ok %v", len(got.Processes), got.ProcessesTotal, ok)
		}
	})
	t.Run("numbers that are not numbers", func(t *testing.T) {
		s := cleanSample(id)
		s.CpuPercent, s.IoPressurePercent = math.NaN(), math.Inf(1)
		s.Processes[0].CpuPercent = math.Inf(-1)
		got, ok := procsample.Clean(s, cleanNow)
		if !ok || got.CPUPercent != 0 || got.IOPressurePercent != 0 || got.Processes[0].CPUPercent != 0 {
			t.Fatalf("%+v %v", got, ok)
		}
	})
	t.Run("cpu is bounded by the vcpus", func(t *testing.T) {
		s := cleanSample(id)
		s.CpuPercent, s.Processes[0].CpuPercent = 1e9, 1e9
		got, _ := procsample.Clean(s, cleanNow)
		if got.CPUPercent != 200 || got.Processes[0].CPUPercent != 200 {
			t.Fatalf("cpu %v / %v with 2 vcpus", got.CPUPercent, got.Processes[0].CPUPercent)
		}
		s.Vcpus = math.MaxUint32
		got, _ = procsample.Clean(s, cleanNow)
		if got.VCPUs != 4096 || got.CPUPercent > procsample.CPULimitMax {
			t.Fatalf("vcpus %d cpu %v", got.VCPUs, got.CPUPercent)
		}
	})
	t.Run("total is at least the list and bounded", func(t *testing.T) {
		s := cleanSample(id)
		s.ProcessesTotal = 0
		if got, _ := procsample.Clean(s, cleanNow); got.ProcessesTotal != 1 {
			t.Fatalf("total %d for a list of 1", got.ProcessesTotal)
		}
		s.ProcessesTotal = math.MaxUint32
		if got, _ := procsample.Clean(s, cleanNow); got.ProcessesTotal != 4194304 {
			t.Fatalf("total %d", got.ProcessesTotal)
		}
	})
	t.Run("text and pids", func(t *testing.T) {
		s := cleanSample(id)
		s.Processes = []*nodev1.ProcessInfo{
			{Pid: 0, Command: "no pid"}, {Pid: -4, Command: "negative"},
			{Pid: 9, Command: "a\x00b\xff" + strings.Repeat("z", 500)},
		}
		got, _ := procsample.Clean(s, cleanNow)
		if len(got.Processes) != 1 || got.Processes[0].PID != 9 ||
			utf8.RuneCountInString(got.Processes[0].Command) != 120 || !utf8.ValidString(got.Processes[0].Command) ||
			strings.ContainsRune(got.Processes[0].Command, 0) {
			t.Fatalf("%+v", got.Processes)
		}
	})
	t.Run("memory beyond the column", func(t *testing.T) {
		s := cleanSample(id)
		s.MemoryUsedBytes, s.Processes[0].MemoryBytes = math.MaxUint64, math.MaxUint64
		got, _ := procsample.Clean(s, cleanNow)
		if got.MemoryUsedBytes != math.MaxInt64 || got.Processes[0].MemoryBytes != math.MaxInt64 {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("what is not a sample", func(t *testing.T) {
		for name, s := range map[string]*nodev1.SandboxSample{
			"nil":        nil,
			"no id":      cleanSample(""),
			"bad id":     cleanSample("bx_\x00"),
			"foreign id": cleanSample("not-a-sandbox"),
			"no time":    func() *nodev1.SandboxSample { s := cleanSample(id); s.SampledAtUnixMs = 0; return s }(),
			"negative":   func() *nodev1.SandboxSample { s := cleanSample(id); s.SampledAtUnixMs = -5; return s }(),
			"8 days": func() *nodev1.SandboxSample {
				s := cleanSample(id)
				s.SampledAtUnixMs = cleanNow.Add(-8 * 24 * time.Hour).UnixMilli()
				return s
			}(),
		} {
			if _, ok := procsample.Clean(s, cleanNow); ok {
				t.Errorf("%s was accepted", name)
			}
		}
	})
	t.Run("a clock ahead is the server's time", func(t *testing.T) {
		for name, ahead := range map[string]int64{
			"30 seconds": cleanNow.Add(30 * time.Second).UnixMilli(),
			"10 minutes": cleanNow.Add(10 * time.Minute).UnixMilli(),
			"for ever":   math.MaxInt64,
		} {
			s := cleanSample(id)
			s.SampledAtUnixMs = ahead
			got, ok := procsample.Clean(s, cleanNow)
			if !ok || !got.SampledAt.Equal(cleanNow) {
				t.Errorf("%s ahead: %v %v, want the server's time %v", name, got.SampledAt, ok, cleanNow)
			}
		}
		// A time in the past is kept as it is.
		if got, _ := procsample.Clean(cleanSample(id), cleanNow); !got.SampledAt.Equal(cleanNow.Add(-5 * time.Second)) {
			t.Errorf("a time in the past changed: %v", got.SampledAt)
		}
	})
}

// TestCleanKeepsOnlyWhatIsStored: the user, the parent and the group of a
// process are not kept (the stored list does not show them).
func TestCleanKeepsOnlyWhatIsStored(t *testing.T) {
	got, _ := procsample.Clean(cleanSample(ids.Sandbox()), cleanNow)
	if !slices.Equal(got.Processes, []db.SampleProcess{{PID: 1, CPUPercent: 10, MemoryBytes: 100, Command: "init"}}) {
		t.Fatalf("%+v", got.Processes)
	}
}
