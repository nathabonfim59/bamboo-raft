package db

import (
	"math"
	"strings"
	"testing"
	"time"
)

// TestMergeCommandObservationUntrusted: the guest decides the exit signal and
// partly the times. What a record can't hold counts as not given, so the end is
// recorded all the same.
func TestMergeCommandObservationUntrusted(t *testing.T) {
	var (
		allocated = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		now       = allocated.Add(time.Hour)
		given     = allocated.Add(time.Minute)
		last      = time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC)
	)
	for _, tc := range []struct {
		name     string
		obs      CommandObservation
		signal   *string
		started  time.Time
		finished *time.Time
	}{
		{"as given", CommandObservation{Status: CommandKilled, Signal: new("SIGKILL"), StartedAt: &given, FinishedAt: &given}, new("SIGKILL"), given, &given},
		{"signal of 32 bytes", CommandObservation{Status: CommandKilled, Signal: new(strings.Repeat("S", 32))}, new(strings.Repeat("S", 32)), allocated, &now},
		{"signal of 33 bytes", CommandObservation{Status: CommandKilled, Signal: new(strings.Repeat("S", 33))}, nil, allocated, &now},
		{"signal with NUL", CommandObservation{Status: CommandKilled, Signal: new("SIG\x00KILL")}, nil, allocated, &now},
		{"signal that is not UTF-8", CommandObservation{Status: CommandKilled, Signal: new("SIG\xff")}, nil, allocated, &now},
		{"first and last time", CommandObservation{Status: CommandExited, StartedAt: new(time.UnixMilli(0)), FinishedAt: &last}, nil, time.UnixMilli(0), &last},
		{"before 1970", CommandObservation{Status: CommandExited, StartedAt: new(time.UnixMilli(-1)), FinishedAt: new(time.UnixMilli(-1))}, nil, allocated, &now},
		{"year 10000", CommandObservation{Status: CommandExited, StartedAt: new(last.Add(time.Millisecond)), FinishedAt: new(last.Add(time.Millisecond))}, nil, allocated, &now},
		{"largest time", CommandObservation{Status: CommandExited, StartedAt: new(time.UnixMilli(math.MaxInt64)), FinishedAt: new(time.UnixMilli(math.MaxInt64))}, nil, allocated, &now},
		{"smallest time", CommandObservation{Status: CommandExited, StartedAt: new(time.UnixMilli(math.MinInt64)), FinishedAt: new(time.UnixMilli(math.MinInt64))}, nil, allocated, &now},
		{"lost has no default finish", CommandObservation{Status: CommandLost, FinishedAt: new(time.UnixMilli(math.MaxInt64))}, nil, allocated, nil},
		{"running", CommandObservation{Status: CommandRunning, StartedAt: new(time.UnixMilli(math.MaxInt64))}, nil, allocated, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeCommandObservation(CommandRecord{Status: CommandRunning, StartedAt: allocated}, tc.obs, now)
			if got.Status != tc.obs.Status {
				t.Errorf("status %s, want %s", got.Status, tc.obs.Status)
			}
			if (got.Signal == nil) != (tc.signal == nil) || got.Signal != nil && *got.Signal != *tc.signal {
				t.Errorf("signal %s, want %s", quoted(got.Signal), quoted(tc.signal))
			}
			if !got.StartedAt.Equal(tc.started) {
				t.Errorf("started %s, want %s", got.StartedAt.UTC(), tc.started.UTC())
			}
			if (got.FinishedAt == nil) != (tc.finished == nil) || got.FinishedAt != nil && !got.FinishedAt.Equal(*tc.finished) {
				t.Errorf("finished %v, want %v", got.FinishedAt, tc.finished)
			}
		})
	}
}

// TestCommandCwdBound: a cwd at 4096 bytes is kept, one more, text that is not
// UTF-8 or holds a NUL is dropped from an observation, and the request's value
// stays. No database is needed.
func TestCommandCwdBound(t *testing.T) {
	for _, tc := range []struct {
		name string
		cwd  string
		keep bool
	}{
		{"empty", "", true},
		{"short", "/home/user", true},
		{"at the limit", "/" + strings.Repeat("d", MaxCommandPathBytes-1), true},
		{"one byte over", "/" + strings.Repeat("d", MaxCommandPathBytes), false},
		{"two-byte characters at the limit", strings.Repeat("é", MaxCommandPathBytes/2), true},
		{"two-byte characters over", strings.Repeat("é", MaxCommandPathBytes/2+1), false},
		{"megabyte", strings.Repeat("d", 1<<20), false},
		{"NUL", "/a\x00b", false},
		{"not UTF-8", "/a\xffb", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := CommandPathStorable(tc.cwd); got != tc.keep {
				t.Errorf("CommandPathStorable = %t, want %t", got, tc.keep)
			}
			cur := CommandRecord{Status: CommandRunning, Cwd: new("src")}
			got := mergeCommandObservation(cur, CommandObservation{Status: CommandRunning, Cwd: &tc.cwd}, time.Now())
			want := "src"
			if tc.keep {
				want = tc.cwd
			}
			if got.Cwd == nil || *got.Cwd != want {
				t.Errorf("merged cwd has %d bytes, want %d", len(quotedValue(got.Cwd)), len(want))
			}
			if err := (CommandObservation{Status: CommandRunning, Cwd: &tc.cwd}).validate(); err != nil {
				t.Errorf("validate refused the observation: %v", err)
			}
		})
	}
}

func quotedValue(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// quoted shows an optional string in a test message.
func quoted(s *string) string {
	if s == nil {
		return "none"
	}
	return strings.ToValidUTF8(strings.ReplaceAll(*s, "\x00", `\0`), `\x`)
}

// TestCleanedNodePaths: the cwd and the two log paths a node reports are held to
// one rule: valid UTF-8, no NUL, at most MaxCommandPathBytes. One that is not is
// dropped (not cut) from the observation, and the rest of it stands.
func TestCleanedNodePaths(t *testing.T) {
	for _, tc := range []struct {
		name string
		path string
		keep bool
	}{
		{"short", "/home/user/.ascii/processes/1.log", true},
		{"at the limit", "/" + strings.Repeat("d", MaxCommandPathBytes-1), true},
		{"one byte over", "/" + strings.Repeat("d", MaxCommandPathBytes), false},
		{"megabyte", "/" + strings.Repeat("d", 1<<20), false},
		{"NUL", "/a\x00b", false},
		{"not UTF-8", "/a\xffb", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := CommandObservation{
				Status: CommandRunning, PID: 7, Cwd: &tc.path, LogPath: tc.path, ErrLogPath: tc.path,
			}.Cleaned()
			if got.PID != 7 || got.Status != CommandRunning {
				t.Errorf("the rest of the observation changed: %+v", got)
			}
			kept := got.Cwd != nil && *got.Cwd == tc.path && got.LogPath == tc.path && got.ErrLogPath == tc.path
			dropped := got.Cwd == nil && got.LogPath == "" && got.ErrLogPath == ""
			if tc.keep && !kept || !tc.keep && !dropped {
				t.Errorf("keep=%t: cwd %t, log path %d bytes, err log path %d bytes", tc.keep, got.Cwd != nil, len(got.LogPath), len(got.ErrLogPath))
			}
			merged := mergeCommandObservation(CommandRecord{Status: CommandRunning, LogPath: "/old.log"},
				CommandObservation{Status: CommandRunning, LogPath: tc.path}, time.Now())
			want := "/old.log"
			if tc.keep {
				want = tc.path
			}
			if merged.LogPath != want {
				t.Errorf("merged log path has %d bytes, want %d", len(merged.LogPath), len(want))
			}
		})
	}
}
