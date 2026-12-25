package db

import (
	"testing"
	"time"

	"uuid"
)

// TestMemoryUsable: a resume uses a snapshot only when every condition holds;
// each one alone refuses it with its own reason.
func TestMemoryUsable(t *testing.T) {
	v1, v2 := uuid.NewV7(), uuid.NewV7()
	ok := memoryResume{
		State: MemoryKept, Enabled: true, RowNode: "node-a", ResumeNode: "node-a",
		SameShape: true, RowPin: &v1, ResumePin: new(v1),
	}
	for _, tc := range []struct {
		name   string
		change func(*memoryResume)
		reason string
	}{
		{"usable", func(*memoryResume) {}, ""},
		{"usable without a pin", func(m *memoryResume) { m.RowPin, m.ResumePin = nil, nil }, ""},
		{"pending", func(m *memoryResume) { m.State = MemoryPending }, MemoryRefusedInterrupted},
		{"resuming", func(m *memoryResume) { m.State = MemoryResuming }, MemoryRefusedInterrupted},
		{"setting off", func(m *memoryResume) { m.Enabled = false }, MemoryRefusedDisabled},
		{"zdr or snapshots off", func(m *memoryResume) { m.NotAllowed = true }, MemoryRefusedNotAllowed},
		{"another person", func(m *memoryResume) { m.OtherPerson = true }, MemoryRefusedOtherPerson},
		{"expired", func(m *memoryResume) { m.Expired = true }, MemoryRefusedExpired},
		{"other node", func(m *memoryResume) { m.ResumeNode = "node-b" }, MemoryRefusedElsewhere},
		{"a restore", func(m *memoryResume) { m.ResumeNode = "" }, MemoryRefusedElsewhere},
		{"other shape", func(m *memoryResume) { m.SameShape = false }, MemoryRefusedResources},
		{"other pin", func(m *memoryResume) { m.ResumePin = &v2 }, MemoryRefusedEnvironment},
		{"pin dropped", func(m *memoryResume) { m.ResumePin = nil }, MemoryRefusedEnvironment},
		{"pin added", func(m *memoryResume) { m.RowPin = nil }, MemoryRefusedEnvironment},
		{"noEnv", func(m *memoryResume) { m.NoEnv = true }, MemoryRefusedEnvironment},
		{"env change", func(m *memoryResume) { m.EnvChange = true }, MemoryRefusedEnvironment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := ok
			tc.change(&in)
			use, reason := memoryUsable(in)
			if use != (tc.reason == "") || reason != tc.reason {
				t.Fatalf("memoryUsable = %v, %q; want %v, %q", use, reason, tc.reason == "", tc.reason)
			}
		})
	}
}

// TestMemoryExpiresAt: the memory expiry, cut to the install's retention when
// that is shorter.
func TestMemoryExpiresAt(t *testing.T) {
	now := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		expiry, retention, want time.Duration
	}{
		{72 * time.Hour, 0, 72 * time.Hour},
		{72 * time.Hour, 24 * time.Hour, 24 * time.Hour},
		{72 * time.Hour, 168 * time.Hour, 72 * time.Hour},
	} {
		got := MemorySettings{Expiry: tc.expiry, Retention: tc.retention}.expiresAt(now)
		if got != now.Add(tc.want) {
			t.Errorf("expiry %s retention %s: %s, want %s", tc.expiry, tc.retention, got.Sub(now), tc.want)
		}
	}
}
