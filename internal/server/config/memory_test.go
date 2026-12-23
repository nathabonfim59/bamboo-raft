package config

import (
	"strings"
	"testing"
	"time"
)

// TestLoadMemorySnapshots: -lifecycle.memory-snapshots is off by default and
// -lifecycle.memory-expiry is DefaultMemoryExpiry (72h); both take a flag or
// BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS and BBRAFT_LIFECYCLE_MEMORY_EXPIRY, a flag
// wins, and an expiry that is not a duration, zero or negative is refused.
func TestLoadMemorySnapshots(t *testing.T) {
	f := newFixture(t)
	for _, tc := range []struct {
		name   string
		args   []string
		env    map[string]string
		on     bool
		expiry time.Duration
		err    string
	}{
		{"defaults", nil, nil, false, 72 * time.Hour, ""},
		{"flag on", []string{"-lifecycle.memory-snapshots"}, nil, true, 72 * time.Hour, ""},
		{"env on", nil, map[string]string{"BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS": "true"}, true, 72 * time.Hour, ""},
		{"flag beats env", []string{"-lifecycle.memory-snapshots=false"}, map[string]string{"BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS": "true"}, false, 72 * time.Hour, ""},
		{"expiry flag", []string{"-lifecycle.memory-expiry", "90m"}, nil, false, 90 * time.Minute, ""},
		{"expiry env", nil, map[string]string{"BBRAFT_LIFECYCLE_MEMORY_EXPIRY": "1h30m"}, false, 90 * time.Minute, ""},
		{"zero expiry", []string{"-lifecycle.memory-expiry", "0s"}, nil, false, 0, "memory-expiry"},
		{"negative expiry", []string{"-lifecycle.memory-expiry", "-1h"}, nil, false, 0, "memory-expiry"},
		{"not a duration", []string{"-lifecycle.memory-expiry", "soon"}, nil, false, 0, "memory-expiry"},
		{"bad bool env", nil, map[string]string{"BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS": "maybe"}, false, 0, "not a boolean"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := func(name string) (string, bool) { v, ok := tc.env[name]; return v, ok }
			c, err := Load(t.Context(), append(f.baseArgs(), tc.args...), env)
			switch {
			case tc.err != "":
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("error %v, want one about %s", err, tc.err)
				}
			case err != nil:
				t.Fatal(err)
			case c.Lifecycle.MemorySnapshots != tc.on || c.Lifecycle.MemoryExpiry != tc.expiry:
				t.Fatalf("got %v and %v, want %v and %v", c.Lifecycle.MemorySnapshots, c.Lifecycle.MemoryExpiry, tc.on, tc.expiry)
			}
		})
	}
}

// TestValidateMemoryExpiry: a built Config with a zero expiry is refused by
// Validate, so a caller that skips Load cannot keep memory forever.
func TestValidateMemoryExpiry(t *testing.T) {
	f := newFixture(t)
	c, err := Load(t.Context(), f.baseArgs(), func(string) (string, bool) { return "", false })
	if err != nil {
		t.Fatal(err)
	}
	c.Lifecycle.MemoryExpiry = 0
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "memory-expiry") {
		t.Fatalf("Validate with a zero expiry: %v", err)
	}
}
