package procsample

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestStaleAgeOutlivesAPoll: the age at which a stored sample gives way to an
// older one is three intervals, so it is longer than the two a poll lives: a
// sample that a healthy node sent late can never replace a newer one.
func TestStaleAgeOutlivesAPoll(t *testing.T) {
	if db.ProcessSampleStale != 3*DefaultInterval {
		t.Fatalf("db.ProcessSampleStale is %v, want three intervals of %v", db.ProcessSampleStale, DefaultInterval)
	}
}
