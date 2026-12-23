package outjournal

import (
	"strings"
	"testing"
)

func TestValidCommandID(t *testing.T) {
	for id, want := range map[string]bool{
		"a": true, "AZaz09_-": true, "-": true, strings.Repeat("x", 64): true,
		"": false, strings.Repeat("x", 65): false, ".": false, "..": false, "a/b": false, "a b": false,
		"a\n": false, "a\x00": false, "é": false, "a.b": false,
	} {
		if got := ValidCommandID(id); got != want {
			t.Errorf("ValidCommandID(%q) = %v, want %v", id, got, want)
		}
	}
}
