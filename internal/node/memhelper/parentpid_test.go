package memhelper

import (
	"errors"
	"strings"
	"testing"
)

// TestCheckParentPID: a node that is PID 1 of its pid namespace gets a
// plain-words error before any helper starts (the helper itself would only
// say "bad parent pid"); any other pid passes.
func TestCheckParentPID(t *testing.T) {
	for _, tc := range []struct {
		pid  int
		want error
	}{
		{1, ErrParentPIDOne},
		{0, ErrParentPIDOne},
		{2, nil},
		{4194304, nil},
	} {
		if err := checkParentPID(tc.pid); !errors.Is(err, tc.want) {
			t.Errorf("checkParentPID(%d) = %v, want %v", tc.pid, err, tc.want)
		}
	}
	for _, words := range []string{"PID 1", "init"} {
		if !strings.Contains(ErrParentPIDOne.Error(), words) {
			t.Errorf("the error does not say %q: %v", words, ErrParentPIDOne)
		}
	}
}
