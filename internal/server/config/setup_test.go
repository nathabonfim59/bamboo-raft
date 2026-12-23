package config

import (
	"strconv"
	"strings"
	"testing"
)

// TestLoadSetupTimeout: -lifecycle.setup-timeout-seconds defaults to
// DefaultSetupTimeoutSeconds, takes 1 to MaxSetupTimeoutSeconds from a flag or
// BBRAFT_LIFECYCLE_SETUP_TIMEOUT_SECONDS, and refuses anything else. That both
// are the lifecycle's own limits is TestSetupTimeoutLimitsAgree in
// internal/server.
func TestLoadSetupTimeout(t *testing.T) {
	f := newFixture(t)
	for _, tc := range []struct {
		args []string
		env  map[string]string
		want int
		err  string
	}{
		{nil, nil, DefaultSetupTimeoutSeconds, ""},
		{[]string{"-lifecycle.setup-timeout-seconds", "1"}, nil, 1, ""},
		{[]string{"-lifecycle.setup-timeout-seconds", strconv.Itoa(MaxSetupTimeoutSeconds)}, nil, MaxSetupTimeoutSeconds, ""},
		{nil, map[string]string{"BBRAFT_LIFECYCLE_SETUP_TIMEOUT_SECONDS": "90"}, 90, ""},
		{[]string{"-lifecycle.setup-timeout-seconds", "0"}, nil, 0, "setup-timeout-seconds"},
		{[]string{"-lifecycle.setup-timeout-seconds", strconv.Itoa(MaxSetupTimeoutSeconds + 1)}, nil, 0, "setup-timeout-seconds"},
	} {
		env := func(name string) (string, bool) { v, ok := tc.env[name]; return v, ok }
		c, err := Load(t.Context(), append(f.baseArgs(), tc.args...), env)
		switch {
		case tc.err != "" && (err == nil || !strings.Contains(err.Error(), tc.err)):
			t.Errorf("%v %v: error %v, want one about %s", tc.args, tc.env, err, tc.err)
		case tc.err == "" && err != nil:
			t.Errorf("%v %v: %v", tc.args, tc.env, err)
		case tc.err == "" && c.Lifecycle.SetupTimeoutSeconds != tc.want:
			t.Errorf("%v %v: %d, want %d", tc.args, tc.env, c.Lifecycle.SetupTimeoutSeconds, tc.want)
		}
	}
}
