package config

import "testing"

// TestEventStreamLimitFlags covers -server.event-streams-per-account and
// -server.event-streams-max: defaults, flags, the environment and the lower
// bound.
func TestEventStreamLimitFlags(t *testing.T) {
	f := newFixture(t)
	cases := []struct {
		name       string
		args       []string
		env        map[string]string
		perAccount int
		max        int
		wantErr    bool
	}{
		{name: "defaults", perAccount: DefaultEventStreamsPerAccount, max: DefaultEventStreamsMax},
		{name: "flags", args: []string{"-server.event-streams-per-account", "3", "-server.event-streams-max", "40"},
			perAccount: 3, max: 40},
		{name: "env", env: map[string]string{
			"BBRAFT_SERVER_EVENT_STREAMS_PER_ACCOUNT": "5", "BBRAFT_SERVER_EVENT_STREAMS_MAX": "50"},
			perAccount: 5, max: 50},
		{name: "zero per account", args: []string{"-server.event-streams-per-account", "0"}, wantErr: true},
		{name: "zero max", args: []string{"-server.event-streams-max", "0"}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := noEnv
			if tc.env != nil {
				env = testEnv(tc.env)
			}
			c, err := Load(t.Context(), append(f.baseArgs(), tc.args...), env)
			if tc.wantErr {
				if err == nil {
					t.Fatal("Load accepted a limit below 1")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Server.EventStreamsPerAccount != tc.perAccount || c.Server.EventStreamsMax != tc.max {
				t.Errorf("limits = %d/%d, want %d/%d", c.Server.EventStreamsPerAccount, c.Server.EventStreamsMax, tc.perAccount, tc.max)
			}
		})
	}
}
