package config

import "testing"

// TestLoadTelemetrySettings: both settings come from a flag or the environment, the flag wins, and
// they are off and empty by default.
func TestLoadTelemetrySettings(t *testing.T) {
	f := newFixture(t)
	env := map[string]string{"BBRAFT_TELEMETRY_ALLOW_PRIVATE_TARGETS": "true", "BBRAFT_TELEMETRY_CA_FILE": "/etc/bbraft/env-ca.pem"}
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want Telemetry
	}{
		{name: "default"},
		{name: "flags", args: []string{"-telemetry.allow-private-targets", "-telemetry.ca-file=/etc/bbraft/ca.pem"},
			want: Telemetry{AllowPrivateTargets: true, CAFile: "/etc/bbraft/ca.pem"}},
		{name: "environment", env: env, want: Telemetry{AllowPrivateTargets: true, CAFile: "/etc/bbraft/env-ca.pem"}},
		{name: "flag wins", args: []string{"-telemetry.allow-private-targets=false", "-telemetry.ca-file=/etc/bbraft/ca.pem"}, env: env,
			want: Telemetry{CAFile: "/etc/bbraft/ca.pem"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.Telemetry != tt.want {
				t.Errorf("Telemetry = %+v, want %+v", c.Telemetry, tt.want)
			}
		})
	}
}
