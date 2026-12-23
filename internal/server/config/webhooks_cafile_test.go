package config

import "testing"

func TestLoadWebhookCAFile(t *testing.T) {
	f := newFixture(t)
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{name: "default"},
		{name: "flag", args: []string{"-webhooks.ca-file=/etc/bbraft/webhook-ca.pem"}, want: "/etc/bbraft/webhook-ca.pem"},
		{name: "environment", env: map[string]string{"BBRAFT_WEBHOOKS_CA_FILE": "/env/ca.pem"}, want: "/env/ca.pem"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.Webhooks.CAFile != tt.want {
				t.Errorf("CAFile = %q, want %q", c.Webhooks.CAFile, tt.want)
			}
		})
	}
}
