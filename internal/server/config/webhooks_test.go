package config

import (
	"strings"
	"testing"
)

func TestLoadWebhookSettings(t *testing.T) {
	f := newFixture(t)
	env := map[string]string{"BBRAFT_WEBHOOKS_ALLOW_PRIVATE_TARGETS": "true"}
	tests := []struct {
		name string
		args []string
		env  map[string]string
		want bool
	}{
		{name: "default"},
		{name: "flag", args: []string{"-webhooks.allow-private-targets"}, want: true},
		{name: "environment", env: env, want: true},
		{name: "flag wins", args: []string{"-webhooks.allow-private-targets=false"}, env: env},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.Webhooks.AllowPrivateTargets != tt.want {
				t.Errorf("AllowPrivateTargets = %v, want %v", c.Webhooks.AllowPrivateTargets, tt.want)
			}
		})
	}
}

func TestParseRolesWebhooks(t *testing.T) {
	for _, value := range []string{"all", "webhooks", "api, webhooks"} {
		if roles, err := ParseRoles(value); err != nil || !roles.Has(RoleWebhooks) {
			t.Errorf("ParseRoles(%q) = %v, %v, want the webhooks role", value, roles, err)
		}
	}
	if roles, err := ParseRoles("api"); err != nil || roles.Has(RoleWebhooks) {
		t.Errorf("ParseRoles(api) = %v, %v, want no webhooks role", roles, err)
	}
	if _, err := ParseRoles("webhooks,webhooks"); err == nil {
		t.Error("a duplicate webhooks role was accepted")
	}
	if _, err := ParseRoles("bogus"); err == nil || !strings.Contains(err.Error(), "webhooks") {
		t.Errorf("unknown role error %v does not list webhooks", err)
	}
}
