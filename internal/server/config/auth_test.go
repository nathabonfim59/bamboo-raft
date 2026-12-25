package config

import (
	"slices"
	"testing"
)

// TestAdminAccountsFlag covers -auth.admin-accounts: empty by default, names
// from the flag and from the environment, blanks dropped and repeats kept once.
func TestAdminAccountsFlag(t *testing.T) {
	f := newFixture(t)
	for _, tt := range []struct {
		name string
		args []string
		env  map[string]string
		want []string
	}{
		{name: "default is empty"},
		{name: "flag", args: []string{"-auth.admin-accounts", "ana, bo,ana,"}, want: []string{"ana", "bo"}},
		{name: "environment", env: map[string]string{"BBRAFT_AUTH_ADMIN_ACCOUNTS": "ana"}, want: []string{"ana"}},
		{name: "flag beats environment", args: []string{"-auth.admin-accounts", "bo"}, env: map[string]string{"BBRAFT_AUTH_ADMIN_ACCOUNTS": "ana"}, want: []string{"bo"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(c.Auth.AdminAccounts, tt.want) {
				t.Fatalf("admin accounts = %q, want %q", c.Auth.AdminAccounts, tt.want)
			}
		})
	}
}
