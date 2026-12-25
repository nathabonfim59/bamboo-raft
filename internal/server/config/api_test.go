package config

import (
	"slices"
	"strings"
	"testing"
)

// TestOrgHeaderAliasesFlag covers -api.org-header-aliases: empty by default,
// canonical names from the flag and from the environment, repeats kept once,
// and a name that is not a header name refused without echoing a secret.
func TestOrgHeaderAliasesFlag(t *testing.T) {
	f := newFixture(t)

	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		want    []string
		wantErr string
	}{
		{name: "default is empty", want: nil},
		{name: "flag", args: []string{"-api.org-header-aliases", "x-example-org, X-Other-Org"}, want: []string{"X-Example-Org", "X-Other-Org"}},
		{name: "repeat in another case", args: []string{"-api.org-header-aliases", "X-Example-Org,x-example-org"}, want: []string{"X-Example-Org"}},
		{name: "blank entries", args: []string{"-api.org-header-aliases", ", ,"}, want: nil},
		{name: "environment", env: map[string]string{"BBRAFT_API_ORG_HEADER_ALIASES": "X-Example-Org"}, want: []string{"X-Example-Org"}},
		{name: "flag beats environment", args: []string{"-api.org-header-aliases", "X-Flag-Org"}, env: map[string]string{"BBRAFT_API_ORG_HEADER_ALIASES": "X-Env-Org"}, want: []string{"X-Flag-Org"}},
		{name: "not a header name", args: []string{"-api.org-header-aliases", "X Example"}, wantErr: "api.org-header-aliases"},
		{name: "colon", args: []string{"-api.org-header-aliases", "X-Example-Org: 1"}, wantErr: "api.org-header-aliases"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load error = %v, want one naming %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(c.API.OrgHeaderAliases, tt.want) {
				t.Fatalf("aliases = %q, want %q", c.API.OrgHeaderAliases, tt.want)
			}
		})
	}
}

// TestSecondsPerDollarFlag covers -api.seconds-per-dollar: no price by default,
// the flag over the environment, and a negative number refused.
func TestSecondsPerDollarFlag(t *testing.T) {
	f := newFixture(t)
	const name, envName = "-api.seconds-per-dollar", "BBRAFT_API_SECONDS_PER_DOLLAR"

	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		want    int
		wantErr string
	}{
		{name: "default", want: 0},
		{name: "flag", args: []string{name, "36000"}, want: 36000},
		{name: "environment", env: map[string]string{envName: "7200"}, want: 7200},
		{name: "flag beats environment", args: []string{name, "1"}, env: map[string]string{envName: "7200"}, want: 1},
		{name: "negative", args: []string{name, "-1"}, wantErr: "api.seconds-per-dollar"},
		{name: "environment not a number", env: map[string]string{envName: "many"}, wantErr: envName},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Load error = %v, want one naming %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.API.SecondsPerDollar != tt.want {
				t.Fatalf("seconds per dollar = %d, want %d", c.API.SecondsPerDollar, tt.want)
			}
		})
	}
}

// TestSnapshotDownloadFlag covers -api.snapshot-download: off by default, on from
// the flag or the environment, and the flag over the environment.
func TestSnapshotDownloadFlag(t *testing.T) {
	f := newFixture(t)
	env := map[string]string{"BBRAFT_API_SNAPSHOT_DOWNLOAD": "true"}
	for _, tt := range []struct {
		name string
		args []string
		env  map[string]string
		want bool
	}{
		{name: "default"},
		{name: "flag", args: []string{"-api.snapshot-download"}, want: true},
		{name: "environment", env: env, want: true},
		{name: "flag beats environment", args: []string{"-api.snapshot-download=false"}, env: env},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if err != nil {
				t.Fatal(err)
			}
			if c.API.SnapshotDownload != tt.want {
				t.Fatalf("snapshot download = %v, want %v", c.API.SnapshotDownload, tt.want)
			}
		})
	}
}
