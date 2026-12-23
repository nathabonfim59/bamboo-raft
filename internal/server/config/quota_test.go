package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadQuota(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	write := func(name, doc string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := write("good.json", `{"team":{"activeSandboxes":5,"startsPerMinute":3}}`)
	negative := write("negative.json", `{"team":{"activeSandboxes":-5,"startsPerMinute":3}}`)
	badType := write("type.json", `{"team":{"activeSandboxes":5,"startsPerMinute":3,"machineTypes":["huge"]}}`)

	for _, tt := range []struct {
		name string
		args []string
		env  map[string]string
		// def is the profile an account without its own gets.
		def string
		err string
	}{
		{name: "nothing configured is unlimited", def: "unlimited"},
		{name: "a file alone changes no account", args: []string{"-quota.profiles-file", good}, def: "unlimited"},
		{name: "flags", args: []string{"-quota.profiles-file", good, "-quota.default-profile", "team"}, def: "team"},
		{
			name: "environment",
			env:  map[string]string{"BBRAFT_QUOTA_PROFILES_FILE": good, "BBRAFT_QUOTA_DEFAULT_PROFILE": "team"},
			def:  "team",
		},
		{name: "unknown default", args: []string{"-quota.default-profile", "team"}, err: "default profile"},
		{name: "negative number", args: []string{"-quota.profiles-file", negative}, err: "activeSandboxes"},
		{name: "unknown machine type", args: []string{"-quota.profiles-file", badType}, err: "huge"},
		{name: "missing file", args: []string{"-quota.profiles-file", filepath.Join(dir, "absent.json")}, err: "profiles file"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(t.Context(), append(f.baseArgs(), tt.args...), testEnv(tt.env))
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Load error = %v, want it to mention %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			profile, err := c.Quota.Profiles.Resolve(nil)
			if err != nil || profile.Name != tt.def {
				t.Fatalf("default profile = %+v, %v; want %q", profile, err, tt.def)
			}
		})
	}
}
