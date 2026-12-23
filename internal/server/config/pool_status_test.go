package config

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLoadPoolStatus: `pool status` takes the database URL from a file or the
// environment, the pool settings as the server does, and -json; errors never
// show the URL.
func TestLoadPoolStatus(t *testing.T) {
	const url = "postgres://pool-status-planted-secret@db.example.test/bbraft"
	urlFile := filepath.Join(t.TempDir(), "database-url")
	if err := os.WriteFile(urlFile, []byte(url+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	envOf := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}
	for _, tc := range []struct {
		name    string
		args    []string
		env     map[string]string
		check   func(*PoolStatus) bool
		wantErr string
	}{
		{name: "flags", args: []string{"-json", "-database.url-file", urlFile, "-pool.size", "default=3", "-pool.max-age", "2h"},
			check: func(c *PoolStatus) bool {
				return c.JSON && c.DatabaseURL == url && c.Pool.Target("default") == 3 && c.Pool.MaxAge == 2*time.Hour
			}},
		{name: "environment", env: map[string]string{EnvDatabaseURL: url, "BBRAFT_POOL_SIZE": "small=1"},
			check: func(c *PoolStatus) bool {
				return !c.JSON && c.Pool.Target("small") == 1 && c.Pool.MaxAge == DefaultPoolMaxAge
			}},
		{name: "the deny guard is not for diagnostics", env: map[string]string{EnvDatabaseURL: url, "BBRAFT_POOL_AGENTS": "claude", "BBRAFT_AGENTS_DENY": "claude"},
			check: func(c *PoolStatus) bool { return c.Pool.Agents == "claude" }},
		{name: "the set is read as the server does", args: []string{"-pool.agents", "prime,Pi"}, env: map[string]string{EnvDatabaseURL: url},
			check: func(c *PoolStatus) bool { return c.Pool.Agents == "pi,prime-agent" }},
		{name: "no database", wantErr: "database URL is required"},
		{name: "bad size", args: []string{"-pool.size", "huge=1"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "unknown machine type"},
		{name: "unknown flag", args: []string{"-force"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "force"},
		{name: "argument", args: []string{"extra"}, env: map[string]string{EnvDatabaseURL: url}, wantErr: "unexpected argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := LoadPoolStatus(t.Context(), tc.args, envOf(tc.env))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want one with %q", err, tc.wantErr)
				}
				if strings.Contains(err.Error(), "planted-secret") {
					t.Fatal("the error shows the database URL")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !tc.check(got) {
				t.Fatalf("got %+v", *got)
			}
		})
	}
	if _, err := LoadPoolStatus(t.Context(), []string{"-h"}, envOf(nil)); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("-h: %v", err)
	}
}
