package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentcatalog"
	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestLoadAgentsCatalog: the embedded catalog is used by default, an operator
// file (flag or environment) replaces it, and a file that cannot be read or
// breaks a rule refuses the start with an error naming the flag and the file.
func TestLoadAgentsCatalog(t *testing.T) {
	f := newFixture(t)
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	good := write("good.json", `{"providers":[{"provider":"pi","defaultModel":"m1","models":[{"id":"m1","name":"M","reasoningEfforts":["low"]}]}]}`)
	bad := write("bad.json", `{"providers":[{"provider":"pi","defaultModel":"missing","models":[]}]}`)

	c, err := Load(t.Context(), f.baseArgs(), testEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.Agents.CatalogFile != "" || c.Agents.Catalog == nil || !c.Agents.Catalog.Supports(agentwire.ProviderCodex, "gpt-6.1-sol", agentcatalog.TierFast) {
		t.Fatalf("default catalog = %+v", c.Agents)
	}
	for name, load := range map[string]func() (*Config, error){
		"flag": func() (*Config, error) {
			return Load(t.Context(), append(f.baseArgs(), "-agents.catalog-file", good), testEnv(nil))
		},
		"environment": func() (*Config, error) {
			return Load(t.Context(), f.baseArgs(), testEnv(map[string]string{"BBRAFT_AGENTS_CATALOG_FILE": good}))
		},
	} {
		c, err := load()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if c.Agents.CatalogFile != good || len(c.Agents.Catalog.Providers()) != 1 || c.Agents.Catalog.DefaultModel(agentwire.ProviderPi) != "m1" {
			t.Fatalf("%s: catalog = %+v", name, c.Agents)
		}
	}
	for _, tt := range []struct{ name, path, want string }{
		{"invalid", bad, "defaultModel"},
		{"missing", filepath.Join(dir, "none.json"), "none.json"},
		{"a directory", dir, "agents.catalog-file"},
	} {
		_, err := Load(t.Context(), append(f.baseArgs(), "-agents.catalog-file", tt.path), testEnv(nil))
		if err == nil || !strings.Contains(err.Error(), AgentsCatalogFileFlag) || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: Load error = %v, want it to name %s and %q", tt.name, err, AgentsCatalogFileFlag, tt.want)
		}
	}
}
