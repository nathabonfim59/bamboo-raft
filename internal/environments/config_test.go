package environments_test

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Planted contents, one per field that holds any. None may appear in any output.
const (
	plantedEnv    = "PLANTED-ENV-9d1c"
	plantedFile   = "PLANTED-FILE-4b7e"
	plantedScript = "PLANTED-SCRIPT-2a6f"
)

func plantedConfig() environments.Config {
	return environments.Config{
		PassGithub:  true,
		PassSecrets: true,
		EnvContents: "TOKEN=" + plantedEnv + "\n",
		SecretFiles: []environments.SecretFile{{Path: ".config/key.json", Contents: `{"k":"` + plantedFile + `"}`}},
		Repositories: []environments.Repository{{
			RepositoryID: uuid.NewV7(), BaseBranch: "main", SetupScript: "echo " + plantedScript, SetupBlocking: true,
		}},
	}
}

// around holds a Config in an exported field, as the structs of a response do.
type around struct {
	Name   string
	Config environments.Config
	Files  []environments.SecretFile
	Repos  []environments.Repository
	Ptr    *environments.Config
}

func checkNoPlanted(t *testing.T, what, got string) {
	t.Helper()
	for _, p := range []string{plantedEnv, plantedFile, plantedScript} {
		if strings.Contains(got, p) {
			t.Errorf("%s shows contents: %s", what, got)
			return
		}
	}
}

// TestConfigRedaction: a planted value in every content field is absent from
// every fmt verb of the Config, its parts, and a struct that holds them, and
// from log/slog output in both handlers.
func TestConfigRedaction(t *testing.T) {
	cfg := plantedConfig()
	wrapped := around{Name: "w", Config: cfg, Files: cfg.SecretFiles, Repos: cfg.Repositories, Ptr: &cfg}
	values := map[string]any{
		"config":         cfg,
		"config pointer": &cfg,
		"file":           cfg.SecretFiles[0],
		"file pointer":   &cfg.SecretFiles[0],
		"files":          cfg.SecretFiles,
		"repository":     cfg.Repositories[0],
		"repositories":   cfg.Repositories,
		"wrapped":        wrapped,
		"wrapped ptr":    &wrapped,
		"map":            map[string]environments.Config{"k": cfg},
		"any slice":      []any{cfg, cfg.SecretFiles[0], cfg.Repositories[0]},
	}
	for name, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d", "%T %v"} {
			checkNoPlanted(t, name+" with "+verb, fmt.Sprintf(verb, v))
		}
		checkNoPlanted(t, name+" with Sprint", fmt.Sprint(v))
		checkNoPlanted(t, name+" with Sprintln", fmt.Sprintln(v))
		checkNoPlanted(t, name+" in an error", fmt.Errorf("failed: %v", v).Error())
	}

	// The summary says what is there: sizes and counts.
	s := cfg.String()
	for _, want := range []string{"envContents:" + fmt.Sprint(len(cfg.EnvContents)) + " bytes", "secretFiles:1", "repositories:1"} {
		if !strings.Contains(s, want) {
			t.Errorf("summary %q lacks %q", s, want)
		}
	}

	for name, newHandler := range map[string]func(*bytes.Buffer) slog.Handler{
		"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
		"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
	} {
		var buf bytes.Buffer
		log := slog.New(newHandler(&buf))
		log.Info("direct", "config", cfg, "file", cfg.SecretFiles[0], "repo", cfg.Repositories[0],
			"files", cfg.SecretFiles, "repos", cfg.Repositories)
		log.Info("around", "wrapped", wrapped, "pointer", &cfg)
		log.Info("attr", slog.Any("config", cfg), slog.Group("g", slog.Any("c", &cfg)))
		checkNoPlanted(t, "slog "+name+" handler", buf.String())
		if !strings.Contains(buf.String(), "direct") {
			t.Fatalf("slog %s handler wrote nothing: %q", name, buf.String())
		}
	}
}

// TestConfigJSON: marshaling a Config, a file or a repository fails with a fixed
// error, in every position, and the error shows no contents.
func TestConfigJSON(t *testing.T) {
	cfg := plantedConfig()
	for name, v := range map[string]any{
		"config":       cfg,
		"pointer":      &cfg,
		"file":         cfg.SecretFiles[0],
		"repository":   cfg.Repositories[0],
		"files":        cfg.SecretFiles,
		"repositories": cfg.Repositories,
		"wrapped":      around{Config: cfg},
		"map":          map[string]environments.SecretFile{"x": cfg.SecretFiles[0]},
	} {
		out, err := json.Marshal(v)
		if !errors.Is(err, environments.ErrNotMarshalable) {
			t.Errorf("%s: Marshal = %q, %v; want ErrNotMarshalable", name, out, err)
		}
		checkNoPlanted(t, name+" output", string(out))
		if err != nil {
			checkNoPlanted(t, name+" error", err.Error())
		}
	}
	var zero environments.Config
	if _, err := json.Marshal(zero); !errors.Is(err, environments.ErrNotMarshalable) {
		t.Fatalf("Marshal of a zero Config: %v", err)
	}
}

// TestConfigSlogJSONShowsAnError: a Config that reaches the slog JSON handler
// through a type that hides its LogValue (a struct field) shows the marshal
// error and no contents.
func TestConfigSlogJSONShowsAnError(t *testing.T) {
	cfg := plantedConfig()
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("m", "w", around{Config: cfg})
	out := buf.String()
	checkNoPlanted(t, "slog json", out)
	if !strings.Contains(out, "ERROR") && !strings.Contains(out, "!") {
		t.Fatalf("slog json does not say that the value could not be encoded: %s", out)
	}
}

func TestEffective(t *testing.T) {
	all := environments.Config{PassGithub: true, PassSecrets: true, PassSandboxCredentials: true, PassAgentsCredentials: true}
	cases := []struct {
		name string
		cfg  func(environments.Config) environments.Config
		want environments.Effective
	}{
		{"all on", func(c environments.Config) environments.Config { return c },
			environments.Effective{Secrets: true, Github: true, SandboxCredentials: true, AgentsCredentials: true}},
		{"all off", func(environments.Config) environments.Config { return environments.Config{} }, environments.Effective{}},
		{"only github", func(environments.Config) environments.Config { return environments.Config{PassGithub: true} },
			environments.Effective{Github: true}},
		{"only secrets", func(environments.Config) environments.Config { return environments.Config{PassSecrets: true} },
			environments.Effective{Secrets: true}},
		{"safe withholds all", func(c environments.Config) environments.Config { c.SafeForThirdParties = true; return c },
			environments.Effective{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg(all).Effective(); got != tc.want {
				t.Fatalf("Effective = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestNewConfigNormalizeEqualClone(t *testing.T) {
	c := environments.NewConfig()
	if !c.PassGithub || !c.PassSecrets || !c.PassSandboxCredentials || !c.PassAgentsCredentials || c.SafeForThirdParties {
		t.Fatalf("NewConfig = %+v: every pass flag on, safeForThirdParties off", c)
	}
	c.Repositories = []environments.Repository{{RepositoryID: uuid.NewV7()}, {RepositoryID: uuid.NewV7(), BaseBranch: "dev"}}
	c.SecretFiles = []environments.SecretFile{}
	c.Normalize()
	if c.Repositories[0].BaseBranch != "main" || c.Repositories[1].BaseBranch != "dev" || c.SecretFiles != nil {
		t.Fatalf("Normalize: %v %v %v", c.Repositories[0].BaseBranch, c.Repositories[1].BaseBranch, c.SecretFiles == nil)
	}
	d := c.Clone()
	if !c.Equal(d) {
		t.Fatal("a clone is not equal")
	}
	d.Repositories[0].SetupScript = "x"
	if c.Repositories[0].SetupScript != "" || c.Equal(d) {
		t.Fatal("a clone shares its repositories")
	}
	e := c.Clone()
	e.EnvContents = "A=1"
	if c.Equal(e) {
		t.Fatal("different contents are equal")
	}
}
