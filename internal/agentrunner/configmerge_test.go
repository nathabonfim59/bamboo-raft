package agentrunner

import (
	"encoding/json/v2"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// The tests of the config merge use a temp home and files only: no harness
// runs.

const (
	cfgProxy = "https://proxy.example.test"
	// cfgPlaceholder is a proxy-mode key: the placeholder prefix and a tail.
	cfgPlaceholder = credprofiles.PlaceholderPrefix + "dummy"
)

// cfgMerger is a merger over home on an image without the desktop, whatever
// the machine the test runs on has.
func cfgMerger(home string, log *slog.Logger) *configMerger {
	m := newConfigMerger(home, log)
	m.desktopUnit = ""
	return m
}

// cfgMerge runs the merge of one harness over home.
func cfgMerge(home string, p agentwire.Provider, env ...string) {
	cfgMerger(home, nil).Merge(p, env)
}

func cfgFile(t *testing.T, home, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(home, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

func cfgPut(t *testing.T, home, name, content string) {
	t.Helper()
	p := filepath.Join(home, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// cfgAll returns every file under home: path to content.
func cfgAll(t *testing.T, home string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(home, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		rel, _ := filepath.Rel(home, p)
		out[rel] = string(b)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// cfgCase is one harness with an environment that makes the merge write.
type cfgCase struct {
	name string
	p    agentwire.Provider
	file string
	env  []string
	want string // the file for an empty home
}

var cfgCases = []cfgCase{
	{
		name: "pi", p: agentwire.ProviderPi, file: ".pi/agent/models.json",
		env: []string{"ANTHROPIC_API_KEY=k-dummy", "ANTHROPIC_BASE_URL=" + cfgProxy + "/anthropic"},
		want: `{
  "providers": {
    "anthropic": {
      "baseUrl": "https://proxy.example.test/anthropic",
      "apiKey": "$ANTHROPIC_API_KEY"
    }
  }
}
`,
	},
	{
		// prime-agent looks a bare apiKey up as a variable name (primeKeyRef).
		name: "prime", p: agentwire.ProviderPrimeAgent, file: ".prime/agent/models.json",
		env: []string{"OPENROUTER_API_KEY=k-dummy", "OPENROUTER_BASE_URL=" + cfgProxy + "/openrouter"},
		want: `{
  "providers": {
    "openrouter": {
      "baseUrl": "https://proxy.example.test/openrouter",
      "apiKey": "OPENROUTER_API_KEY"
    }
  }
}
`,
	},
	{
		name: "opencode", p: agentwire.ProviderOpenCode, file: ".config/opencode/opencode.json",
		env: []string{"OPENAI_API_KEY=k-dummy", "OPENAI_BASE_URL=" + cfgProxy + "/openai/v1"},
		want: `{
  "provider": {
    "openai": {
      "options": {
        "baseURL": "{env:OPENAI_BASE_URL}",
        "apiKey": "{env:OPENAI_API_KEY}"
      }
    }
  }
}
`,
	},
	{
		name: "codex", p: agentwire.ProviderCodex, file: ".codex/config.toml",
		env: []string{"OPENAI_BASE_URL=" + cfgProxy + "/openai/v1", "OPENAI_API_KEY=k-dummy"},
		want: `# >>> bbraft (managed, top level) >>>
openai_base_url = "https://proxy.example.test/openai/v1"
# <<< bbraft <<<
`,
	},
	{
		name: "codex-proxy", p: agentwire.ProviderCodex, file: ".codex/config.toml",
		env: []string{"OPENAI_BASE_URL=" + cfgProxy + "/openai/v1", "OPENAI_API_KEY=" + cfgPlaceholder},
		want: `# >>> bbraft (managed, top level) >>>
model_provider = "bbraft-openai"
# <<< bbraft <<<

# >>> bbraft (managed) >>>
[model_providers.bbraft-openai]
name = "bbraft-openai"
base_url = "https://proxy.example.test/openai/v1"
env_key = "OPENAI_API_KEY"
wire_api = "responses"
supports_websockets = false

[features]
responses_websockets = false
responses_websockets_v2 = false
# <<< bbraft <<<
`,
	},
	{
		name: "kimi", p: agentwire.ProviderKimi, file: ".kimi-code/config.toml",
		env: []string{"MOONSHOT_API_KEY=k-dummy"},
		want: `# >>> bbraft (managed, top level) >>>
default_model = "bbraft-moonshot"
# <<< bbraft <<<

# >>> bbraft (managed) >>>
[providers.bbraft-moonshot]
type = "kimi"
base_url = "https://api.moonshot.ai/v1"
api_key_env = "MOONSHOT_API_KEY"

[models.bbraft-moonshot]
provider = "bbraft-moonshot"
model = "kimi-k2-turbo-preview"
max_context_size = 262144
# <<< bbraft <<<
`,
	},
	{
		name: "vibe", p: agentwire.ProviderMistral, file: ".vibe/config.toml",
		env: []string{"MISTRAL_API_KEY=k-dummy", "MISTRAL_BASE_URL=" + cfgProxy + "/mistral/v1"},
		want: `# >>> bbraft (managed, top level) >>>
active_model = "bbraft-mistral"
# <<< bbraft <<<

# >>> bbraft (managed) >>>
[[providers]]
name = "bbraft-mistral"
api_base = "https://proxy.example.test/mistral/v1"
api_key_env_var = "MISTRAL_API_KEY"
api_style = "openai"
backend = "generic"

[[models]]
name = "mistral-vibe-cli-latest"
provider = "bbraft-mistral"
alias = "bbraft-mistral"
# <<< bbraft <<<
`,
	},
}

// TestConfigMergeGolden: an empty home gets exactly the file of the
// harness, naming the variables.
func TestConfigMergeGolden(t *testing.T) {
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgMerge(home, c.p, c.env...)
			if got := cfgFile(t, home, c.file); got != c.want {
				t.Fatalf("%s:\n%s\nwant:\n%s", c.file, got, c.want)
			}
		})
	}
}

// TestConfigMergeKeyReference: each harness of the models.json family gets
// apiKey in the form it resolves as a variable. pi reads only $NAME and
// ${NAME} as variables (a bare NAME is sent as the key itself, which a run
// showed); prime-agent looks a bare NAME up and has no $ form.
func TestConfigMergeKeyReference(t *testing.T) {
	for _, c := range []struct {
		name string
		p    agentwire.Provider
		file string
		want string
	}{
		{"pi", agentwire.ProviderPi, ".pi/agent/models.json", "$OPENAI_API_KEY"},
		{"prime", agentwire.ProviderPrimeAgent, ".prime/agent/models.json", "OPENAI_API_KEY"},
	} {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgMerge(home, c.p, "OPENAI_API_KEY=k-dummy", "OPENAI_BASE_URL="+cfgProxy+"/openai/v1")
			var doc struct {
				Providers map[string]struct {
					APIKey string `json:"apiKey"`
				} `json:"providers"`
			}
			if err := json.Unmarshal([]byte(cfgFile(t, home, c.file)), &doc); err != nil {
				t.Fatal(err)
			}
			if got := doc.Providers["openai"].APIKey; got != c.want {
				t.Fatalf("%s: providers.openai.apiKey is %q, want %q", c.file, got, c.want)
			}
		})
	}
}

// TestConfigMergeNothingToWrite: claude reads its variables by itself, and
// a harness without its variables gets no file.
func TestConfigMergeNothingToWrite(t *testing.T) {
	home := t.TempDir()
	cfgMerge(home, agentwire.ProviderClaude, "ANTHROPIC_API_KEY=k-dummy", "ANTHROPIC_BASE_URL="+cfgProxy)
	for _, c := range cfgCases {
		cfgMerge(home, c.p, "PATH=/usr/bin")
	}
	// Keys alone: pi, opencode, codex (OpenAI) and vibe read them by themselves.
	cfgMerge(home, agentwire.ProviderPi, "ANTHROPIC_API_KEY=k-dummy")
	cfgMerge(home, agentwire.ProviderOpenCode, "OPENAI_API_KEY=k-dummy")
	cfgMerge(home, agentwire.ProviderCodex, "OPENAI_API_KEY=k-dummy")
	cfgMerge(home, agentwire.ProviderMistral, "MISTRAL_API_KEY=k-dummy")
	if got := cfgAll(t, home); len(got) != 0 {
		t.Fatalf("files written: %v", got)
	}
}

// TestConfigMergeUserEntries: what the user wrote stays, byte for byte
// outside our keys (JSON members) or our blocks (TOML).
func TestConfigMergeUserEntries(t *testing.T) {
	jsonUser := `{"theme" :  "dark",
  "provider": {"mine": { "a" :   1 }}}`
	tomlUser := "# my notes\nmodel = \"gpt-x\"\n\n[tui]\ntheme = \"a\" # keep\n\n[[extra]]\nn = 1\n"
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			user := tomlUser
			if strings.HasSuffix(c.file, ".json") {
				user = jsonUser
			}
			cfgPut(t, home, c.file, user)
			cfgMerge(home, c.p, c.env...)
			got := cfgFile(t, home, c.file)
			if strings.HasSuffix(c.file, ".json") {
				for _, keep := range []string{`"dark"`, `{ "a" :   1 }`, `"mine"`} {
					if !strings.Contains(got, keep) {
						t.Fatalf("user entry %q lost:\n%s", keep, got)
					}
				}
			} else if !strings.Contains(got, user) {
				t.Fatalf("the user's text is not kept as a whole:\n%s", got)
			}
			if got == user {
				t.Fatalf("nothing of ours was written:\n%s", got)
			}
		})
	}
}

// TestConfigMergeIdempotent: a second merge changes nothing and does not
// rewrite the file.
func TestConfigMergeIdempotent(t *testing.T) {
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgMerge(home, c.p, c.env...)
			path := filepath.Join(home, c.file)
			st1, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			first := cfgAll(t, home)
			cfgMerge(home, c.p, c.env...)
			st2, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if !os.SameFile(st1, st2) {
				t.Fatal("the second merge rewrote the file")
			}
			second := cfgAll(t, home)
			for k, v := range first {
				if second[k] != v {
					t.Fatalf("%s changed on the second merge", k)
				}
			}
		})
	}
}

// TestConfigMergeRemoval: a variable the environment no longer has is
// removed, and the user's file is as it was.
func TestConfigMergeRemoval(t *testing.T) {
	jsonUser := "{\n  \"theme\": \"dark\",\n  \"provider\": {\n    \"mine\": {\"a\": 1}\n  }\n}\n"
	tomlUser := "model = \"gpt-x\"\n\n[tui]\ntheme = \"a\"\n"
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			user, isJSON := tomlUser, strings.HasSuffix(c.file, ".json")
			if isJSON {
				user = jsonUser
			}
			cfgPut(t, home, c.file, user)
			cfgMerge(home, c.p, c.env...)
			if cfgFile(t, home, c.file) == user {
				t.Fatal("the merge wrote nothing")
			}
			cfgMerge(home, c.p, "PATH=/usr/bin")
			got := cfgFile(t, home, c.file)
			if !isJSON {
				if got != user {
					t.Fatalf("the file is not as the user left it:\n%s", got)
				}
				return
			}
			for _, gone := range []string{"baseUrl", "baseURL", "apiKey", "proxy.example.test", "{env:"} {
				if strings.Contains(got, gone) {
					t.Fatalf("a stale entry %q is kept:\n%s", gone, got)
				}
			}
			if !strings.Contains(got, `{"a": 1}`) || !strings.Contains(got, `"dark"`) {
				t.Fatalf("user entries lost:\n%s", got)
			}
		})
	}
}

// TestConfigMergeRemovalCreatedFile: a TOML file we created and no longer
// need is removed; a JSON file stays as an empty object.
func TestConfigMergeRemovalCreatedFile(t *testing.T) {
	home := t.TempDir()
	cfgMerge(home, agentwire.ProviderKimi, "MOONSHOT_API_KEY=k-dummy")
	cfgMerge(home, agentwire.ProviderKimi, "PATH=/usr/bin")
	if _, err := os.Stat(filepath.Join(home, ".kimi-code/config.toml")); !os.IsNotExist(err) {
		t.Fatalf("the file of our block alone is still there: %v", err)
	}
}

// TestConfigMergeChangedValue: a changed base URL replaces the one we wrote.
func TestConfigMergeChangedValue(t *testing.T) {
	home := t.TempDir()
	cfgMerge(home, agentwire.ProviderPi, "OPENAI_BASE_URL="+cfgProxy+"/one")
	cfgMerge(home, agentwire.ProviderPi, "OPENAI_BASE_URL="+cfgProxy+"/two")
	got := cfgFile(t, home, ".pi/agent/models.json")
	if strings.Contains(got, "/one") || !strings.Contains(got, cfgProxy+"/two") {
		t.Fatalf("the URL was not replaced:\n%s", got)
	}
}

// TestConfigMergeUserValueWins: a value the user put where we write, or
// changed after we wrote, is theirs: neither replaced nor removed.
func TestConfigMergeUserValueWins(t *testing.T) {
	home := t.TempDir()
	cfgPut(t, home, ".pi/agent/models.json", `{"providers":{"openai":{"baseUrl":"https://mine.example.test/v1"}}}`)
	cfgMerge(home, agentwire.ProviderPi, "OPENAI_BASE_URL="+cfgProxy+"/p")
	got := cfgFile(t, home, ".pi/agent/models.json")
	if !strings.Contains(got, "https://mine.example.test/v1") || strings.Contains(got, "/p\"") {
		t.Fatalf("the user's URL was replaced:\n%s", got)
	}

	// Ours first, then edited by the user: kept when the variable is gone.
	home = t.TempDir()
	cfgMerge(home, agentwire.ProviderPi, "OPENAI_BASE_URL="+cfgProxy+"/p")
	cfgPut(t, home, ".pi/agent/models.json", strings.Replace(cfgFile(t, home, ".pi/agent/models.json"), cfgProxy+"/p", "https://edited.example.test", 1))
	cfgMerge(home, agentwire.ProviderPi, "PATH=/usr/bin")
	if got := cfgFile(t, home, ".pi/agent/models.json"); !strings.Contains(got, "https://edited.example.test") {
		t.Fatalf("an entry the user edited was removed:\n%s", got)
	}
}

// TestConfigMergeMalformed: a file that does not parse is left alone,
// whatever the environment.
func TestConfigMergeMalformed(t *testing.T) {
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			bad := "[tui\nmodel = \n"
			if strings.HasSuffix(c.file, ".json") {
				bad = `{"providers": {"x": `
			}
			cfgPut(t, home, c.file, bad)
			cfgMerge(home, c.p, c.env...)
			if got := cfgFile(t, home, c.file); got != bad {
				t.Fatalf("a malformed file was changed:\n%s", got)
			}
		})
	}
}

// TestConfigMergeMalformedLog: the log of a malformed file never holds its
// content.
func TestConfigMergeMalformedLog(t *testing.T) {
	home := t.TempDir()
	cfgPut(t, home, ".pi/agent/models.json", `{"secret-looking-content": `)
	var buf strings.Builder
	m := cfgMerger(home, slog.New(slog.NewTextHandler(&buf, nil)))
	m.Merge(agentwire.ProviderPi, []string{"OPENAI_BASE_URL=" + cfgProxy})
	if buf.Len() == 0 {
		t.Fatal("nothing was logged")
	}
	if strings.Contains(buf.String(), "secret-looking-content") {
		t.Fatalf("the file's content is in the log: %s", buf.String())
	}
}

// TestConfigMergeMode: the user's file keeps its mode, the files the merge
// makes are 0600, and no temporary file is left.
func TestConfigMergeMode(t *testing.T) {
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgPut(t, home, c.file, "")
			if err := os.Chmod(filepath.Join(home, c.file), 0o644); err != nil {
				t.Fatal(err)
			}
			cfgMerge(home, c.p, c.env...)
			for rel := range cfgAll(t, home) {
				st, err := os.Stat(filepath.Join(home, rel))
				if err != nil {
					t.Fatal(err)
				}
				want := os.FileMode(0o600)
				if rel == c.file {
					want = 0o644 // the user's
				}
				if st.Mode().Perm() != want {
					t.Errorf("%s has mode %v, want %v", rel, st.Mode().Perm(), want)
				}
				if strings.Contains(rel, ".tmp-") {
					t.Errorf("a temporary file is left: %s", rel)
				}
			}
		})
	}
}

// TestConfigMergeAtomic: a changed file is replaced by a rename (a reader
// holding the old one keeps a whole file), not written in place.
func TestConfigMergeAtomic(t *testing.T) {
	for _, c := range cfgCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgMerge(home, c.p, c.env...)
			path := filepath.Join(home, c.file)
			old, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer old.Close()
			st1, _ := old.Stat()
			cfgMerge(home, c.p, "PATH=/usr/bin")
			b := make([]byte, 1<<16)
			n, _ := old.ReadAt(b, 0)
			if got := string(b[:n]); got != c.want {
				t.Fatalf("a reader of the old file saw a changed file:\n%s", got)
			}
			if st2, err := os.Stat(path); err == nil && os.SameFile(st1, st2) {
				t.Fatal("the file was changed in place")
			}
		})
	}
}

// TestConfigMergeNoValues: with every variable set to a recognizable value,
// no file holds a key; a base URL is the only value that may be written.
func TestConfigMergeNoValues(t *testing.T) {
	keys := []string{
		"ANTHROPIC_API_KEY", "OPENAI_API_KEY", "OPENROUTER_API_KEY", "LLMGATEWAY_API_KEY", "MISTRAL_API_KEY",
		"XAI_API_KEY", "OPENCODE_API_KEY", "DEEPSEEK_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY",
		"MOONSHOT_API_KEY", "ANTHROPIC_AUTH_TOKEN",
	}
	bases := []string{
		"ANTHROPIC_BASE_URL", "OPENAI_BASE_URL", "OPENROUTER_BASE_URL", "LLMGATEWAY_BASE_URL", "MISTRAL_BASE_URL",
		"XAI_BASE_URL", "OPENCODE_BASE_URL", "DEEPSEEK_BASE_URL", "GEMINI_BASE_URL", "GOOGLE_GENERATIVE_AI_BASE_URL",
		"MOONSHOT_BASE_URL",
	}
	var env []string
	dummies := map[string]string{}
	for _, k := range keys {
		v := "DUMMY-VALUE-" + strings.ToLower(k) + "-8f3a"
		dummies[k] = v
		env = append(env, k+"="+v)
	}
	for _, b := range bases {
		env = append(env, b+"="+cfgProxy+"/"+strings.ToLower(b))
	}
	home := t.TempDir()
	cfgMerger(home, nil).MergeAll(env, nil)
	files := cfgAll(t, home)
	if len(files) < 6 {
		t.Fatalf("only %d files written: the test proves nothing", len(files))
	}
	for name, content := range files {
		for k, v := range dummies {
			if strings.Contains(content, v) || strings.Contains(content, "8f3a") {
				t.Errorf("%s holds the value of %s", name, k)
			}
		}
	}
	// the names are there
	all := ""
	for _, c := range files {
		all += c
	}
	for _, name := range []string{"$ANTHROPIC_API_KEY", "{env:OPENAI_API_KEY}", "DEEPSEEK_API_KEY", "MOONSHOT_API_KEY", "MISTRAL_API_KEY"} {
		if !strings.Contains(all, name) {
			t.Errorf("the name %s is not written", name)
		}
	}
}

// TestConfigMergeBaseURLRules: only a plain http(s) URL is ever written.
func TestConfigMergeBaseURLRules(t *testing.T) {
	for _, bad := range []string{
		"ftp://x.example.test", "https://user:pw@x.example.test", "https://x.example.test/v1?key=abc",
		"https://x.example.test/#f", "https://x.example.test/\"a", "not a url", "https:///nohost", "https://x.example.test/é",
	} {
		t.Run(bad, func(t *testing.T) {
			home := t.TempDir()
			cfgMerger(home, nil).MergeAll([]string{"OPENAI_BASE_URL=" + bad, "MOONSHOT_API_KEY=k", "MOONSHOT_BASE_URL=" + bad}, nil)
			for name, content := range cfgAll(t, home) {
				if strings.Contains(content, "x.example.test") || strings.Contains(content, "pw") {
					t.Errorf("%s holds the URL %q", name, bad)
				}
			}
		})
	}
}

// TestConfigMergeUserDefines: a top-level key the user defines is not
// written again (a duplicate would break the harness's file), and codex
// gets nothing for DeepSeek.
func TestConfigMergeUserDefines(t *testing.T) {
	home := t.TempDir()
	user := "openai_base_url = \"https://mine.example.test\"\n\n[tui]\nname = \"mine\"\n"
	cfgPut(t, home, ".codex/config.toml", user)
	cfgMerge(home, agentwire.ProviderCodex, "OPENAI_BASE_URL="+cfgProxy+"/o", "DEEPSEEK_API_KEY=k")
	if got := cfgFile(t, home, ".codex/config.toml"); got != user {
		t.Fatalf("a duplicate was written:\n%s", got)
	}
}

// TestConfigMergeState: the state file lists what was written in JSON files
// and never a key.
func TestConfigMergeState(t *testing.T) {
	home := t.TempDir()
	cfgMerge(home, agentwire.ProviderOpenCode, "OPENAI_API_KEY=DUMMY-KEY-1", "OPENAI_BASE_URL="+cfgProxy)
	st := cfgFile(t, home, configStateFile)
	if !strings.Contains(st, "opencode.json") || strings.Contains(st, "DUMMY-KEY-1") {
		t.Fatalf("state: %s", st)
	}
	cfgMerge(home, agentwire.ProviderOpenCode, "PATH=/usr/bin")
	if st := cfgFile(t, home, configStateFile); strings.Contains(st, "opencode.json") {
		t.Fatalf("a removed entry is still recorded: %s", st)
	}
}

// TestRunnerMergesConfigBeforeStart: the files name the variables of the
// environment as it is when a harness starts, not as it was at boot.
func TestRunnerMergesConfigBeforeStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		env := []string{"PATH=/usr/bin"}
		loadEnv := func() ([]string, error) {
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(env), nil
		}
		set := func(e ...string) {
			mu.Lock()
			env = append([]string{"PATH=/usr/bin"}, e...)
			mu.Unlock()
		}
		cp := newFakeControlPlane()
		pi := newFakeHarness(agentwire.ProviderPi, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{pi}, LoadEnv: loadEnv})
		file := filepath.Join(e.dir, ".pi/agent/models.json")
		if _, err := os.Stat(file); err == nil {
			t.Fatal("a file was written for an environment without variables")
		}

		set("OPENAI_API_KEY=DUMMY-KEY-2", "OPENAI_BASE_URL="+cfgProxy+"/v1")
		e.prompt("p1", coreConv(), true, "work", agentwire.ProviderPi)
		coreSettle()
		tr := coreNextTurn(t, pi)
		b, err := os.ReadFile(file)
		if err != nil || !strings.Contains(string(b), cfgProxy+"/v1") || strings.Contains(string(b), "DUMMY-KEY-2") {
			t.Fatalf("at the first start: %v\n%s", err, b)
		}
		tr.finish()
		coreSettle()

		set()
		e.prompt("p2", coreConv(), true, "work again", agentwire.ProviderPi)
		coreSettle()
		coreNextTurn(t, pi).finish()
		b, _ = os.ReadFile(file)
		if strings.Contains(string(b), "baseUrl") {
			t.Fatalf("the stale entry is kept at the second start:\n%s", b)
		}
	})
}

// TestConfigMergeCodexProxy: in proxy mode codex gets a custom provider that
// stays on plain HTTPS (the AI proxy refuses WebSocket upgrades) and no
// openai_base_url; in key mode exactly openai_base_url; a model_provider of
// the user wins over everything; a [features] table of the user is kept; a
// switch of mode leaves nothing of the other mode.
func TestConfigMergeCodexProxy(t *testing.T) {
	const file = ".codex/config.toml"
	base := "OPENAI_BASE_URL=" + cfgProxy + "/openai/v1"
	proxy := []string{base, "OPENAI_API_KEY=" + cfgPlaceholder}
	key := []string{base, "OPENAI_API_KEY=sk-real"}
	provider := []string{`model_provider = "bbraft-openai"`, "supports_websockets = false",
		"responses_websockets = false", "responses_websockets_v2 = false", `wire_api = "responses"`}

	t.Run("proxy", func(t *testing.T) {
		home := t.TempDir()
		cfgMerge(home, agentwire.ProviderCodex, proxy...)
		got := cfgFile(t, home, file)
		if strings.Contains(got, "openai_base_url") {
			t.Fatalf("openai_base_url in proxy mode:\n%s", got)
		}
		for _, w := range provider {
			if !strings.Contains(got, w) {
				t.Fatalf("missing %q:\n%s", w, got)
			}
		}
	})
	t.Run("key", func(t *testing.T) {
		home := t.TempDir()
		cfgMerge(home, agentwire.ProviderCodex, key...)
		want := "# >>> bbraft (managed, top level) >>>\nopenai_base_url = \"" + cfgProxy + "/openai/v1\"\n# <<< bbraft <<<\n"
		if got := cfgFile(t, home, file); got != want {
			t.Fatalf("key mode:\n%s", got)
		}
	})
	t.Run("user model_provider wins", func(t *testing.T) {
		home := t.TempDir()
		user := "model_provider = \"mine\"\n\n[model_providers.mine]\nname = \"mine\"\n"
		cfgPut(t, home, file, user)
		cfgMerge(home, agentwire.ProviderCodex, proxy...)
		if got := cfgFile(t, home, file); got != user {
			t.Fatalf("the user's provider was disturbed:\n%s", got)
		}
	})
	t.Run("user features kept", func(t *testing.T) {
		home := t.TempDir()
		user := "[features]\nresponses_websockets = true\n"
		cfgPut(t, home, file, user)
		cfgMerge(home, agentwire.ProviderCodex, proxy...)
		got := cfgFile(t, home, file)
		if strings.Count(got, "[features]") != 1 || !strings.Contains(got, "responses_websockets = true") ||
			strings.Contains(got, "responses_websockets = false") {
			t.Fatalf("the user's [features] was not kept:\n%s", got)
		}
		if !strings.Contains(got, "supports_websockets = false") {
			t.Fatalf("the provider is missing:\n%s", got)
		}
	})
	t.Run("mode switch", func(t *testing.T) {
		home := t.TempDir()
		cfgPut(t, home, file, "model = \"x\"\n")
		cfgMerge(home, agentwire.ProviderCodex, proxy...)
		cfgMerge(home, agentwire.ProviderCodex, key...)
		got := cfgFile(t, home, file)
		if !strings.Contains(got, "openai_base_url") || strings.Contains(got, "bbraft-openai") ||
			strings.Contains(got, "[features]") || !strings.Contains(got, `model = "x"`) {
			t.Fatalf("proxy -> key left a stale entry:\n%s", got)
		}
		cfgMerge(home, agentwire.ProviderCodex, proxy...)
		got = cfgFile(t, home, file)
		if strings.Contains(got, "openai_base_url") || !strings.Contains(got, "bbraft-openai") {
			t.Fatalf("key -> proxy left a stale entry:\n%s", got)
		}
	})
}
