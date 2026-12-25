package agentrunner

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// localWrite writes a file under home, creating its directories.
func localWrite(t *testing.T, home, name, content string) {
	t.Helper()
	p := filepath.Join(home, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestLocalDetector is the table of what counts as signed in or configured
// inside the sandbox, harness by harness: a login file, a config naming a
// variable that is set (and one that is not, or is empty), a key inline, and
// a standard key variable.
func TestLocalDetector(t *testing.T) {
	const secret = "s3cr3t-key-value"
	tests := []struct {
		name  string
		p     agentwire.Provider
		files map[string]string
		env   []string
		want  bool
	}{
		{"nothing at all", agentwire.ProviderOpenCode, nil, nil, false},

		{"claude login file", agentwire.ProviderClaude, map[string]string{".claude/.credentials.json": "{}"}, nil, true},
		{"claude standard variable", agentwire.ProviderClaude, nil, []string{"ANTHROPIC_API_KEY=" + secret}, true},
		{"claude auth token", agentwire.ProviderClaude, nil, []string{"ANTHROPIC_AUTH_TOKEN=" + secret}, true},
		{"claude empty variable", agentwire.ProviderClaude, nil, []string{"ANTHROPIC_API_KEY="}, false},
		{"claude other variable", agentwire.ProviderClaude, nil, []string{"OPENAI_API_KEY=" + secret}, false},

		{"codex login file", agentwire.ProviderCodex, map[string]string{".codex/auth.json": "{}"}, nil, true},
		{"codex env_key set", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "[model_providers.x]\nenv_key = \"MOCK_API_KEY\"\n"}, []string{"MOCK_API_KEY=" + secret}, true},
		{"codex env_key unset", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "[model_providers.x]\nenv_key = \"MOCK_API_KEY\"\n"}, nil, false},
		{"codex env_key empty", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "[model_providers.x]\nenv_key = \"MOCK_API_KEY\"\n"}, []string{"MOCK_API_KEY="}, false},
		{"codex env_key in a comment", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "# env_key = \"MOCK_API_KEY\"\n"}, []string{"MOCK_API_KEY=" + secret}, false},
		{"codex inline token", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "[model_providers.x]\nexperimental_bearer_token = \"" + secret + "\"\n"}, nil, true},
		{"codex empty inline token", agentwire.ProviderCodex, map[string]string{".codex/config.toml": "experimental_bearer_token = \"\"\n"}, nil, false},
		{"codex standard variable", agentwire.ProviderCodex, nil, []string{"OPENAI_API_KEY=" + secret}, true},

		{"pi login file", agentwire.ProviderPi, map[string]string{".pi/agent/auth.json": "{}"}, nil, true},
		{"pi apiKey names a set variable", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"$MOCK_API_KEY"}}}`}, []string{"MOCK_API_KEY=" + secret}, true},
		{"pi apiKey names a set variable in braces", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"${MOCK_API_KEY}"}}}`}, []string{"MOCK_API_KEY=" + secret}, true},
		{"pi apiKey: a bare name in capitals is the key itself", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"MOCK_API_KEY"}}}`}, nil, true},
		{"pi apiKey: a command gives the key", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"!cat /dev/null"}}}`}, nil, true},
		{"pi apiKey names an unset variable", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"$MOCK_API_KEY"}}}`}, nil, false},
		{"pi apiKey names an empty variable", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"${MOCK_API_KEY}"}}}`}, []string{"MOCK_API_KEY="}, false},
		{"pi apiKey inline", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":"sk-` + secret + `"}}}`}, nil, true},
		{"pi apiKey empty", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":{"x":{"apiKey":""}}}`}, nil, false},
		{"pi file not JSON", agentwire.ProviderPi, map[string]string{".pi/agent/models.json": `{"providers":`}, nil, false},
		{"pi standard variable", agentwire.ProviderPi, nil, []string{"OPENROUTER_API_KEY=" + secret}, true},
		{"prime login file", agentwire.ProviderPrimeAgent, map[string]string{".prime/agent/auth.json": "{}"}, nil, true},
		{"prime apiKey names a set variable", agentwire.ProviderPrimeAgent, map[string]string{".prime/agent/models.json": `{"providers":{"x":{"apiKey":"MOCK_API_KEY"}}}`}, []string{"MOCK_API_KEY=" + secret}, true},
		{"prime apiKey: a command gives the key", agentwire.ProviderPrimeAgent, map[string]string{".prime/agent/models.json": `{"providers":{"x":{"apiKey":"!cat /dev/null"}}}`}, nil, true},
		{"prime apiKey names an unset variable", agentwire.ProviderPrimeAgent, map[string]string{".prime/agent/models.json": `{"providers":{"x":{"apiKey":"MOCK_API_KEY"}}}`}, nil, false},
		{"prime apiKey inline", agentwire.ProviderPrimeAgent, map[string]string{".prime/agent/models.json": `{"providers":{"x":{"apiKey":"sk-` + secret + `"}}}`}, nil, true},
		{"prime standard variable", agentwire.ProviderPrimeAgent, nil, []string{"XAI_API_KEY=" + secret}, true},

		{"opencode login file", agentwire.ProviderOpenCode, map[string]string{".local/share/opencode/auth.json": "{}"}, nil, true},
		{"opencode {env:} set", agentwire.ProviderOpenCode, map[string]string{".config/opencode/opencode.json": `{"provider":{"x":{"options":{"apiKey":"{env:MOCK_API_KEY}"}}}}`}, []string{"MOCK_API_KEY=" + secret}, true},
		{"opencode {env:} unset", agentwire.ProviderOpenCode, map[string]string{".config/opencode/opencode.json": `{"provider":{"x":{"options":{"apiKey":"{env:MOCK_API_KEY}"}}}}`}, nil, false},
		{"opencode {env:} empty", agentwire.ProviderOpenCode, map[string]string{".config/opencode/opencode.json": `{"provider":{"x":{"options":{"apiKey":"{env:MOCK_API_KEY}"}}}}`}, []string{"MOCK_API_KEY="}, false},
		{"opencode literal key", agentwire.ProviderOpenCode, map[string]string{".config/opencode/opencode.json": `{"provider":{"x":{"options":{"apiKey":"` + secret + `"}}}}`}, nil, true},
		{"opencode no key field", agentwire.ProviderOpenCode, map[string]string{".config/opencode/opencode.json": `{"provider":{"x":{"options":{"baseURL":"{env:MOCK_BASE}"}}}}`}, []string{"MOCK_BASE=http://203.0.113.5"}, false},
		{"opencode standard variable", agentwire.ProviderOpenCode, nil, []string{"DEEPSEEK_API_KEY=" + secret}, true},

		{"kimi api_key_env set", agentwire.ProviderKimi, map[string]string{".kimi-code/config.toml": "[providers.x]\napi_key_env = \"MOCK_API_KEY\"\n"}, []string{"MOCK_API_KEY=" + secret}, true},
		{"kimi api_key_env unset", agentwire.ProviderKimi, map[string]string{".kimi-code/config.toml": "[providers.x]\napi_key_env = \"MOCK_API_KEY\"\n"}, nil, false},
		{"kimi api_key inline", agentwire.ProviderKimi, map[string]string{".kimi-code/config.toml": "[providers.x]\napi_key = \"" + secret + "\"\n"}, nil, true},
		{"kimi standard variable", agentwire.ProviderKimi, nil, []string{"MOONSHOT_API_KEY=" + secret}, true},
		{"kimi has no login file", agentwire.ProviderKimi, map[string]string{".kimi-code/credentials.json": "{}"}, nil, false},

		{"vibe api_key_env_var set", agentwire.ProviderMistral, map[string]string{".vibe/config.toml": "[[providers]]\nname = \"x\"\napi_key_env_var = \"MOCK_API_KEY\"\n"}, []string{"MOCK_API_KEY=" + secret}, true},
		{"vibe api_key_env_var unset", agentwire.ProviderMistral, map[string]string{".vibe/config.toml": "[[providers]]\napi_key_env_var = 'MOCK_API_KEY'\n"}, nil, false},
		{"vibe standard variable", agentwire.ProviderMistral, nil, []string{"MISTRAL_API_KEY=" + secret}, true},
		{"vibe has no login file", agentwire.ProviderMistral, map[string]string{".vibe/.env": "MISTRAL_API_KEY=x\n"}, nil, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := t.TempDir()
			for name, content := range tt.files {
				localWrite(t, home, name, content)
			}
			d := newLocalDetector(home)
			if got := d.configured(tt.p, newCfgEnv(tt.env)); got != tt.want {
				t.Fatalf("configured(%s) = %v, want %v", tt.p, got, tt.want)
			}
		})
	}
}

// TestLocalDetectorSeesAChangedFile covers the stat cache: a config that is
// rewritten with the same size is read again once its time changes, and a
// file that goes away stops counting.
func TestLocalDetectorSeesAChangedFile(t *testing.T) {
	home := t.TempDir()
	const name = ".codex/config.toml"
	localWrite(t, home, name, "env_key = \"AAA_KEY\"\n")
	d := newLocalDetector(home)
	env := newCfgEnv([]string{"BBB_KEY=x"})
	if d.configured(agentwire.ProviderCodex, env) {
		t.Fatal("AAA_KEY is not set, yet the harness counts as configured")
	}
	localWrite(t, home, name, "env_key = \"BBB_KEY\"\n") // the same size
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(filepath.Join(home, name), later, later); err != nil {
		t.Fatal(err)
	}
	if !d.configured(agentwire.ProviderCodex, env) {
		t.Fatal("the rewritten config naming BBB_KEY was not read again")
	}
	if err := os.Remove(filepath.Join(home, name)); err != nil {
		t.Fatal(err)
	}
	if d.configured(agentwire.ProviderCodex, env) {
		t.Fatal("a removed config still counts")
	}
}

// localHello is the state of a harness in the last hello of the control plane.
func localHello(t *testing.T, cp *fakeControlPlane, p agentwire.Provider) agentwire.HarnessState {
	t.Helper()
	hellos, _, _ := cp.snapshot()
	if len(hellos) == 0 {
		t.Fatal("no hello yet")
	}
	for _, st := range hellos[len(hellos)-1].Harnesses {
		if st.Provider == p {
			return st
		}
	}
	t.Fatalf("the last hello has no %s harness", p)
	return agentwire.HarnessState{}
}

// localEnv is an environment a test changes while the runner runs.
type localEnv struct {
	mu   sync.Mutex
	vars []string
}

func (e *localEnv) set(vars ...string) {
	e.mu.Lock()
	e.vars = vars
	e.mu.Unlock()
}

func (e *localEnv) load() ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{"PATH=/usr/bin"}, e.vars...), nil
}

// TestLocalLoginChangeSendsHello: a sign-in or a config made after the agent
// server started flips the harness's localLogin in a new hello; with no
// change nothing is sent; and no key value reaches the hello or the log.
func TestLocalLoginChangeSendsHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const secret = "s3cr3t-key-value"
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderOpenCode, false)
		env := &localEnv{}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}, LoadEnv: env.load})
		if localHello(t, cp, agentwire.ProviderOpenCode).LocalLogin {
			t.Fatal("localLogin is true with nothing configured")
		}
		base := cp.helloCount()

		// No change: nothing is sent, however long it runs.
		time.Sleep(3 * localEvery)
		synctest.Wait()
		if n := cp.helloCount(); n != base {
			t.Fatalf("hellos with no change: %d, want %d", n, base)
		}

		// A config naming a variable that is not set changes nothing.
		localWrite(t, e.dir, ".config/opencode/opencode.json", `{"provider":{"x":{"options":{"apiKey":"{env:MOCK_API_KEY}"}}}}`)
		time.Sleep(2 * localEvery)
		synctest.Wait()
		if n := cp.helloCount(); n != base {
			t.Fatalf("hellos for a config naming an unset variable: %d, want %d", n, base)
		}

		// The variable is set after the start: one new hello says so.
		env.set("MOCK_API_KEY=" + secret)
		time.Sleep(2 * localEvery)
		synctest.Wait()
		if n := cp.helloCount(); n != base+1 {
			t.Fatalf("hellos after the variable was set: %d, want %d", n, base+1)
		}
		if !localHello(t, cp, agentwire.ProviderOpenCode).LocalLogin {
			t.Fatal("the new hello does not say the harness is configured")
		}

		// A sign-in file made later leaves the answer as it is: no hello.
		localWrite(t, e.dir, ".local/share/opencode/auth.json", "{}")
		time.Sleep(2 * localEvery)
		synctest.Wait()
		if n := cp.helloCount(); n != base+1 {
			t.Fatalf("hellos with an unchanged answer: %d, want %d", n, base+1)
		}

		// Removing the variable and the file flips it back.
		env.set()
		if err := os.Remove(filepath.Join(e.dir, ".local/share/opencode/auth.json")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * localEvery)
		synctest.Wait()
		if localHello(t, cp, agentwire.ProviderOpenCode).LocalLogin {
			t.Fatal("the hello still says configured after the variable and file are gone")
		}

		hellos, _, _ := cp.snapshot()
		body, err := json.Marshal(hellos)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(body), secret) || strings.Contains(e.logs.String(), secret) {
			t.Fatal("a key value reached a hello or the log")
		}
	})
}

// TestLocalLoginSignInBeforeAPrompt: the check before a prompt's harness
// start finds a sign-in made since the last look and asks for a hello.
func TestLocalLoginSignInBeforeAPrompt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}})
		base := cp.helloCount()
		localWrite(t, e.dir, ".claude/.credentials.json", "{}")
		e.prompt("p1", coreConv(), true, "hi", agentwire.ProviderClaude)
		coreNextTurn(t, h).finish()
		coreSettle()
		if n := cp.helloCount(); n != base+1 {
			t.Fatalf("hellos after a sign-in and a prompt: %d, want %d", n, base+1)
		}
		if !localHello(t, cp, agentwire.ProviderClaude).LocalLogin {
			t.Fatal("the hello does not say the harness is signed in")
		}
	})
}

// TestLocalLoginFlappingIsRateLimited: an answer that flips back and forth
// within localMinGap asks for one hello, not one per flip; the change is
// still found afterwards.
func TestLocalLoginFlappingIsRateLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		h := newFakeHarness(agentwire.ProviderKimi, false)
		env := &localEnv{}
		e := coreStart(t, cp, "", Options{Harnesses: []Harness{h}, LoadEnv: env.load})
		base := cp.helloCount()
		flip := func(on bool) {
			if on {
				env.set("MOONSHOT_API_KEY=x")
			} else {
				env.set()
			}
			vars, _ := env.load()
			e.r.recheckLocal(t.Context(), vars)
		}

		flip(true) // one hello
		coreSettle()
		flip(false) // within the gap: waits
		flip(true)  // the last hello said "on": nothing to say
		coreSettle()
		if n := cp.helloCount(); n != base+1 {
			t.Fatalf("hellos for a flip within the gap: %d, want %d", n, base+1)
		}
		flip(false) // within the gap: waits
		time.Sleep(localMinGap + time.Second)
		flip(false) // after the gap: the change goes out
		coreSettle()
		if n := cp.helloCount(); n != base+2 {
			t.Fatalf("hellos after the gap: %d, want %d", n, base+2)
		}
	})
}
