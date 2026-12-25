package agentrunner

import (
	"encoding/json/v2"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// TestRunNeedsConfiguredHarness checks the look at a harness's credential at
// the start of a run, the one that decides now that the control plane accepts
// every prompt: a harness with no key variable, no config and no sign-in fails
// the run with the provider_not_configured message before it is installed or
// started; a config written just before the prompt (after the last hello said
// "not configured") is found and the run goes on; a key variable only the
// detector knows, or only the control plane's list, is enough; a disabled
// harness is told it is disabled, never that it is locked. No key value
// reaches a hello, an item or the log.
func TestRunNeedsConfiguredHarness(t *testing.T) {
	const secret = "s3cr3t-b8b-key-value"
	tests := []struct {
		name     string
		provider agentwire.Provider
		env      []string
		// file, when set, is written under the home directory after the
		// first hello and right before the prompt.
		file, content string
		// wantErr is the run's error; empty means the run starts a turn.
		wantErr string
	}{
		{name: "nothing configured", provider: agentwire.ProviderPi,
			wantErr: credprofiles.NotConfiguredMessage(agentwire.ProviderPi)},
		{name: "a base URL is no key", provider: agentwire.ProviderCodex, env: []string{"OPENAI_BASE_URL=https://api.example.test"},
			wantErr: credprofiles.NotConfiguredMessage(agentwire.ProviderCodex)},
		{name: "config written right before the prompt", provider: agentwire.ProviderKimi,
			file: ".kimi-code/config.toml", content: "api_key = \"" + secret + "\"\n"},
		{name: "variable only the detector knows", provider: agentwire.ProviderKimi, env: []string{"KIMI_API_KEY=" + secret}},
		{name: "delivered key", provider: agentwire.ProviderPi, env: []string{"OPENROUTER_API_KEY=" + secret}},
		{name: "disabled and not configured", provider: agentwire.ProviderClaude, env: []string{DenyEnv + "=claude"},
			wantErr: harnessDisabled(agentwire.ProviderClaude)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cp := newFakeControlPlane()
				h := newFakeHarness(tt.provider, true)
				// Not installed when the run must fail: an install would be the
				// harness's first use.
				h.installed = tt.wantErr == ""
				env := &localEnv{vars: tt.env}
				e := coreStartChecked(t, cp, "", Options{Harnesses: []Harness{h}, LoadEnv: env.load})
				if tt.file != "" {
					if localHello(t, cp, tt.provider).LocalLogin {
						t.Fatal("the first hello says configured before the config was written")
					}
					time.Sleep(time.Second)
					localWrite(t, e.dir, tt.file, tt.content)
				}
				e.prompt("p1", coreConv(), true, "do the work", tt.provider)
				coreSettle()
				if tt.wantErr == "" {
					// Bounded: a run that was refused starts no turn, and
					// waiting for one would hang the bubble.
					select {
					case tr := <-h.turns:
						tr.finish()
					default:
						_, _, items := cp.snapshot()
						t.Fatalf("no turn started; runs = %q", coreRuns(items, "p1"))
					}
					coreSettle()
				}
				hellos, _, items := cp.snapshot()
				runs := coreRuns(items, "p1")
				h.mu.Lock()
				installs, starts := h.installs, h.starts
				h.mu.Unlock()
				if tt.wantErr != "" {
					// The final state; a running report before it is not
					// promised either way (the deny path sends one too).
					if want := "failed:" + tt.wantErr; len(runs) == 0 || runs[len(runs)-1] != want {
						t.Fatalf("runs = %q, want the last to be %q", runs, want)
					}
					if installs != 0 || starts != 0 {
						t.Fatalf("the harness was used before the refusal: %d installs, %d starts", installs, starts)
					}
					coreNoTurn(t, h)
				} else if !slices.Equal(runs, []string{"running", "finished"}) {
					t.Fatalf("runs = %q, want running, finished", runs)
				}
				seen, err := json.Marshal(struct {
					Hellos []agentwire.HelloRequest
					Items  []agentwire.Item
				}{hellos, items})
				if err != nil {
					t.Fatal(err)
				}
				if strings.Contains(string(seen), secret) || strings.Contains(e.logs.String(), secret) {
					t.Fatal("a key value reached a hello, an item or the log")
				}
			})
		})
	}
}

// TestConfiguredNowCoversControlPlaneList: every variable the control plane
// counts as a harness's own credential (credprofiles) makes the start-of-run
// look say configured, so the agent server never refuses a prompt the control
// plane counts as configured.
func TestConfiguredNowCoversControlPlaneList(t *testing.T) {
	r, err := New(Options{StateDir: t.TempDir(), Home: t.TempDir(), Caller: newFakeControlPlane()})
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	for _, p := range agentwire.Providers() {
		if r.configuredNow(t.Context(), p, []string{"PATH=/usr/bin"}) {
			t.Errorf("%s: configured with nothing set", p)
		}
		for _, name := range cfgCheckCandidates(p) {
			env := []string{"PATH=/usr/bin", name + "=x"}
			if !credprofiles.Configured(p, nil, newCfgEnv(env).has) {
				continue
			}
			if !r.configuredNow(t.Context(), p, env) {
				t.Errorf("%s: %s counts for the control plane but not at the start of a run", p, name)
			}
		}
	}
}

// cfgCheckCandidates are names that may give harness p a credential: the
// detector's own and the credential-looking names credprofiles delivers.
func cfgCheckCandidates(p agentwire.Provider) []string {
	names := slices.Clone(localSpecOf(p).keyVars)
	for _, n := range []string{
		"ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN", "OPENAI_API_KEY", "CODEX_API_KEY",
		"OPENROUTER_API_KEY", "LLMGATEWAY_API_KEY", "MISTRAL_API_KEY", "XAI_API_KEY", "OPENCODE_API_KEY",
		"DEEPSEEK_API_KEY", "GEMINI_API_KEY", "GOOGLE_GENERATIVE_AI_API_KEY", "MOONSHOT_API_KEY", "KIMI_API_KEY",
	} {
		if !slices.Contains(names, n) {
			names = append(names, n)
		}
	}
	return names
}
