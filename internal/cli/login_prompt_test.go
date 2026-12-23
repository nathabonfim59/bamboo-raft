package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// loginFakeTerminal answers ReadLine and ReadSecret from fixed lists and
// records how often each was asked. An exhausted list calls onBlock, if
// set, and blocks until ctx ends.
type loginFakeTerminal struct {
	lines, secrets      []string
	lineReads, secReads int
	onBlock             func()
}

func (f *loginFakeTerminal) ReadLine(ctx context.Context) (string, error) {
	f.lineReads++
	return f.next(ctx, &f.lines)
}

func (f *loginFakeTerminal) ReadSecret(ctx context.Context) (string, error) {
	f.secReads++
	return f.next(ctx, &f.secrets)
}

func (f *loginFakeTerminal) next(ctx context.Context, list *[]string) (string, error) {
	if len(*list) == 0 {
		if f.onBlock != nil {
			f.onBlock()
		}
		<-ctx.Done()
		return "", ctx.Err()
	}
	v := (*list)[0]
	*list = (*list)[1:]
	return v, nil
}

const loginTestKey = "bmb_interactive_secret"

// loginTestEnv is a CLI env whose environment sets nothing, so the URL comes
// from the prompt or the flag, with a fake terminal on stdin and stdout.
func loginTestEnv(t *testing.T, handler http.HandlerFunc, term *loginFakeTerminal, getenv func(string) string) *cliTestEnv {
	t.Helper()
	if handler == nil {
		handler = func(w http.ResponseWriter, r *http.Request) {
			if !cliTestSecretEqual(r.Header.Get("Authorization"), "Bearer "+loginTestKey) {
				cliTestWriteJSON(t, w, http.StatusUnauthorized, cliTestErrorEnvelope(http.StatusUnauthorized, "unauthorized", "invalid api key"))
				return
			}
			cliTestWriteJSON(t, w, http.StatusOK, api.NewMeResponse(api.MeUser{ID: "acct_1", Login: "alice"}))
		}
	}
	return cliTestNew(t, handler, func(opts *Options) {
		opts.Terminal = term
		opts.IsTTY = func(io.Writer) bool { return true }
		opts.Getenv = func(key string) string {
			if getenv != nil {
				return getenv(key)
			}
			return ""
		}
	})
}

func loginTestSaved(t *testing.T, env *cliTestEnv) Config {
	t.Helper()
	saved, err := LoadConfig(t.Context(), env.dir, func(string) string { return "" })
	if err != nil {
		t.Fatalf("load saved config: %v", err)
	}
	return saved
}

func loginTestNoKeyLeak(t *testing.T, env *cliTestEnv) {
	t.Helper()
	if strings.Contains(env.stdout.String(), loginTestKey) || strings.Contains(env.stderr.String(), loginTestKey) {
		t.Fatal("output contains the key")
	}
}

func TestLoginInteractive(t *testing.T) {
	t.Run("asks url and key, saves, shows next steps", func(t *testing.T) {
		term := &loginFakeTerminal{}
		env := loginTestEnv(t, nil, term, nil)
		term.lines = []string{"  " + env.server.URL + "/  "}
		term.secrets = []string{"  " + loginTestKey + "  "}
		if status := env.run(t, "login"); status != 0 {
			t.Fatalf("exit status = %d, stderr %q", status, env.stderr)
		}
		saved := loginTestSaved(t, env)
		if saved.APIURL != env.server.URL || !cliTestSecretEqual(saved.APIKey, loginTestKey) {
			t.Fatalf("saved url=%q keyMatches=%v", saved.APIURL, cliTestSecretEqual(saved.APIKey, loginTestKey))
		}
		for _, want := range []string{"API URL [" + DefaultAPIURL + "]: ", "API key (not shown): "} {
			if !strings.Contains(env.stderr.String(), want) {
				t.Errorf("stderr %q lacks prompt %q", env.stderr, want)
			}
		}
		for _, want := range []string{"logged in as alice", "Next:", "bbraft new", "bbraft ssh ID"} {
			if !strings.Contains(env.stdout.String(), want) {
				t.Errorf("stdout %q lacks %q", env.stdout, want)
			}
		}
		loginTestNoKeyLeak(t, env)
	})

	t.Run("empty answer keeps the configured url", func(t *testing.T) {
		term := &loginFakeTerminal{lines: []string{""}, secrets: []string{loginTestKey}}
		var url string
		env := loginTestEnv(t, nil, term, func(key string) string {
			if key == "BBRAFT_API_URL" {
				return url
			}
			return ""
		})
		url = env.server.URL
		if status := env.run(t, "login"); status != 0 {
			t.Fatalf("exit status = %d, stderr %q", status, env.stderr)
		}
		if !strings.Contains(env.stderr.String(), "API URL ["+env.server.URL+"]: ") {
			t.Errorf("stderr %q does not offer the configured url", env.stderr)
		}
		if got := loginTestSaved(t, env).APIURL; got != env.server.URL {
			t.Fatalf("saved url %q", got)
		}
	})

	t.Run("invalid url and key are asked again", func(t *testing.T) {
		term := &loginFakeTerminal{}
		env := loginTestEnv(t, nil, term, nil)
		term.lines = []string{"ftp://nope", env.server.URL}
		term.secrets = []string{"bmb_has space", loginTestKey}
		if status := env.run(t, "login"); status != 0 {
			t.Fatalf("exit status = %d, stderr %q", status, env.stderr)
		}
		if term.lineReads != 2 || term.secReads != 2 {
			t.Fatalf("reads: lines %d secrets %d, want 2 and 2", term.lineReads, term.secReads)
		}
		for _, want := range []string{"scheme must be http or https", "api key contains whitespace; paste it again"} {
			if !strings.Contains(env.stderr.String(), want) {
				t.Errorf("stderr %q lacks %q", env.stderr, want)
			}
		}
		loginTestNoKeyLeak(t, env)
	})

	t.Run("gives up after three bad urls", func(t *testing.T) {
		term := &loginFakeTerminal{lines: []string{"x", "y", "z"}}
		env := loginTestEnv(t, nil, term, nil)
		if status := env.run(t, "login"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if term.secReads != 0 {
			t.Fatal("asked for the key after the url failed")
		}
	})

	t.Run("api-url flag skips the url question", func(t *testing.T) {
		term := &loginFakeTerminal{secrets: []string{loginTestKey}}
		env := loginTestEnv(t, nil, term, nil)
		if status := env.run(t, "--api-url", env.server.URL, "login"); status != 0 {
			t.Fatalf("exit status = %d, stderr %q", status, env.stderr)
		}
		if term.lineReads != 0 {
			t.Fatal("asked for the url although --api-url was given")
		}
		if got := loginTestSaved(t, env).APIURL; got != env.server.URL {
			t.Fatalf("saved url %q", got)
		}
	})

	t.Run("refused key is explained and not saved", func(t *testing.T) {
		term := &loginFakeTerminal{secrets: []string{"bmb_wrong"}}
		env := loginTestEnv(t, nil, term, nil)
		term.lines = []string{env.server.URL}
		if status := env.run(t, "login"); status == 0 {
			t.Fatal("login with a refused key succeeded")
		}
		if !strings.Contains(env.stderr.String(), "refused this API key") {
			t.Fatalf("stderr %q lacks the refused-key advice", env.stderr)
		}
		if loginTestSaved(t, env).APIKey != "" {
			t.Fatal("refused key was saved")
		}
	})

	t.Run("unreachable server is explained", func(t *testing.T) {
		deadURL := fmt.Sprintf("http://127.0.0.1:%d", testport.Reserve(t, 1)[0])
		term := &loginFakeTerminal{lines: []string{deadURL}, secrets: []string{loginTestKey}}
		env := loginTestEnv(t, nil, term, nil)
		if status := env.run(t, "login"); status == 0 {
			t.Fatal("login to a closed server succeeded")
		}
		for _, want := range []string{"cannot reach " + deadURL, "tailscale status"} {
			if !strings.Contains(env.stderr.String(), want) {
				t.Errorf("stderr %q lacks %q", env.stderr, want)
			}
		}
		if loginTestSaved(t, env).APIKey != "" {
			t.Fatal("key was saved although the server was not reached")
		}
	})

	t.Run("cancel while asking for the key", func(t *testing.T) {
		term := &loginFakeTerminal{}
		env := loginTestEnv(t, nil, term, nil)
		term.lines = []string{env.server.URL}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// The fake blocks on the empty secret list: cancel, as Ctrl-C does.
		term.onBlock = cancel
		if status := env.runContext(ctx, "login"); status == 0 {
			t.Fatal("cancelled login succeeded")
		}
		if loginTestSaved(t, env).APIKey != "" {
			t.Fatal("cancelled login saved a key")
		}
	})

	t.Run("json mode never prompts", func(t *testing.T) {
		term := &loginFakeTerminal{}
		env := loginTestEnv(t, nil, term, nil)
		if status := env.run(t, "--json", "login"); status != 2 {
			t.Fatalf("exit status = %d, want 2", status)
		}
		if term.lineReads+term.secReads != 0 {
			t.Fatal("json mode prompted")
		}
	})
}
