package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// maxAPIKeyBytes bounds the key read from stdin. Real keys are far shorter;
// the bound keeps a mistaken pipe from exhausting memory.
const maxAPIKeyBytes = 8 << 10

// loginEvent is the JSON object printed by login. It never contains the key.
type loginEvent struct {
	Event  string     `json:"event"`
	APIURL string     `json:"apiUrl"`
	User   api.MeUser `json:"user"`
}

// newLoginCommand builds `bbraft login`. In a terminal it asks for the API
// URL and the key (not echoed); --key-stdin reads the key from a pipe for
// scripts and agents. Either way the key is checked against the server before
// it is saved.
func newLoginCommand(a *App) *cobra.Command {
	var keyStdin bool
	cmd := &cobra.Command{
		Use:   "login",
		Short: "Sign in with the API URL and key your admin gave you",
		Long: `Sign in with the API URL and API key (bmb_...) your admin gave you.

In a terminal, bbraft login asks for both; the key is not shown as you type
or paste it. In scripts, pass the URL with --api-url (or BBRAFT_API_URL) and
the key on standard input with --key-stdin. The key is checked against the
server and saved in the user config directory (~/.config/bbraft/config.json
on Linux) with mode 0600.`,
		Example: `  bbraft login
  bbraft login --api-url https://bbraft.example.ts.net
  bbraft login --api-url https://bbraft.example.ts.net --key-stdin <api-key`,
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			var cfg Config
			if keyStdin {
				key, err := readAPIKey(ctx, a.opts.Stdin)
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return err
					}
					return &UsageError{Err: err}
				}
				if cfg, err = a.resolveConfig(ctx); err != nil {
					return err
				}
				cfg.APIKey = key
			} else {
				if a.opts.Terminal == nil || a.out.ExplicitJSON {
					return &UsageError{Err: errors.New("login asks for the key in a terminal; elsewhere pass it on standard input with --key-stdin")}
				}
				var err error
				if cfg, err = a.promptLogin(ctx); err != nil {
					return err
				}
			}
			return a.login(ctx, cfg)
		}),
	}
	cmd.Flags().BoolVar(&keyStdin, "key-stdin", false, "read the API key from standard input")
	return cmd
}

// loginAttempts bounds how often an invalid URL or key is asked again.
const loginAttempts = 3

// promptLogin asks for the API URL (the current one is the default) and the
// key. Prompts go to stderr; the key is never echoed or printed.
func (a *App) promptLogin(ctx context.Context) (Config, error) {
	dir, err := a.configDir()
	if err != nil {
		return Config{}, err
	}
	cfg, err := LoadConfig(ctx, dir, a.opts.Getenv)
	if err != nil {
		return Config{}, err
	}
	a.promptf("Sign in to bamboo-raft with the API URL and API key (bmb_...) your admin gave you.\n")
	if a.flags.apiURL != "" {
		cfg.APIURL = a.flags.apiURL
		if err := ValidateAPIURL(cfg.APIURL); err != nil {
			return Config{}, err
		}
		a.promptf("API URL: %s\n", cfg.APIURL)
	} else {
		for attempt := 1; ; attempt++ {
			a.promptf("API URL [%s]: ", cfg.APIURL)
			line, err := a.opts.Terminal.ReadLine(ctx)
			if err != nil {
				return Config{}, promptReadError(ctx, "api url")
			}
			value := cmp.Or(strings.TrimSpace(line), cfg.APIURL)
			err = ValidateAPIURL(value)
			if err == nil {
				cfg.APIURL = strings.TrimRight(value, "/")
				break
			}
			if attempt == loginAttempts {
				return Config{}, &UsageError{Err: err}
			}
			a.promptf("%v; for example https://bbraft.example.ts.net\n", err)
		}
	}
	for attempt := 1; ; attempt++ {
		a.promptf("API key (not shown): ")
		line, err := a.opts.Terminal.ReadSecret(ctx)
		a.promptf("\n")
		if err != nil {
			return Config{}, promptReadError(ctx, "api key")
		}
		key, err := checkAPIKey(line)
		if err == nil {
			cfg.APIKey = key
			return cfg, nil
		}
		if attempt == loginAttempts {
			return Config{}, &UsageError{Err: err}
		}
		a.promptf("%v; paste it again\n", err)
	}
}

// promptf writes one prompt or note to stderr. A failed write surfaces at
// the next read, so it is not reported here.
func (a *App) promptf(format string, args ...any) {
	_, _ = fmt.Fprintf(a.opts.Stderr, format, args...)
}

// promptReadError keeps cancellation (Ctrl-C) and hides the read failure.
func promptReadError(ctx context.Context, what string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return &UsageError{Err: fmt.Errorf("read %s failed", what)}
}

// login checks cfg's key against the server, saves cfg and reports who is
// signed in, with the commands to try next.
func (a *App) login(ctx context.Context, cfg Config) error {
	client, err := NewClient(cfg.APIURL, cfg.APIKey, a.opts.HTTPClient)
	if err != nil {
		return err
	}
	me, err := client.Me(ctx)
	if err != nil {
		return loginError(ctx, cfg.APIURL, err)
	}
	dir, err := a.configDir()
	if err != nil {
		return err
	}
	if err := SaveConfig(ctx, dir, cfg); err != nil {
		return err
	}
	if a.out.JSON {
		return a.out.JSONLine(loginEvent{Event: "logged_in", APIURL: cfg.APIURL, User: me.User})
	}
	name := cmp.Or(me.User.Login, me.User.DisplayName, me.User.ID)
	return a.out.Humanf(`logged in as %s (%s)

Next:
  bbraft new --name first    create a sandbox and wait until it is ready
  bbraft list                your sandboxes
  bbraft ssh ID              open a shell in one (needs ssh installed)
  bbraft stop ID             stop it; its disk is kept, bbraft resume ID boots it
  bbraft delete ID           delete it
  bbraft --help              every command`, name, cfg.APIURL)
}

// loginError turns the two common first-login failures into advice: a
// server that cannot be reached, and a key it refuses. The URL is safe to
// print: ValidateAPIURL refuses credentials, queries and fragments.
func loginError(ctx context.Context, apiURL string, err error) error {
	if ctx.Err() != nil {
		return err
	}
	if _, ok := errors.AsType[*requestError](err); ok && !errors.Is(err, context.DeadlineExceeded) {
		return &CLIError{Code: "unreachable", Message: "cannot reach " + apiURL +
			": check the URL, that this machine is on the tailnet (tailscale status), " +
			"and for a .ts.net name the DNS notes under \"Tailnet names\" in the CLI docs"}
	}
	if apiErr, ok := errors.AsType[*APIError](err); ok && apiErr.Status == http.StatusUnauthorized {
		return &CLIError{Code: "unauthorized", Message: "the server at " + apiURL +
			" refused this API key: check it with your admin (keys start with bmb_ unless the install changed the prefix)"}
	}
	return err
}

// readAPIKey reads one key from r. Surrounding whitespace from a here-string
// or echo is trimmed; whitespace inside the key is refused because it is
// never part of a valid token. readWithContext closes and joins a closable
// reader when the context ends, so Ctrl-C does not wait on a blocked stdin.
func readAPIKey(ctx context.Context, r io.Reader) (string, error) {
	var raw []byte
	err := readWithContext(ctx, r, func(reader io.Reader) error {
		var readErr error
		raw, readErr = io.ReadAll(io.LimitReader(reader, maxAPIKeyBytes+1))
		return readErr
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errors.New("read api key failed")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if len(raw) > maxAPIKeyBytes {
		return "", fmt.Errorf("api key is longer than %d bytes", maxAPIKeyBytes)
	}
	key, err := checkAPIKey(string(raw))
	if err != nil {
		return "", fmt.Errorf("%w on standard input", err)
	}
	return key, nil
}

// checkAPIKey trims surrounding whitespace from a pasted or piped key and
// refuses an empty key or one with whitespace inside, which is never part
// of a valid token. Messages never repeat the key.
func checkAPIKey(raw string) (string, error) {
	if len(raw) > maxAPIKeyBytes {
		return "", fmt.Errorf("api key is longer than %d bytes", maxAPIKeyBytes)
	}
	key := strings.TrimSpace(raw)
	if key == "" {
		return "", errors.New("api key is empty")
	}
	if strings.ContainsAny(key, " \t\r\n") {
		return "", errors.New("api key contains whitespace")
	}
	return key, nil
}
