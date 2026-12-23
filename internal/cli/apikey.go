package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// newAPIKeyCommand builds `bbraft api-key create|list|usage|rotate|revoke`.
// The group is not runnable on its own. The secret of a key is printed by
// create and rotate, once, on stdout; nothing else prints or logs it.
func newAPIKeyCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "api-key",
		Short: "Create and manage scoped API keys",
		Long: "Create API keys that hold only some actions, reach only some sandboxes\n" +
			"and expire. create and rotate print the secret exactly once.",
		Example: "  bbraft api-key create ci-runner --preset ci --ttl 90d --sandbox bx_abcd2345\n" +
			"  bbraft api-key list",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("api-key needs a subcommand: create, list, usage, rotate or revoke")}
		},
	}
	cmd.AddCommand(
		newAPIKeyCreateCommand(a),
		newAPIKeyListCommand(a),
		newAPIKeyUsageCommand(a),
		newAPIKeyRotateCommand(a),
		newAPIKeyRevokeCommand(a),
	)
	return cmd
}

// newAPIKeyCreateCommand builds `bbraft api-key create NAME`.
func newAPIKeyCreateCommand(a *App) *cobra.Command {
	var (
		ttl, preset  string
		actions      []string
		sandboxes    []string
		environments []string
	)
	cmd := &cobra.Command{
		Use:   "create NAME (--preset PRESET | --actions A,B)",
		Short: "Create a scoped API key and print its secret",
		Long: "Create a key with the given actions (a preset, or a list) and expiry, and\n" +
			"print its secret. The secret is shown once and cannot be read back.\n\n" +
			"--preset or --actions is required, also with --sandbox or --environment:\n" +
			"those say where the key works, not what it can do. Use one of the two.\n" +
			"Without --sandbox and --environment the key works on every sandbox and\n" +
			"environment of the account. The key cannot hold more than the key that\n" +
			"makes it. --ttl is a number of seconds, or a number with d, h, m or s,\n" +
			"up to 365d, or never; the default is 30d.",
		Example: "  bbraft api-key create ci-runner --preset ci --ttl 90d --sandbox bx_abcd2345\n" +
			"  bbraft api-key create readonly --preset read-only\n" +
			"  bbraft api-key create custom --ttl 24h --actions sandbox.read,exec,file.read",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			switch {
			case preset != "" && len(actions) > 0:
				return &UsageError{Err: errors.New("api-key create: use --preset or --actions, not both")}
			case preset == "" && len(actions) == 0:
				return &UsageError{Err: errors.New("api-key create: --preset or --actions is required, also with --sandbox or --environment")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.CreateAPIKey(ctx, APIKeyCreateRequest{
				Name: args[0], TTL: ttl, Preset: preset, Actions: actions,
				SandboxIDs: sandboxes, EnvironmentIDs: environments,
			})
			if err != nil {
				return err
			}
			if !a.out.JSON && len(sandboxes) == 0 && len(environments) == 0 {
				if _, err := fmt.Fprintln(a.out.Stderr, "note: without --sandbox and --environment the key works on every sandbox and environment of the account"); err != nil {
					return fmt.Errorf("write output: %w", err)
				}
			}
			return a.printAPIKeySecret("created", response)
		}),
	}
	cmd.Flags().StringVar(&ttl, "ttl", "", "lifetime: 90d, 24h, seconds, or never (default 30d, at most 365d)")
	cmd.Flags().StringVar(&preset, "preset", "", "actions by preset: "+strings.Join(api.APIKeyPresetNames(), ", "))
	cmd.Flags().StringSliceVar(&actions, "actions", nil, "actions, comma separated, such as sandbox.read,exec")
	cmd.Flags().StringArrayVar(&sandboxes, "sandbox", nil, "limit the key to this sandbox id (repeatable)")
	cmd.Flags().StringArrayVar(&environments, "environment", nil, "limit the key to this environment id (repeatable)")
	_ = cmd.RegisterFlagCompletionFunc("preset", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
		return api.APIKeyPresetNames(), cobra.ShellCompDirectiveNoFileComp
	})
	_ = cmd.RegisterFlagCompletionFunc("actions", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
		names := make([]string, 0, len(authz.Actions()))
		for _, action := range authz.Actions() {
			names = append(names, string(action))
		}
		return names, cobra.ShellCompDirectiveNoFileComp | cobra.ShellCompDirectiveNoSpace
	})
	return cmd
}

// newAPIKeyListCommand builds `bbraft api-key list`.
func newAPIKeyListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List API keys",
		Long: "List the account's API keys with their scope, expiry, last use and\n" +
			"request total of the last 30 days. Secrets are never listed. A key\n" +
			"limited to some sandboxes or environments sees an empty list.",
		Example: "  bbraft api-key list",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.ListAPIKeys(ctx)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.printAPIKeyRows(response.APIKeys)
		}),
	}
}

// newAPIKeyUsageCommand builds `bbraft api-key usage ID`.
func newAPIKeyUsageCommand(a *App) *cobra.Command {
	var verbose bool
	cmd := &cobra.Command{
		Use:   "usage ID",
		Short: "Show the requests and the sandboxes of one key",
		Long: "Show the key's request total of the last 30 days (UTC) and how many\n" +
			"sandboxes it created that still exist. --verbose adds the split and\n" +
			"the list of what it created. It works for a revoked key too.",
		Example:           "  bbraft api-key usage sak_0123456789abcdefghjkmnpqrs --verbose",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeAPIKeyIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.APIKeyUsage(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.printAPIKeyUsage(response, verbose)
		}),
	}
	cmd.Flags().BoolVar(&verbose, "verbose", false, "show the split by kind and what the key created")
	return cmd
}

// newAPIKeyRotateCommand builds `bbraft api-key rotate ID`.
func newAPIKeyRotateCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "rotate ID",
		Short: "Replace a key's secret and print the new one",
		Long: "Replace a key's secret and print the new one. The old secret stops\n" +
			"working at once; the id, scope and expiry stay. The new secret is shown\n" +
			"exactly once. An expired key cannot be rotated: create a new one. A key of\n" +
			"the keys file cannot be rotated either: replace it in the file, or revoke it.",
		Example:           "  bbraft api-key rotate sak_0123456789abcdefghjkmnpqrs",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeAPIKeyIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.RotateAPIKey(ctx, args[0])
			if err != nil {
				return err
			}
			return a.printAPIKeySecret("rotated", response)
		}),
	}
}

// newAPIKeyRevokeCommand builds `bbraft api-key revoke ID`.
func newAPIKeyRevokeCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "revoke ID",
		Short: "Revoke a key",
		Long: "Revoke a key: its next request is refused and its open command streams\n" +
			"end within seconds. The sandboxes it created stay. Revoking a revoked\n" +
			"key succeeds.",
		Example:           "  bbraft api-key revoke sak_0123456789abcdefghjkmnpqrs",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeAPIKeyIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.RevokeAPIKey(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("revoked %s", escapeControl(args[0], false))
		}),
	}
}

// completeAPIKeyIDs completes the first positional argument of a command that
// takes a key id, from the account's list. A failure completes nothing.
func (a *App) completeAPIKeyIDs(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
	if len(args) != 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	ctx := cmd.Context()
	client, err := a.apiClient(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	response, err := client.ListAPIKeys(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	out := make([]string, 0, len(response.APIKeys))
	for _, key := range response.APIKeys {
		out = append(out, escapeControl(key.ID, false)+"\t"+escapeControl(key.Name, false))
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

// printAPIKeySecret writes the answer of create or rotate, the one time the
// secret is shown. In JSON mode the whole answer is one line.
func (a *App) printAPIKeySecret(verb string, response api.APIKeySecretResponse) error {
	if a.out.JSON {
		return a.out.JSONLine(response)
	}
	return a.out.Humanf("%s %s\nsecret: %s\nStore the secret now: it is not shown again.",
		verb, escapeControl(response.APIKey.ID, false), response.Secret)
}

// apiKeyScopeText is the short human form of a key's actions and limits.
func apiKeyScopeText(scope api.APIKeyScopeWire) string {
	text := fmt.Sprintf("%d actions", len(scope.Actions))
	if len(scope.Actions) == 1 && scope.Actions[0] == string(authz.All) {
		text = "all actions"
	}
	if scope.Restriction == "limited" {
		text += ", limited"
	}
	return text
}

// apiKeyExpiryText is the expiry of a key for a table: never, a date, and a
// word when it passed or is near.
func apiKeyExpiryText(key api.APIKey) string {
	if key.ExpiresAt == nil {
		return "never"
	}
	text := key.ExpiresAt.UTC().Format(time.DateOnly)
	switch {
	case key.Expired:
		text += " (expired)"
	case key.ExpiringSoon:
		text += " (soon)"
	}
	return text
}

// printAPIKeyRows writes the human key table.
func (a *App) printAPIKeyRows(keys []api.APIKey) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "ID\tNAME\tSCOPE\tEXPIRES\tREQUESTS(30D)\tRESOURCES"); err != nil {
		return err
	}
	for _, key := range keys {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%d\t%d\n",
			escapeControl(key.ID, false), escapeControl(key.Name, false),
			apiKeyScopeText(key.Scope), apiKeyExpiryText(key),
			key.Usage.Requests, key.Resources.Total); err != nil {
			return err
		}
	}
	return table.Flush()
}

// printAPIKeyUsage writes the human usage of one key.
func (a *App) printAPIKeyUsage(response api.APIKeyUsageResponse, verbose bool) error {
	if err := a.out.Humanf("%s  %s\nrequests (last %d days): %d\ncreated and still existing: %d",
		escapeControl(response.ID, false), escapeControl(response.Name, false),
		response.Usage.WindowDays, response.Usage.Requests, response.Resources.Total); err != nil {
		return err
	}
	if !verbose {
		return nil
	}
	if err := a.out.Humanf("sandboxes: %d\nagents: %d", response.Resources.Sandboxes, response.Resources.Agents); err != nil {
		return err
	}
	for _, resource := range response.CreatedResources {
		if err := a.out.Humanf("%s %s  %s  %s", escapeControl(resource.Kind, false), escapeControl(resource.ID, false),
			escapeControl(resource.State, false), escapeControl(resource.Name, false)); err != nil {
			return err
		}
	}
	return nil
}
