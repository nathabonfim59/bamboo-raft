package cli

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// aiValueMaxBytes bounds what is read for a key: the longest value in
// characters, at most four bytes each, and a line ending.
const aiValueMaxBytes = 4*credprofiles.MaxValueLen + 2

// aiArgvRefusal is the message of a secret value found on the command line. It
// never holds the value.
const aiArgvRefusal = "a secret value is never taken from the command line, where the process list and the shell history would show it: " +
	"pipe it on standard input, use --value-file PATH (- is standard input), or run the command in a terminal to be asked"

// newAICommand builds `bbraft ai ...`: the credential profiles that sandboxes
// get their AI keys from, and the AI credentials proxy (switch, usage, block).
func newAICommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ai",
		Short: "Manage AI credential profiles: API keys, accounts and custom APIs",
		Long: "A credential profile is a named set of AI API keys and custom APIs that\n" +
			"sandboxes can get. PROFILE is an id or a name; the commands that take\n" +
			"--profile use your default profile without it. A credential is one of the\n" +
			"ids the API lists, such as anthropic-api-key or openai-api-key.\n\n" +
			"Values are never printed and never taken from the command line: they are\n" +
			"read from standard input, from --value-file, or from a prompt that does not\n" +
			"echo them when you run the command in a terminal.",
		Example: "  bbraft ai profiles\n" +
			"  bbraft ai profile new work --copy-from default\n" +
			"  echo \"$ANTHROPIC_API_KEY\" | bbraft ai profile set-key work anthropic-api-key\n" +
			"  bbraft ai accounts anthropic-api-key --profile work\n" +
			"  bbraft ai proxy on\n" +
			"  bbraft ai usage --days 7",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("ai needs a subcommand: profiles, profile, accounts, switch, add-account, forget-account, proxy, usage, block or unblock")}
		},
	}
	cmd.AddCommand(
		newAIProfilesCommand(a),
		newAIProfileCommand(a),
		newAIAccountsCommand(a),
		newAISwitchCommand(a),
		newAIAddAccountCommand(a),
		newAIForgetAccountCommand(a),
		newAIProxyCommand(a),
		newAIUsageCommand(a),
		newAIBlockCommand(a, true),
		newAIBlockCommand(a, false),
	)
	return cmd
}

// --- reading a value ---

// aiValueFlags are the options that say where a secret value comes from. There
// is no flag that takes the value itself; a positional value is refused with a
// message that says what to do.
type aiValueFlags struct {
	file string
}

// bind adds the value options to cmd.
func (f *aiValueFlags) bind(cmd *cobra.Command) {
	cmd.Flags().StringVar(&f.file, "value-file", "", "file holding the value (- for standard input); without it standard input is read, or a terminal is asked")
}

// path validates the options and the optional positional value at index and
// returns the file to read, "" for the default (a prompt on a terminal, else
// standard input). A value on the command line is refused whatever it holds.
func (f *aiValueFlags) path(args []string, index int) (string, error) {
	path := f.file
	if len(args) > index {
		if args[index] != stdinName {
			return "", &UsageError{Err: errors.New(aiArgvRefusal)}
		}
		if path != "" && path != stdinName {
			return "", &UsageError{Err: errors.New("say where the value comes from once: either - or --value-file")}
		}
		path = stdinName
	}
	return path, nil
}

// aiValue reads one key or custom API value: from path (- is standard input),
// else from a prompt without echo on a terminal, else from standard input. One
// trailing line ending is not part of the value, and the value must be one the
// server accepts. No error holds any part of it.
func (r *secretReader) aiValue(ctx context.Context, label, path string) (string, error) {
	var value string
	switch {
	case path != "":
		data, err := r.readFile(ctx, "--value-file", path, aiValueMaxBytes)
		if err != nil {
			return "", err
		}
		value = string(data)
	case r.a.opts.Terminal != nil:
		line, err := r.prompt(ctx, label, "--value-file", aiValueMaxBytes)
		if err != nil {
			return "", err
		}
		value = line
	default:
		data, err := r.readFile(ctx, "standard input", stdinName, aiValueMaxBytes)
		if err != nil {
			return "", err
		}
		value = string(data)
	}
	value = strings.TrimRight(value, "\r\n")
	if err := credprofiles.ValidateValue(value); err != nil {
		return "", &UsageError{Err: fmt.Errorf("the %s is not acceptable: %w", label, err)}
	}
	return value, nil
}

// --- printing ---

// aiJoin lists names for a table cell.
func aiJoin(items []string) string {
	if len(items) == 0 {
		return "-"
	}
	return strings.Join(items, ", ")
}

// printAIProfiles prints the profiles as a table, or the API's answer.
func (a *App) printAIProfiles(list api.CredentialProfileListResponse) error {
	if a.out.JSON {
		return a.out.JSONLine(list)
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "NAME\tDEFAULT\tKEYS\tCUSTOM APIS\tID"); err != nil {
		return err
	}
	for _, p := range list.Profiles {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n",
			p.Name, map[bool]string{true: "*", false: ""}[p.IsDefault], aiJoin(p.Connected), aiJoin(p.CustomAPIs), p.ID); err != nil {
			return err
		}
	}
	return table.Flush()
}

// printAIProfile reports one changed profile: the API's answer, or one line.
func (a *App) printAIProfile(resp api.CredentialProfileResponse, format string, args ...any) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	return a.out.Humanf(format, args...)
}

// printAIAccounts prints the accounts of one credential as a table, or the
// API's answer.
func (a *App) printAIAccounts(resp api.CredentialAccountsResponse) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "#\tKEY\tACTIVE\tADDED\tID"); err != nil {
		return err
	}
	for i, acc := range resp.Accounts {
		added := ""
		if !acc.AddedAt.IsZero() {
			added = acc.AddedAt.UTC().Format(time.DateTime)
		}
		if _, err := fmt.Fprintf(table, "%d\t%s\t%s\t%s\t%s\n",
			i+1, acc.Label, map[bool]string{true: "*", false: ""}[acc.Active], added, acc.ID); err != nil {
			return err
		}
	}
	return table.Flush()
}

// aiProfileLabel names the profile a message is about.
func aiProfileLabel(named string) string {
	if named == "" {
		return "the default profile"
	}
	return named
}

// --- commands ---

func newAIProfilesCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "profiles",
		Short: "List your credential profiles",
		Long: "List the credential profiles you can use: the credentials each holds (never\n" +
			"their values), its custom APIs and which one is your default.",
		Example: "  bbraft ai profiles",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			list, err := aiListProfiles(ctx, client)
			if err != nil {
				return aiFail(err, "", "")
			}
			return a.printAIProfiles(list)
		}),
	}
}

func newAIProfileCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "profile",
		Short: "Create, change and delete a credential profile and what it holds",
		Args:  cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("ai profile needs a subcommand: new, default, rename, rm, set-key, rm-key, set-api or rm-api")}
		},
	}
	cmd.AddCommand(
		newAIProfileNewCommand(a),
		newAIProfileDefaultCommand(a),
		newAIProfileRenameCommand(a),
		newAIProfileRmCommand(a),
		newAIProfileSetKeyCommand(a),
		newAIProfileRmKeyCommand(a),
		newAIProfileSetAPICommand(a),
		newAIProfileRmAPICommand(a),
	)
	return cmd
}

func newAIProfileNewCommand(a *App) *cobra.Command {
	var copyFrom, org string
	cmd := &cobra.Command{
		Use:   "new NAME",
		Short: "Create a credential profile",
		Long: "Create a profile. A name is 1 to 64 letters, digits, dots, underscores or\n" +
			"hyphens and unique among yours. --copy-from starts it with a copy of another\n" +
			"profile's API keys and custom APIs.",
		Example: "  bbraft ai profile new work\n  bbraft ai profile new work --copy-from default",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := credprofiles.ValidateProfileName(args[0]); err != nil {
				return &UsageError{Err: fmt.Errorf("NAME: %w", err)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodPost, aiProfilePath(""),
				aiCreateRequest{Name: args[0], Org: org, CopyFrom: copyFrom})
			if err != nil {
				return aiFail(err, copyFrom, "")
			}
			return a.printAIProfile(resp, "created credential profile %s (%s)", resp.Profile.Name, resp.Profile.ID)
		}),
	}
	cmd.Flags().StringVar(&copyFrom, "copy-from", "", "profile (id or name) whose keys and custom APIs the new one starts with")
	cmd.Flags().StringVar(&org, "org", "", "organization that owns the profile")
	_ = cmd.RegisterFlagCompletionFunc("copy-from", a.completeAIProfileFlag)
	return cmd
}

func newAIProfileDefaultCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "default PROFILE",
		Short: "Make a profile your default",
		Long: "Make the profile the one sandboxes get when nothing names another. Sandboxes\n" +
			"pick it up at their next start.",
		Example:           "  bbraft ai profile default work",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.aiArgCompletion(0, -1, -1, nil),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodPut, aiProfilePath(args[0]), aiUpdateRequest{IsDefault: new(true)})
			if err != nil {
				return aiFail(err, args[0], "")
			}
			return a.printAIProfile(resp, "%s is now your default credential profile", resp.Profile.Name)
		}),
	}
}

func newAIProfileRenameCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:               "rename PROFILE NEWNAME",
		Short:             "Rename a profile",
		Example:           "  bbraft ai profile rename work team",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.aiArgCompletion(0, -1, -1, nil),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := credprofiles.ValidateProfileName(args[1]); err != nil {
				return &UsageError{Err: fmt.Errorf("NEWNAME: %w", err)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodPut, aiProfilePath(args[0]), aiUpdateRequest{Name: new(args[1])})
			if err != nil {
				return aiFail(err, args[0], "")
			}
			return a.printAIProfile(resp, "renamed %s to %s", args[0], resp.Profile.Name)
		}),
	}
}

func newAIProfileRmCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "rm PROFILE",
		Short: "Delete a profile",
		Long: "Delete a profile with its keys and custom APIs. Not your default profile, and\n" +
			"not one an environment names.",
		Example:           "  bbraft ai profile rm work",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.aiArgCompletion(0, -1, -1, nil),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var out api.CredentialProfileDeletedResponse
			if err := agentCall(ctx, client, http.MethodDelete, aiProfilePath(args[0]), nil, nil, &out, api.TypeCredentialProfileDeleted); err != nil {
				return aiFail(err, args[0], "")
			}
			if a.out.JSON {
				return a.out.JSONLine(out)
			}
			return a.out.Humanf("deleted credential profile %s", args[0])
		}),
	}
}

func newAIProfileSetKeyCommand(a *App) *cobra.Command {
	var value aiValueFlags
	var keepCurrent bool
	cmd := &cobra.Command{
		Use:   "set-key PROFILE CREDENTIAL [-]",
		Short: "Set an API key; the value is read from stdin, a file or a prompt",
		Long: "Set the API key of a credential, for example anthropic-api-key. The key it\n" +
			"replaces is forgotten, or with --keep-current kept as another account that\n" +
			"you can switch back to. The key is read from standard input, from\n" +
			"--value-file PATH or, in a terminal, from a prompt that does not echo it.\n" +
			"Sign-ins and cloud credentials are not API keys: the server refuses them.",
		Example: "  echo \"$ANTHROPIC_API_KEY\" | bbraft ai profile set-key work anthropic-api-key\n" +
			"  bbraft ai profile set-key work openai-api-key --value-file key.txt --keep-current",
		Args:              cobra.RangeArgs(2, 3),
		ValidArgsFunction: a.aiArgCompletion(0, 1, -1, aiKeyIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[1]); err != nil {
				return err
			}
			path, err := value.path(args, 2)
			if err != nil {
				return err
			}
			secret, err := a.newSecretReader().aiValue(ctx, "key", path)
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodPut, aiProfilePath(args[0], "keys", args[1]),
				aiKeyRequest{Value: secret, KeepCurrent: keepCurrent})
			if err != nil {
				return aiFail(err, args[0], args[1])
			}
			note := ""
			if keepCurrent {
				note = " (the previous key stays as another account)"
			}
			return a.printAIProfile(resp, "set %s on %s%s", args[1], resp.Profile.Name, note)
		}),
	}
	value.bind(cmd)
	cmd.Flags().BoolVar(&keepCurrent, "keep-current", false, "keep the key this one replaces as another account")
	return cmd
}

func newAIProfileRmKeyCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "rm-key PROFILE CREDENTIAL",
		Short: "Remove a credential's key and every account of it",
		Long: "Remove an API key from the profile, with the accounts kept for it. A sign-in\n" +
			"id is accepted and removes nothing: the server never held it.",
		Example:           "  bbraft ai profile rm-key work anthropic-api-key",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.aiArgCompletion(0, 1, -1, aiCredentialIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[1]); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodDelete, aiProfilePath(args[0], "keys", args[1]), nil)
			if err != nil {
				return aiFail(err, args[0], args[1])
			}
			return a.printAIProfile(resp, "removed %s from %s", args[1], resp.Profile.Name)
		}),
	}
}

func newAIProfileSetAPICommand(a *App) *cobra.Command {
	var value aiValueFlags
	var baseURL string
	cmd := &cobra.Command{
		Use:   "set-api PROFILE NAME --base-url URL [-]",
		Short: "Set a custom API; the secret is read from stdin, a file or a prompt",
		Long: "Set a custom API: a secret and the base URL of the API it belongs to. A\n" +
			"sandbox gets NAME with the secret and NAME_BASE_URL with the URL. NAME is\n" +
			"upper-case letters, digits and underscores. The URL is public https on the\n" +
			"default port with a DNS name. The secret is read like a key.",
		Example:           "  echo \"$STRIPE_KEY\" | bbraft ai profile set-api work STRIPE_KEY --base-url https://api.stripe.com/v1",
		Args:              cobra.RangeArgs(2, 3),
		ValidArgsFunction: a.aiArgCompletion(0, -1, -1, nil),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := credprofiles.ValidateCustomAPIName(args[1]); err != nil {
				return &UsageError{Err: fmt.Errorf("NAME: %w", err)}
			}
			if baseURL == "" {
				return &UsageError{Err: errors.New("--base-url is required")}
			}
			path, err := value.path(args, 2)
			if err != nil {
				return err
			}
			secret, err := a.newSecretReader().aiValue(ctx, "secret", path)
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodPut, aiProfilePath(args[0], "custom-apis", args[1]),
				aiCustomAPIRequest{Value: secret, BaseURL: baseURL})
			if err != nil {
				return aiFail(err, args[0], "")
			}
			return a.printAIProfile(resp, "set custom API %s on %s", args[1], resp.Profile.Name)
		}),
	}
	value.bind(cmd)
	cmd.Flags().StringVar(&baseURL, "base-url", "", "public https base URL of the API (required)")
	return cmd
}

func newAIProfileRmAPICommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:               "rm-api PROFILE NAME",
		Short:             "Remove a custom API",
		Example:           "  bbraft ai profile rm-api work STRIPE_KEY",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.aiArgCompletion(0, -1, -1, nil),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := credprofiles.ValidateCustomAPIName(args[1]); err != nil {
				return &UsageError{Err: fmt.Errorf("NAME: %w", err)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := aiProfileCall(ctx, client, http.MethodDelete, aiProfilePath(args[0], "custom-apis", args[1]), nil)
			if err != nil {
				return aiFail(err, args[0], "")
			}
			return a.printAIProfile(resp, "removed custom API %s from %s", args[1], resp.Profile.Name)
		}),
	}
}

func newAIAccountsCommand(a *App) *cobra.Command {
	var profile string
	cmd := &cobra.Command{
		Use:   "accounts CREDENTIAL",
		Short: "List the accounts of one credential",
		Long: "List the accounts of a credential: the keys added to it, numbered, with the\n" +
			"last characters of each and the one every sandbox on the profile uses marked.",
		Example:           "  bbraft ai accounts anthropic-api-key\n  bbraft ai accounts openai-api-key --profile work",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.aiArgCompletion(-1, 0, -1, aiCredentialIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[0]); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			ref, err := aiProfileRef(ctx, client, profile)
			if err != nil {
				return aiFail(err, profile, args[0])
			}
			resp, err := aiAccountsCall(ctx, client, http.MethodGet, aiProfilePath(ref, "accounts", args[0]), nil)
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			return a.printAIAccounts(resp)
		}),
	}
	aiProfileFlag(a, cmd, &profile)
	return cmd
}

// aiProfileFlag adds --profile to cmd, with completion.
func aiProfileFlag(a *App, cmd *cobra.Command, into *string) {
	cmd.Flags().StringVar(into, "profile", "", "credential profile (id or name); default: your default profile")
	_ = cmd.RegisterFlagCompletionFunc("profile", a.completeAIProfileFlag)
}

func newAISwitchCommand(a *App) *cobra.Command {
	var profile string
	cmd := &cobra.Command{
		Use:   "switch CREDENTIAL ACCOUNT",
		Short: "Make another account the one in use",
		Long: "Make an account of the credential the active one: every sandbox on the\n" +
			"profile uses it at once. ACCOUNT is its number in \"ai accounts\", its id or\n" +
			"the last characters of its key.",
		Example:           "  bbraft ai switch anthropic-api-key 2\n  bbraft ai switch openai-api-key wxyz --profile work",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.aiArgCompletion(-1, 0, 1, aiCredentialIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[0]); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			ref, err := aiProfileRef(ctx, client, profile)
			if err != nil {
				return aiFail(err, profile, args[0])
			}
			listed, err := aiAccountsCall(ctx, client, http.MethodGet, aiProfilePath(ref, "accounts", args[0]), nil)
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			acc, number, err := aiResolveAccount(listed.Accounts, args[1])
			if err != nil {
				return err
			}
			resp, err := aiAccountsCall(ctx, client, http.MethodPut, aiProfilePath(ref, "accounts", args[0], acc.ID, "active"), nil)
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("%s on %s now uses account %d (%s)", args[0], aiProfileLabel(profile), number, acc.Label)
		}),
	}
	aiProfileFlag(a, cmd, &profile)
	return cmd
}

func newAIAddAccountCommand(a *App) *cobra.Command {
	var profile string
	var value aiValueFlags
	cmd := &cobra.Command{
		Use:   "add-account CREDENTIAL [-]",
		Short: "Add another API key to a credential, ready to switch to",
		Long: "Add another key to a credential without changing the one in use. Switch to\n" +
			"it with \"ai switch\". The key is read like \"ai profile set-key\" reads it.",
		Example:           "  echo \"$ANTHROPIC_API_KEY_2\" | bbraft ai add-account anthropic-api-key",
		Args:              cobra.RangeArgs(1, 2),
		ValidArgsFunction: a.aiArgCompletion(-1, 0, -1, aiKeyIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[0]); err != nil {
				return err
			}
			path, err := value.path(args, 1)
			if err != nil {
				return err
			}
			secret, err := a.newSecretReader().aiValue(ctx, "key", path)
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			ref, err := aiProfileRef(ctx, client, profile)
			if err != nil {
				return aiFail(err, profile, args[0])
			}
			resp, err := aiAccountsCall(ctx, client, http.MethodPost, aiProfilePath(ref, "accounts", args[0]), aiKeyRequest{Value: secret})
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			hint := ""
			if profile != "" {
				hint = " --profile " + profile
			}
			return a.out.Humanf("added account %d of %s to %s; switch to it with: bbraft ai switch %s %d%s",
				len(resp.Accounts), args[0], aiProfileLabel(profile), args[0], len(resp.Accounts), hint)
		}),
	}
	value.bind(cmd)
	aiProfileFlag(a, cmd, &profile)
	return cmd
}

func newAIForgetAccountCommand(a *App) *cobra.Command {
	var profile string
	cmd := &cobra.Command{
		Use:   "forget-account CREDENTIAL ACCOUNT",
		Short: "Delete one account of a credential",
		Long: "Delete an account. Forgetting the one in use switches to another account, or\n" +
			"removes the credential when it was the last. ACCOUNT is read as in \"ai switch\".",
		Example:           "  bbraft ai forget-account anthropic-api-key 2",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.aiArgCompletion(-1, 0, 1, aiCredentialIDs),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := aiCheckCredential(args[0]); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			ref, err := aiProfileRef(ctx, client, profile)
			if err != nil {
				return aiFail(err, profile, args[0])
			}
			listed, err := aiAccountsCall(ctx, client, http.MethodGet, aiProfilePath(ref, "accounts", args[0]), nil)
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			acc, number, err := aiResolveAccount(listed.Accounts, args[1])
			if err != nil {
				return err
			}
			resp, err := aiAccountsCall(ctx, client, http.MethodDelete, aiProfilePath(ref, "accounts", args[0], acc.ID), nil)
			if err != nil {
				return aiFail(err, ref, args[0])
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("forgot account %d (%s) of %s on %s", number, acc.Label, args[0], aiProfileLabel(profile))
		}),
	}
	aiProfileFlag(a, cmd, &profile)
	return cmd
}

// --- completion ---

// completeAIProfileFlag completes a profile name for a flag.
func (a *App) completeAIProfileFlag(cmd *cobra.Command, _ []string, _ string) ([]string, cobra.ShellCompDirective) {
	return a.aiProfileCompletions(cmd)
}

// aiProfileCompletions offers the names of the caller's profiles; any failure
// offers nothing.
func (a *App) aiProfileCompletions(cmd *cobra.Command) ([]string, cobra.ShellCompDirective) {
	ctx, cancel := completionContext(cmd)
	defer cancel()
	client, err := a.apiClient(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	list, err := aiListProfiles(ctx, client)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	return aiProfileNames(list.Profiles), cobra.ShellCompDirectiveNoFileComp
}

// aiArgCompletion completes the positional arguments of a command: the one at
// index profileAt is a profile name, the one at credentialAt a credential id
// from ids, the one at accountAt an account of that credential (on --profile or
// the default profile). A position of -1 is not used. Later arguments and every
// failure complete nothing, without file fallback.
func (a *App) aiArgCompletion(profileAt, credentialAt, accountAt int, ids func() []string) func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
	return func(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
		switch pos := len(args); {
		case pos == profileAt:
			return a.aiProfileCompletions(cmd)
		case pos == credentialAt && ids != nil:
			return ids(), cobra.ShellCompDirectiveNoFileComp
		case pos == accountAt && credentialAt >= 0 && credentialAt < len(args):
			return a.aiAccountCompletions(cmd, args[credentialAt])
		}
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
}

// aiAccountCompletions offers the numbers of the accounts of one credential.
func (a *App) aiAccountCompletions(cmd *cobra.Command, credential string) ([]string, cobra.ShellCompDirective) {
	ctx, cancel := completionContext(cmd)
	defer cancel()
	client, err := a.apiClient(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	named, _ := cmd.Flags().GetString("profile")
	ref, err := aiProfileRef(ctx, client, named)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	resp, err := aiAccountsCall(ctx, client, http.MethodGet, aiProfilePath(ref, "accounts", credential), nil)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	out := make([]string, 0, len(resp.Accounts))
	for i, acc := range resp.Accounts {
		note := acc.Label
		if acc.Active {
			note += " (in use)"
		}
		out = append(out, fmt.Sprintf("%d\t%s", i+1, note))
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}
