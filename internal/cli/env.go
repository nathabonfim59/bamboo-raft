package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// The answers of the environment routes hold the variables, the secret files and
// the setup scripts in plain text. Nothing in this package prints such an
// answer as it is: [redactEnvironment] keeps names, sizes and the rest, and only
// --reveal, on the commands that show contents, prints what the API sent.

// newEnvCommand builds `bbraft env ...`. The group is not runnable on its own.
func newEnvCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "env",
		Short: "Manage environments: variables, secret files, repositories and flags",
		Long: "An environment is a named set of variables, secret files and repositories\n" +
			"that sandboxes start with, plus flags that say what a sandbox gets. Every\n" +
			"change writes a new version; sandboxes stay on the version they started with\n" +
			"until an upgrade. ENV is a name or an id.\n\n" +
			"Values are never printed unless you ask: list and show print names, paths\n" +
			"and sizes, and --reveal prints the contents. Secret values are read from a\n" +
			"file, standard input or a prompt, never from a flag.",
		Example: "  bbraft env list\n" +
			"  bbraft env var set base API_TOKEN --from-file token.txt\n" +
			"  bbraft env upgrade base",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("env needs a subcommand: list, show, create, rename, default, delete, flags, var, secret-file, repo or upgrade")}
		},
	}
	cmd.AddCommand(
		newEnvListCommand(a),
		newEnvShowCommand(a),
		newEnvCreateCommand(a),
		newEnvRenameCommand(a),
		newEnvDefaultCommand(a),
		newEnvDeleteCommand(a),
		newEnvFlagsCommand(a),
		newEnvVarCommand(a),
		newEnvSecretFileCommand(a),
		newEnvRepoCommand(a),
		newEnvUpgradeCommand(a),
	)
	return cmd
}

// --- resolving ENV ---

// isUUID reports whether ref is a canonical uuid: such an argument is an id.
func isUUID(ref string) bool {
	if len(ref) != 36 {
		return false
	}
	_, err := uuid.Parse(ref)
	return err == nil
}

// findEnvironment returns the environment named ref, or with id ref. A name wins
// over an id (a name can look like one); none is a not_found error.
func findEnvironment(list []api.SandboxEnvironment, ref string) (api.SandboxEnvironment, error) {
	for _, env := range list {
		if env.Name == ref {
			return env, nil
		}
	}
	for _, env := range list {
		if env.ID == ref {
			return env, nil
		}
	}
	return api.SandboxEnvironment{}, &CLIError{Code: "not_found", Message: fmt.Sprintf("no environment named %q", ref)}
}

// fetchEnvironment reads the environments and returns the one ref names. An
// empty ref is the default environment.
func fetchEnvironment(ctx context.Context, client APIClient, ref string) (api.SandboxEnvironment, error) {
	list, err := client.ListEnvironments(ctx)
	if err != nil {
		return api.SandboxEnvironment{}, err
	}
	if ref == "" {
		for _, env := range list.Environments {
			if env.IsDefault {
				return env, nil
			}
		}
		return api.SandboxEnvironment{}, &CLIError{Code: "not_found", Message: "the account has no default environment"}
	}
	return findEnvironment(list.Environments, ref)
}

// environmentID returns the id of ref. A canonical uuid is the id and costs no
// request; a name is looked up in the list.
func environmentID(ctx context.Context, client APIClient, ref string) (string, error) {
	if isUUID(ref) {
		return ref, nil
	}
	env, err := fetchEnvironment(ctx, client, ref)
	if err != nil {
		return "", err
	}
	return env.ID, nil
}

// --- redaction ---

// redactedRepository is a selected repository without its setup script.
type redactedRepository struct {
	DatabaseID       string `json:"databaseId"`
	FullName         string `json:"fullName"`
	URL              string `json:"url"`
	BaseBranch       string `json:"baseBranch"`
	SetupScriptBytes int    `json:"setupScriptBytes"`
	SetupBlocking    bool   `json:"setupBlocking"`
}

// redactedFile is a secret file without its contents.
type redactedFile struct {
	Path  string `json:"path"`
	Bytes int    `json:"bytes"`
}

// redactedEnvironment is what the CLI prints of an environment: every member the
// API sent that is not a secret, and of the secrets their names and sizes.
type redactedEnvironment struct {
	ID                     string                          `json:"id"`
	Name                   string                          `json:"name"`
	IsDefault              bool                            `json:"isDefault"`
	LatestVersionID        string                          `json:"latestVersionId"`
	LatestVersionNumber    int                             `json:"latestVersionNumber"`
	SafetyAnsweredAt       *time.Time                      `json:"safetyAnsweredAt"`
	SafeForThirdParties    bool                            `json:"safeForThirdParties"`
	PassGithub             bool                            `json:"passGithub"`
	PassSecrets            bool                            `json:"passSecrets"`
	PassSandboxCredentials bool                            `json:"passSandboxCredentials"`
	PassAgentsCredentials  bool                            `json:"passAgentsCredentials"`
	CredentialProfileID    *string                         `json:"credentialProfileId"`
	ProxyAICredentials     bool                            `json:"proxyAiCredentials"`
	Variables              []string                        `json:"variables"`
	VariableCount          *int                            `json:"variableCount"`
	SecretFiles            []redactedFile                  `json:"secretFiles"`
	SelectedRepositories   []redactedRepository            `json:"selectedRepositories"`
	Versions               []api.EnvironmentVersionSummary `json:"versions"`
}

// redactedList is the --json of the commands that list environments.
type redactedList struct {
	OK           bool                  `json:"ok"`
	Type         string                `json:"type"`
	Redacted     bool                  `json:"redacted"`
	Environments []redactedEnvironment `json:"environments"`
}

// redactedResult is the --json of a command that changed one environment.
type redactedResult struct {
	OK          bool                `json:"ok"`
	Type        string              `json:"type"`
	Success     bool                `json:"success"`
	Redacted    bool                `json:"redacted"`
	Environment redactedEnvironment `json:"environment"`
}

// variableNames returns the sorted names of the variables in a dotenv text. ok is
// false when the text does not parse: nothing of the text, nor of the parser's
// message, is used then.
func variableNames(text string) (names []string, ok bool) {
	if text == "" {
		return []string{}, true
	}
	vars, err := environments.Parse(text)
	if err != nil {
		return []string{}, false
	}
	return slices.Sorted(maps.Keys(vars)), true
}

// redactEnvironment drops the contents of env and keeps what is not a secret.
func redactEnvironment(env api.SandboxEnvironment) redactedEnvironment {
	out := redactedEnvironment{
		ID:                     env.ID,
		Name:                   env.Name,
		IsDefault:              env.IsDefault,
		LatestVersionID:        env.LatestVersionID,
		LatestVersionNumber:    env.LatestVersionNumber,
		SafetyAnsweredAt:       env.SafetyAnsweredAt,
		SafeForThirdParties:    env.SafeForThirdParties,
		PassGithub:             env.PassGithub,
		PassSecrets:            env.PassSecrets,
		PassSandboxCredentials: env.PassSandboxCredentials,
		PassAgentsCredentials:  env.PassAgentsCredentials,
		CredentialProfileID:    env.CredentialProfileID,
		ProxyAICredentials:     env.ProxyAICredentials,
		Versions:               env.Versions,
		SecretFiles:            make([]redactedFile, 0, len(env.SecretFiles)),
		SelectedRepositories:   make([]redactedRepository, 0, len(env.SelectedRepositories)),
	}
	if out.Versions == nil {
		out.Versions = []api.EnvironmentVersionSummary{}
	}
	names, ok := variableNames(env.EnvContents)
	out.Variables = names
	if ok {
		out.VariableCount = new(len(names))
	}
	for _, file := range env.SecretFiles {
		out.SecretFiles = append(out.SecretFiles, redactedFile{Path: file.Path, Bytes: len(file.Contents)})
	}
	for _, repo := range env.SelectedRepositories {
		out.SelectedRepositories = append(out.SelectedRepositories, redactedRepository{
			DatabaseID:       repo.DatabaseID,
			FullName:         repo.FullName,
			URL:              repo.URL,
			BaseBranch:       repo.BaseBranch,
			SetupScriptBytes: len(repo.SetupScript),
			SetupBlocking:    repo.SetupBlocking,
		})
	}
	return out
}

// passList names the pass flags that are on.
func passList(env redactedEnvironment) string {
	var on []string
	for _, flag := range []struct {
		name string
		on   bool
	}{
		{"github", env.PassGithub},
		{"secrets", env.PassSecrets},
		{"sandbox-credentials", env.PassSandboxCredentials},
		{"agents-credentials", env.PassAgentsCredentials},
	} {
		if flag.on {
			on = append(on, flag.name)
		}
	}
	if len(on) == 0 {
		return "-"
	}
	return strings.Join(on, ",")
}

// yesNo is a boolean for people.
func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// --- printing ---

// printEnvironmentList prints environments as a table, or --json. With reveal
// the JSON is the API's answer as it came.
func (a *App) printEnvironmentList(typ string, list []api.SandboxEnvironment, reveal bool) error {
	if a.out.JSON {
		if reveal {
			return a.out.JSONLine(environmentListResponse{SuccessBase: api.SuccessBase{OK: true, Type: typ}, Environments: list})
		}
		out := redactedList{OK: true, Type: typ, Redacted: true, Environments: make([]redactedEnvironment, 0, len(list))}
		for _, env := range list {
			out.Environments = append(out.Environments, redactEnvironment(env))
		}
		return a.out.JSONLine(out)
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "NAME\tDEFAULT\tVERSION\tVARS\tFILES\tREPOS\tSAFE\tPASS"); err != nil {
		return err
	}
	for _, env := range list {
		r := redactEnvironment(env)
		vars := "?"
		if r.VariableCount != nil {
			vars = fmt.Sprint(*r.VariableCount)
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%d\t%s\t%d\t%d\t%s\t%s\n",
			r.Name, map[bool]string{true: "*", false: ""}[r.IsDefault], r.LatestVersionNumber,
			vars, len(r.SecretFiles), len(r.SelectedRepositories), yesNo(r.SafeForThirdParties), passList(r)); err != nil {
			return err
		}
	}
	return table.Flush()
}

// printEnvironmentBlock prints one environment for people. With reveal it also
// prints the contents, which are what the API sent.
func (a *App) printEnvironmentBlock(env api.SandboxEnvironment, reveal bool) error {
	r := redactEnvironment(env)
	w := a.out.Stdout
	var b strings.Builder
	fmt.Fprintf(&b, "name: %s%s\n", r.Name, map[bool]string{true: " (default)", false: ""}[r.IsDefault])
	fmt.Fprintf(&b, "id: %s\n", r.ID)
	fmt.Fprintf(&b, "version: %d (%s)\n", r.LatestVersionNumber, r.LatestVersionID)
	fmt.Fprintf(&b, "safe for third parties: %s\n", yesNo(r.SafeForThirdParties))
	fmt.Fprintf(&b, "passes: %s\n", passList(r))
	if r.VariableCount != nil {
		fmt.Fprintf(&b, "variables (%d): %s\n", *r.VariableCount, strings.Join(r.Variables, ", "))
	} else {
		b.WriteString("variables: the text does not parse as a dotenv file\n")
	}
	fmt.Fprintf(&b, "secret files (%d):", len(r.SecretFiles))
	for _, f := range r.SecretFiles {
		fmt.Fprintf(&b, " %s (%d B)", f.Path, f.Bytes)
	}
	b.WriteString("\n")
	fmt.Fprintf(&b, "repositories (%d):\n", len(r.SelectedRepositories))
	for _, repo := range r.SelectedRepositories {
		fmt.Fprintf(&b, "  %s  branch %s  %s\n", repo.FullName, repo.BaseBranch, setupText(repo.SetupScriptBytes, repo.SetupBlocking))
	}
	if reveal {
		fmt.Fprintf(&b, "\n--- variables (dotenv text) ---\n%s\n", env.EnvContents)
		for _, f := range env.SecretFiles {
			fmt.Fprintf(&b, "--- secret file %s ---\n%s\n", f.Path, f.Contents)
		}
		for _, repo := range env.SelectedRepositories {
			if repo.SetupScript != "" {
				fmt.Fprintf(&b, "--- setup script of %s ---\n%s\n", repo.FullName, repo.SetupScript)
			}
		}
	}
	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	return nil
}

// setupText describes a repository's setup script by its size.
func setupText(bytes int, blocking bool) string {
	if bytes == 0 {
		return "no setup script"
	}
	text := fmt.Sprintf("setup script %d B", bytes)
	if blocking {
		text += ", blocking"
	}
	return text
}

// printEnvironmentResult reports one changed environment. The JSON is the
// redacted environment, never the API's answer.
func (a *App) printEnvironmentResult(typ string, resp api.EnvironmentResponse, format string, args ...any) error {
	if a.out.JSON {
		return a.out.JSONLine(redactedResult{
			OK: true, Type: typ, Success: resp.Success, Redacted: true,
			Environment: redactEnvironment(resp.Environment),
		})
	}
	return a.out.Humanf(format, args...)
}

// printEnvironmentChange reports the answer of a change of one item. It holds
// no contents, so --json is the API's answer.
func (a *App) printEnvironmentChange(resp api.EnvironmentChangeResponse, format string, args ...any) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	return a.out.Humanf(format+": version %d", append(args, resp.VersionNumber)...)
}

// --- commands ---

func newEnvListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List environments with the names and sizes of what they hold",
		Long: "List the account's environments: version, number of variables, secret files\n" +
			"and repositories, and what they pass to a sandbox. No value is printed; see\n" +
			"\"env show --reveal\".",
		Example: "  bbraft env list",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			list, err := client.ListEnvironments(ctx)
			if err != nil {
				return err
			}
			return a.printEnvironmentList(api.TypeEnvironmentList, list.Environments, false)
		}),
	}
}

func newEnvShowCommand(a *App) *cobra.Command {
	var reveal bool
	cmd := &cobra.Command{
		Use:   "show [ENV]",
		Short: "Show one environment (the default when ENV is left out)",
		Long: "Show an environment's flags, the names of its variables, the paths and\n" +
			"sizes of its secret files and its repositories. --reveal also prints the\n" +
			"variables, the file contents and the setup scripts exactly as the server\n" +
			"holds them.",
		Example: "  bbraft env show base\n  bbraft env show base --reveal",
		Args:    cobra.MaximumNArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			env, err := fetchEnvironment(ctx, client, firstArg(args))
			if err != nil {
				return err
			}
			if a.out.JSON {
				if reveal {
					return a.out.JSONLine(api.EnvironmentResponse{
						SuccessBase: api.SuccessBase{OK: true, Type: "environment.info"},
						Success:     true, Environment: env,
					})
				}
				return a.out.JSONLine(redactedResult{
					OK: true, Type: "environment.info", Success: true, Redacted: true,
					Environment: redactEnvironment(env),
				})
			}
			return a.printEnvironmentBlock(env, reveal)
		}),
	}
	cmd.Flags().BoolVar(&reveal, "reveal", false, "print variables, secret file contents and setup scripts")
	return cmd
}

// firstArg returns args[0], or "".
func firstArg(args []string) string {
	if len(args) == 0 {
		return ""
	}
	return args[0]
}

func newEnvCreateCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "create NAME",
		Short: "Create an environment",
		Long: "Create an environment at version 1 with every pass flag on and\n" +
			"safeForThirdParties off. A name is 1 to 64 letters, digits, dots, hyphens\n" +
			"or underscores and unique in the account.",
		Example: "  bbraft env create staging",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := environments.ValidateName(args[0]); err != nil {
				return &UsageError{Err: fmt.Errorf("NAME: 1 to %d letters, digits, dots, hyphens or underscores", environments.MaxNameLength)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			list, err := client.CreateEnvironment(ctx, args[0])
			if err != nil {
				return err
			}
			created, err := findEnvironment(list.Environments, args[0])
			if err != nil {
				return &CLIError{Code: "invalid_response", Message: "the answer does not list the new environment"}
			}
			return a.printEnvironmentResult("environment.created", api.EnvironmentResponse{Success: true, Environment: created},
				"created %s (%s)", created.Name, created.ID)
		}),
	}
}

func newEnvRenameCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "rename ENV NEWNAME",
		Short:   "Rename an environment",
		Long:    "Rename an environment. A rename writes no version.",
		Example: "  bbraft env rename staging stage",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := environments.ValidateName(args[1]); err != nil {
				return &UsageError{Err: fmt.Errorf("NEWNAME: 1 to %d letters, digits, dots, hyphens or underscores", environments.MaxNameLength)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			resp, err := client.UpdateEnvironment(ctx, id, environmentUpdateRequest{Name: new(args[1])})
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentUpdated, resp, "renamed %s to %s", args[0], resp.Environment.Name)
		}),
	}
}

func newEnvDefaultCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "default ENV",
		Short: "Make an environment the default",
		Long: "Make an environment the default: the one a sandbox gets when its creation\n" +
			"names none. Making it the default writes no version.",
		Example: "  bbraft env default staging",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			resp, err := client.UpdateEnvironment(ctx, id, environmentUpdateRequest{IsDefault: new(true)})
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentUpdated, resp, "%s is now the default", resp.Environment.Name)
		}),
	}
}

func newEnvDeleteCommand(a *App) *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "delete ENV",
		Short: "Delete an environment",
		Long: "Delete an environment. Its versions stay for the sandboxes pinned to them.\n" +
			"The default environment and the last one cannot be deleted.",
		Example: "  bbraft env delete staging --yes",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !yes {
				if !a.out.IsTTY || a.out.ExplicitJSON {
					return &UsageError{Err: fmt.Errorf("refusing to delete environment %s without --yes when not attached to a terminal", args[0])}
				}
				confirmed, err := a.confirmYes(ctx, fmt.Sprintf("Delete environment %s?", args[0]))
				if err != nil {
					return err
				}
				if !confirmed {
					return &CLIError{Code: "aborted", Message: "delete cancelled"}
				}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			resp, err := client.DeleteEnvironment(ctx, id)
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentDeleted, resp, "deleted %s", resp.Environment.Name)
		}),
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "do not ask for confirmation")
	return cmd
}

func newEnvFlagsCommand(a *App) *cobra.Command {
	var safe, github, secrets, sandboxCreds, agentCreds bool
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "flags ENV [--FLAG[=false] ...]",
		Short: "Change what an environment passes to a sandbox",
		Long: "Change the flags of an environment; a flag you leave out keeps its value.\n" +
			"safeForThirdParties withholds everything, whatever the other flags say.\n" +
			"Saying a flag at all, also with its current value, records that you\n" +
			"answered the question. A change writes a new version.",
		Example: "  bbraft env flags base --pass-github=false\n  bbraft env flags base --safe-for-third-parties",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			var req environmentUpdateRequest
			given := 0
			for _, f := range []struct {
				name  string
				value bool
				field **bool
			}{
				{"safe-for-third-parties", safe, &req.SafeForThirdParties},
				{"pass-github", github, &req.PassGithub},
				{"pass-secrets", secrets, &req.PassSecrets},
				{"pass-sandbox-credentials", sandboxCreds, &req.PassSandboxCredentials},
				{"pass-agents-credentials", agentCreds, &req.PassAgentsCredentials},
			} {
				if cmd.Flags().Changed(f.name) {
					*f.field = new(f.value)
					given++
				}
			}
			if given == 0 {
				return &UsageError{Err: errors.New("env flags needs at least one flag, such as --pass-github=false")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			resp, err := client.UpdateEnvironment(ctx, id, req)
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentUpdated, resp, "%s: version %d", resp.Environment.Name, resp.Environment.LatestVersionNumber)
		}),
	}
	cmd.Flags().BoolVar(&safe, "safe-for-third-parties", false, "withhold everything from sandboxes (true) or not (false)")
	cmd.Flags().BoolVar(&github, "pass-github", false, "pass the repositories and git access")
	cmd.Flags().BoolVar(&secrets, "pass-secrets", false, "pass the variables and secret files")
	cmd.Flags().BoolVar(&sandboxCreds, "pass-sandbox-credentials", false, "pass sandbox credentials (stored for later phases)")
	cmd.Flags().BoolVar(&agentCreds, "pass-agents-credentials", false, "pass the AI keys of the credential profile")
	return cmd
}
