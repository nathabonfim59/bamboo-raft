package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// newEnvRepoCommand builds `bbraft env repo list|add|set|rm`.
func newEnvRepoCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "repo",
		Short: "Manage the repositories an environment clones",
		Long: "An environment selects repositories of the account, each with a base branch\n" +
			"and an optional setup script that runs in the sandbox after the clone. REPO\n" +
			"is a repository id or its owner/name; find them with \"bbraft repo list\".",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("env repo needs a subcommand: list, add, set or rm")}
		},
	}
	cmd.AddCommand(newEnvRepoListCommand(a), newEnvRepoAddCommand(a), newEnvRepoSetCommand(a), newEnvRepoRmCommand(a))
	return cmd
}

// envReposView is the --json of `env repo list`.
type envReposView struct {
	OK           bool   `json:"ok"`
	Type         string `json:"type"`
	Redacted     bool   `json:"redacted"`
	Environment  string `json:"environment"`
	Repositories any    `json:"repositories"`
}

func newEnvRepoListCommand(a *App) *cobra.Command {
	var reveal bool
	cmd := &cobra.Command{
		Use:   "list ENV",
		Short: "List the repositories an environment selects",
		Long: "List the selected repositories with their base branch and the size of their\n" +
			"setup script. --reveal also prints the scripts.",
		Example: "  bbraft env repo list base",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			env, err := fetchEnvironment(ctx, client, args[0])
			if err != nil {
				return err
			}
			r := redactEnvironment(env)
			if a.out.JSON {
				view := envReposView{OK: true, Type: "environment.repositories", Redacted: !reveal, Environment: env.Name, Repositories: r.SelectedRepositories}
				if reveal {
					view.Repositories = env.SelectedRepositories
				}
				return a.out.JSONLine(view)
			}
			for i, repo := range env.SelectedRepositories {
				rr := r.SelectedRepositories[i]
				if err := a.out.Humanf("%s  %s  branch %s  %s", repo.DatabaseID, repo.FullName, repo.BaseBranch, setupText(rr.SetupScriptBytes, rr.SetupBlocking)); err != nil {
					return err
				}
				if reveal && repo.SetupScript != "" {
					if err := a.out.Humanf("%s", repo.SetupScript); err != nil {
						return err
					}
				}
			}
			return nil
		}),
	}
	cmd.Flags().BoolVar(&reveal, "reveal", false, "print the setup scripts too")
	return cmd
}

func newEnvRepoAddCommand(a *App) *cobra.Command {
	var branch string
	cmd := &cobra.Command{
		Use:   "add ENV REPO [--branch BRANCH]",
		Short: "Select a repository, or set the base branch of one that is selected",
		Long: "Select a repository of the account in the environment. For one that is\n" +
			"already selected only the base branch changes and its setup script stays.\n" +
			"Use \"env repo set\" to write a setup script. Writes a version.",
		Example: "  bbraft env repo add base acme/web --branch develop",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := checkBranch("--branch", branch); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			repoID, err := resolveRepositoryID(ctx, client, args[1])
			if err != nil {
				return err
			}
			var base *string
			if branch != "" {
				base = &branch
			}
			resp, err := client.AddEnvironmentRepo(ctx, id, repoID, base)
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "selected %s in %s", args[1], args[0])
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "base branch (the server default is main)")
	return cmd
}

func newEnvRepoSetCommand(a *App) *cobra.Command {
	var (
		branch     string
		scriptFile string
		noScript   bool
		blocking   bool
		cmd        *cobra.Command
	)
	cmd = &cobra.Command{
		Use:   "set ENV REPO",
		Short: "Change the base branch, setup script or blocking flag of a selected repository",
		Long: "Change one selected repository. The server takes setup scripts only with the\n" +
			"whole list, so this reads the environment's repositories, changes this one\n" +
			"and sends them all back: an edit made to them in between is overwritten.\n\n" +
			"--setup-script-file PATH (- is standard input) sets the script, at most 64 KiB;\n" +
			"--no-setup-script removes it. Writes a version.",
		Example: "  bbraft env repo set base acme/web --setup-script-file setup.sh\n" +
			"  bbraft env repo set base acme/web --no-setup-script --branch main",
		Args: cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			changeBranch := cmd.Flags().Changed("branch")
			changeBlocking := cmd.Flags().Changed("setup-blocking")
			if !changeBranch && !changeBlocking && scriptFile == "" && !noScript {
				return &UsageError{Err: errors.New("env repo set needs --branch, --setup-script-file, --no-setup-script or --setup-blocking")}
			}
			if scriptFile != "" && noScript {
				return &UsageError{Err: errors.New("--setup-script-file and --no-setup-script cannot be used together")}
			}
			if changeBranch {
				if branch == "" {
					return &UsageError{Err: errors.New("--branch needs a branch name")}
				}
				if err := checkBranch("--branch", branch); err != nil {
					return err
				}
			}
			script := ""
			if scriptFile != "" {
				var err error
				if script, err = a.newSecretReader().setupScript(ctx, "--setup-script-file", scriptFile); err != nil {
					return err
				}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			env, err := fetchEnvironment(ctx, client, args[0])
			if err != nil {
				return err
			}
			list := selectedRepositoryWrites(env)
			at, err := matchSelected(env.SelectedRepositories, args[1])
			if err != nil {
				return err
			}
			if changeBranch {
				list[at].BaseBranch = branch
			}
			if scriptFile != "" {
				list[at].SetupScript = script
			}
			if noScript {
				list[at].SetupScript = ""
			}
			if changeBlocking {
				list[at].SetupBlocking = blocking
			}
			resp, err := client.UpdateEnvironment(ctx, env.ID, environmentUpdateRequest{Repositories: &list})
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentUpdated, resp, "%s: updated %s, version %d",
				resp.Environment.Name, env.SelectedRepositories[at].FullName, resp.Environment.LatestVersionNumber)
		}),
	}
	cmd.Flags().StringVar(&branch, "branch", "", "base branch")
	cmd.Flags().StringVar(&scriptFile, "setup-script-file", "", "file holding the setup script (- for standard input)")
	cmd.Flags().BoolVar(&noScript, "no-setup-script", false, "remove the setup script")
	cmd.Flags().BoolVar(&blocking, "setup-blocking", false, "mark the script as blocking (stored and returned; it has no effect yet)")
	return cmd
}

func newEnvRepoRmCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "rm ENV REPO",
		Short:   "Remove a repository from an environment",
		Long:    "Remove a repository from the selection. One that is not selected is a not-found error. Writes a version.",
		Example: "  bbraft env repo rm base acme/web",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var (
				envID  string
				repoID = args[1]
			)
			if isUUID(args[0]) && isUUID(args[1]) {
				envID = args[0]
			} else {
				env, err := fetchEnvironment(ctx, client, args[0])
				if err != nil {
					return err
				}
				envID = env.ID
				if !isUUID(args[1]) {
					at, err := matchSelected(env.SelectedRepositories, args[1])
					if err != nil {
						return err
					}
					repoID = env.SelectedRepositories[at].DatabaseID
				}
			}
			resp, err := client.DeleteEnvironmentRepo(ctx, envID, repoID)
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "removed %s from %s", args[1], args[0])
		}),
	}
}

// checkBranch applies the rules of a base branch that need no server: its size
// and that it cannot be read as an option.
func checkBranch(flag, branch string) error {
	if len(branch) > environments.MaxBranchBytes || strings.HasPrefix(branch, "-") {
		return &UsageError{Err: fmt.Errorf("%s: at most %d bytes, and not starting with -", flag, environments.MaxBranchBytes)}
	}
	return nil
}

// selectedRepositoryWrites is the list of selected repositories as an update
// writes it: every repository with the script and flag it has now.
func selectedRepositoryWrites(env api.SandboxEnvironment) []environmentRepoWrite {
	out := make([]environmentRepoWrite, 0, len(env.SelectedRepositories))
	for _, repo := range env.SelectedRepositories {
		out = append(out, environmentRepoWrite{
			RepositoryID:  repo.DatabaseID,
			BaseBranch:    repo.BaseBranch,
			SetupScript:   repo.SetupScript,
			SetupBlocking: repo.SetupBlocking,
		})
	}
	return out
}

// repositoryMatches reports whether ref names repo: its id, its owner/name
// (any case) or its URL.
func repositoryMatches(repo api.Repository, ref string) bool {
	return repo.DatabaseID == ref || strings.EqualFold(repo.FullName, ref) || strings.EqualFold(repo.URL, ref)
}

// matchSelected returns the index of the selected repository ref names.
func matchSelected(selected []api.SelectedRepository, ref string) (int, error) {
	for i, repo := range selected {
		if repositoryMatches(repo.Repository, ref) {
			return i, nil
		}
	}
	return 0, &CLIError{Code: "not_found", Message: fmt.Sprintf("the environment does not select %q: add it with env repo add", ref)}
}

// resolveRepositoryID turns ref into a repository id. An id is used as it is; an
// owner/name or a URL is looked up in the account's listing (one page of the
// largest size, filtered by the server).
func resolveRepositoryID(ctx context.Context, client APIClient, ref string) (string, error) {
	if isUUID(ref) {
		return ref, nil
	}
	if len(ref) > api.MaxRepoQuery {
		return "", &UsageError{Err: fmt.Errorf("REPO is longer than %d bytes", api.MaxRepoQuery)}
	}
	query := url.Values{"q": {ref}, "limit": {strconv.Itoa(api.MaxListLimit)}}
	list, err := client.ListRepos(ctx, query)
	if err != nil {
		return "", err
	}
	var found []api.Repository
	for _, group := range list.Installations {
		for _, repo := range group.Repositories {
			if repositoryMatches(repo, ref) {
				found = append(found, repo)
			}
		}
	}
	switch len(found) {
	case 0:
		return "", &CLIError{Code: "not_found", Message: fmt.Sprintf("no repository %q in the account's listing: see \"bbraft repo list\", or register a URL with \"bbraft repo register\"", ref)}
	case 1:
		return found[0].DatabaseID, nil
	}
	ids := make([]string, len(found))
	for i, repo := range found {
		ids[i] = repo.DatabaseID
	}
	return "", &CLIError{Code: "ambiguous", Message: fmt.Sprintf("%q names %d repositories; use one id: %s", ref, len(found), strings.Join(ids, ", "))}
}
