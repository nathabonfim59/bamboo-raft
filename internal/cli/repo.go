package cli

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// maxRepoListPages stops --all on a server that never ends its pages.
const maxRepoListPages = 1000

// newRepoCommand builds `bbraft repo list|register`.
func newRepoCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "repo",
		Short: "List the repositories of the account and register others by URL",
		Long: "The repositories an environment can select. With a git credential for\n" +
			"github.com the listing is the repositories that token can see; repositories of\n" +
			"other hosts are registered by their https URL. Select one in an environment\n" +
			"with \"bbraft env repo add\".",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("repo needs a subcommand: list or register")}
		},
	}
	cmd.AddCommand(newRepoListCommand(a), newRepoRegisterCommand(a))
	return cmd
}

func newRepoListCommand(a *App) *cobra.Command {
	var (
		sync     bool
		selected bool
		query    string
		limit    int
		all      bool
		cmd      *cobra.Command
	)
	cmd = &cobra.Command{
		Use:   "list [--sync] [--selected[=false]] [-q TEXT] [--limit N] [--all]",
		Short: "List the repositories the account can select",
		Long: "List the account's repositories in groups, with the ones the default\n" +
			"environment selects marked. The account needs a git credential (\"bbraft git\n" +
			"credential add\"). --sync asks GitHub for a fresh listing first. -q filters by\n" +
			"name, --selected keeps the selected (or, with =false, the not selected) ones, and\n" +
			"--all follows the pages to the last.",
		Example: "  bbraft repo list -q web\n  bbraft repo list --sync --all",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			values := url.Values{}
			if sync {
				values.Set("sync", "true")
			}
			if cmd.Flags().Changed("selected") {
				values.Set("selected", strconv.FormatBool(selected))
			}
			if len(query) > api.MaxRepoQuery {
				return &UsageError{Err: fmt.Errorf("-q is longer than %d bytes", api.MaxRepoQuery)}
			}
			if query != "" {
				values.Set("q", query)
			}
			if cmd.Flags().Changed("limit") {
				if limit < api.MinListLimit || limit > api.MaxListLimit {
					return &UsageError{Err: fmt.Errorf("--limit must be between %d and %d", api.MinListLimit, api.MaxListLimit)}
				}
				values.Set("limit", strconv.Itoa(limit))
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.ListRepos(ctx, values)
			if err != nil {
				return err
			}
			for page := 1; all && resp.PageInfo.HasMore && resp.PageInfo.NextCursor != nil; page++ {
				if page >= maxRepoListPages {
					return &CLIError{Code: "invalid_response", Message: "the repository listing does not end"}
				}
				// The next pages are the stored listing: a sync is for the first.
				values.Del("sync")
				values.Set("cursor", *resp.PageInfo.NextCursor)
				next, err := client.ListRepos(ctx, values)
				if err != nil {
					return err
				}
				next.Installations = append(resp.Installations, next.Installations...)
				resp = next
			}
			if a.out.JSON {
				return a.out.JSONLine(redactRepos(resp))
			}
			return a.printRepoTable(resp)
		}),
	}
	cmd.Flags().BoolVar(&sync, "sync", false, "ask GitHub for a fresh listing first")
	cmd.Flags().BoolVar(&selected, "selected", false, "only the repositories the default environment selects (=false: only the others)")
	cmd.Flags().StringVarP(&query, "query", "q", "", "keep repositories whose name matches (case-insensitive)")
	cmd.Flags().IntVar(&limit, "limit", 0, "repositories per page")
	cmd.Flags().BoolVar(&all, "all", false, "follow the pages to the last")
	return cmd
}

// reposView is the --json of `repo list`: the answer, with the repositories the
// default environment selects shown without their setup scripts, which are
// secrets.
type reposView struct {
	OK                   bool                         `json:"ok"`
	Type                 string                       `json:"type"`
	Redacted             bool                         `json:"redacted"`
	EnvironmentID        string                       `json:"environmentId"`
	SubenvironmentID     *string                      `json:"subenvironmentId"`
	Installations        []api.RepositoryInstallation `json:"installations"`
	SelectedRepositories []redactedRepository         `json:"selectedRepositories"`
	PageInfo             api.PageInfo                 `json:"pageInfo"`
}

// redactRepos drops the setup scripts of a listing's selected repositories.
func redactRepos(resp api.ReposListResponse) reposView {
	view := reposView{
		OK: resp.OK, Type: resp.Type, Redacted: true,
		EnvironmentID: resp.EnvironmentID, SubenvironmentID: resp.SubenvironmentID,
		Installations: resp.Installations, PageInfo: resp.PageInfo,
		SelectedRepositories: make([]redactedRepository, 0, len(resp.SelectedRepositories)),
	}
	if view.Installations == nil {
		view.Installations = []api.RepositoryInstallation{}
	}
	for _, repo := range resp.SelectedRepositories {
		view.SelectedRepositories = append(view.SelectedRepositories, redactedRepository{
			DatabaseID: repo.DatabaseID, FullName: repo.FullName, URL: repo.URL, BaseBranch: repo.BaseBranch,
			SetupScriptBytes: len(repo.SetupScript), SetupBlocking: repo.SetupBlocking,
		})
	}
	return view
}

// printRepoTable prints the listing, one row per repository.
func (a *App) printRepoTable(resp api.ReposListResponse) error {
	chosen := make(map[string]bool, len(resp.SelectedRepositories))
	for _, repo := range resp.SelectedRepositories {
		chosen[repo.DatabaseID] = true
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "ID\tREPOSITORY\tOWNER\tSELECTED\tURL"); err != nil {
		return err
	}
	for _, group := range resp.Installations {
		for _, repo := range group.Repositories {
			if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", repo.DatabaseID, repo.FullName, group.AccountLogin, yesNo(chosen[repo.DatabaseID]), repo.URL); err != nil {
				return err
			}
		}
	}
	return table.Flush()
}

func newRepoRegisterCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "register URL",
		Short: "Register a repository by its https URL",
		Long: "Register a repository of a host that has no listing, so that an environment\n" +
			"can select it. The URL is https://host/owner/name, with no user information,\n" +
			"query or fragment: a token in a URL ends up in logs, so put it in a git\n" +
			"credential instead. The server does not connect to the URL.",
		Example: "  bbraft repo register https://git.example.com/acme/web",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if len(args[0]) > environments.MaxRepositoryURL {
				return &UsageError{Err: fmt.Errorf("URL is longer than %d bytes", environments.MaxRepositoryURL)}
			}
			if _, err := environments.ParseRepositoryURL(args[0]); err != nil {
				// The reason may be about user information in the URL: do not echo it.
				return &UsageError{Err: errors.New("URL must be https://host/owner/name without user information, a query or a fragment")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.RegisterRepository(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("registered %s (id %s)", resp.Repository.FullName, resp.Repository.DatabaseID)
		}),
	}
}
