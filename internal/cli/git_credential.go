package cli

import (
	"context"
	"errors"
	"fmt"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// newGitCommand builds `bbraft git credential ...`. The group exists only to hold
// credential.
func newGitCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "git",
		Short: "Git access for the sandboxes of the account",
		Args:  cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("git needs a subcommand: credential")}
		},
	}
	cmd.AddCommand(newGitCredentialCommand(a))
	return cmd
}

// newGitCredentialCommand builds `bbraft git credential add|list|rm`.
func newGitCredentialCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "credential",
		Short: "Manage the git tokens sandboxes use to clone and push",
		Long: "A git credential is a user name and a token for one host. A sandbox whose\n" +
			"environment passes git access can ask for the token, and code that runs there\n" +
			"can read it and use it outside git: give it the smallest rights that do the\n" +
			"job. The token is stored sealed and no command returns it.",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("git credential needs a subcommand: add, list or rm")}
		},
	}
	cmd.AddCommand(newGitCredentialAddCommand(a), newGitCredentialListCommand(a), newGitCredentialRmCommand(a))
	return cmd
}

func newGitCredentialAddCommand(a *App) *cobra.Command {
	var (
		username  string
		tokenFile string
	)
	cmd := &cobra.Command{
		Use:   "add HOST [--username USER] [--token-file PATH]",
		Short: "Store the git token for a host, replacing the one it has",
		Long: "Store the token for HOST (host or host:port, matched exactly). An account has\n" +
			"one credential per host: a second one replaces the user name and token and\n" +
			"keeps its id. The user name defaults to x-access-token, which GitHub accepts\n" +
			"with a token as the password; GitLab takes oauth2, Bitbucket x-token-auth.\n\n" +
			"The token is read from --token-file PATH (- is standard input) or, in a\n" +
			"terminal, from a prompt that does not echo it. There is no flag that takes\n" +
			"the token itself.",
		Example: "  bbraft git credential add github.com --token-file token.txt\n" +
			"  printf %s \"$TOKEN\" | bbraft git credential add git.example.com --username oauth2 --token-file -",
		Args: cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if _, err := environments.CanonicalHost(args[0]); err != nil {
				return &UsageError{Err: errors.New("HOST must be host or host:port")}
			}
			if username != "" {
				if err := environments.ValidateGitUsername(username); err != nil {
					return &UsageError{Err: errors.New("--username is not acceptable: printable characters, at most 255 bytes")}
				}
			}
			token, err := a.newSecretReader().gitToken(ctx, "--token-file", tokenFile)
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.PutGitCredential(ctx, gitCredentialRequest{Host: args[0], Username: username, Token: token})
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			c := resp.GitCredential
			return a.out.Humanf("saved %s (user %s) id %s", c.Host, c.Username, c.ID)
		}),
	}
	cmd.Flags().StringVar(&username, "username", "", "user name for the host (default x-access-token)")
	cmd.Flags().StringVar(&tokenFile, "token-file", "", "file holding the token (- for standard input); without it a terminal is asked")
	return cmd
}

func newGitCredentialListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "list",
		Short:   "List the account's git credentials",
		Long:    "List the credentials by host. The token, its length and its first characters are never returned.",
		Example: "  bbraft git credential list",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.ListGitCredentials(ctx)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
			if _, err := fmt.Fprintln(table, "ID\tHOST\tUSERNAME\tUPDATED"); err != nil {
				return err
			}
			for _, c := range resp.GitCredentials {
				if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", c.ID, c.Host, c.Username, c.UpdatedAt.Format("2006-01-02 15:04")); err != nil {
					return err
				}
			}
			return table.Flush()
		}),
	}
}

func newGitCredentialRmCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "rm CREDENTIAL",
		Short: "Delete a git credential, by id or by host",
		Long: "Delete a credential. CREDENTIAL is its id or its host. Sandboxes that are\n" +
			"running lose the ability to ask for the token at once.",
		Example: "  bbraft git credential rm github.com",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id := args[0]
			if !isUUID(id) {
				if id, err = gitCredentialIDByHost(ctx, client, args[0]); err != nil {
					return err
				}
			}
			resp, err := client.DeleteGitCredential(ctx, id)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("removed %s", args[0])
		}),
	}
}

// gitCredentialIDByHost finds the credential of a host in the list.
func gitCredentialIDByHost(ctx context.Context, client APIClient, host string) (string, error) {
	want := host
	if canonical, err := environments.CanonicalHost(host); err == nil {
		want = canonical
	}
	list, err := client.ListGitCredentials(ctx)
	if err != nil {
		return "", err
	}
	for _, c := range list.GitCredentials {
		if c.Host == want {
			return c.ID, nil
		}
	}
	return "", &CLIError{Code: "not_found", Message: fmt.Sprintf("no git credential for host %q", host)}
}
