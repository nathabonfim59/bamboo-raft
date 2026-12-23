package cli

import (
	"context"
	"errors"
	"io"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// newEnvVarCommand builds `bbraft env var list|set|rm|replace`.
func newEnvVarCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "var",
		Short: "Manage the variables of an environment",
		Long: "Variables are the text of a .env file that the server edits one name at a\n" +
			"time. A value is read from a file, standard input or a prompt that does\n" +
			"not echo it, never from a flag or an argument, so that it stays out of the\n" +
			"process list and the shell history.",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("env var needs a subcommand: list, set, rm or replace")}
		},
	}
	cmd.AddCommand(newEnvVarListCommand(a), newEnvVarSetCommand(a), newEnvVarRmCommand(a), newEnvVarReplaceCommand(a))
	return cmd
}

// envVarsView is the --json of `env var list`.
type envVarsView struct {
	OK          bool     `json:"ok"`
	Type        string   `json:"type"`
	Redacted    bool     `json:"redacted"`
	Environment string   `json:"environment"`
	Variables   []string `json:"variables"`
	// EnvContents is the dotenv text, only with --reveal.
	EnvContents *string `json:"envContents,omitzero"`
}

func newEnvVarListCommand(a *App) *cobra.Command {
	var reveal bool
	cmd := &cobra.Command{
		Use:   "list ENV",
		Short: "List the names of an environment's variables",
		Long: "List the names of the variables, one per line. --reveal prints the dotenv\n" +
			"text exactly as the server holds it, values included.",
		Example: "  bbraft env var list base\n  bbraft env var list base --reveal",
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
			names, _ := variableNames(env.EnvContents)
			if a.out.JSON {
				view := envVarsView{OK: true, Type: "environment.variables", Redacted: !reveal, Environment: env.Name, Variables: names}
				if reveal {
					view.EnvContents = &env.EnvContents
				}
				return a.out.JSONLine(view)
			}
			if reveal {
				_, err := io.WriteString(a.out.Stdout, env.EnvContents)
				if err == nil && env.EnvContents != "" && env.EnvContents[len(env.EnvContents)-1] != '\n' {
					_, err = io.WriteString(a.out.Stdout, "\n")
				}
				return err
			}
			for _, name := range names {
				if err := a.out.Humanf("%s", name); err != nil {
					return err
				}
			}
			return nil
		}),
	}
	cmd.Flags().BoolVar(&reveal, "reveal", false, "print the dotenv text, values included")
	return cmd
}

func newEnvVarSetCommand(a *App) *cobra.Command {
	var fromFile string
	cmd := &cobra.Command{
		Use:   "set ENV KEY",
		Short: "Set one variable; the value is read from a file, stdin or a prompt",
		Long: "Set or replace one variable and leave the rest of the text as it is. A\n" +
			"change writes a version, also when nothing differs.\n\n" +
			"The value is read from --from-file PATH (- is standard input; one\n" +
			"trailing line ending is not part of the value) or, in a terminal, from a\n" +
			"prompt that does not echo it. There is no flag that takes the value\n" +
			"itself.",
		Example: "  bbraft env var set base API_TOKEN --from-file token.txt\n" +
			"  printf %s \"$TOKEN\" | bbraft env var set base API_TOKEN --from-file -",
		Args: cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !environments.ValidVarName(args[1]) {
				return &UsageError{Err: errors.New("KEY must match [A-Za-z_][A-Za-z0-9_]*")}
			}
			value, err := a.newSecretReader().variableValue(ctx, "--from-file", fromFile)
			if err != nil {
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
			resp, err := client.SetEnvironmentVar(ctx, id, args[1], value)
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "set %s in %s", args[1], args[0])
		}),
	}
	cmd.Flags().StringVar(&fromFile, "from-file", "", "file holding the value (- for standard input); without it a terminal is asked")
	return cmd
}

func newEnvVarRmCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "rm ENV KEY",
		Short:   "Remove one variable",
		Long:    "Remove a variable. One that is not there is a not-found error. Writes a version.",
		Example: "  bbraft env var rm base API_TOKEN",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !environments.ValidVarName(args[1]) {
				return &UsageError{Err: errors.New("KEY must match [A-Za-z_][A-Za-z0-9_]*")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			resp, err := client.DeleteEnvironmentVar(ctx, id, args[1])
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "removed %s from %s", args[1], args[0])
		}),
	}
}

func newEnvVarReplaceCommand(a *App) *cobra.Command {
	var fromFile string
	cmd := &cobra.Command{
		Use:   "replace ENV --from-file PATH",
		Short: "Replace all variables with the text of a .env file",
		Long: "Replace the whole variable text of an environment with a .env file. Every\n" +
			"variable that is not in the file is gone. A change writes a version only\n" +
			"when the result differs from the latest one.",
		Example: "  bbraft env var replace base --from-file .env",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if fromFile == "" {
				return &UsageError{Err: errors.New("env var replace needs --from-file PATH (- for standard input)")}
			}
			text, err := a.newSecretReader().readText(ctx, "--from-file", fromFile, maxEnvFileBytes)
			if err != nil {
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
			resp, err := client.UpdateEnvironment(ctx, id, environmentUpdateRequest{EnvContents: new(string(text))})
			if err != nil {
				return err
			}
			return a.printEnvironmentResult(api.TypeEnvironmentUpdated, resp, "%s: replaced the variables, version %d", resp.Environment.Name, resp.Environment.LatestVersionNumber)
		}),
	}
	cmd.Flags().StringVar(&fromFile, "from-file", "", "the .env file (- for standard input)")
	return cmd
}
