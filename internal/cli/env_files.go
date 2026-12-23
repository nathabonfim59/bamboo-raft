package cli

import (
	"context"
	"errors"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// newEnvSecretFileCommand builds `bbraft env secret-file list|set|rm`.
func newEnvSecretFileCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "secret-file",
		Short: "Manage the secret files of an environment",
		Long: "A secret file is written into /home/user of every sandbox that gets the\n" +
			"environment. PATH is relative to /home/user. The contents are read from a\n" +
			"file or standard input, never from a flag.",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("env secret-file needs a subcommand: list, set or rm")}
		},
	}
	cmd.AddCommand(newEnvSecretFileListCommand(a), newEnvSecretFileSetCommand(a), newEnvSecretFileRmCommand(a))
	return cmd
}

// envFilesView is the --json of `env secret-file list`.
type envFilesView struct {
	OK          bool   `json:"ok"`
	Type        string `json:"type"`
	Redacted    bool   `json:"redacted"`
	Environment string `json:"environment"`
	SecretFiles any    `json:"secretFiles"`
}

func newEnvSecretFileListCommand(a *App) *cobra.Command {
	var reveal bool
	cmd := &cobra.Command{
		Use:   "list ENV",
		Short: "List the secret files of an environment with their sizes",
		Long: "List the paths and sizes of the secret files. --reveal also prints the\n" +
			"contents exactly as the server holds them.",
		Example: "  bbraft env secret-file list base",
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
				view := envFilesView{OK: true, Type: "environment.secret_files", Redacted: !reveal, Environment: env.Name, SecretFiles: r.SecretFiles}
				if reveal {
					view.SecretFiles = env.SecretFiles
				}
				return a.out.JSONLine(view)
			}
			for i, file := range env.SecretFiles {
				if err := a.out.Humanf("%s (%d B)", file.Path, r.SecretFiles[i].Bytes); err != nil {
					return err
				}
				if reveal {
					if err := a.out.Humanf("%s", file.Contents); err != nil {
						return err
					}
				}
			}
			return nil
		}),
	}
	cmd.Flags().BoolVar(&reveal, "reveal", false, "print the contents too")
	return cmd
}

func newEnvSecretFileSetCommand(a *App) *cobra.Command {
	var fromFile string
	cmd := &cobra.Command{
		Use:   "set ENV PATH --from-file LOCAL",
		Short: "Add or replace one secret file",
		Long: "Add a secret file at PATH (relative to /home/user) or replace the one at\n" +
			"the same path. The contents come from --from-file LOCAL (- is standard\n" +
			"input) and are sent as they are; they must be UTF-8 text. Writes a version.",
		Example: "  bbraft env secret-file set base .config/service-account.json --from-file sa.json",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := checkSecretFilePath(args[1]); err != nil {
				return err
			}
			if fromFile == "" {
				return &UsageError{Err: errors.New("env secret-file set needs --from-file LOCAL (- for standard input)")}
			}
			contents, err := a.newSecretReader().readText(ctx, "--from-file", fromFile, maxSecretFileBytes)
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
			resp, err := client.SetEnvironmentSecretFile(ctx, id, api.SecretFile{Path: args[1], Contents: string(contents)})
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "wrote %s in %s", args[1], args[0])
		}),
	}
	cmd.Flags().StringVar(&fromFile, "from-file", "", "local file holding the contents (- for standard input)")
	return cmd
}

func newEnvSecretFileRmCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "rm ENV PATH",
		Short:   "Remove one secret file",
		Long:    "Remove the secret file at PATH. One that is not there is a not-found error. Writes a version.",
		Example: "  bbraft env secret-file rm base .config/service-account.json",
		Args:    cobra.ExactArgs(2),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := checkSecretFilePath(args[1]); err != nil {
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
			resp, err := client.DeleteEnvironmentSecretFile(ctx, id, args[1])
			if err != nil {
				return err
			}
			return a.printEnvironmentChange(resp, "removed %s from %s", args[1], args[0])
		}),
	}
}

// checkSecretFilePath refuses what the server cannot take at all; the server
// applies the rest of its path rules.
func checkSecretFilePath(path string) error {
	if path == "" || len(path) > environments.MaxSecretPathBytes {
		return &UsageError{Err: fmt.Errorf("PATH must be 1 to %d bytes, relative to /home/user", environments.MaxSecretPathBytes)}
	}
	return nil
}
