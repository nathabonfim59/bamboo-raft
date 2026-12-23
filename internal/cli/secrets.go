package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// newSecretsCommand builds `bbraft secrets show|set`: the variables and secret
// files of the default environment.
func newSecretsCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "secrets",
		Short: "Show or replace the variables and secret files of the default environment",
		Long: "The shortcut for the default environment's variables and secret files, with\n" +
			"a push to the sandboxes that are running. For one variable or one file, or\n" +
			"another environment, use \"bbraft env var\" and \"bbraft env secret-file\".",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("secrets needs a subcommand: show or set")}
		},
	}
	cmd.AddCommand(newSecretsShowCommand(a), newSecretsSetCommand(a))
	return cmd
}

// secretsView is what `secrets show` and `secrets set` print in --json: the
// answer without contents.
type secretsView struct {
	OK               bool               `json:"ok"`
	Type             string             `json:"type"`
	Success          *bool              `json:"success,omitzero"`
	Redacted         bool               `json:"redacted"`
	EnvironmentID    string             `json:"environmentId"`
	SubenvironmentID string             `json:"subenvironmentId"`
	Variables        []string           `json:"variables"`
	VariableCount    *int               `json:"variableCount"`
	SecretFiles      []redactedFile     `json:"secretFiles"`
	Pushed           *api.SecretsPushed `json:"pushed,omitzero"`
}

// redactSecrets drops the contents of a /secrets answer.
func redactSecrets(resp api.SecretsResponse) secretsView {
	names, ok := variableNames(resp.EnvContents)
	view := secretsView{
		OK: true, Type: resp.Type, Success: resp.Success, Redacted: true,
		EnvironmentID: resp.EnvironmentID, SubenvironmentID: resp.SubenvironmentID,
		Variables: names, SecretFiles: make([]redactedFile, 0, len(resp.SecretFiles)), Pushed: resp.Pushed,
	}
	if ok {
		view.VariableCount = new(len(names))
	}
	for _, f := range resp.SecretFiles {
		view.SecretFiles = append(view.SecretFiles, redactedFile{Path: f.Path, Bytes: len(f.Contents)})
	}
	return view
}

func newSecretsShowCommand(a *App) *cobra.Command {
	var reveal bool
	cmd := &cobra.Command{
		Use:   "show",
		Short: "Show the default environment's variable names and secret file paths",
		Long: "Show the names of the variables and the paths and sizes of the secret files\n" +
			"of the default environment. --reveal prints the contents as the server holds them.",
		Example: "  bbraft secrets show",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.GetSecrets(ctx)
			if err != nil {
				return err
			}
			if a.out.JSON {
				if reveal {
					return a.out.JSONLine(resp)
				}
				return a.out.JSONLine(redactSecrets(resp))
			}
			view := redactSecrets(resp)
			if view.VariableCount != nil {
				if err := a.out.Humanf("variables (%d): %s", *view.VariableCount, strings.Join(view.Variables, ", ")); err != nil {
					return err
				}
			} else if err := a.out.Humanf("variables: the text does not parse as a dotenv file"); err != nil {
				return err
			}
			for _, f := range view.SecretFiles {
				if err := a.out.Humanf("secret file %s (%d B)", f.Path, f.Bytes); err != nil {
					return err
				}
			}
			if reveal {
				if _, err := io.WriteString(a.out.Stdout, "\n--- variables (dotenv text) ---\n"+resp.EnvContents+"\n"); err != nil {
					return err
				}
				for _, f := range resp.SecretFiles {
					if _, err := io.WriteString(a.out.Stdout, "--- secret file "+f.Path+" ---\n"+f.Contents+"\n"); err != nil {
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

func newSecretsSetCommand(a *App) *cobra.Command {
	var (
		envFile     string
		secretFiles []string
		clearEnv    bool
		clearFiles  bool
	)
	cmd := &cobra.Command{
		Use:   "set [--env-file PATH] [--secret-file REMOTE=LOCAL ...] [--clear-env] [--clear-secret-files]",
		Short: "Replace the variables and/or secret files of the default environment and push them",
		Long: "Replace the variables (--env-file, a .env file) and the secret files\n" +
			"(--secret-file REMOTE=LOCAL, repeatable; REMOTE is relative to /home/user and\n" +
			"LOCAL is a file, or - for standard input) of the default environment, and\n" +
			"push the new version to the sandboxes that are running. The files given\n" +
			"replace every secret file the environment has.\n\n" +
			"The server replaces both members at once. A member you do not give is kept:\n" +
			"this command reads it and sends it back, so an edit made to it between the\n" +
			"read and the write is overwritten. Give both members and nothing is read.\n" +
			"--clear-env and --clear-secret-files empty a member on purpose.\n\n" +
			"When the version is saved but a running sandbox did not get it, or the server\n" +
			"could not tell, the result is printed and the command exits 1 with the code\n" +
			"incomplete; \"bbraft env upgrade\" or repeating this reaches the rest.",
		Example: "  bbraft secrets set --env-file .env\n" +
			"  bbraft secrets set --secret-file .config/sa.json=./sa.json --clear-env",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			if envFile == "" && len(secretFiles) == 0 && !clearEnv && !clearFiles {
				return &UsageError{Err: errors.New("secrets set needs --env-file, --secret-file, --clear-env or --clear-secret-files")}
			}
			if envFile != "" && clearEnv {
				return &UsageError{Err: errors.New("--env-file and --clear-env cannot be used together")}
			}
			if len(secretFiles) > 0 && clearFiles {
				return &UsageError{Err: errors.New("--secret-file and --clear-secret-files cannot be used together")}
			}
			reader := a.newSecretReader()
			req := secretsRequest{SecretFiles: []api.SecretFile{}}
			haveEnv := envFile != "" || clearEnv
			haveFiles := len(secretFiles) > 0 || clearFiles
			if envFile != "" {
				text, err := reader.readText(ctx, "--env-file", envFile, maxEnvFileBytes)
				if err != nil {
					return err
				}
				req.EnvContents = string(text)
			}
			if len(secretFiles) > 0 {
				files, err := readSecretFileArgs(ctx, reader, secretFiles)
				if err != nil {
					return err
				}
				req.SecretFiles = files
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			if !haveEnv || !haveFiles {
				current, err := client.GetSecrets(ctx)
				if err != nil {
					return err
				}
				if !haveEnv {
					req.EnvContents = current.EnvContents
				}
				if !haveFiles && current.SecretFiles != nil {
					req.SecretFiles = current.SecretFiles
				}
			}
			resp, err := client.SetSecrets(ctx, req)
			if err != nil {
				return err
			}
			return a.reportSecretsPush(resp)
		}),
	}
	cmd.Flags().StringVar(&envFile, "env-file", "", "the .env file for the variables (- for standard input)")
	cmd.Flags().StringArrayVar(&secretFiles, "secret-file", nil, "secret file REMOTE=LOCAL, REMOTE relative to /home/user (repeatable)")
	cmd.Flags().BoolVar(&clearEnv, "clear-env", false, "empty the variables")
	cmd.Flags().BoolVar(&clearFiles, "clear-secret-files", false, "remove every secret file")
	return cmd
}

// readSecretFileArgs reads the REMOTE=LOCAL pairs, within the server's limits:
// the number of files, their size together and no path twice. Errors name the
// option and the index, never a path's contents.
func readSecretFileArgs(ctx context.Context, reader *secretReader, pairs []string) ([]api.SecretFile, error) {
	if len(pairs) > environments.MaxSecretFiles {
		return nil, &UsageError{Err: fmt.Errorf("--secret-file: at most %d files", environments.MaxSecretFiles)}
	}
	files := make([]api.SecretFile, 0, len(pairs))
	total := 0
	for i, pair := range pairs {
		remote, local, ok := strings.Cut(pair, "=")
		if !ok || remote == "" || local == "" {
			return nil, &UsageError{Err: fmt.Errorf("--secret-file #%d must be REMOTE=LOCAL", i+1)}
		}
		if err := checkSecretFilePath(remote); err != nil {
			return nil, err
		}
		if slices.ContainsFunc(files, func(f api.SecretFile) bool { return f.Path == remote }) {
			return nil, &UsageError{Err: fmt.Errorf("--secret-file #%d: the remote path is listed twice", i+1)}
		}
		data, err := reader.readText(ctx, fmt.Sprintf("--secret-file #%d", i+1), local, environments.MaxSecretFilesBytes)
		if err != nil {
			return nil, err
		}
		if total += len(data); total > environments.MaxSecretFilesBytes {
			return nil, &UsageError{Err: fmt.Errorf("--secret-file: more than %d bytes of contents together", environments.MaxSecretFilesBytes)}
		}
		files = append(files, api.SecretFile{Path: remote, Contents: string(data)})
	}
	return files, nil
}

// reportSecretsPush prints the answer of a replacement and turns "not everywhere"
// into the incomplete error. An absent pushed member is "not known", never zero.
func (a *App) reportSecretsPush(resp api.SecretsResponse) error {
	var (
		line       string
		incomplete string
	)
	switch {
	case resp.Pushed == nil:
		line = "saved; the server could not tell how many running sandboxes got it"
		incomplete = "the server could not tell whether the running sandboxes got the new version"
	case resp.Pushed.Failed > 0:
		line = fmt.Sprintf("saved; pushed to %d running sandbox(es), %d failed", resp.Pushed.Updated, resp.Pushed.Failed)
		incomplete = fmt.Sprintf("%d running sandbox(es) did not get the new version", resp.Pushed.Failed)
	default:
		line = fmt.Sprintf("saved; pushed to %d running sandbox(es)", resp.Pushed.Updated)
	}
	var err error
	if a.out.JSON {
		err = a.out.JSONLine(redactSecrets(resp))
	} else {
		err = a.out.Humanf("%s", line)
	}
	if err != nil {
		return err
	}
	if incomplete != "" {
		return &CLIError{Code: "incomplete", Message: incomplete + "; the version is saved, run \"bbraft env upgrade\" or repeat the command"}
	}
	return nil
}
