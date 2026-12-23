package cli

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// sandboxEnvFlags are the flags of new, fork, run and resume that say which
// environment a sandbox starts with and how it is kept. Fork and resume take the
// first three; create-like commands (new, run) take all.
type sandboxEnvFlags struct {
	environment     string
	noEnv           bool
	monitoring      bool
	snapshots       bool
	setupScriptFile string
	files           []string

	// Set by capture: whether the flag was on the command line, so that a value
	// that is not given is left out of the request instead of sent as false.
	environmentSet bool
	monitoringSet  bool
	snapshotsSet   bool
}

// register adds the flags to cmd. withCreate adds the ones only a create takes.
func (f *sandboxEnvFlags) register(cmd *cobra.Command, withEnvironment, withMonitoring, withCreate bool) {
	if withEnvironment {
		cmd.Flags().StringVar(&f.environment, "environment", "", "environment name (default: the account's default environment)")
		cmd.Flags().BoolVar(&f.noEnv, "no-env", false, "start without any environment; it wins over --environment")
	}
	if withMonitoring {
		cmd.Flags().BoolVar(&f.monitoring, "monitoring", true, "keep command output, process lists and samples; --monitoring=false keeps none")
	}
	if withCreate {
		cmd.Flags().BoolVar(&f.snapshots, "snapshots", true, "keep snapshots; --snapshots=false keeps none")
		cmd.Flags().StringVar(&f.setupScriptFile, "setup-script-file", "", "file holding a script to run once after the first start (- for standard input)")
		cmd.Flags().StringArrayVar(&f.files, "file", nil, "write a local file into the sandbox: REMOTE=LOCAL, REMOTE under /home/user (relative paths are) or /tmp (repeatable)")
	}
}

// capture records which flags were given.
func (f *sandboxEnvFlags) capture(cmd *cobra.Command) {
	f.environmentSet = cmd.Flags().Changed("environment")
	f.monitoringSet = cmd.Flags().Changed("monitoring")
	f.snapshotsSet = cmd.Flags().Changed("snapshots")
}

// validate refuses a command line that says two things at once.
func (f *sandboxEnvFlags) validate() error {
	if f.noEnv && f.environmentSet {
		return errors.New("--no-env and --environment cannot be used together")
	}
	if f.environmentSet {
		if err := environments.ValidateName(f.environment); err != nil {
			return fmt.Errorf("--environment: 1 to %d letters, digits, dots, hyphens or underscores", environments.MaxNameLength)
		}
	}
	if f.setupScriptFile != "" && f.setupScriptFile == stdinName && slicesContainsStdin(f.files) {
		return errors.New("standard input is used by both --setup-script-file and --file")
	}
	return nil
}

// slicesContainsStdin reports whether a REMOTE=LOCAL pair reads standard input.
func slicesContainsStdin(pairs []string) bool {
	for _, pair := range pairs {
		if _, local, ok := strings.Cut(pair, "="); ok && local == stdinName {
			return true
		}
	}
	return false
}

// sandboxEnvValues is what the flags put into a request, read and checked.
type sandboxEnvValues struct {
	environment *string
	noEnv       *bool
	monitoring  *bool
	snapshots   *bool
	setupScript *string
	files       []api.CreateSandboxFile
}

// resolve checks the flags and reads the script and the files, which are
// secrets: they are held for the request and never printed. Every failure is a
// usage error, before any request.
func (f *sandboxEnvFlags) resolve(ctx context.Context, a *App) (sandboxEnvValues, error) {
	var v sandboxEnvValues
	if err := f.validate(); err != nil {
		return v, &UsageError{Err: err}
	}
	if f.environmentSet {
		v.environment = new(f.environment)
	}
	if f.noEnv {
		v.noEnv = new(true)
	}
	if f.monitoringSet {
		v.monitoring = new(f.monitoring)
	}
	if f.snapshotsSet {
		v.snapshots = new(f.snapshots)
	}
	reader := a.newSecretReader()
	if f.setupScriptFile != "" {
		script, err := reader.setupScript(ctx, "--setup-script-file", f.setupScriptFile)
		if err != nil {
			return v, err
		}
		v.setupScript = &script
	}
	if len(f.files) > 0 {
		files, err := readCreateFiles(ctx, reader, f.files)
		if err != nil {
			return v, err
		}
		v.files = files
	}
	return v, nil
}

// readCreateFiles reads the REMOTE=LOCAL pairs of --file within the limits of the
// create request: the number of files, their size together, REMOTE under
// /home/user or /tmp and no path twice. Text goes as utf8, anything else as
// base64.
func readCreateFiles(ctx context.Context, reader *secretReader, pairs []string) ([]api.CreateSandboxFile, error) {
	if len(pairs) > api.MaxCreateFiles {
		return nil, &UsageError{Err: fmt.Errorf("--file: at most %d files", api.MaxCreateFiles)}
	}
	files := make([]api.CreateSandboxFile, 0, len(pairs))
	seen := make(map[string]bool, len(pairs))
	total := 0
	for i, pair := range pairs {
		flag := fmt.Sprintf("--file #%d", i+1)
		remote, local, ok := strings.Cut(pair, "=")
		if !ok || remote == "" || local == "" {
			return nil, &UsageError{Err: fmt.Errorf("%s must be REMOTE=LOCAL", flag)}
		}
		// The server's own rule: a relative path is under /home/user, and the
		// result must be a file under /home/user or /tmp.
		clean, ok := api.CreateFilePath(remote)
		if !ok {
			return nil, &UsageError{Err: fmt.Errorf("%s: REMOTE must be a file under /home/user or /tmp (a relative path is under /home/user)", flag)}
		}
		if seen[clean] {
			return nil, &UsageError{Err: fmt.Errorf("%s: the remote path is listed twice", flag)}
		}
		seen[clean] = true
		data, err := reader.readFile(ctx, flag, local, api.MaxCreateFilesBytes)
		if err != nil {
			return nil, err
		}
		if total += len(data); total > api.MaxCreateFilesBytes {
			return nil, &UsageError{Err: fmt.Errorf("--file: more than %d bytes together", api.MaxCreateFilesBytes)}
		}
		file := api.CreateSandboxFile{Path: clean}
		if utf8.Valid(data) {
			file.Content = string(data)
		} else {
			file.Content = base64.StdEncoding.EncodeToString(data)
			file.Encoding = string(api.FileEncodingBase64)
		}
		files = append(files, file)
	}
	return files, nil
}
