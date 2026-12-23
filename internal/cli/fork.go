package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
)

// forkCommandOptions holds the flags of `bbraft fork`.
type forkCommandOptions struct {
	machineType string
	typeSet     bool
	env         []string
	labels      []string
	ttl         int
	ttlSet      bool
	noAutoStop  bool
	failFast    bool
	wait        bool
	// snapshot is the --snapshot id: fork from that snapshot of the sandbox
	// instead of its current state.
	snapshot    string
	snapshotSet bool

	envFlags  sandboxEnvFlags
	envValues sandboxEnvValues
}

// newForkCommand builds `bbraft fork ID [flags]`.
func newForkCommand(a *App) *cobra.Command {
	var opts forkCommandOptions
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "fork ID",
		Short: "Fork a sandbox into a new sandbox on a new snapshot chain",
		Long: `Fork a sandbox into a new sandbox on a new snapshot chain.

Without --snapshot the fork starts from the sandbox as it is now: a running
sandbox is snapshotted first, a stopped one restores its latest snapshot.

With --snapshot SNAPSHOT the fork starts from that snapshot of the sandbox, to
go back to a state from before a crash or a mistake. List the ids with
"bbraft snapshots ID". The sandbox keeps running or stays stopped; it is not
changed.`,
		Example: `  bbraft fork bx_2k7m9p4q
  bbraft fork bx_2k7m9p4q --snapshot 0190a7c2-52c3-7e0a-9b2f-3d2a5c8e1f40 --wait`,
		Args: cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			opts.typeSet = cmd.Flags().Changed("type")
			opts.ttlSet = cmd.Flags().Changed("ttl")
			opts.snapshotSet = cmd.Flags().Changed("snapshot")
			opts.snapshot = strings.TrimSpace(opts.snapshot)
			opts.envFlags.capture(cmd)
			values, err := opts.envFlags.resolve(ctx, a)
			if err != nil {
				return err
			}
			opts.envValues = values
			req, err := opts.request()
			if err != nil {
				return &UsageError{Err: err}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			return a.forkSandbox(ctx, client, args[0], opts.snapshot, opts.wait, req)
		}),
	}
	cmd.Flags().StringVar(&opts.machineType, "type", "", "machine size: small, default, large or xlarge")
	cmd.Flags().StringArrayVarP(&opts.env, "env", "e", nil, "environment variable KEY=VALUE (repeatable; replaces the source env)")
	cmd.Flags().IntVar(&opts.ttl, "ttl", 0, "seconds until the fork auto-stops (1 to 2592000)")
	cmd.Flags().BoolVar(&opts.noAutoStop, "no-auto-stop", false, "turn auto-stop off")
	cmd.Flags().BoolVar(&opts.failFast, "fail-fast", false, "fork only if a machine is ready now")
	cmd.Flags().StringArrayVar(&opts.labels, "label", nil, "label KEY=VALUE (repeatable)")
	cmd.Flags().BoolVar(&opts.wait, "wait", false, "wait until the forked sandbox is ready")
	cmd.Flags().StringVar(&opts.snapshot, "snapshot", "", "fork from this snapshot of the sandbox (an id from \"bbraft snapshots ID\") instead of its current state")
	opts.envFlags.register(cmd, true, true, false)
	return cmd
}

// request validates the fork flags and builds the v1 API request body.
func (o forkCommandOptions) request() (api.ForkSandboxRequest, error) {
	var req api.ForkSandboxRequest
	if o.snapshotSet && o.snapshot == "" {
		return req, errors.New("--snapshot needs a snapshot id (list them with: bbraft snapshots ID)")
	}
	if o.ttlSet && o.noAutoStop {
		return req, errors.New("--ttl and --no-auto-stop cannot be used together")
	}
	if o.typeSet {
		machine, ok := machinetype.Lookup(o.machineType)
		if !ok || o.machineType == "" {
			names := make([]string, 0, len(machinetype.All))
			for _, candidate := range machinetype.All {
				names = append(names, candidate.Name)
			}
			return req, fmt.Errorf("unknown --type %q: use %s", o.machineType, strings.Join(names, ", "))
		}
		req.Type = new(machine.Name)
	}
	if o.ttlSet {
		if o.ttl < minTTLSeconds || o.ttl > maxTTLSeconds {
			return req, fmt.Errorf("--ttl must be between %d and %d seconds", minTTLSeconds, maxTTLSeconds)
		}
		req.TTLSeconds = api.TTLSeconds{Present: true, Value: new(o.ttl)}
	}
	if o.noAutoStop {
		req.TTLSeconds = api.TTLSeconds{Present: true}
	}
	if o.failFast {
		req.FailFast = new(true)
	}
	if len(o.env) > 0 {
		env, err := parseKeyValueFlag("--env", o.env)
		if err != nil {
			return req, err
		}
		req.Env = env
	}
	if len(o.labels) > 0 {
		labels, err := parseKeyValueFlag("--label", o.labels)
		if err != nil {
			return req, err
		}
		req.Labels = labels
	}
	req.Environment = o.envValues.environment
	req.NoEnv = o.envValues.noEnv
	req.Monitoring = o.envValues.monitoring
	return req, nil
}

// parseKeyValueFlag splits repeatable KEY=VALUE flag entries without echoing
// their values in error messages.
func parseKeyValueFlag(flag string, pairs []string) (map[string]string, error) {
	values := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		key, value, ok := strings.Cut(pair, "=")
		if !ok || key == "" {
			return nil, fmt.Errorf("%s value must be KEY=VALUE", flag)
		}
		if strings.ContainsRune(key, '\x00') || strings.ContainsRune(value, '\x00') {
			return nil, fmt.Errorf("%s value contains a NUL byte", flag)
		}
		values[key] = value
	}
	return values, nil
}

// forkSandbox sends the fork request and either reports acceptance or polls
// until the forked sandbox is ready.
func (a *App) forkSandbox(ctx context.Context, client APIClient, sourceID, snapshotID string, wait bool, req api.ForkSandboxRequest) error {
	var (
		response api.SandboxActionResponse
		err      error
	)
	if snapshotID == "" {
		response, err = client.ForkSandbox(ctx, sourceID, req)
	} else {
		if err = a.requireSandboxSnapshot(ctx, client, sourceID, snapshotID); err != nil {
			return err
		}
		response, err = client.ForkSnapshot(ctx, snapshotID, req)
	}
	if err != nil {
		return err
	}
	forkID := response.ID
	if forkID == "" || forkID == sourceID {
		return &CLIError{
			Code:    "invalid_response",
			Message: "fork response did not return a new sandbox id",
		}
	}
	if response.Sandbox != nil && response.Sandbox.ID != "" && response.Sandbox.ID != forkID {
		return &CLIError{
			Code:    "invalid_response",
			Message: "fork response returned mismatched sandbox ids",
		}
	}
	a.setCurrentSandbox(ctx, forkID)
	if !wait {
		if err := ctx.Err(); err != nil {
			return err
		}
		if a.out.JSON {
			return a.out.JSONLine(response)
		}
		return a.out.Humanf("%s", forkID)
	}

	sandbox := api.Sandbox{ID: forkID, State: api.StateProvisioning}
	if response.Sandbox != nil {
		sandbox = *response.Sandbox
		if sandbox.ID == "" {
			sandbox.ID = forkID
		}
		if sandbox.State == "" {
			sandbox.State = api.StateProvisioning
		}
	}
	if err := a.out.Event(
		newCreatedEvent{Event: "created", ID: forkID, State: sandbox.State},
		"created %s (%s)", forkID, sandbox.State,
	); err != nil {
		return err
	}
	if sandbox.State == api.StateReady {
		return a.reportReady(sandbox)
	}
	if err := terminalSandboxError(sandbox); err != nil {
		return err
	}
	return a.waitSandboxReady(ctx, client, sandbox)
}
