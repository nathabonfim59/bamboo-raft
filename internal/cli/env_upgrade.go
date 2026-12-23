package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

func newEnvUpgradeCommand(a *App) *cobra.Command {
	var sandboxes []string
	cmd := &cobra.Command{
		Use:   "upgrade ENV [--sandbox ID ...]",
		Short: "Move sandboxes to the latest version of an environment",
		Long: "Move the sandboxes of ENV that are on an older version to its latest\n" +
			"version, read when the request is accepted. Running sandboxes get the new\n" +
			"variables, secret files and git setting at once and are never restarted;\n" +
			"stopped ones apply it when they next resume. --sandbox limits it to those\n" +
			"sandboxes (repeatable, at most 1000).\n\n" +
			"The request waits for the running sandboxes, about two minutes at most.\n" +
			"When some sandbox could not take the version the counts are printed and the\n" +
			"command exits 1 with the code incomplete; repeating it is safe and does the\n" +
			"rest.",
		Example: "  bbraft env upgrade base\n  bbraft env upgrade base --sandbox bx_2k7m9p4q",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if len(sandboxes) > api.MaxUpgradeAgentIDs {
				return &UsageError{Err: fmt.Errorf("--sandbox names more than %d sandboxes", api.MaxUpgradeAgentIDs)}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			id, err := environmentID(ctx, client, args[0])
			if err != nil {
				return err
			}
			var ids []string
			if len(sandboxes) > 0 {
				ids = sandboxes
			}
			waitCtx, cancel := a.waitContext(ctx)
			defer cancel()
			resp, err := retryWhenBusy(waitCtx, a.opts.BusyRetryUnit, func(c context.Context) (api.EnvironmentUpgradeResponse, error) {
				return client.UpgradeEnvironment(c, id, ids)
			})
			if err != nil {
				return err
			}
			if err := a.out.Event(resp, "upgraded %d (%d running, %d stopped), failed %d, version %s",
				resp.Upgraded, resp.UpgradedLive, resp.UpgradedStopped, resp.Failed, resp.LatestVersionID); err != nil {
				return err
			}
			if resp.Failed > 0 {
				return &CLIError{Code: "incomplete", Message: fmt.Sprintf("%d sandbox(es) did not take the new version; run the command again when they are running", resp.Failed)}
			}
			return nil
		}),
	}
	cmd.Flags().StringArrayVar(&sandboxes, "sandbox", nil, "upgrade only this sandbox (repeatable)")
	return cmd
}
