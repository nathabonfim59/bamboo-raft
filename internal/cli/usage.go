package cli

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// newUsageCommand builds `bbraft usage ID`.
func newUsageCommand(a *App) *cobra.Command {
	var since, until string
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "usage ID",
		Short: "Show the machine time one sandbox used and its cost",
		Long: "Show the machine time one sandbox used, running or stopped, and its\n" +
			"cost: for its whole life, or inside the window --since and --until\n" +
			"give. The time is billable seconds, the size's multiplier applied. The\n" +
			"cost is 0 on a server that has no price.",
		Example: "  bbraft usage bx_23456789\n" +
			"  bbraft usage bx_23456789 --since 2026-12-01 --until 2027-01-01\n" +
			"  bbraft usage bx_23456789 --json",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !ids.ValidSandbox(args[0]) {
				return &UsageError{Err: fmt.Errorf("invalid sandbox id %q", args[0])}
			}
			// The server reads the times and refuses what it cannot.
			query := url.Values{}
			if cmd.Flags().Changed("since") {
				query.Set("since", since)
			}
			if cmd.Flags().Changed("until") {
				query.Set("until", until)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.SandboxUsage(ctx, args[0], query)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.printSandboxUsage(response)
		}),
	}
	cmd.Flags().StringVar(&since, "since", "", "count from this time: ISO 8601, a date or Unix seconds (default: the sandbox's creation)")
	cmd.Flags().StringVar(&until, "until", "", "count up to this time, in the same forms (default: now)")
	return cmd
}

// printSandboxUsage writes the human usage of one sandbox.
func (a *App) printSandboxUsage(u api.SandboxUsageResponse) error {
	cost := "$0 (this server has no price set)"
	if u.SecondsPerDollar > 0 {
		cost = fmt.Sprintf("$%.4f", u.Dollars)
	}
	running := "no"
	if u.Running {
		running = "yes"
	}
	return a.out.Humanf("%s", strings.Join([]string{
		"sandbox:      " + escapeControl(u.SandboxID, false),
		fmt.Sprintf("type:         %s (x%s)", escapeControl(u.SandboxType, false), strconv.FormatFloat(u.BillingMultiplier, 'g', 4, 64)),
		fmt.Sprintf("machine time: %dh %dm %ds (%d billable seconds)", u.Seconds/3600, u.Seconds/60%60, u.Seconds%60, u.Seconds),
		"cost:         " + cost,
		fmt.Sprintf("window:       %s to %s", formatTime(u.Since), formatTime(u.Until)),
		"running:      " + running,
	}, "\n"))
}
