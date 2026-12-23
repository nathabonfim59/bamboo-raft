package cli

import (
	"context"
	"fmt"
	"strconv"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// psCommandWidth is how much of a command line the table shows without --full.
const psCommandWidth = 100

// newPsCommand builds `bbraft ps`.
func newPsCommand(a *App) *cobra.Command {
	var full bool
	cmd := &cobra.Command{
		Use:   "ps SANDBOX [--full]",
		Short: "List the processes of a sandbox",
		Long: "List the processes of a sandbox, busiest first. A running sandbox is asked now\n" +
			"(at most 500 processes). A stopped sandbox, or one whose node or guest cannot\n" +
			"answer, gives the last sample kept (the 12 busiest processes of the last 7\n" +
			"days) without the columns only a live list has; a note on standard error says\n" +
			"so. HISTORY is the id of the command record that holds the process's output:\n" +
			"`bbraft history output SANDBOX ID` prints it.\n\n" +
			"Command lines are cut to 100 characters unless --full is given. It fails with\n" +
			"monitoring_off for a sandbox that was made with monitoring off.",
		Example:           "  bbraft ps bx_abc123\n  bbraft ps bx_abc123 --json",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.SandboxProcesses(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.printProcesses(resp, full)
		}),
	}
	cmd.Flags().BoolVar(&full, "full", false, "do not cut the command lines")
	return cmd
}

// printProcesses writes the process table, with a note on standard error when
// the list is a stored sample.
func (a *App) printProcesses(resp api.ProcessListResponse, full bool) error {
	switch {
	case resp.Live:
	case resp.SampledAt == nil:
		a.promptf("not live: no sample younger than 7 days\n")
	default:
		a.promptf("not live: the last sample, taken at %s\n", resp.SampledAt.UTC().Format(time.RFC3339))
	}
	if len(resp.Processes) == 0 {
		return a.out.Humanf("no processes")
	}
	history := false
	for _, p := range resp.Processes {
		if p.CommandID.Value != nil {
			history = true
		}
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	head := "PID\tPPID\tUSER\tCPU%\tMEM(MB)\tSTARTED\t"
	if history {
		head += "HISTORY\t"
	}
	if _, err := fmt.Fprintln(table, head+"COMMAND"); err != nil {
		return err
	}
	for _, p := range resp.Processes {
		command := p.Command
		if !full {
			command = cutRunes(command, psCommandWidth)
		}
		row := fmt.Sprintf("%d\t%s\t%s\t%.1f\t%.1f\t%s\t", p.PID, dash(p.ParentPID), dashString(p.User),
			p.CPUPercent, p.MemoryMB, psStarted(p))
		if history {
			row += dashString(p.CommandID.Value) + "\t"
		}
		if _, err := fmt.Fprintln(table, row+escapeControl(command, false)); err != nil {
			return err
		}
	}
	if err := table.Flush(); err != nil {
		return err
	}
	if resp.Total > len(resp.Processes) {
		return a.out.Humanf("showing %d of %d processes", len(resp.Processes), resp.Total)
	}
	return a.out.Humanf("%d processes", resp.Total)
}

// dash renders an optional number, a dash when the list has none.
func dash(n *int32) string {
	if n == nil {
		return "-"
	}
	return strconv.FormatInt(int64(*n), 10)
}

// dashString renders an optional string, escaped, a dash when it has none.
func dashString(s *string) string {
	if s == nil || *s == "" {
		return "-"
	}
	return escapeControl(cutRunes(*s, 64), false)
}

// psStarted is the start time of a live process, a dash for a stored one.
func psStarted(p api.SandboxProcess) string {
	if p.StartedAt == nil {
		return "-"
	}
	return p.StartedAt.UTC().Format(time.RFC3339)
}
