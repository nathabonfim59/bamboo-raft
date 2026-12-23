package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newDeleteCommand builds `bbraft delete ID [--yes] [--wait[=released|gone]]`.
func newDeleteCommand(a *App) *cobra.Command {
	var (
		yes         bool
		wait        string
		waitTimeout time.Duration
	)
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "delete ID",
		Short: "Delete a sandbox",
		Long: "Delete a sandbox. It is gone from the API at once; what it held is erased in the\n" +
			"background, step by step, and each step is proved before it counts. A terminal\n" +
			"is asked to confirm; without one, --yes is needed. Saved snapshots are kept.\n\n" +
			"--wait waits for the erasure:\n" +
			"  --wait, --wait=released  until the VM and its disk are erased from every node\n" +
			"                           that held the sandbox (minutes). The rest goes on.\n" +
			"  --wait=gone              until every step is proved: command output, records,\n" +
			"                           snapshots and the node caches too. The snapshots wait for\n" +
			"                           a collector round, so this can take about a day.\n" +
			"While it waits it prints the time the server expects it to be done. A wait that\n" +
			"ends first, by --wait-timeout (30 minutes, 48 hours for gone) or Ctrl-C, leaves the\n" +
			"deletion running; a timeout exits with status 124. `bbraft deletion status\n" +
			"OPERATION` shows the steps.",
		Example: "  bbraft delete bx_23456789 --yes --wait\n" +
			"  bbraft delete bx_23456789 --yes --wait=gone --wait-timeout 30h",
		Args: cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			id := args[0]
			waiting := cmd.Flags().Changed("wait")
			var level deletionWaitLevel
			if waiting {
				var err error
				if level, err = parseDeletionWaitLevel(wait); err != nil {
					return err
				}
			}
			timeout := a.opts.WaitTimeout
			if level == deletionWaitGone {
				timeout = deletionGoneTimeout
			}
			if cmd.Flags().Changed("wait-timeout") {
				if !waiting {
					return &UsageError{Err: errors.New("--wait-timeout needs --wait")}
				}
				if waitTimeout <= 0 {
					return &UsageError{Err: errors.New("--wait-timeout must be longer than zero")}
				}
				timeout = waitTimeout
			}
			if !yes {
				if !a.out.IsTTY || a.out.ExplicitJSON {
					return &UsageError{Err: fmt.Errorf("refusing to delete %s without --yes when not attached to a terminal", id)}
				}
				confirmed, err := a.confirmDelete(ctx, id)
				if err != nil {
					return err
				}
				if !confirmed {
					return &CLIError{Code: "aborted", Message: "delete cancelled"}
				}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := a.deleteSandboxWhenFree(ctx, client, id)
			if err != nil {
				return err
			}
			if !a.out.JSON {
				if err := a.out.Humanf("%s", deletingLine(id, response.Operation)); err != nil {
					return err
				}
			}
			if !waiting {
				if a.out.JSON {
					return a.out.JSONLine(response)
				}
				return nil
			}
			final, err := a.waitDeletion(ctx, client, response.Operation, id, level, timeout, false)
			if err != nil {
				return deletionTimeoutExit(err)
			}
			if a.out.JSON {
				return a.out.JSONLine(final.answer())
			}
			return a.out.Humanf("%s", deletedLine(id, final))
		}),
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "do not ask for confirmation")
	cmd.Flags().StringVar(&wait, "wait", "", "wait for the erasure: released (the default: the VM and disk are erased) or gone (every step proved)")
	cmd.Flags().Lookup("wait").NoOptDefVal = string(deletionWaitReleased)
	cmd.Flags().DurationVar(&waitTimeout, "wait-timeout", 0, "how long --wait waits before it exits with status 124 (default 30m, 48h for gone)")
	return cmd
}

// deletedLine says what a finished wait proved. Under released it also says
// how many steps are still open, and where to read them.
func deletedLine(id string, r deletionWaitResult) string {
	op := r.Steps.Operation
	if op.Status == api.DeletionCompleted || r.Legacy {
		return "deleted " + id + ": every step is proved"
	}
	open := 0
	for _, s := range r.Steps.Steps {
		if s.Status != "done" {
			open++
		}
	}
	return fmt.Sprintf("released %s: erased from every node; %d step(s) still open, `bbraft deletion status %s` shows them", id, open, escapeControl(op.ID, false))
}

// deleteSandboxWhenFree sends the delete and repeats it only while the sandbox
// is busy, inside the command's wait limit.
func (a *App) deleteSandboxWhenFree(ctx context.Context, client APIClient, id string) (api.DeletionOperationResponse, error) {
	waitCtx, cancel := a.waitContext(ctx)
	defer cancel()
	return retryWhenBusy(waitCtx, a.opts.BusyRetryUnit, func(c context.Context) (api.DeletionOperationResponse, error) {
		return client.DeleteSandbox(c, id)
	})
}

// confirmDelete asks on stderr and reads the answer from stdin.
func (a *App) confirmDelete(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if _, err := fmt.Fprintf(a.opts.Stderr, "Delete sandbox %s? This cannot be undone. Saved snapshots are kept. [y/N] ", id); err != nil {
		return false, errors.New("write confirmation prompt failed")
	}
	line := ""
	err := readWithContext(ctx, a.opts.Stdin, func(r io.Reader) error {
		var readErr error
		line, readErr = bufio.NewReader(r).ReadString('\n')
		return readErr
	})
	if err != nil && !errors.Is(err, io.EOF) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, errors.New("read confirmation failed")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
}
