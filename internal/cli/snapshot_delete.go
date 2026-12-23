package cli

import (
	"context"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// newSnapshotDeleteCommand builds `bbraft snapshot delete ID` and
// `bbraft snapshot delete --all SANDBOX`.
func newSnapshotDeleteCommand(a *App) *cobra.Command {
	var (
		yes bool
		all bool
	)
	cmd := &cobra.Command{
		Use:   "delete SNAPSHOT_ID | --all SANDBOX_ID",
		Short: "Permanently delete a snapshot, or every snapshot of a sandbox",
		Long: "Delete one snapshot generation (the ids `bbraft snapshots` lists), or with --all\n" +
			"every snapshot of one sandbox. It cannot be undone. The snapshots are gone from\n" +
			"lists, restores and forks at once; their data is removed in the background once\n" +
			"nothing else reads it, which can take about a day. Forks and saved snapshots made\n" +
			"from them keep the data they read, and the sandbox and its saved snapshots stay.\n\n" +
			"The command prints one deletion operation for each snapshot; follow one with\n" +
			"`bbraft deletion status OPERATION`. A terminal is asked to confirm; without one,\n" +
			"--yes is needed. This is not `snapshot rm`, which removes a saved snapshot name.",
		Example: "  bbraft snapshot delete 0190a5f0-7c3e-7d2a-9b1e-4f6a8c2d1e30\n" +
			"  bbraft snapshot delete --all bx_23456789 --yes",
		Args: cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			target := args[0]
			if err := checkSnapshotDeleteTarget(target, all); err != nil {
				return err
			}
			question := fmt.Sprintf("Delete snapshot %s? This cannot be undone. Forks and saved snapshots made from it keep the data they read.", target)
			if all {
				question = fmt.Sprintf("Delete every snapshot of sandbox %s? This cannot be undone. The sandbox and its saved snapshots stay.", target)
			}
			if err := a.requireConfirmation(ctx, yes, "delete the snapshots", question); err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			if all {
				return a.deleteSandboxSnapshots(ctx, client, target)
			}
			return a.deleteSnapshot(ctx, client, target)
		}),
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "do not ask for confirmation")
	cmd.Flags().BoolVar(&all, "all", false, "the argument is a sandbox id: delete every snapshot of that sandbox")
	return cmd
}

// checkSnapshotDeleteTarget refuses, before anything is sent, an argument that
// cannot name what the command is about to delete: a sandbox id where one
// snapshot is meant (the usual slip) or a snapshot id after --all.
func checkSnapshotDeleteTarget(target string, all bool) error {
	if all {
		if !ids.ValidSandbox(target) {
			return &UsageError{Err: fmt.Errorf("--all takes a sandbox id (bx_...), not %q", escapeControl(cutRunes(target, 80), false))}
		}
		return nil
	}
	if ids.ValidSandbox(target) {
		return &UsageError{Err: fmt.Errorf("%s is a sandbox id: use --all to delete every snapshot of that sandbox", target)}
	}
	if u, err := uuid.Parse(target); err != nil || u.String() != target {
		return &UsageError{Err: fmt.Errorf("%q is not a snapshot id (the ids `bbraft snapshots` lists)", escapeControl(cutRunes(target, 80), false))}
	}
	return nil
}

// requireConfirmation asks before an irreversible delete. With --yes it asks
// nothing; without a terminal, or with an explicit --json, it refuses (exit 2)
// and sends nothing; a terminal answers y or yes to go on.
func (a *App) requireConfirmation(ctx context.Context, yes bool, what, question string) error {
	if yes {
		return nil
	}
	if !a.out.IsTTY || a.out.ExplicitJSON {
		return &UsageError{Err: fmt.Errorf("refusing to %s without --yes when not attached to a terminal", what)}
	}
	confirmed, err := a.confirmYes(ctx, question)
	if err != nil {
		return err
	}
	if !confirmed {
		return &CLIError{Code: "aborted", Message: "delete cancelled"}
	}
	return nil
}

// deleteSnapshot deletes one snapshot and prints its operation.
func (a *App) deleteSnapshot(ctx context.Context, client APIClient, id string) error {
	wait, cancel := a.waitContext(ctx)
	defer cancel()
	resp, err := retryWhenBusy(wait, a.opts.BusyRetryUnit, func(c context.Context) (api.DeletionOperationResponse, error) {
		return client.DeleteSnapshot(c, id)
	})
	if err != nil {
		return a.waitFailure(wait, "the snapshot deletion", err)
	}
	if resp.Operation.Kind != api.DeletionKindSnapshot || resp.Operation.TargetID != id {
		return &CLIError{Code: "invalid_response", Message: "the answer is the deletion of another snapshot"}
	}
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	if err := a.out.Humanf("%s", deletingLine("snapshot "+id, resp.Operation)); err != nil {
		return err
	}
	a.promptf("follow it with: bbraft deletion status %s\n", escapeControl(resp.Operation.ID, false))
	return nil
}

// deleteSandboxSnapshots deletes every snapshot of a sandbox and prints their
// operations.
func (a *App) deleteSandboxSnapshots(ctx context.Context, client APIClient, sandboxID string) error {
	wait, cancel := a.waitContext(ctx)
	defer cancel()
	resp, err := retryWhenBusy(wait, a.opts.BusyRetryUnit, func(c context.Context) (api.DeletionOperationListResponse, error) {
		return client.DeleteSandboxSnapshots(c, sandboxID)
	})
	if err != nil {
		return a.waitFailure(wait, "the snapshot deletions", err)
	}
	for _, op := range resp.Operations {
		if op.Kind != api.DeletionKindSnapshot {
			return &CLIError{Code: "invalid_response", Message: "the answer holds a deletion that is not a snapshot's"}
		}
	}
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	if len(resp.Operations) == 0 {
		return a.out.Humanf("no snapshots to delete for %s", sandboxID)
	}
	for _, op := range resp.Operations {
		if err := a.out.Humanf("%s", deletingLine("snapshot "+escapeControl(op.TargetID, false), op)); err != nil {
			return err
		}
	}
	a.promptf("follow one with: bbraft deletion status OPERATION\n")
	return nil
}

// deletingLine is the line that reports an accepted deletion: what, the
// operation, its status and the time the server expects it to be finished.
func deletingLine(what string, op api.DeletionOperation) string {
	var b strings.Builder
	fmt.Fprintf(&b, "deleting %s (operation %s, %s", what, escapeControl(op.ID, false), escapeControl(string(op.Status), false))
	if op.ExpectedBy != nil {
		b.WriteString(", expected by " + op.ExpectedBy.UTC().Format(time.RFC3339))
	}
	b.WriteString(")")
	return b.String()
}
