package cli

import (
	"context"
	"fmt"
	"strings"
)

// requireSandboxSnapshot proves that snapshotID is one of sandboxID's
// snapshots before a fork from it starts, so a mistyped sandbox or snapshot id
// is named here and the fork is never started from another sandbox's data by
// accident. The server resolves a snapshot by its id alone; this check is the
// CLI's guard that the pair is the one the user meant.
func (a *App) requireSandboxSnapshot(ctx context.Context, client APIClient, sandboxID, snapshotID string) error {
	listed, err := a.listSnapshots(ctx, client, sandboxID, 200, true)
	if err != nil {
		return err
	}
	for _, snapshot := range listed.Snapshots {
		if strings.EqualFold(snapshot.ID, snapshotID) {
			return nil
		}
	}
	return &CLIError{
		Code: "snapshot_not_found",
		Message: fmt.Sprintf("snapshot %s is not a snapshot of sandbox %s: list its snapshots with \"bbraft snapshots %s\"",
			snapshotID, sandboxID, sandboxID),
	}
}
