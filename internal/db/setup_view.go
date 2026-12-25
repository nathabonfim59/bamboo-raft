package db

// What the API shows of a sandbox's setup: the create's files and script on the
// v1 sandbox (setupStatus, setupError), and everything of the latest start under
// /api/bbraft/sandboxes/{id}/setup. The texts are opened here and go to the
// sandbox's owner only.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SetupOutcome is the end, or the state, of a create's files and script.
type SetupOutcome struct {
	// Status is "" when the create gave neither.
	Status SetupStatus
	// Reason is the server's reason of a failure, "" for a script that failed by
	// itself.
	Reason   string
	ExitCode *int32
	// Text is the cleaned end of the script's stderr, or the files that were not
	// written; "" when there is none.
	Text string
}

// SetupOutcomes returns the outcomes of the create's files and script of the
// given sandboxes of owner, in one query. A sandbox whose create gave neither
// has no entry.
func (s *Store) SetupOutcomes(ctx context.Context, owner uuid.UUID, ids []string) (map[string]SetupOutcome, error) {
	out := make(map[string]SetupOutcome, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT sandbox_id, setup_status, setup_reason, script_exit_code, setup_error_sealed
		FROM sandbox_setup WHERE owner_id = $1 AND sandbox_id = ANY ($2::text[]) AND setup_status IS NOT NULL`,
		owner, ids)
	if err != nil {
		return nil, fmtError("read setup outcomes", err)
	}
	type row struct {
		id      string
		outcome SetupOutcome
		sealed  []byte
	}
	read, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		return x, r.Scan(&x.id, &x.outcome.Status, &x.outcome.Reason, &x.outcome.ExitCode, &x.sealed)
	})
	if err != nil {
		return nil, fmtError("read setup outcomes", err)
	}
	for _, x := range read {
		if x.sealed != nil {
			plain, err := s.openSetup(fieldSetupError, x.sealed, owner, x.id)
			if err != nil {
				return nil, err
			}
			x.outcome.Text = string(plain)
		}
		out[x.id] = x.outcome
	}
	return out, nil
}

// SetupView is everything the latest start of a sandbox did.
type SetupView struct {
	// Step is how far the latest start got; "" for a sandbox that has not
	// started since migration 00026.
	Step SetupStep
	// StepReason is why a start failed.
	StepReason string
	// Create is the create's files and script.
	Create SetupOutcome
	// SecretFiles are the environment's secret files that the start did not
	// write, with the reason.
	SecretFiles  []SetupResult
	Repositories []SetupRepositoryView
}

// SetupRepositoryView is one repository of the latest start.
type SetupRepositoryView struct {
	RepositoryID uuid.UUID
	// FullName is "" when the repository is not registered any more.
	FullName    string
	Directory   string
	CloneStatus CloneStatus
	CloneReason string
	// Script is nil when the version gave the repository none.
	Script *SetupScriptView
}

// SetupScriptView is a repository's setup script in the latest start.
type SetupScriptView struct {
	Status    SetupStatus
	Reason    string
	ExitCode  *int32
	CommandID string
	Text      string
}

// SandboxSetupView reads the setup of a live sandbox of owner. A sandbox without
// a setup row has an empty view; another account's or a deleted one is
// [ErrNotFound].
func (s *Store) SandboxSetupView(ctx context.Context, owner uuid.UUID, sandboxID string) (SetupView, error) {
	if _, err := s.Sandbox(ctx, owner, sandboxID); err != nil {
		return SetupView{}, err
	}
	var out SetupView
	setup, err := s.SandboxSetup(ctx, owner, sandboxID)
	switch {
	case errors.Is(err, ErrNotFound):
		return out, nil
	case err != nil:
		return SetupView{}, err
	}
	out.StepReason, out.SecretFiles = setup.ErrorReason, setup.Results
	if setup.Step != "" && setup.Step != SetupPending {
		out.Step = setup.Step
	}
	outcomes, err := s.SetupOutcomes(ctx, owner, []string{sandboxID})
	if err != nil {
		return SetupView{}, err
	}
	out.Create = outcomes[sandboxID]

	rows, err := s.pool.Query(ctx, `
		SELECT r.repository_id, r.directory, r.clone_status, r.clone_reason, r.script_status, r.script_reason,
			r.script_exit_code, r.script_command_id, r.script_error_sealed
		FROM sandbox_setup_repositories r JOIN sandbox_setup u ON u.sandbox_id = r.sandbox_id
		WHERE r.sandbox_id = $1 AND r.owner_id = $2 AND u.clones_generation IS NOT NULL
		ORDER BY r.position`, sandboxID, owner)
	if err != nil {
		return SetupView{}, fmtError("read setup repositories", err)
	}
	type row struct {
		view      SetupRepositoryView
		status    *SetupStatus
		reason    string
		exit      *int32
		commandID *string
		sealed    []byte
	}
	read, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		return x, r.Scan(&x.view.RepositoryID, &x.view.Directory, &x.view.CloneStatus, &x.view.CloneReason,
			&x.status, &x.reason, &x.exit, &x.commandID, &x.sealed)
	})
	if err != nil {
		return SetupView{}, fmtError("read setup repositories", err)
	}
	repoIDs := make([]uuid.UUID, len(read))
	for i, x := range read {
		repoIDs[i] = x.view.RepositoryID
	}
	known, err := s.SandboxRepositories(ctx, owner, sandboxID, repoIDs)
	if err != nil {
		return SetupView{}, err
	}
	for _, x := range read {
		v := x.view
		if repo, ok := known[v.RepositoryID]; ok {
			v.FullName = repo.FullName
		}
		if x.status != nil {
			v.Script = &SetupScriptView{Status: *x.status, Reason: x.reason, ExitCode: x.exit}
			if x.commandID != nil {
				v.Script.CommandID = *x.commandID
			}
			if x.sealed != nil {
				plain, err := s.openSetup(fieldScriptError, x.sealed, owner, sandboxID)
				if err != nil {
					return SetupView{}, err
				}
				v.Script.Text = string(plain)
			}
		}
		out.Repositories = append(out.Repositories, v)
	}
	return out, nil
}
