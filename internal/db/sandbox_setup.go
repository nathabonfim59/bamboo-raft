package db

// sandbox_setup: the steps of a sandbox's latest start, and what the create gave
// it to do once. Files, the setup script and the results are sealed with the
// install data key; the AAD binds field, owner and sandbox.

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// SetupStep is how far a start got.
type SetupStep string

// The steps of a start, in order. A start that begins again goes back to
// SetupApplying.
const (
	SetupPending  SetupStep = "pending"
	SetupApplying SetupStep = "applying"
	SetupApplied  SetupStep = "applied"
	SetupFiles    SetupStep = "files"
	SetupCloning  SetupStep = "cloning"
	SetupDone     SetupStep = "done"
	SetupFailed   SetupStep = "failed"
)

// environmentApplied reports whether the step is past the environment.
func (s SetupStep) environmentApplied() bool {
	switch s {
	case SetupApplied, SetupFiles, SetupCloning, SetupDone:
		return true
	default:
		return false
	}
}

// SetupResult is one secret file that was not written. Path is one of the
// account's own secret files, never one of a disk record.
type SetupResult struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// SandboxSetup is a sandbox's setup row without the files and the script.
type SandboxSetup struct {
	LifecycleGeneration int64
	Step                SetupStep
	ErrorReason         string
	Results             []SetupResult
	HasFiles, HasScript bool
}

// EnvironmentInForce reports whether the environment was recorded as applied in
// the boot of this lifecycle generation.
func (s SandboxSetup) EnvironmentInForce(generation int64) bool {
	return s.LifecycleGeneration == generation && s.Step.environmentApplied()
}

// Field names of the sealed contents. They are part of the AAD.
const (
	fieldSetupResults = "setup_results"
	fieldSetupFiles   = "setup_files"
	fieldSetupScript  = "setup_script"
	fieldSetupError   = "setup_error"
)

// errSetupEncode and errSetupDecode replace the errors of the JSON codec, which
// may echo contents.
var (
	errSetupEncode = errors.New("db: sandbox setup encoding failed")
	errSetupDecode = errors.New("db: sealed sandbox setup is malformed")
)

// sealSetup seals one field of a setup row.
func (s *Store) sealSetup(field string, plain []byte, owner uuid.UUID, sandboxID string) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	sealed, err := s.env.seal(plain, aad(owner, sandboxID, field))
	if err != nil {
		return nil, fmt.Errorf("db: seal %s: %w", field, err)
	}
	return sealed, nil
}

// openSetup opens one field of a setup row.
func (s *Store) openSetup(field string, sealed []byte, owner uuid.UUID, sandboxID string) ([]byte, error) {
	if s.env.gcm == nil {
		return nil, errStoreNotMigrated
	}
	plain, err := s.env.open(sealed, aad(owner, sandboxID, field))
	if err != nil {
		return nil, fmt.Errorf("db: open %s: %w", field, err)
	}
	return plain, nil
}

// sealResults seals the results; none is nil.
func (s *Store) sealResults(results []SetupResult, owner uuid.UUID, sandboxID string) ([]byte, error) {
	if len(results) == 0 {
		return nil, nil
	}
	plain, err := jsonMarshal(results)
	if err != nil {
		return nil, errSetupEncode
	}
	return s.sealSetup(fieldSetupResults, plain, owner, sandboxID)
}

// insertSetupTx writes the setup row of a new sandbox with what its first start
// has to do.
func (s *Store) insertSetupTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, in SetupInput) error {
	var files, script []byte
	if len(in.Files) > 0 {
		plain, err := jsonMarshal(in.Files)
		if err != nil {
			return errSetupEncode
		}
		if files, err = s.sealSetup(fieldSetupFiles, plain, owner, sandboxID); err != nil {
			return err
		}
	}
	if in.Script != "" {
		var err error
		if script, err = s.sealSetup(fieldSetupScript, []byte(in.Script), owner, sandboxID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO sandbox_setup (sandbox_id, owner_id, files_sealed, setup_script_sealed, setup_status, scripts_open)
		VALUES ($1, $2, $3, $4, CASE WHEN $5 THEN 'pending' END, $6)`,
		sandboxID, owner, files, script, files != nil || script != nil, script != nil); err != nil {
		return fmtError("insert sandbox setup", err)
	}
	return nil
}

// setupStepTx moves the setup row to a step of a lifecycle generation. A sandbox
// from before migration 00026 has no row yet. A new generation starts without
// the results of the one before.
func setupStepTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string, generation int64, step SetupStep, reason string) error {
	if _, err := tx.Exec(ctx, `
		INSERT INTO sandbox_setup AS s (sandbox_id, owner_id, lifecycle_generation, step, error_reason)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (sandbox_id) DO UPDATE SET
			results_sealed = CASE WHEN s.lifecycle_generation = excluded.lifecycle_generation THEN s.results_sealed END,
			lifecycle_generation = excluded.lifecycle_generation,
			step = excluded.step, error_reason = excluded.error_reason, updated_at = now()`,
		sandboxID, owner, generation, step, reason); err != nil {
		return fmtError("sandbox setup step", err)
	}
	return nil
}

// SandboxSetup returns the setup row of a live sandbox, and [ErrNotFound] when it
// has none (it did not start since migration 00026).
func (s *Store) SandboxSetup(ctx context.Context, owner uuid.UUID, sandboxID string) (SandboxSetup, error) {
	var (
		out    SandboxSetup
		sealed []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT u.lifecycle_generation, u.step, u.error_reason, u.results_sealed,
			u.files_sealed IS NOT NULL, u.setup_script_sealed IS NOT NULL
		FROM sandbox_setup u JOIN sandboxes s ON s.id = u.sandbox_id
		WHERE u.sandbox_id = $1 AND u.owner_id = $2 AND s.deleted_at IS NULL`, sandboxID, owner).
		Scan(&out.LifecycleGeneration, &out.Step, &out.ErrorReason, &sealed, &out.HasFiles, &out.HasScript)
	if err != nil {
		return SandboxSetup{}, errNoRows("read sandbox setup", err)
	}
	if sealed != nil {
		plain, err := s.openSetup(fieldSetupResults, sealed, owner, sandboxID)
		if err != nil {
			return SandboxSetup{}, err
		}
		if err := jsonUnmarshal(plain, &out.Results); err != nil {
			return SandboxSetup{}, errSetupDecode
		}
	}
	return out, nil
}

// SandboxSetupInput opens the files and the script the first start of a sandbox
// still has to use. Both are empty once used, or when the create gave none.
func (s *Store) SandboxSetupInput(ctx context.Context, owner uuid.UUID, sandboxID string) (SetupInput, error) {
	var files, script []byte
	err := s.pool.QueryRow(ctx, `
		SELECT files_sealed, setup_script_sealed FROM sandbox_setup
		WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner).Scan(&files, &script)
	if err != nil {
		return SetupInput{}, errNoRows("read sandbox setup input", err)
	}
	var out SetupInput
	if files != nil {
		plain, err := s.openSetup(fieldSetupFiles, files, owner, sandboxID)
		if err != nil {
			return SetupInput{}, err
		}
		if err := jsonUnmarshal(plain, &out.Files); err != nil {
			return SetupInput{}, errSetupDecode
		}
	}
	if script != nil {
		plain, err := s.openSetup(fieldSetupScript, script, owner, sandboxID)
		if err != nil {
			return SetupInput{}, err
		}
		out.Script = string(plain)
	}
	return out, nil
}
