package db

// The marks of what a start does besides its environment (migration 00029): the
// create's files, once per sandbox, and the clones, once per start. Every write
// here presents the start job's claim, and takes its locks in the order of the
// start: the job, the sandbox, the setup row.

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// EventSandboxCloneFailed is recorded for each repository a start could not
// clone. Its data holds the repository's id and the reason.
const EventSandboxCloneFailed = "sandbox.clone_failed"

// SetupStatus is how far the create's files and script, or a script, got.
type SetupStatus string

// The states of a setup.
const (
	SetupStatusPending SetupStatus = "pending"
	SetupStatusRunning SetupStatus = "running"
	SetupStatusDone    SetupStatus = "done"
	SetupStatusFailed  SetupStatus = "failed"
)

// CloneStatus is how far a start got with one repository.
type CloneStatus string

// The states of a clone. ClonePresent is a repository that an earlier start
// cloned, or the user did.
const (
	ClonePending CloneStatus = "pending"
	CloneRunning CloneStatus = "running"
	CloneMoving  CloneStatus = "moving"
	CloneCloned  CloneStatus = "cloned"
	ClonePresent CloneStatus = "present"
	CloneFailed  CloneStatus = "failed"
)

// The reasons of failed clones that this package sets or reads. The others come
// from git's output and are the worker's.
const (
	// CloneReasonExists: something that is not a clone is at the directory.
	CloneReasonExists = "exists"
	// CloneReasonInvalidName: the name can't be a directory of its own. Only a
	// version stored before that was refused on save has such a repository.
	CloneReasonInvalidName = "invalid_name"
	// CloneReasonNotFound: the repository is not registered any more.
	CloneReasonNotFound = "not_found"
)

// FileReasonNotCloned is the reason of a secret file that was not written because
// the repository it belongs in is not there. The next start that clones it
// writes the file.
const FileReasonNotCloned = "not_cloned"

// ScriptReasonNotCloned is the reason of a repository's script that did not run
// because there is no clone to run it in.
const ScriptReasonNotCloned = "not_cloned"

// setupReasonNeverRun is set by migration 00029: the sandbox was ready before
// its server could use the create's files and script.
const setupReasonNeverRun = "never_run"

// SetupRepository is a repository of a start, without its script.
type SetupRepository struct {
	Position     int
	RepositoryID uuid.UUID
	// Directory is the name under the home directory.
	Directory string
	// URL is empty for a repository that is not registered any more.
	URL    string
	Branch string
	Status CloneStatus
	// Temporary is the directory of a clone that is running or being moved.
	Temporary string
	Reason    string
}

// NeedsClone reports whether the start still has to look at the repository.
func (r SetupRepository) NeedsClone() bool {
	switch r.Status {
	case ClonePending, CloneRunning, CloneMoving:
		return true
	default:
		return false
	}
}

// Missing reports whether the repository should be at its directory and is not.
// Nothing may be written there then: it would make the directory, and the clone
// of a later start would find it in its way. A clone that failed because
// something is there, or that can never be made, holds nothing back.
func (r SetupRepository) Missing() bool {
	return r.NeedsClone() || r.Status == CloneFailed &&
		r.Reason != CloneReasonExists && r.Reason != CloneReasonInvalidName
}

// StartSetup is what a start has to do besides its environment.
type StartSetup struct {
	// FilesPending says that the create's files were not written yet. Their
	// contents come from [Store.SandboxSetupInput].
	FilesPending bool
	// Repositories are the selected ones in the environment's order.
	Repositories []SetupRepository
	// Temporaries are the names of unfinished clones that may be on the disk.
	Temporaries []string
	// ClonesStartedAt is when this start began with them, in database time, and
	// Elapsed how long ago that is. A redelivery continues in the same time.
	ClonesStartedAt time.Time
	Elapsed         time.Duration
}

// setupTx runs fn under a start job's claim with the sandbox locked, while the
// sandbox is still in that start. Its errors are those of
// [Store.BeginEnvironment].
func (s *Store) setupTx(ctx context.Context, op string, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64,
	fn func(ctx context.Context, tx pgx.Tx, sbx Sandbox) error,
) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, op, func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if err := lockJobFenceTx(ctx, tx, claim.JobID, claim.Worker, claim.Token, owner, sandboxID); err != nil {
			return err
		}
		sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		if sbx.LifecycleGeneration != generation || !StartingState(sbx.State) {
			return ErrConflict
		}
		return fn(ctx, tx, sbx)
	})
}

// BeginSetup returns what the start of this lifecycle generation has to do. The
// first call of a generation replaces the repository rows with those of the
// pinned version and starts the time of the clones; every later one, after a
// crash, finds them as they are. It also empties contents that will never be
// used again. Files and a script that a start before left unused stay.
func (s *Store) BeginSetup(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64) (StartSetup, error) {
	sbx, err := s.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		return StartSetup{}, err
	}
	selected, err := s.selectedRepositories(ctx, owner, sbx.EnvironmentVersionID)
	if err != nil {
		return StartSetup{}, err
	}
	var out StartSetup
	err = s.setupTx(ctx, "begin setup", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, locked Sandbox) error {
		out = StartSetup{}
		if !sameVersion(sbx.EnvironmentVersionID, locked.EnvironmentVersionID) {
			return ErrConflict
		}
		// A sandbox from before migration 00026 has no row yet.
		var current *int64
		if err := tx.QueryRow(ctx, `
			INSERT INTO sandbox_setup AS u (sandbox_id, owner_id, lifecycle_generation) VALUES ($1, $2, $3)
			ON CONFLICT (sandbox_id) DO UPDATE SET
				files_sealed = CASE WHEN u.setup_reason <> $4 THEN u.files_sealed END,
				setup_script_sealed = CASE WHEN u.script_finished_at IS NULL THEN u.setup_script_sealed END
			RETURNING clones_generation`,
			sandboxID, owner, generation, setupReasonNeverRun).Scan(&current); err != nil {
			return fmtError("begin setup", err)
		}
		if current == nil || *current != generation {
			if err := replaceSetupRepositoriesTx(ctx, tx, sbx, generation, selected); err != nil {
				return err
			}
		}
		var elapsed float64
		if err := tx.QueryRow(ctx, `
			SELECT files_sealed IS NOT NULL AND files_finished_at IS NULL, clone_temporaries, clones_started_at,
				extract(epoch FROM now() - clones_started_at)::float8
			FROM sandbox_setup WHERE sandbox_id = $1`, sandboxID).
			Scan(&out.FilesPending, &out.Temporaries, &out.ClonesStartedAt, &elapsed); err != nil {
			return fmtError("read setup", err)
		}
		out.Elapsed = max(0, time.Duration(elapsed*float64(time.Second)))
		var err error
		out.Repositories, err = setupRepositories(ctx, tx, sandboxID)
		return err
	})
	if err != nil {
		return StartSetup{}, err
	}
	for i := range out.Repositories {
		r := &out.Repositories[i]
		at := slices.IndexFunc(selected, func(o selectedRepository) bool { return o.id == r.RepositoryID })
		if at >= 0 {
			r.URL, r.Branch = selected[at].url, selected[at].branch
		}
	}
	return out, nil
}

// sameVersion reports whether two pins are the same.
func sameVersion(a, b *uuid.UUID) bool {
	return a == b || a != nil && b != nil && *a == *b
}

// selectedRepository is a repository of a version, with what the account's list
// knows about it.
type selectedRepository struct {
	id                uuid.UUID
	name, url, branch string
	script            bool
}

// selectedRepositories returns the repositories of a version in its order. One
// that is not registered any more has no URL; its id stands in for its name.
func (s *Store) selectedRepositories(ctx context.Context, owner uuid.UUID, version *uuid.UUID) ([]selectedRepository, error) {
	if version == nil {
		return nil, nil
	}
	_, cfg, err := s.EnvironmentVersionConfig(ctx, owner, *version)
	if err != nil || len(cfg.Repositories) == 0 {
		return nil, err
	}
	ids := make([]uuid.UUID, len(cfg.Repositories))
	for i, r := range cfg.Repositories {
		ids[i] = r.RepositoryID
	}
	known, err := s.RepositoriesPresent(ctx, owner, ids)
	if err != nil {
		return nil, err
	}
	out := make([]selectedRepository, len(cfg.Repositories))
	for i, r := range cfg.Repositories {
		out[i] = selectedRepository{id: r.RepositoryID, name: r.RepositoryID.String(), branch: r.BaseBranch, script: r.SetupScript != ""}
		if repo, ok := known[r.RepositoryID]; ok {
			out[i].name, out[i].url = repo.Name, repo.URL
		}
	}
	return out, nil
}

// firstCloneStatus is the state a repository starts with: pending, or failed
// when the list alone says that it can't be cloned. taken holds the directories
// of the repositories before it.
func firstCloneStatus(r selectedRepository, taken map[string]bool) (CloneStatus, string) {
	switch {
	case r.url == "":
		return CloneFailed, CloneReasonNotFound
	case !environments.ValidRepositoryDirectory(r.name):
		return CloneFailed, CloneReasonInvalidName
	case taken[r.name]:
		return CloneFailed, CloneReasonExists
	default:
		return ClonePending, ""
	}
}

// replaceSetupRepositoriesTx begins the clones of a lifecycle generation.
// A script of the start before that still runs in its rows ran in a boot that
// is gone: its record ends as lost.
func replaceSetupRepositoriesTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, generation int64, selected []selectedRepository) error {
	rows, err := tx.Query(ctx, `
		DELETE FROM sandbox_setup_repositories WHERE sandbox_id = $1
		RETURNING CASE WHEN script_claimed_at IS NOT NULL AND script_finished_at IS NULL THEN script_command_id END`, sbx.ID)
	if err != nil {
		return fmtError("replace setup repositories", err)
	}
	running, err := pgx.CollectRows(rows, pgx.RowTo[*string])
	if err != nil {
		return fmtError("replace setup repositories", err)
	}
	var lost []string
	for _, id := range running {
		if id != nil {
			lost = append(lost, *id)
		}
	}
	if err := loseScriptRecordsTx(ctx, tx, sbx.ID, lost...); err != nil {
		return err
	}
	taken := map[string]bool{}
	for i, r := range selected {
		status, reason := firstCloneStatus(r, taken)
		taken[r.name] = true
		var script *SetupStatus
		scriptReason := ""
		if r.script {
			script = new(SetupStatusPending)
			if status == CloneFailed {
				script, scriptReason = new(SetupStatusFailed), ScriptReasonNotCloned
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sandbox_setup_repositories (sandbox_id, position, owner_id, repository_id, version_id, directory,
				clone_status, clone_reason, script_status, script_reason)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
			sbx.ID, i, sbx.OwnerID, r.id, *sbx.EnvironmentVersionID, r.name, status, reason, script, scriptReason); err != nil {
			return fmtError("insert setup repository", err)
		}
		if status == CloneFailed {
			if err := cloneFailedEventTx(ctx, tx, sbx, r.id, reason); err != nil {
				return err
			}
		}
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sandbox_setup SET clones_generation = $2, clones_started_at = now() WHERE sandbox_id = $1`,
		sbx.ID, generation); err != nil {
		return fmtError("begin clones", err)
	}
	return scriptsOpenTx(ctx, tx, sbx.ID)
}

// scriptsOpenTx recomputes whether a script of the sandbox waits or runs.
func scriptsOpenTx(ctx context.Context, tx pgx.Tx, sandboxID string) error {
	if _, err := tx.Exec(ctx, `
		UPDATE sandbox_setup u SET updated_at = now(), scripts_open =
			(setup_script_sealed IS NOT NULL AND script_finished_at IS NULL AND setup_status IN ('pending', 'running'))
			OR EXISTS (SELECT 1 FROM sandbox_setup_repositories r
				WHERE r.sandbox_id = u.sandbox_id AND r.script_status IN ('pending', 'running'))
		WHERE sandbox_id = $1`, sandboxID); err != nil {
		return fmtError("update open scripts", err)
	}
	return nil
}

// setupRepositories reads a sandbox's repository rows, without URL and branch.
func setupRepositories(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, sandboxID string,
) ([]SetupRepository, error) {
	rows, err := q.Query(ctx, `
		SELECT position, repository_id, directory, clone_status, clone_temporary, clone_reason
		FROM sandbox_setup_repositories WHERE sandbox_id = $1 ORDER BY position`, sandboxID)
	if err != nil {
		return nil, fmtError("read setup repositories", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SetupRepository, error) {
		var r SetupRepository
		return r, row.Scan(&r.Position, &r.RepositoryID, &r.Directory, &r.Status, &r.Temporary, &r.Reason)
	})
	if err != nil {
		return nil, fmtError("read setup repositories", err)
	}
	return out, nil
}

// BeginClone records that a repository is cloned into the directory temporary
// from here on, and moves a provisioned sandbox to cloning with its state event.
// A clone that a crash interrupted begins again with another name. Of names that
// could not be removed, the last 64 are kept.
func (s *Store) BeginClone(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int, temporary string) error {
	return s.setupTx(ctx, "begin clone", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, sbx Sandbox) error {
		tag, err := tx.Exec(ctx, `
			UPDATE sandbox_setup_repositories SET clone_status = 'running', clone_temporary = $3
			WHERE sandbox_id = $1 AND position = $2 AND clone_status IN ('pending', 'running', 'moving')`,
			sandboxID, position, temporary)
		if err != nil {
			return fmtError("begin clone", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandbox_setup SET step = 'cloning', updated_at = now(),
				clone_temporaries = (clone_temporaries || $2::text)[greatest(cardinality(clone_temporaries) - 62, 1):]
			WHERE sandbox_id = $1`, sandboxID, temporary); err != nil {
			return fmtError("record clone directory", err)
		}
		if sbx.State != StateProvisioned {
			return nil
		}
		out, err := scanSandbox(tx.QueryRow(ctx, `
			UPDATE sandboxes SET state = 'cloning', version = version + 1, updated_at = now()
			WHERE id = $1 RETURNING `+sandboxCols, sandboxID))
		if err != nil {
			return fmtError("move to cloning", err)
		}
		return insertStateEventTx(ctx, tx, out, sbx.State, EventInput{})
	})
}

// MoveClone records that a finished clone is about to be renamed to its
// directory, so that a crash around the rename can be told from one during git.
func (s *Store) MoveClone(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int) error {
	return s.setupTx(ctx, "move clone", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, _ Sandbox) error {
		tag, err := tx.Exec(ctx, `
			UPDATE sandbox_setup_repositories SET clone_status = 'moving'
			WHERE sandbox_id = $1 AND position = $2 AND clone_status = 'running'`, sandboxID, position)
		if err != nil {
			return fmtError("move clone", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict
		}
		return nil
	})
}

// CloneResult is the end of one clone in one start.
type CloneResult struct {
	// Status is CloneCloned, ClonePresent or CloneFailed.
	Status CloneStatus
	// Reason is a fixed word, set for a failed clone.
	Reason string
}

// FinishClone records the end of a clone, and for a failed one an event. The
// script of a repository that has no clone fails with it. The temporary name
// stays recorded until [Store.ForgetCloneTemporaries].
func (s *Store) FinishClone(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int, r CloneResult) error {
	switch r.Status {
	case CloneCloned, ClonePresent, CloneFailed:
	default:
		return fmt.Errorf("db: finish clone: %q is not an end", r.Status)
	}
	if (r.Status == CloneFailed) != (r.Reason != "") {
		return fmt.Errorf("db: finish clone: status %s with reason %q", r.Status, r.Reason)
	}
	return s.setupTx(ctx, "finish clone", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, sbx Sandbox) error {
		var repository uuid.UUID
		err := tx.QueryRow(ctx, `
			UPDATE sandbox_setup_repositories SET clone_status = $3, clone_temporary = '', clone_reason = $4,
				script_status = CASE WHEN $3 = 'failed' AND script_status IS NOT NULL THEN 'failed' ELSE script_status END,
				script_reason = CASE WHEN $3 = 'failed' AND script_status IS NOT NULL THEN $5 ELSE script_reason END
			WHERE sandbox_id = $1 AND position = $2 AND clone_status IN ('pending', 'running', 'moving')
			RETURNING repository_id`,
			sandboxID, position, string(r.Status), r.Reason, ScriptReasonNotCloned).Scan(&repository)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrConflict
		}
		if err != nil {
			return fmtError("finish clone", err)
		}
		if r.Status == CloneFailed {
			if err := cloneFailedEventTx(ctx, tx, sbx, repository, r.Reason); err != nil {
				return err
			}
		}
		return scriptsOpenTx(ctx, tx, sandboxID)
	})
}

// cloneFailedEventTx records a failed clone: the repository and the fixed
// reason, never git's output.
func cloneFailedEventTx(ctx context.Context, tx pgx.Tx, sbx Sandbox, repository uuid.UUID, reason string) error {
	data, err := jsonMarshal(map[string]string{"repositoryId": repository.String(), "reason": reason})
	if err != nil {
		return err
	}
	return insertEventTx(ctx, tx, sbx, EventInput{Type: EventSandboxCloneFailed, Data: string(data)})
}

// ForgetCloneTemporaries drops the names of directories that are gone from the
// disk: removed, or renamed to their target.
func (s *Store) ForgetCloneTemporaries(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, names []string) error {
	if len(names) == 0 {
		return nil
	}
	return s.setupTx(ctx, "forget clone directories", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, _ Sandbox) error {
		if _, err := tx.Exec(ctx, `
			UPDATE sandbox_setup SET clone_temporaries = ARRAY(
				SELECT name FROM unnest(clone_temporaries) WITH ORDINALITY AS t (name, at)
				WHERE name <> ALL ($2::text[]) ORDER BY at)
			WHERE sandbox_id = $1`, sandboxID, names); err != nil {
			return fmtError("forget clone directories", err)
		}
		return nil
	})
}

// FinishSetupFiles records that the create's files were written, once for the
// life of the sandbox. With a reason they were not, at least one of them: the
// setup failed, text says which, and its script never runs. The contents stay
// sealed until the sandbox is ready, because a first start can lose its disk
// (see [Store.ForgetSetup]); a trigger empties them then.
func (s *Store) FinishSetupFiles(ctx context.Context, claim JobClaim, owner uuid.UUID, sandboxID string, generation int64, reason, text string) error {
	var sealed []byte
	if text != "" {
		var err error
		if sealed, err = s.sealSetup(fieldSetupError, []byte(text), owner, sandboxID); err != nil {
			return err
		}
	}
	return s.setupTx(ctx, "finish setup files", claim, owner, sandboxID, generation, func(ctx context.Context, tx pgx.Tx, _ Sandbox) error {
		tag, err := tx.Exec(ctx, `
			UPDATE sandbox_setup SET files_finished_at = now(), setup_reason = $2, setup_error_sealed = $3,
				setup_status = CASE WHEN $2 <> '' THEN 'failed'
					WHEN setup_script_sealed IS NULL THEN 'done' ELSE 'pending' END
			WHERE sandbox_id = $1 AND files_finished_at IS NULL AND files_sealed IS NOT NULL`,
			sandboxID, reason, sealed)
		if err != nil {
			return fmtError("finish setup files", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict
		}
		return scriptsOpenTx(ctx, tx, sandboxID)
	})
}

// ForgetSetup takes back the marks of a start whose disk is about to be thrown
// away: the next attempt gets a new disk, without the files and the clones. The
// caller holds the sandbox's guard and calls it before the delete, so a crash
// between the two only repeats work. The files of a sandbox that was ready are
// on a disk that is kept or restored, and their contents are gone: their mark
// stays.
func (s *Store) ForgetSetup(ctx context.Context, owner uuid.UUID, sandboxID string) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	return s.runTx(ctx, "forget setup", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// A deleted sandbox's row too: its disk goes the same way.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM sandboxes WHERE id = $1 AND owner_id = $2 FOR UPDATE`, sandboxID, owner); err != nil {
			return fmtError("forget setup lock", err)
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM sandbox_setup_repositories WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner); err != nil {
			return fmtError("forget setup repositories", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandbox_setup SET clones_generation = NULL, clones_started_at = NULL, clone_temporaries = '{}'
			WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner); err != nil {
			return fmtError("forget clones", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandbox_setup SET files_finished_at = NULL, setup_status = 'pending', setup_reason = '', setup_error_sealed = NULL
			WHERE sandbox_id = $1 AND owner_id = $2 AND files_finished_at IS NOT NULL AND files_sealed IS NOT NULL
				AND script_claimed_at IS NULL`, sandboxID, owner); err != nil {
			return fmtError("forget setup files", err)
		}
		return scriptsOpenTx(ctx, tx, sandboxID)
	})
}

// repositoryDirectory is a directory of the home directory that a repository of
// the environment has or should have.
type repositoryDirectory struct {
	name    string
	missing bool
}

// repositoryDirectories returns the directories of a version's repositories, for
// every call that applies it: a start, a repair, an upgrade. missing says that
// nothing may be written there, because the repository is not there yet: its
// clone is still to come or failed, or the version selected it after the last
// start. It is empty for a sandbox that no start of this build looked at: what
// is in force there stays.
func (s *Store) repositoryDirectories(ctx context.Context, owner uuid.UUID, sandboxID string, version *uuid.UUID) ([]repositoryDirectory, error) {
	var looked bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM sandbox_setup WHERE sandbox_id = $1 AND owner_id = $2 AND clones_generation IS NOT NULL)`,
		sandboxID, owner).Scan(&looked); err != nil {
		return nil, fmtError("read clones", err)
	}
	if !looked {
		return nil, nil
	}
	selected, err := s.selectedRepositories(ctx, owner, version)
	if err != nil || len(selected) == 0 {
		return nil, err
	}
	rows, err := setupRepositories(ctx, s.pool, sandboxID)
	if err != nil {
		return nil, err
	}
	taken := map[string]bool{}
	var out []repositoryDirectory
	for _, r := range selected {
		status, reason := firstCloneStatus(r, taken)
		state := SetupRepository{Status: status, Reason: reason}
		if at := slices.IndexFunc(rows, func(o SetupRepository) bool { return o.RepositoryID == r.id }); at >= 0 {
			state = rows[at]
		}
		if r.url == "" || taken[r.name] || reason == CloneReasonInvalidName {
			continue // it has no directory of its own
		}
		taken[r.name] = true
		out = append(out, repositoryDirectory{name: r.name, missing: state.Missing()})
	}
	return out, nil
}

// inDirectory reports whether the relative path p is name or below it.
func inDirectory(p, name string) bool {
	p = path.Clean(p)
	return p == name || strings.HasPrefix(p, name+"/")
}

// respectRepositories takes out of a plan what would get in the way of the
// repositories. Files of a directory whose repository is not there are left out:
// they would make the directory. Files of the others are listed, because a
// repository can bring a link that leads them elsewhere. And a start does not
// scrub inside what it cloned itself: nothing of another environment is there,
// but the repository may have a file at the same path.
func (s *Store) respectRepositories(ctx context.Context, plan *EnvironmentPlan, sbx Sandbox) error {
	if len(plan.Files) > 0 {
		dirs, err := s.repositoryDirectories(ctx, sbx.OwnerID, sbx.ID, sbx.EnvironmentVersionID)
		if err != nil {
			return err
		}
		plan.splitFiles(dirs)
	}
	if len(plan.ScrubPaths) == 0 || !StartingState(sbx.State) {
		return nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.directory FROM sandbox_setup_repositories r JOIN sandbox_setup u ON u.sandbox_id = r.sandbox_id
		WHERE u.sandbox_id = $1 AND u.owner_id = $2 AND u.clones_generation = $3 AND r.clone_status = 'cloned'`,
		sbx.ID, sbx.OwnerID, sbx.LifecycleGeneration)
	if err != nil {
		return fmtError("read cloned directories", err)
	}
	cloned, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmtError("read cloned directories", err)
	}
	plan.ScrubPaths = slices.DeleteFunc(plan.ScrubPaths, func(p string) bool {
		return slices.ContainsFunc(cloned, func(name string) bool { return inDirectory(p, name) })
	})
	return nil
}

// splitFiles moves the files of missing repositories to LeftOut and lists those
// of the others in InRepositories.
func (p *EnvironmentPlan) splitFiles(dirs []repositoryDirectory) {
	var keep []environments.SecretFile
	for _, f := range p.Files {
		at := slices.IndexFunc(dirs, func(d repositoryDirectory) bool { return inDirectory(f.Path, d.name) })
		if at >= 0 && dirs[at].missing {
			p.LeftOut = append(p.LeftOut, SetupResult{Path: f.Path, Reason: FileReasonNotCloned})
			continue
		}
		if at >= 0 {
			p.InRepositories = append(p.InRepositories, f.Path)
		}
		keep = append(keep, f)
	}
	p.Files = keep
}
