package db

// The setup scripts of a ready sandbox (migration 00029): the repositories'
// scripts of the latest start, in the environment's order, then the create's
// own. No job owns them: the lifecycle role's setup loop takes the sandboxes
// that have one due, and every step is a mark of its own, written in one
// transaction: the claim with the process id and the command record before
// StartProcess, the start, the end. A claim is never taken back: a script runs
// at most once. Locks are taken in the order of a start: the sandbox, then the
// setup row.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// SetupScriptCreate is the position of the create's own script; a repository's
// script has its repository's position.
const SetupScriptCreate = -1

// The reasons of failed scripts that the server sets. A script that ran and
// failed by itself has none: its exit code says it.
const (
	// ScriptReasonInterrupted: the sandbox stopped or started again while it
	// ran, or before a claim of an earlier boot was started.
	ScriptReasonInterrupted = "interrupted"
	// ScriptReasonTimedOut: it ran longer than the limit and was killed.
	ScriptReasonTimedOut = "timed_out"
	// ScriptReasonTooLarge: the script and the environment's variables do not
	// fit in one call together. Nothing was started.
	ScriptReasonTooLarge = "too_large"
	// ScriptReasonUnknown: the guest returned a process that is not ours, or
	// one whose end it does not know.
	ScriptReasonUnknown = "unknown"
)

// fieldScriptError is the sealed field of a repository script's error text.
const fieldScriptError = "script_error"

// SetupScript is one setup script of a sandbox and how far it got.
type SetupScript struct {
	// Position is SetupScriptCreate or the repository's position.
	Position     int
	RepositoryID uuid.UUID // zero for the create's
	VersionID    uuid.UUID // the version whose script it is; zero for the create's
	// Directory is the repository's directory under the home directory, "" for
	// the create's, which runs in the home directory.
	Directory   string
	CloneStatus CloneStatus
	Status      SetupStatus
	Reason      string
	// Generation is the lifecycle generation the script belongs to: that of its
	// claim, or for one not yet claimed that of its start.
	Generation int64
	// Claimed, ProcessID and CommandID are the claim; Started that
	// StartProcess answered.
	Claimed   bool
	ClaimedAt time.Time
	// Age is how long ago it was claimed, by the database's clock when the row
	// was read: the time limit of a script is the database's, like every
	// deadline of the lifecycle, never the server's own clock.
	Age       time.Duration
	ProcessID uint32
	CommandID string
	Started   bool
	Finished  bool
}

// SetupScripts is what the setup loop needs to know about one sandbox.
type SetupScripts struct {
	Sandbox Sandbox
	// Scripts are the repositories' in order, then the create's, if any.
	Scripts []SetupScript
	// Open is the row's scripts_open: a script waits or runs.
	Open bool
}

// Next returns the script to look at: the one that runs, else the first that
// waits; nil when there is none.
func (s SetupScripts) Next() *SetupScript {
	for i := range s.Scripts {
		if c := &s.Scripts[i]; c.Claimed && !c.Finished {
			return c
		}
	}
	for i := range s.Scripts {
		if c := &s.Scripts[i]; c.Status == SetupStatusPending && !c.Claimed {
			return c
		}
	}
	return nil
}

// DueSetup names a sandbox whose scripts are due.
type DueSetup struct {
	SandboxID string
	OwnerID   uuid.UUID
}

// DueSetupScripts takes up to limit sandboxes whose scripts are due and moves
// their next look hold ahead, so that another server does not take them
// meanwhile. Rows another server is taking are skipped. A deleted sandbox's are
// never due.
func (s *Store) DueSetupScripts(ctx context.Context, limit int, hold time.Duration) ([]DueSetup, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		UPDATE sandbox_setup u SET script_check_at = now() + make_interval(secs => $2::float8)
		FROM (SELECT d.sandbox_id FROM sandbox_setup d
		      JOIN sandboxes s ON s.id = d.sandbox_id AND s.deleted_at IS NULL
		      WHERE d.scripts_open AND d.script_check_at <= now()
		      ORDER BY d.script_check_at
		      LIMIT $1
		      FOR UPDATE OF d SKIP LOCKED) due
		WHERE u.sandbox_id = due.sandbox_id
		RETURNING u.sandbox_id, u.owner_id`, limit, secondsOf(hold))
	if err != nil {
		return nil, fmtError("take due setup scripts", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (DueSetup, error) {
		var d DueSetup
		return d, row.Scan(&d.SandboxID, &d.OwnerID)
	})
	if err != nil {
		return nil, fmtError("take due setup scripts", err)
	}
	return out, nil
}

// LookAtSetupScriptsIn sets when the sandbox's scripts are looked at next.
func (s *Store) LookAtSetupScriptsIn(ctx context.Context, owner uuid.UUID, sandboxID string, after time.Duration) error {
	if _, err := s.pool.Exec(ctx, `
		UPDATE sandbox_setup SET script_check_at = now() + make_interval(secs => $3::float8)
		WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner, secondsOf(after)); err != nil {
		return fmtError("set setup script check", err)
	}
	return nil
}

// SandboxSetupScripts reads a sandbox's scripts. A deleted sandbox is
// [ErrNotFound].
func (s *Store) SandboxSetupScripts(ctx context.Context, owner uuid.UUID, sandboxID string) (SetupScripts, error) {
	sbx, err := s.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		return SetupScripts{}, err
	}
	out := SetupScripts{Sandbox: sbx}
	var (
		create                  SetupScript
		hasScript               bool
		status                  *string
		claimed, started, ended *time.Time
		processID, scriptGen    *int64
		age                     *int64
		commandID               *string
		filesDone               bool
		clonesGen               *int64
	)
	err = s.pool.QueryRow(ctx, `
		SELECT scripts_open, setup_script_sealed IS NOT NULL, setup_status, setup_reason,
			script_claimed_at, script_started_at, script_finished_at, script_process_id, script_command_id,
			script_generation, files_finished_at IS NOT NULL OR files_sealed IS NULL, clones_generation,
			`+scriptAgeColumn+`
		FROM sandbox_setup WHERE sandbox_id = $1 AND owner_id = $2`, sandboxID, owner).
		Scan(&out.Open, &hasScript, &status, &create.Reason, &claimed, &started, &ended, &processID, &commandID,
			&scriptGen, &filesDone, &clonesGen, &age)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return SetupScripts{}, fmtError("read setup scripts", err)
	}
	if clonesGen != nil {
		rows, err := s.pool.Query(ctx, `
			SELECT position, repository_id, version_id, directory, clone_status, script_status, script_reason,
				script_claimed_at, script_started_at, script_finished_at, script_process_id, script_command_id,
				`+scriptAgeColumn+`
			FROM sandbox_setup_repositories
			WHERE sandbox_id = $1 AND owner_id = $2 AND script_status IS NOT NULL ORDER BY position`, sandboxID, owner)
		if err != nil {
			return SetupScripts{}, fmtError("read repository scripts", err)
		}
		repos, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (SetupScript, error) {
			var (
				r                       SetupScript
				claimed, started, ended *time.Time
				processID, age          *int64
				commandID               *string
			)
			err := row.Scan(&r.Position, &r.RepositoryID, &r.VersionID, &r.Directory, &r.CloneStatus, &r.Status, &r.Reason,
				&claimed, &started, &ended, &processID, &commandID, &age)
			r.Generation = *clonesGen
			r.setClaim(claimed, started, ended, processID, age, commandID)
			return r, err
		})
		if err != nil {
			return SetupScripts{}, fmtError("read repository scripts", err)
		}
		out.Scripts = repos
	}
	// The create's script waits for its files, and a failed file means it never
	// runs (FinishSetupFiles).
	if (hasScript && filesDone || claimed != nil) && status != nil {
		create.Position = SetupScriptCreate
		create.Status = SetupStatus(*status)
		create.Generation = sbx.LifecycleGeneration
		if scriptGen != nil {
			create.Generation = *scriptGen
		}
		create.setClaim(claimed, started, ended, processID, age, commandID)
		out.Scripts = append(out.Scripts, create)
	}
	return out, nil
}

// scriptAgeColumn is a script's Age in microseconds, null while unclaimed.
const scriptAgeColumn = `(extract(epoch FROM now() - script_claimed_at) * 1000000)::bigint`

func (c *SetupScript) setClaim(claimed, started, ended *time.Time, processID, ageMicros *int64, commandID *string) {
	if claimed != nil {
		c.Claimed, c.ClaimedAt = true, *claimed
	}
	if ageMicros != nil {
		c.Age = time.Duration(max(*ageMicros, 0)) * time.Microsecond
	}
	c.Started, c.Finished = started != nil, ended != nil
	if processID != nil {
		c.ProcessID = uint32(*processID)
	}
	if commandID != nil {
		c.CommandID = *commandID
	}
}

// ScriptClaim is a claim of a script before its process is started.
type ScriptClaim struct {
	Position   int
	Generation int64
	// NodeID is the node the caller will call; the claim is refused with
	// [ErrSandboxMoved] when the sandbox is on another one or starting again.
	NodeID string
	// Label is the command record's text: what the history shows instead of the
	// script.
	Label string
	// Monitoring: the sandbox keeps a command history. Without it the claim
	// takes a process id and writes no record.
	Monitoring bool
	// Captured asks the node to journal the output (monitoring and the node's
	// command_output feature).
	Captured bool
}

// ClaimSetupScript is S1: in one transaction it checks that the sandbox is
// ready-ish in the claim's generation on the claim's node, that no other script
// of it runs and that this one still waits, takes the sandbox's next process
// id, writes the command record (with monitoring) and the claim. It returns the
// script with its ids. A script that is not waiting any more is [ErrConflict];
// a sandbox that is not ready-ish [ErrInvalidState].
func (s *Store) ClaimSetupScript(ctx context.Context, owner uuid.UUID, sandboxID string, c ScriptClaim) (SetupScript, error) {
	if owner == uuid.Nil() {
		return SetupScript{}, ErrNoOwner
	}
	label, err := commandTextForRecord(c.Label)
	if err != nil {
		return SetupScript{}, err
	}
	var out SetupScript
	err = s.runTx(ctx, "claim setup script", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		sbx, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID)
		if err != nil {
			return err
		}
		switch {
		case !readyishState(sbx.State):
			return ErrInvalidState
		case sbx.NodeID == nil || *sbx.NodeID != c.NodeID:
			return ErrSandboxMoved
		case sbx.LifecycleGeneration != c.Generation:
			return ErrConflict
		}
		var running bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM sandbox_setup WHERE sandbox_id = $1
			                 AND script_claimed_at IS NOT NULL AND script_finished_at IS NULL)
			    OR EXISTS (SELECT 1 FROM sandbox_setup_repositories WHERE sandbox_id = $1
			                 AND script_claimed_at IS NOT NULL AND script_finished_at IS NULL)
			FROM sandbox_setup WHERE sandbox_id = $1 FOR UPDATE`, sandboxID).Scan(&running); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrConflict
			}
			return fmtError("lock setup", err)
		}
		if running {
			return ErrConflict
		}
		var processID uint32
		commandID := ids.New("cmd_", 12)
		if c.Monitoring {
			rec, err := insertCommandTx(ctx, tx, sbx, owner, label, nil, insertCommandParams{
				SandboxID: sandboxID, Mode: CommandModeProcess, Captured: c.Captured, WithID: true, NodeID: c.NodeID,
			})
			if err != nil {
				return err
			}
			processID, commandID = rec.ProcessID, rec.CommandID
		} else if processID, err = nextCommandIDTx(ctx, tx, sbx); err != nil {
			return err
		}
		var tag interface{ RowsAffected() int64 }
		if c.Position == SetupScriptCreate {
			tag, err = tx.Exec(ctx, `
				UPDATE sandbox_setup SET setup_status = 'running', script_claimed_at = now(), script_generation = $2,
					script_process_id = $3, script_command_id = $4, updated_at = now()
				WHERE sandbox_id = $1 AND script_claimed_at IS NULL AND setup_status = 'pending'
				  AND setup_script_sealed IS NOT NULL AND (files_finished_at IS NOT NULL OR files_sealed IS NULL)`,
				sandboxID, c.Generation, int64(processID), commandID)
		} else {
			tag, err = tx.Exec(ctx, `
				UPDATE sandbox_setup_repositories r SET script_status = 'running', script_claimed_at = now(),
					script_process_id = $3, script_command_id = $4
				FROM sandbox_setup u
				WHERE r.sandbox_id = $1 AND r.position = $2 AND u.sandbox_id = r.sandbox_id
				  AND u.clones_generation = $5 AND r.script_claimed_at IS NULL AND r.script_status = 'pending'
				  AND r.clone_status IN ('cloned', 'present')`,
				sandboxID, c.Position, int64(processID), commandID, c.Generation)
		}
		if err != nil {
			return fmtError("claim setup script", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict // rolls the id and the record back
		}
		out = SetupScript{
			Position: c.Position, Status: SetupStatusRunning, Generation: c.Generation,
			Claimed: true, ClaimedAt: time.Now(), ProcessID: processID, CommandID: commandID,
		}
		return nil
	})
	if err != nil {
		return SetupScript{}, err
	}
	return out, nil
}

// SetupScriptText returns the text of a script that waits or runs: the create's
// is sealed in its row until it ends, a repository's is in its version. An
// empty text is [ErrNotFound].
func (s *Store) SetupScriptText(ctx context.Context, owner uuid.UUID, sandboxID string, script SetupScript) (string, error) {
	if script.Position == SetupScriptCreate {
		var sealed []byte
		err := s.pool.QueryRow(ctx, `
			SELECT setup_script_sealed FROM sandbox_setup WHERE sandbox_id = $1 AND owner_id = $2`,
			sandboxID, owner).Scan(&sealed)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && sealed == nil {
			return "", ErrNotFound
		}
		if err != nil {
			return "", fmtError("read setup script", err)
		}
		plain, err := s.openSetup(fieldSetupScript, sealed, owner, sandboxID)
		if err != nil {
			return "", err
		}
		return string(plain), nil
	}
	_, cfg, err := s.EnvironmentVersionConfig(ctx, owner, script.VersionID)
	if err != nil {
		return "", err
	}
	for _, r := range cfg.Repositories {
		if r.RepositoryID == script.RepositoryID && r.SetupScript != "" {
			return r.SetupScript, nil
		}
	}
	return "", ErrNotFound
}

// SetupScriptStarted is S2: StartProcess answered with our process.
func (s *Store) SetupScriptStarted(ctx context.Context, owner uuid.UUID, sandboxID string, script SetupScript) error {
	table := "sandbox_setup_repositories"
	if script.Position == SetupScriptCreate {
		table = "sandbox_setup"
	}
	if _, err := s.pool.Exec(ctx, `
		UPDATE `+table+` SET script_started_at = COALESCE(script_started_at, now())
		WHERE sandbox_id = $1 AND owner_id = $2 AND script_command_id = $3 AND script_finished_at IS NULL`,
		sandboxID, owner, script.CommandID); err != nil {
		return fmtError("record setup script start", err)
	}
	return nil
}

// ScriptResult is the end of a script.
type ScriptResult struct {
	// Status is SetupStatusDone or SetupStatusFailed.
	Status SetupStatus
	// Reason is one of the ScriptReason words, or "" for a script that failed
	// by itself.
	Reason   string
	ExitCode *int32
	// Error is the cleaned end of its output; "" with monitoring off.
	Error string
}

// FinishSetupScript is S3: the end of a claimed script, or of one that waits
// and will never run (script.CommandID ""). The first end wins; a later one is
// [ErrConflict]. The create's text goes with its end. The next script is due
// at once.
func (s *Store) FinishSetupScript(ctx context.Context, owner uuid.UUID, sandboxID string, script SetupScript, r ScriptResult) error {
	if owner == uuid.Nil() {
		return ErrNoOwner
	}
	if r.Status != SetupStatusDone && r.Status != SetupStatusFailed {
		return fmt.Errorf("db: finish setup script: %q is not an end", r.Status)
	}
	field := fieldScriptError
	if script.Position == SetupScriptCreate {
		field = fieldSetupError
	}
	var sealed []byte
	if r.Error != "" {
		var err error
		if sealed, err = s.sealSetup(field, []byte(r.Error), owner, sandboxID); err != nil {
			return err
		}
	}
	return s.runTx(ctx, "finish setup script", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		if _, err := sandboxRowForUpdateTx(ctx, tx, owner, sandboxID); err != nil {
			return err
		}
		which := `script_command_id = $2 AND script_finished_at IS NULL`
		if script.CommandID == "" {
			which = `script_claimed_at IS NULL AND $2 = ''`
		}
		var (
			tag interface{ RowsAffected() int64 }
			err error
		)
		if script.Position == SetupScriptCreate {
			tag, err = tx.Exec(ctx, `
				UPDATE sandbox_setup SET setup_status = $3, setup_reason = $4, setup_error_sealed = $5,
					script_exit_code = $6, setup_script_sealed = NULL, updated_at = now(),
					script_finished_at = CASE WHEN script_claimed_at IS NOT NULL THEN now() END
				WHERE sandbox_id = $1 AND setup_status IN ('pending', 'running') AND `+which,
				sandboxID, script.CommandID, string(r.Status), r.Reason, sealed, r.ExitCode)
		} else {
			tag, err = tx.Exec(ctx, `
				UPDATE sandbox_setup_repositories SET script_status = $3, script_reason = $4, script_error_sealed = $5,
					script_exit_code = $6,
					script_finished_at = CASE WHEN script_claimed_at IS NOT NULL THEN now() END
				WHERE sandbox_id = $1 AND position = $7 AND script_status IN ('pending', 'running') AND `+which,
				sandboxID, script.CommandID, string(r.Status), r.Reason, sealed, r.ExitCode, script.Position)
		}
		if err != nil {
			return fmtError("finish setup script", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict
		}
		if r.Reason == ScriptReasonInterrupted || r.Reason == ScriptReasonUnknown {
			// Nobody will see the process end: its record ends here.
			if err := loseScriptRecordsTx(ctx, tx, sandboxID, script.CommandID); err != nil {
				return err
			}
		}
		if err := scriptsOpenTx(ctx, tx, sandboxID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE sandbox_setup SET script_check_at = now() WHERE sandbox_id = $1`, sandboxID); err != nil {
			return fmtError("finish setup script", err)
		}
		return nil
	})
}

// loseScriptRecordsTx moves the open command records of scripts that nobody
// will watch any more to lost, as the sweep would later.
func loseScriptRecordsTx(ctx context.Context, tx pgx.Tx, sandboxID string, commandIDs ...string) error {
	if len(commandIDs) == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE command_records SET status = 'lost', exit_code = NULL, signal = NULL, updated_at = now()
		WHERE sandbox_id = $1 AND id = ANY ($2::text[]) AND status IN ('starting', 'running')`,
		sandboxID, commandIDs); err != nil {
		return fmtError("lose setup script records", err)
	}
	return nil
}

// SetupScriptEnv returns the sandbox's variables that are in force in its guest:
// a script's output is cleaned of their values, and a script must fit in one
// call with them. perCall says that they go with every call (a guest agent too
// old for ApplyEnvironment). They never leave the caller.
func (s *Store) SetupScriptEnv(ctx context.Context, owner uuid.UUID, sandboxID string) (env map[string]string, perCall bool, _ error) {
	var (
		delivery EnvDelivery
		version  *uuid.UUID
		sealed   []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT env_delivery, environment_version_id, env_sealed FROM sandboxes
		WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`, sandboxID, owner).Scan(&delivery, &version, &sealed)
	if err != nil {
		return nil, false, errNoRows("read setup env", err)
	}
	if delivery == EnvDeliveryVM {
		env, err := s.DecryptSandboxEnvForNode(ctx, owner, sandboxID)
		return env, false, err
	}
	var plan EnvironmentPlan
	if err := s.fillPlan(ctx, &plan, Sandbox{ID: sandboxID, OwnerID: owner, EnvironmentVersionID: version}, sealed); err != nil {
		return nil, false, err
	}
	return plan.Env, delivery == EnvDeliveryCall, nil
}
