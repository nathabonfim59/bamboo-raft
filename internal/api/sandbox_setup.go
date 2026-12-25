package api

// The setup of a sandbox: setupStatus and setupError of the v1 sandbox, about the
// create's files and setupScript only, and the extension
// GET /api/bbraft/sandboxes/{sandboxId}/setup with everything of the latest
// start (api/bbraft-ext.yaml). Reasons this build does not know show as
// "unknown". The texts are the cleaned ends of outputs, never git's. In an
// organization's sandbox they are its creator's alone: the others see
// setupStatus, no setupError and no extension.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// PathSandboxSetup is the extension route of a sandbox's setup.
const PathSandboxSetup = "/api/bbraft/sandboxes/{sandboxId}/setup"

// TypeSandboxSetup is the type of its answer.
const TypeSandboxSetup = "sandbox.setup"

// setupHome is where the repositories are cloned.
const setupHome = "/home/user/"

// SetupReader reads what the API shows of the setup. *db.Store implements it.
type SetupReader interface {
	SetupOutcomes(ctx context.Context, owner uuid.UUID, ids []string) (map[string]db.SetupOutcome, error)
	SandboxSetupView(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SetupView, error)
}

var _ SetupReader = (*db.Store)(nil)

// labelSetup sets setupStatus and setupError of each view, with one query. The
// error, which quotes the setup's output, only shows to the sandbox's creator. A
// store without the reader leaves both null.
func labelSetup(ctx context.Context, store any, owner uuid.UUID, views []Sandbox, rows []db.Sandbox) error {
	reader, ok := store.(SetupReader)
	if !ok || len(rows) == 0 {
		return nil
	}
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	outcomes, err := reader.SetupOutcomes(ctx, owner, ids)
	if err != nil {
		return err
	}
	person := requestPerson(ctx, owner)
	for i, row := range rows {
		if o, ok := outcomes[row.ID]; ok && o.Status != "" {
			views[i].SetupStatus = new(string(o.Status))
			if sandboxLevel(person, row) == authz.SandboxOwner {
				views[i].SetupError = setupErrorText(o)
			}
		}
	}
	return nil
}

// setupErrorText is setupError: for a failure, the exit code or the reason, then
// the cleaned end of stderr or the files that were not written; null otherwise.
func setupErrorText(o db.SetupOutcome) *string {
	if o.Status != db.SetupStatusFailed {
		return nil
	}
	var head string
	switch {
	case o.ExitCode != nil:
		head = fmt.Sprintf("exit code %d", *o.ExitCode)
	case o.Reason == "files" && o.Text != "":
		return new(o.Text) // each file with its reason
	case o.Reason == "":
		head = "killed by a signal" // it ended without an exit code
	default:
		head = setupReasonTexts[o.Reason]
		if head == "" {
			head = reasonUnknown
		}
	}
	if o.Text != "" {
		head += "\n" + o.Text
	}
	return new(head)
}

// reasonUnknown stands for every reason this build does not know.
const reasonUnknown = "unknown"

// setupReasonTexts are the reasons of the create's files and script, as
// setupError says them.
var setupReasonTexts = map[string]string{
	"files":                    "files: a file was not written",
	db.ScriptReasonInterrupted: "interrupted: the sandbox stopped or started again while the script ran",
	db.ScriptReasonTimedOut:    "timed out: the script ran longer than the server allows and was killed",
	db.ScriptReasonTooLarge:    "too large with the environment's variables: the script did not run",
	db.ScriptReasonUnknown:     "unknown: the server lost track of the script",
	"never_run":                "never run: the sandbox was ready before its server could run it",
}

// The words the extension shows; any other is "unknown".
var (
	setupSteps        = words("applying", "applied", "files", "cloning", "done", "failed")
	setupFileReasons  = words("invalid", "absolute", "escapes", "exists", "not_a_directory", "is_a_directory", "not_writable", "not_supported", db.FileReasonNotCloned, "linked_directory")
	setupCloneReasons = words("auth", db.CloneReasonNotFound, "branch_not_found", "timeout", "network", "disk_full", db.CloneReasonExists, db.CloneReasonInvalidName, reasonUnknown)
	setupScriptWords  = words(db.ScriptReasonInterrupted, db.ScriptReasonTimedOut, db.ScriptReasonTooLarge, db.ScriptReasonUnknown, db.ScriptReasonNotCloned)
)

func words(w ...string) map[string]bool {
	out := make(map[string]bool, len(w))
	for _, s := range w {
		out[s] = true
	}
	return out
}

// known is reason when the build knows it, else "unknown"; "" stays null.
func known(set map[string]bool, reason string) *string {
	switch {
	case reason == "":
		return nil
	case set[reason]:
		return new(reason)
	default:
		return new(reasonUnknown)
	}
}

// SandboxSetupResponse is the answer of GET /api/bbraft/sandboxes/{id}/setup.
type SandboxSetupResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	// Step is how far the latest start got; null before the first.
	Step *string `json:"step"`
	// SetupStatus and SetupError are those of the v1 sandbox.
	SetupStatus  *string           `json:"setupStatus"`
	SetupError   *string           `json:"setupError"`
	SecretFiles  []SetupSecretFile `json:"secretFiles"`
	Repositories []SetupRepository `json:"repositories"`
}

// SetupSecretFile is a secret file of the environment that the start did not
// write.
type SetupSecretFile struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
}

// SetupRepository is one repository of the latest start.
type SetupRepository struct {
	RepositoryID string `json:"repositoryId"`
	// FullName is null when the repository is not registered any more.
	FullName  *string      `json:"fullName"`
	Directory string       `json:"directory"`
	Clone     SetupClone   `json:"clone"`
	Script    *SetupScript `json:"script"`
}

// SetupClone is the clone of a repository: pending, running, cloned, present
// (there before) or failed with a reason.
type SetupClone struct {
	Status string  `json:"status"`
	Reason *string `json:"reason"`
}

// SetupScript is a repository's setup script in the latest start.
type SetupScript struct {
	Status    string  `json:"status"`
	ExitCode  *int32  `json:"exitCode"`
	CommandID *string `json:"commandId"`
	Reason    *string `json:"reason"`
	Error     *string `json:"error"`
}

// setupResponse is the extension's answer for a view.
func setupResponse(sandboxID string, v db.SetupView) SandboxSetupResponse {
	out := SandboxSetupResponse{
		SuccessBase:  success(TypeSandboxSetup),
		SandboxID:    sandboxID,
		Step:         known(setupSteps, string(v.Step)),
		SecretFiles:  []SetupSecretFile{},
		Repositories: []SetupRepository{},
	}
	if v.Create.Status != "" {
		out.SetupStatus = new(string(v.Create.Status))
		out.SetupError = setupErrorText(v.Create)
	}
	for _, f := range v.SecretFiles {
		// A file's reason is never null: a missing one is unknown too.
		reason := cmp.Or(f.Reason, reasonUnknown)
		out.SecretFiles = append(out.SecretFiles, SetupSecretFile{Path: f.Path, Reason: *known(setupFileReasons, reason)})
	}
	for _, r := range v.Repositories {
		repo := SetupRepository{
			RepositoryID: r.RepositoryID.String(),
			Directory:    setupHome + r.Directory,
			Clone:        SetupClone{Status: cloneStatusWord(r.CloneStatus), Reason: known(setupCloneReasons, r.CloneReason)},
		}
		if r.FullName != "" {
			repo.FullName = new(r.FullName)
		}
		if s := r.Script; s != nil {
			repo.Script = &SetupScript{Status: string(s.Status), ExitCode: s.ExitCode, Reason: known(setupScriptWords, s.Reason)}
			if s.CommandID != "" {
				repo.Script.CommandID = new(s.CommandID)
			}
			if s.Text != "" {
				repo.Script.Error = new(s.Text)
			}
		}
		out.Repositories = append(out.Repositories, repo)
	}
	return out
}

// cloneStatusWord is the clone's status on the wire: a clone being moved into
// place is still running.
func cloneStatusWord(s db.CloneStatus) string {
	if s == db.CloneMoving {
		return string(db.CloneRunning)
	}
	return string(s)
}

// SetupOptions configures [NewSetupHandlers].
type SetupOptions struct {
	// Store reads the setup. Required.
	Store SetupReader
	// Logger receives failures without their text. Nil discards them.
	Logger *slog.Logger
}

// SetupHandlers serves the setup extension.
type SetupHandlers struct {
	store  SetupReader
	logger *slog.Logger
}

// NewSetupHandlers returns the setup extension's handlers.
func NewSetupHandlers(o SetupOptions) (*SetupHandlers, error) {
	if o.Store == nil {
		return nil, errors.New("api: setup handlers need a store")
	}
	return &SetupHandlers{store: o.Store, logger: cmpLogger(o.Logger)}, nil
}

// cmpLogger is logger, or one that discards.
func cmpLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return logger
}

// RegisterSetup adds GET /api/bbraft/sandboxes/{sandboxId}/setup to mux. The
// server puts the bearer stack in front.
func RegisterSetup(mux authz.Mux, h *SetupHandlers) {
	mux.HandleFunc("GET "+PathSandboxSetup, h.get)
}

// get serves GET /api/bbraft/sandboxes/{sandboxId}/setup. Another account's
// sandbox and a deleted one are the same 404 as a missing one.
func (h *SetupHandlers) get(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	view, err := h.store.SandboxSetupView(r.Context(), owner, sandboxID)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if errors.Is(err, db.ErrNotFound) {
			apierr.WriteError(w, r, coreNotFound())
			return
		}
		h.logger.ErrorContext(r.Context(), "api: read sandbox setup failed", "error", coreErrorName(err))
		apierr.WriteError(w, r, coreInternal())
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	apierr.Write(w, http.StatusOK, TypeSandboxSetup, setupResponse(sandboxID, view))
}
