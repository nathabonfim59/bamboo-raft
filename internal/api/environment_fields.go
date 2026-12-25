package api

// The environment members of a sandbox: environment, noEnv, files and
// setupScript of the requests that start one, and environment and
// environmentVersion of the answers. Names are resolved by the admission, in its
// transaction; the files and the script are stored sealed with the sandbox and
// used once, by its first start.

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Limits of a create's files and setup script.
const (
	// MaxSetupScriptBytes is the largest setupScript.
	MaxSetupScriptBytes = 64 << 10
	// MaxCreateFiles is the most files a create takes.
	MaxCreateFiles = 32
	// MaxCreateFilesBytes is the most bytes all files of a create have together,
	// decoded.
	MaxCreateFilesBytes = 256 << 10
)

// environmentChoice is what a request's environment and noEnv members ask. A
// name that no environment can have is refused here; whether the account has one
// with that name is the admission's to say.
func environmentChoice(name *string, noEnv *bool) (db.EnvironmentChoice, *apierr.Error) {
	out := db.EnvironmentChoice{NoEnv: noEnv != nil && *noEnv}
	if name != nil {
		if environments.ValidateName(*name) != nil {
			return db.EnvironmentChoice{}, coreUnknownEnvironment()
		}
		out.Name = *name
	}
	return out, nil
}

// environmentFailure maps what an admission refuses about the environment, and
// returns nil for every other error.
func environmentFailure(err error) *apierr.Error {
	if errors.Is(err, db.ErrUnknownEnvironment) {
		return coreUnknownEnvironment()
	}
	// The sandbox's env is valid alone, but not together with the variables of
	// its environment. The rule names no value.
	if e, ok := errors.AsType[*environments.ValidationError](err); ok {
		if e.Variable != "" {
			return coreInvalidEnv("env: variable " + e.Variable + ": " + e.Rule)
		}
		return coreInvalidEnv("env: " + e.Rule)
	}
	return nil
}

// validateSetupScript checks the raw setupScript member of a create.
func validateSetupScript(raw jsontext.Value) *apierr.Error {
	if coreJSONAbsent(raw) {
		return nil
	}
	var script string
	if !coreJSONString(raw) || json.Unmarshal(raw, &script) != nil {
		return invalidSetupScript("setupScript must be a string")
	}
	if len(script) > MaxSetupScriptBytes {
		return invalidSetupScript("setupScript must be at most 64 KiB")
	}
	return nil
}

// validateCreateFiles checks the raw files member of a create: the shape of each
// entry. [createFiles] checks what is in them.
func validateCreateFiles(raw jsontext.Value) *apierr.Error {
	if coreJSONAbsent(raw) {
		return nil
	}
	var entries []jsontext.Value
	if err := json.Unmarshal(raw, &entries); err != nil {
		return coreInvalidJSON("request body is not valid JSON")
	}
	if len(entries) > MaxCreateFiles {
		return invalidFiles(fmt.Sprintf("files must contain at most %d entries", MaxCreateFiles))
	}
	for i, entry := range entries {
		var syntax struct {
			Path     jsontext.Value `json:"path"`
			Content  jsontext.Value `json:"content"`
			Encoding jsontext.Value `json:"encoding"`
		}
		if !coreJSONObject(entry) || json.Unmarshal(entry, &syntax, json.RejectUnknownMembers(true)) != nil {
			return invalidFiles(fmt.Sprintf("files[%d] must be an object with path, content and encoding", i))
		}
		if !coreJSONString(syntax.Path) || !coreJSONString(syntax.Content) {
			return invalidFiles(fmt.Sprintf("files[%d] needs path and content as strings", i))
		}
		if !coreJSONAbsent(syntax.Encoding) && !coreJSONString(syntax.Encoding) {
			return invalidFiles(fmt.Sprintf("files[%d].encoding must be utf8 or base64", i))
		}
	}
	return nil
}

// CreateFilePath is the path rule of a create's files: the canonical path of raw
// (a relative one is under /home/user), which must be a file under /home/user or
// /tmp, not one of those two themselves. ok is false for any other. It is the one
// check [createFiles] makes, exported so that a client applies the same.
func CreateFilePath(raw string) (canonical string, ok bool) {
	canonical, err := fileCanonicalPath(raw)
	if err != nil || filePathIsRoot(canonical) {
		return "", false
	}
	return canonical, true
}

// createFiles resolves the paths and decodes the contents of a create's files. A
// message names the entry by its index, never its path or content.
func createFiles(files []CreateSandboxFile) ([]db.SetupFile, *apierr.Error) {
	if len(files) == 0 {
		return nil, nil
	}
	out := make([]db.SetupFile, len(files))
	seen := make(map[string]bool, len(files))
	total := 0
	for i, f := range files {
		path, ok := CreateFilePath(f.Path)
		if !ok {
			return nil, invalidFiles(fmt.Sprintf("files[%d].path must be a file under /home/user or /tmp", i))
		}
		if seen[path] {
			return nil, invalidFiles(fmt.Sprintf("files[%d].path is listed twice", i))
		}
		seen[path] = true
		content := []byte(f.Content)
		switch FileEncoding(f.Encoding) {
		case "", FileEncodingUTF8:
		case FileEncodingBase64:
			var err error
			if content, err = base64.StdEncoding.DecodeString(f.Content); err != nil {
				return nil, invalidFiles(fmt.Sprintf("files[%d].content is not valid base64", i))
			}
		default:
			return nil, invalidFiles(fmt.Sprintf("files[%d].encoding must be utf8 or base64", i))
		}
		if total += len(content); total > MaxCreateFilesBytes {
			return nil, invalidFiles("files must be at most 256 KiB together")
		}
		out[i] = db.SetupFile{Path: path, Content: content}
	}
	return out, nil
}

func invalidFiles(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidFiles, message)
}

func invalidSetupScript(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidSetupScript, message)
}

// EnvironmentLabeler reads the names that answers show for pinned environment
// versions. A version of a deleted environment has no entry.
type EnvironmentLabeler interface {
	EnvironmentLabels(ctx context.Context, owner uuid.UUID, versions []uuid.UUID) (map[uuid.UUID]db.EnvironmentLabel, error)
}

var _ EnvironmentLabeler = (*db.Store)(nil)

// labelEnvironments sets the environment of each view from its row, with one
// query for all of them and none when no row is pinned. A store without the
// reader labels nothing.
func labelEnvironments(ctx context.Context, store any, owner uuid.UUID, views []Sandbox, rows []db.Sandbox) error {
	// Whose the sandbox is and the setup's outcome go on every view that gets
	// its environment.
	if err := labelAccess(ctx, store, owner, views, rows); err != nil {
		return err
	}
	if err := labelSetup(ctx, store, owner, views, rows); err != nil {
		return err
	}
	labeler, ok := store.(EnvironmentLabeler)
	if !ok {
		return nil
	}
	labels, err := environmentLabels(ctx, labeler, owner, rows)
	if err != nil {
		return err
	}
	for i, row := range rows {
		if row.EnvironmentVersionID == nil {
			continue
		}
		if label, ok := labels[*row.EnvironmentVersionID]; ok {
			views[i].Environment, views[i].EnvironmentVersion = new(label.Name), new(label.Number)
		}
	}
	return nil
}

// environmentLabels reads the labels of every version the rows are pinned to,
// with one query and none when no row is pinned.
func environmentLabels(ctx context.Context, labeler EnvironmentLabeler, owner uuid.UUID, rows []db.Sandbox) (map[uuid.UUID]db.EnvironmentLabel, error) {
	seen := make(map[uuid.UUID]bool, len(rows))
	var versions []uuid.UUID
	for _, row := range rows {
		if id := row.EnvironmentVersionID; id != nil && !seen[*id] {
			seen[*id] = true
			versions = append(versions, *id)
		}
	}
	if len(versions) == 0 {
		return nil, nil
	}
	return labeler.EnvironmentLabels(ctx, owner, versions)
}

// labelAccepted labels the view of a request whose effect is committed. A name
// that cannot be read stays null: an error answer would make the client repeat
// the request.
func labelAccepted(ctx context.Context, store any, logger *slog.Logger, owner uuid.UUID, views []Sandbox, rows []db.Sandbox) {
	if err := labelEnvironments(ctx, store, owner, views, rows); err != nil && ctx.Err() == nil {
		logger.WarnContext(ctx, "api: environment name read failed", "error", coreErrorName(err))
	}
}

// labeledSandbox is [labelAccepted] for the plain view of one row.
func labeledSandbox(ctx context.Context, store any, logger *slog.Logger, owner uuid.UUID, row db.Sandbox) Sandbox {
	views := []Sandbox{sandboxFromRow(row)}
	labelAccepted(ctx, store, logger, owner, views, []db.Sandbox{row})
	return views[0]
}
