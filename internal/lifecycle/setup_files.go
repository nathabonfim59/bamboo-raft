package lifecycle

// The files a create asked for. They are written once in the life of a sandbox,
// by the first start that gets this far, after the clones and the secret files
// and before anyone gets in. One that can't be written fails the setup, not the
// start.

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// setupFileTimeout bounds one file and setupFilesTimeout all of them.
	setupFileTimeout  = 15 * time.Second
	setupFilesTimeout = 60 * time.Second
	setupFileMode     = 0o644
	// setupFileChunk is the largest data message PutFile takes.
	setupFileChunk = 1 << 20
)

// reasonSetupFiles is the setup's reason when a file was not written.
const reasonSetupFiles = "files"

// The reasons of one file, as setupError shows them.
const (
	fileNotCloned   = "its repository was not cloned"
	fileLinked      = "a directory on the way is a link"
	fileInvalidPath = "the path can't be written"
	fileTimedOut    = "timed out"
	fileNotWritten  = "not written"
)

// resultLinked is the result of a secret file inside a repository when a directory
// on the way to it is a link, wherever that leads.
const resultLinked = "linked_directory"

// writeSetupFiles writes the create's files unless an earlier start did.
func (w *Worker) writeSetupFiles(ctx, opCtx context.Context, run *setupRun, applied appliedEnvironment) error {
	if run == nil || !run.setup.FilesPending {
		return nil
	}
	b := run.b
	input, err := w.store.SandboxSetupInput(ctx, b.sbx.OwnerID, b.sbx.ID)
	if err != nil {
		return w.storeFailure(b, err, "setup files read failed")
	}
	sctx, stop := w.watchStart(opCtx, b)
	defer stop()
	fctx, cancel := context.WithTimeout(sctx, setupFilesTimeout)
	defer cancel()
	var failed []string
	for _, f := range input.Files {
		reason, err := w.writeSetupFile(ctx, opCtx, sctx, fctx, run, applied, f)
		if err != nil {
			return err
		}
		if reason != "" {
			failed = append(failed, fmt.Sprintf("%s: %s", f.Path, reason))
		}
	}
	reason, text := "", ""
	if len(failed) > 0 {
		reason = reasonSetupFiles
		text = strings.ToValidUTF8(strings.Join(failed, "\n"), "�")
		text = strings.ToValidUTF8(text[:min(len(text), setupErrorBytes)], "")
		w.log.Info("setup files not written", "sandbox", b.sbx.ID, "files", len(failed), "of", len(input.Files))
	}
	if err := w.store.FinishSetupFiles(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, reason, text); err != nil {
		return w.storeFailure(b, err, "setup files record failed")
	}
	return nil
}

// writeSetupFile writes one file. The reason is why it can't be; the error ends
// the attempt.
func (w *Worker) writeSetupFile(ctx, opCtx, sctx, fctx context.Context, run *setupRun, applied appliedEnvironment, f db.SetupFile) (reason string, _ error) {
	b := run.b
	rel, inHome := strings.CutPrefix(f.Path, guestHome+"/")
	at := slices.IndexFunc(run.setup.Repositories, func(r db.SetupRepository) bool {
		return inHome && (rel == r.Directory || strings.HasPrefix(rel, r.Directory+"/")) &&
			r.Reason != db.CloneReasonInvalidName
	})
	if at >= 0 && run.setup.Repositories[at].Missing() {
		return fileNotCloned, nil
	}
	for try := 1; ; try++ {
		var (
			linked bool
			err    error
		)
		if at >= 0 {
			linked, err = w.linkedDirectory(fctx, b, rel)
		}
		if linked {
			return fileLinked, nil
		}
		if err == nil {
			err = putSetupFile(fctx, b, f)
		}
		if err == nil {
			return "", nil
		}
		if stop := w.vmAnswers(ctx, opCtx, sctx, b, applied); stop != nil {
			return "", stop
		}
		w.log.Warn("writing a setup file failed", "sandbox", b.sbx.ID, "try", try, "code", status.Code(err).String())
		switch code := status.Code(err); {
		case code == codes.InvalidArgument:
			return fileInvalidPath, nil
		case fctx.Err() != nil:
			return fileTimedOut, nil
		case try < setupCallTries:
			continue
		case code == codes.DeadlineExceeded:
			return fileTimedOut, nil
		default:
			return fileNotWritten, nil
		}
	}
}

// putSetupFile is one PutFile.
func putSetupFile(ctx context.Context, b environmentBoot, f db.SetupFile) error {
	ctx, cancel := context.WithTimeout(ctx, setupFileTimeout)
	defer cancel()
	stream, err := b.client.PutFile(ctx)
	if err != nil {
		return err
	}
	// A failed Send only says that the stream ended; CloseAndRecv says why.
	err = stream.Send(&nodev1.PutFileRequest{Part: &nodev1.PutFileRequest_Header_{Header: &nodev1.PutFileRequest_Header{
		SandboxId: b.sbx.ID, Path: f.Path, Mode: setupFileMode,
	}}})
	for chunk := range slices.Chunk(f.Content, setupFileChunk) {
		if err != nil {
			break
		}
		err = stream.Send(&nodev1.PutFileRequest{Part: &nodev1.PutFileRequest_Data{Data: chunk}})
	}
	_, err = stream.CloseAndRecv()
	return err
}

// linkedDirectory reports whether a directory on the way to rel, a path inside a
// repository, is a symlink. The node follows links that stay in the home
// directory, so a repository could lead a file to ~/.ssh with one. Every link
// counts, also one that stays inside the repository: where a chain of links ends
// is not followed here. The repository's own directory is the user's to link.
func (w *Worker) linkedDirectory(ctx context.Context, b environmentBoot, rel string) (bool, error) {
	elements := strings.Split(path.Clean(rel), "/")
	for n := 2; n < len(elements); n++ {
		info, err := w.statFile(ctx, b, strings.Join(elements[:n], "/"))
		switch status.Code(err) {
		case codes.OK:
		case codes.NotFound:
			return false, nil
		case codes.InvalidArgument:
			return true, nil // it leaves the home directory
		default:
			return false, err
		}
		if info.GetIsSymlink() {
			return true, nil
		}
	}
	return false, nil
}

// leaveOutLinked takes the secret files out of a plan that a link inside a
// repository would lead elsewhere, and adds them to its LeftOut.
func (w *Worker) leaveOutLinked(ctx context.Context, b environmentBoot, plan db.EnvironmentPlan) (db.EnvironmentPlan, error) {
	linked := map[string]bool{}
	for _, p := range plan.InRepositories {
		is, err := w.linkedDirectory(ctx, b, p)
		if err != nil {
			return plan, err
		}
		if is {
			linked[p] = true
		}
	}
	if len(linked) == 0 {
		return plan, nil
	}
	files := plan.Files
	plan.Files, plan.LeftOut = nil, slices.Clone(plan.LeftOut)
	for _, f := range files {
		if linked[f.Path] {
			plan.LeftOut = append(plan.LeftOut, db.SetupResult{Path: f.Path, Reason: resultLinked})
		} else {
			plan.Files = append(plan.Files, f)
		}
	}
	return plan, nil
}
