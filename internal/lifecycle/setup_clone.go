package lifecycle

// The repositories of a start. They are cloned before anyone gets in, between
// two applications of the environment:
//
//	looks     at each repository's directory (beginSetup)
//	applies   the environment without the secret files of missing repositories
//	clones    each missing one into a temporary directory beside its target,
//	          and renames it when it is complete
//	applies   the environment again, with the files of what is there now
//	writes    the create's files (setup_files.go)
//	opens     the ingress
//
// A start that finds nothing to clone applies once. A failed clone does not fail
// the start: its reason is stored and the sandbox becomes ready.
//
// Every step has its mark in sandbox_setup_repositories, written before the step
// that a crash could leave in doubt, so a redelivery goes on where the attempt
// before it ended and within the same time.
//
// # While git runs
//
// git can take minutes, and the start's job holds the sandbox's guard. watchStart
// therefore reads the row every second and ends the step as soon as the sandbox
// is stopped, deleted or started anew, so that the job that does this gets the
// guard at once.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// cloneTimeout bounds one clone and clonesTimeout all of a start together,
	// redeliveries included.
	cloneTimeout  = 10 * time.Minute
	clonesTimeout = 15 * time.Minute
	// cloneMinTime is the least time a clone is begun with.
	cloneMinTime = time.Second
	// cloneCallMargin is what the call may take longer than git may: the node
	// ends git at its timeout and then answers.
	cloneCallMargin = 15 * time.Second
	// setupLookTimeout bounds the looks at the directories and the removal of
	// what an attempt before left.
	setupLookTimeout = 60 * time.Second
	// setupFileOpTimeout bounds one rename or look.
	setupFileOpTimeout = 15 * time.Second
	// setupCallTries is how often a call is tried while the VM answers.
	setupCallTries = 2
	// defaultSetupWatch is how often watchStart reads the row.
	defaultSetupWatch = time.Second
	// cloneTemporaryPrefix begins the name of an unfinished clone. No repository
	// can have such a name, see environments.ValidRepositoryDirectory.
	cloneTemporaryPrefix = ".bbraft-clone-"
	guestHome            = "/home/user"
)

// The reasons of failed clones that come from git's output.
const (
	cloneAuth           = "auth"
	cloneNotFound       = db.CloneReasonNotFound
	cloneBranchNotFound = "branch_not_found"
	cloneTimedOut       = "timeout"
	cloneNetwork        = "network"
	cloneDiskFull       = "disk_full"
	cloneUnknown        = "unknown"
)

// cloneCommand is the whole command. The URL, the branch and the directory are
// variables of the call and only used quoted. git gets no configuration but the
// machine's, which names the credential helper: the user's could run a filter or
// a hook. GIT_* goes because GIT_TRACE_CURL and others print the token.
const cloneCommand = `for v in "${!GIT_@}"; do unset "$v"; done
export GIT_TERMINAL_PROMPT=0 GIT_ALLOW_PROTOCOL=https GIT_CONFIG_GLOBAL=/dev/null LC_ALL=C
unset SSH_ASKPASS
exec git -c core.hooksPath=/dev/null clone --template= --no-recurse-submodules ` +
	`${BBRAFT_CLONE_BRANCH:+"--branch=$BBRAFT_CLONE_BRANCH"} -- "$BBRAFT_CLONE_URL" "./$BBRAFT_CLONE_DIR"`

// setupStore is the part of [Store] with the marks of a start.
type setupStore interface {
	BeginSetup(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64) (db.StartSetup, error)
	BeginClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int, temporary string) error
	MoveClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int) error
	FinishClone(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, position int, r db.CloneResult) error
	ForgetCloneTemporaries(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, names []string) error
	SandboxSetupInput(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SetupInput, error)
	FinishSetupFiles(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, reason, text string) error
	// ForgetSetup takes the marks back before a disk is thrown away.
	ForgetSetup(ctx context.Context, owner uuid.UUID, sandboxID string) error

	// The setup scripts after ready (setup_scripts.go).
	DueSetupScripts(ctx context.Context, limit int, hold time.Duration) ([]db.DueSetup, error)
	LookAtSetupScriptsIn(ctx context.Context, owner uuid.UUID, sandboxID string, after time.Duration) error
	SandboxSetupScripts(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SetupScripts, error)
	ClaimSetupScript(ctx context.Context, owner uuid.UUID, sandboxID string, c db.ScriptClaim) (db.SetupScript, error)
	SetupScriptText(ctx context.Context, owner uuid.UUID, sandboxID string, script db.SetupScript) (string, error)
	SetupScriptEnv(ctx context.Context, owner uuid.UUID, sandboxID string) (map[string]string, bool, error)
	SetupScriptStarted(ctx context.Context, owner uuid.UUID, sandboxID string, script db.SetupScript) error
	FinishSetupScript(ctx context.Context, owner uuid.UUID, sandboxID string, script db.SetupScript, r db.ScriptResult) error
	ObserveCommand(ctx context.Context, owner uuid.UUID, sandboxID string, processID uint32, obs db.CommandObservation) (db.CommandRecord, error)
	NodeHasFeature(ctx context.Context, nodeID, feature string) (bool, error)
	SandboxRepositories(ctx context.Context, owner uuid.UUID, sandboxID string, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error)
}

// setupRun is the setup of one attempt of a start.
type setupRun struct {
	b     environmentBoot
	setup db.StartSetup
	// deadline ends the time of the clones.
	deadline time.Time
	// removed are temporary names that are gone from the disk.
	removed []string
}

// cloning reports whether a repository has to be cloned, or renamed.
func (r *setupRun) cloning() bool {
	return r != nil && slices.ContainsFunc(r.setup.Repositories, db.SetupRepository.NeedsClone)
}

// beginSetup reads what the start has to do, removes unfinished clones and looks
// at the directory of each repository. It is nil for a boot that is no start: a
// repair sets nothing up.
func (w *Worker) beginSetup(ctx, opCtx context.Context, b environmentBoot) (*setupRun, error) {
	if !db.StartingState(b.sbx.State) {
		return nil, nil
	}
	if stop := w.interrupted(ctx, b); stop != nil {
		return nil, stop
	}
	setup, err := w.store.BeginSetup(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration)
	if err != nil {
		return nil, w.storeFailure(b, err, "setup begin failed")
	}
	run := &setupRun{b: b, setup: setup, deadline: time.Now().Add(clonesTimeout - setup.Elapsed)}
	lctx, cancel := context.WithTimeout(opCtx, setupLookTimeout)
	defer cancel()
	moving := map[string]bool{}
	for i := range run.setup.Repositories {
		r := &run.setup.Repositories[i]
		if !r.NeedsClone() {
			continue
		}
		at, err := w.lookAt(lctx, b, r.Directory)
		if err != nil {
			return nil, w.setupCallFailed(ctx, opCtx, b, err)
		}
		if r.Status == db.CloneMoving {
			temporary, err := w.lookAt(lctx, b, r.Temporary)
			if err != nil {
				return nil, w.setupCallFailed(ctx, opCtx, b, err)
			}
			if temporary == foundRepository {
				moving[r.Temporary] = true // complete: only the rename is missing
				continue
			}
			if at == foundRepository {
				if err := w.finishClone(ctx, run, r, db.CloneResult{Status: db.CloneCloned}); err != nil {
					return nil, err
				}
				continue
			}
		}
		switch at {
		case foundRepository:
			err = w.finishClone(ctx, run, r, db.CloneResult{Status: db.ClonePresent})
		case foundOther:
			err = w.finishClone(ctx, run, r, db.CloneResult{Status: db.CloneFailed, Reason: db.CloneReasonExists})
		default:
			r.Status = db.ClonePending // also what a crash interrupted during git
		}
		if err != nil {
			return nil, err
		}
	}
	for _, name := range setup.Temporaries {
		if !moving[name] {
			w.removeTemporary(lctx, run, name)
		}
	}
	return run, w.forgetTemporaries(ctx, run)
}

// found is what is at a path of the home directory.
type found int

const (
	foundNothing found = iota
	// foundRepository is a directory with a .git in it.
	foundRepository
	// foundOther is anything else, a symlink included.
	foundOther
)

// lookAt tells what is at a name in the home directory.
func (w *Worker) lookAt(ctx context.Context, b environmentBoot, name string) (found, error) {
	info, err := w.statFile(ctx, b, name)
	switch {
	case status.Code(err) == codes.NotFound:
		return foundNothing, nil
	case status.Code(err) == codes.InvalidArgument:
		return foundOther, nil
	case err != nil:
		return foundNothing, err
	case info.GetIsSymlink() || info.GetType() != nodev1.FileType_FILE_TYPE_DIRECTORY:
		return foundOther, nil
	}
	_, err = w.statFile(ctx, b, name+"/.git")
	switch status.Code(err) {
	case codes.OK:
		return foundRepository, nil
	case codes.NotFound, codes.InvalidArgument:
		return foundOther, nil
	default:
		return foundNothing, err
	}
}

func (w *Worker) statFile(ctx context.Context, b environmentBoot, name string) (*nodev1.FileInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, setupFileOpTimeout)
	defer cancel()
	return b.client.StatFile(ctx, &nodev1.StatFileRequest{SandboxId: b.sbx.ID, Path: guestHome + "/" + name})
}

// setupCallFailed is the error of an attempt that ends with a failed call: the
// VM is gone, or the same attempt would go on when the link is back.
func (w *Worker) setupCallFailed(ctx, opCtx context.Context, b environmentBoot, cause error) error {
	if stop := w.interrupted(ctx, b); stop != nil {
		return stop
	}
	if _, err := w.readyVM(ctx, opCtx, b); err != nil {
		return err
	}
	return retry(classify(cause), w.backoff(b.job.Attempts))
}

// vmAnswers tells a failed call that was the step's own fault from one that was
// not. It is nil when the VM still runs in the boot that applied was put in force
// in; the caller may try again, and then blame the step.
func (w *Worker) vmAnswers(ctx, opCtx, sctx context.Context, b environmentBoot, applied appliedEnvironment) error {
	if errors.Is(context.Cause(sctx), errStartSuperseded) {
		return errStartSuperseded
	}
	if stop := w.interrupted(ctx, b); stop != nil {
		return stop
	}
	vm, err := w.readyVM(ctx, opCtx, b)
	if err != nil {
		return err
	}
	if applied.delivery == db.EnvDeliveryApplied && vm.GetEnvironmentRevision() != applied.revision {
		return errBootedAnew
	}
	return nil
}

// watchStart returns a context that ends with errStartSuperseded as its cause
// when the boot is no longer the sandbox's start. stop ends the watch and waits
// for it.
func (w *Worker) watchStart(opCtx context.Context, b environmentBoot) (_ context.Context, stop func()) {
	ctx, cancel := context.WithCancelCause(opCtx)
	var wg sync.WaitGroup
	wg.Go(func() {
		for sleepCtx(ctx, w.setupWatch) {
			sbx, err := w.store.SandboxAny(ctx, b.sbx.OwnerID, b.sbx.ID)
			if errors.Is(err, db.ErrNotFound) || err == nil && startSuperseded(sbx, b.sbx) {
				cancel(errStartSuperseded)
				return
			}
		}
	})
	return ctx, func() {
		cancel(nil)
		wg.Wait()
	}
}

// startSuperseded reports whether cur, the row as it is now, is no longer in the
// start that begun was read in.
func startSuperseded(cur, begun db.Sandbox) bool {
	return cur.DeletedAt != nil || !db.StartingState(cur.State) ||
		cur.LifecycleGeneration != begun.LifecycleGeneration || derefNode(cur.NodeID) != derefNode(begun.NodeID)
}

// runClones clones what is missing, one after the other. Its error ends the
// attempt; a clone that fails is recorded and the next one begins.
func (w *Worker) runClones(ctx, opCtx context.Context, run *setupRun, applied appliedEnvironment) error {
	sctx, stop := w.watchStart(opCtx, run.b)
	defer stop()
	run.b.lease.giveBack() // the clones may take long: the pool gets its worker back
	for i := range run.setup.Repositories {
		if r := &run.setup.Repositories[i]; r.NeedsClone() {
			if err := w.cloneOne(ctx, opCtx, sctx, run, applied, r); err != nil {
				return err
			}
		}
	}
	return w.forgetTemporaries(ctx, run)
}

func (w *Worker) cloneOne(ctx, opCtx, sctx context.Context, run *setupRun, applied appliedEnvironment, r *db.SetupRepository) error {
	b := run.b
	for try := 1; r.Status != db.CloneMoving; try++ {
		limit := min(cloneTimeout, time.Until(run.deadline))
		if limit < cloneMinTime {
			return w.finishClone(ctx, run, r, db.CloneResult{Status: db.CloneFailed, Reason: cloneTimedOut})
		}
		temporary := newCloneTemporary(r.RepositoryID)
		if err := w.store.BeginClone(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, r.Position, temporary); err != nil {
			return w.storeFailure(b, err, "clone begin failed")
		}
		r.Status, r.Temporary = db.CloneRunning, temporary
		result, exitCode, err := w.execClone(sctx, b, applied, *r, limit)
		if err == nil && result.Status == db.CloneCloned {
			if err := w.store.MoveClone(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, r.Position); err != nil {
				return w.storeFailure(b, err, "clone move failed")
			}
			r.Status = db.CloneMoving
			break
		}
		if err != nil {
			if stop := w.vmAnswers(ctx, opCtx, sctx, b, applied); stop != nil {
				return stop
			}
			w.log.Warn("cloning a repository broke off", "sandbox", b.sbx.ID, "repository", r.RepositoryID.String(),
				"try", try, "reason", classify(err))
			w.removeTemporary(opCtx, run, temporary)
			if try < setupCallTries {
				continue
			}
			result = db.CloneResult{Status: db.CloneFailed, Reason: cloneUnknown}
		}
		w.removeTemporary(opCtx, run, temporary)
		if exitCode != nil {
			return w.finishClone(ctx, run, r, result, "exit_code", *exitCode)
		}
		return w.finishClone(ctx, run, r, result)
	}
	return w.renameClone(ctx, opCtx, sctx, run, applied, r)
}

// renameClone gives a complete clone its name. It never replaces anything.
func (w *Worker) renameClone(ctx, opCtx, sctx context.Context, run *setupRun, applied appliedEnvironment, r *db.SetupRepository) error {
	b, temporary := run.b, r.Temporary
	for try := 1; ; try++ {
		mctx, cancel := context.WithTimeout(sctx, setupFileOpTimeout)
		_, err := b.client.MoveFile(mctx, &nodev1.MoveFileRequest{
			SandboxId: b.sbx.ID, Source: guestHome + "/" + temporary, Destination: guestHome + "/" + r.Directory,
		})
		cancel()
		if err != nil {
			if stop := w.vmAnswers(ctx, opCtx, sctx, b, applied); stop != nil {
				return stop
			}
			// The answer of a rename that worked can be lost.
			source, serr := w.lookAt(opCtx, b, temporary)
			target, terr := w.lookAt(opCtx, b, r.Directory)
			if lerr := errors.Join(serr, terr); lerr != nil {
				return w.setupCallFailed(ctx, opCtx, b, lerr)
			}
			if source != foundNothing || target != foundRepository {
				if target == foundNothing && source != foundNothing && try < setupCallTries {
					continue
				}
				reason := cloneUnknown
				if target != foundNothing {
					reason = db.CloneReasonExists
				}
				w.log.Warn("renaming a clone failed", "sandbox", b.sbx.ID, "repository", r.RepositoryID.String(),
					"code", status.Code(err).String())
				w.removeTemporary(opCtx, run, temporary)
				return w.finishClone(ctx, run, r, db.CloneResult{Status: db.CloneFailed, Reason: reason})
			}
		}
		run.removed = append(run.removed, temporary)
		return w.finishClone(ctx, run, r, db.CloneResult{Status: db.CloneCloned})
	}
}

// finishClone records the end of a clone. attrs go into the log of a failed one.
func (w *Worker) finishClone(ctx context.Context, run *setupRun, r *db.SetupRepository, result db.CloneResult, attrs ...any) error {
	b := run.b
	if err := w.store.FinishClone(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, r.Position, result); err != nil {
		return w.storeFailure(b, err, "clone record failed")
	}
	r.Status, r.Reason, r.Temporary = result.Status, result.Reason, ""
	if result.Status == db.CloneFailed {
		w.log.With("sandbox", b.sbx.ID, "repository", r.RepositoryID.String(), "reason", result.Reason).
			Info("repository not cloned", attrs...)
	}
	return nil
}

// removeTemporary deletes an unfinished clone. A failure leaves its name in the
// row, and the next start tries again.
func (w *Worker) removeTemporary(ctx context.Context, run *setupRun, name string) {
	dctx, cancel := context.WithTimeout(ctx, setupLookTimeout)
	defer cancel()
	_, err := run.b.client.DeleteFile(dctx, &nodev1.DeleteFileRequest{
		SandboxId: run.b.sbx.ID, Path: guestHome + "/" + name, Recursive: true,
	})
	if err != nil && status.Code(err) != codes.NotFound {
		w.log.Warn("removing an unfinished clone failed", "sandbox", run.b.sbx.ID, "code", status.Code(err).String())
		return
	}
	run.removed = append(run.removed, name)
}

func (w *Worker) forgetTemporaries(ctx context.Context, run *setupRun) error {
	b := run.b
	if len(run.removed) == 0 {
		return nil
	}
	if err := w.store.ForgetCloneTemporaries(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, run.removed); err != nil {
		return w.storeFailure(b, err, "clone cleanup record failed")
	}
	run.removed = nil
	return nil
}

func newCloneTemporary(repository uuid.UUID) string {
	var b [4]byte
	rand.Read(b[:]) // never fails
	return cloneTemporaryPrefix + repository.String() + "-" + hex.EncodeToString(b[:])
}

// execClone runs git. Its error is the call's: nothing is known about git then.
// git's output is read for the reason only: it can quote a token, and nobody
// reads the stored ones to look for them in it. exitCode is nil for a git that
// was killed.
func (w *Worker) execClone(ctx context.Context, b environmentBoot, applied appliedEnvironment, r db.SetupRepository, limit time.Duration) (_ db.CloneResult, exitCode *int32, _ error) {
	env := map[string]string{}
	maps.Copy(env, applied.callEnv)
	env["BBRAFT_CLONE_URL"], env["BBRAFT_CLONE_BRANCH"], env["BBRAFT_CLONE_DIR"] = r.URL, r.Branch, r.Temporary
	cctx, cancel := context.WithTimeout(ctx, limit+cloneCallMargin)
	defer cancel()
	stream, err := b.client.Exec(cctx, &nodev1.ExecRequest{
		SandboxId: b.sbx.ID, Command: cloneCommand, Env: env, TimeoutSeconds: uint32(limit.Seconds()),
	})
	if err != nil {
		return db.CloneResult{}, nil, err
	}
	var (
		tail outputTail
		exit *nodev1.ExecEvent_Exit
	)
	for exit == nil {
		ev, err := stream.Recv()
		switch {
		case err != nil && ctx.Err() == nil && cctx.Err() != nil:
			return db.CloneResult{Status: db.CloneFailed, Reason: cloneTimedOut}, nil, nil
		case errors.Is(err, io.EOF):
			return db.CloneResult{}, nil, status.Error(codes.Unavailable, "no exit status")
		case err != nil:
			return db.CloneResult{}, nil, err
		}
		tail.add(ev.GetStderr())
		exit = ev.GetExit()
	}
	if exit.ExitCode != nil && exit.GetExitCode() == 0 {
		return db.CloneResult{Status: db.CloneCloned}, exit.ExitCode, nil
	}
	result := db.CloneResult{Status: db.CloneFailed, Reason: cloneReason(string(tail.buf))}
	if exit.GetTimedOut() {
		result.Reason = cloneTimedOut
	}
	return result, exit.ExitCode, nil
}

// cloneReasons are the texts of git and curl (LC_ALL=C), in the order they are
// looked for. A missing branch is also "not found", and a refused login also
// "unable to access".
var cloneReasons = []struct{ text, reason string }{
	{"no space left on device", cloneDiskFull},
	{"disk quota exceeded", cloneDiskFull},
	{"remote branch", cloneBranchNotFound},
	{"authentication failed", cloneAuth},
	{"could not read username", cloneAuth},
	{"could not read password", cloneAuth},
	{"terminal prompts disabled", cloneAuth},
	{"access denied", cloneAuth},
	{"returned error: 401", cloneAuth},
	{"returned error: 403", cloneAuth},
	{"returned error: 404", cloneNotFound},
	{"repository not found", cloneNotFound},
	{"' not found", cloneNotFound},
	{"could not resolve", cloneNetwork},
	{"failed to connect", cloneNetwork},
	{"couldn't connect", cloneNetwork},
	{"connection refused", cloneNetwork},
	{"connection reset", cloneNetwork},
	{"connection timed out", cloneNetwork},
	{"operation timed out", cloneNetwork},
	{"unexpected disconnect", cloneNetwork},
	{"early eof", cloneNetwork},
	{"ssl certificate", cloneNetwork},
	{"ssl_", cloneNetwork},
	{"gnutls_", cloneNetwork},
	{"gnutls recv", cloneNetwork},
	{"unable to access", cloneNetwork},
}

// quotedURL matches a URL in git's messages. They put it between quotes.
var quotedURL = regexp.MustCompile(`'https?://[^'\n]*'|https?://\S+`)

// cloneReason reads why git failed. The URL goes first: a repository can be called
// openssl.
func cloneReason(output string) string {
	output = quotedURL.ReplaceAllString(strings.ToLower(output), "''")
	for _, r := range cloneReasons {
		if strings.Contains(output, r.text) {
			return r.reason
		}
	}
	return cloneUnknown
}
