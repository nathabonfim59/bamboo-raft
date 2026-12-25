package lifecycle

// The environment of a booted VM. Every path that boots a VM (first provision,
// resume on the same node and elsewhere, the restart of a fenced VM, a reset)
// boots it with its SSH ingress held and then calls startEnvironment, which
//
//	begins    a transaction that commits a new revision (BeginEnvironment)
//	applies   ApplyEnvironment with that revision, and a scrub when needed
//	records   a transaction that says it is in force (RecordEnvironment)
//	sets up   clones, with the three steps above again after them, and files,
//	          before anyone gets in (setup_clone.go, setup_files.go)
//	opens     ApplyEnvironment with revision 0 and open_ingress
//
// and leaves the path its own end: the move to ready, or an event. A repeat
// starts at the beginning, whatever an attempt before it got done: the node
// ignores an older revision, and nobody was let in.
//
// # Opening
//
// The node takes an open as meant for the boot it finds when the call arrives. So
// an open and each repeat of it belong to the operation that started that boot:
// directly before every try the claim, the guard and the sandbox's row are read
// again. What is left is the time between that check and the arrival, which the
// short deadline of the call bounds; it is shorter than what a lease has left
// when a renewal fails.
//
// A VM that runs is never left held: a failed open is repeated, by this attempt,
// by the next delivery of the job, and then by the reaper of failed jobs or the
// environment repair.
//
// # What may be logged
//
// Scrub paths can be another account's and the node's messages can quote a path
// or a variable. Neither reaches a log, an event, a job or an error: only
// counts, codes and fixed reasons do.

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// environmentApplyTimeout bounds one ApplyEnvironment with contents.
	environmentApplyTimeout = 60 * time.Second
	// environmentStepTimeout bounds all tries of it together. No try starts with
	// less than environmentApplyTimeout left.
	environmentStepTimeout = 5 * time.Minute
	// openIngressTimeout bounds one open. See "Opening" above.
	openIngressTimeout = 5 * time.Second
	// environmentTries is how often one attempt of a job tries either call, with
	// growing pauses.
	environmentTries = 3
	// environmentRounds is how often one attempt starts again because the VM
	// booted anew under it.
	environmentRounds = 3
	// maxScrubPaths is the node's limit of scrub_paths in one call.
	maxScrubPaths = 256
)

// The fixed reasons of a start that ends because of its environment. They are the
// only text about it that a sandbox's error_reason shows.
const (
	reasonEnvironmentFailed      = "environment_failed"
	reasonScrubFailed            = "scrub_failed"
	reasonEnvironmentUnsupported = "environment_unsupported"
	reasonEnvironmentTooLarge    = "environment_too_large"
	// reasonLoginsNotWiped: the node or the guest agent is too old to remove the
	// logins that the sandbox's creator left, so nobody else gets in.
	reasonLoginsNotWiped = "logins_not_wiped"
)

// environmentStore is the part of [Store] that puts environments in force. Every
// write presents the job's claim.
type environmentStore interface {
	SandboxNeedsEnvironment(ctx context.Context, owner uuid.UUID, sandboxID string) (bool, error)
	StartNeedsEnvironment(ctx context.Context, r db.StartRequest) (bool, error)
	BeginEnvironment(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64) (db.EnvironmentPlan, error)
	RecordEnvironment(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, r db.EnvironmentRecord) (db.Sandbox, error)
	CheckOpenIngress(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, revision uint64) error
	// BeginAIBoot marks a start that boots the disk: the AI proxy
	// placeholders of earlier boots stop working (db/ai_placeholders.go).
	BeginAIBoot(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64) error
	// RecordAICredentialsWithheld tells the user, in the sandbox's events,
	// why its AI credentials were left out.
	RecordAICredentialsWithheld(ctx context.Context, owner uuid.UUID, sandboxID string, generation int64, reason string) error

	// The upgrade of a running sandbox (environment_upgrade.go).
	BeginUpgrade(ctx context.Context, claim db.JobClaim, owner uuid.UUID, sandboxID string, generation int64, up db.UpgradeTarget) (db.EnvironmentPlan, error)
	MoveStoppedPin(ctx context.Context, owner uuid.UUID, sandboxID string, version uuid.UUID) (moved, over bool, err error)
	AppendUpgradeFailure(ctx context.Context, owner uuid.UUID, sandboxID string, version uuid.UUID, reason string) error
	ClaimJobFiltered(ctx context.Context, worker string, lease time.Duration, f db.ClaimFilter) (db.Job, error)
}

// environmentError ends a start: another attempt would end the same way.
type environmentError struct{ reason string }

func (e *environmentError) Error() string { return e.reason }

var (
	// errStartSuperseded means that the boot is no longer this job's: its claim
	// was lost, or the sandbox was stopped, deleted or started again.
	errStartSuperseded = errors.New("lifecycle: the start was superseded")
	// errBootEnded means that the VM is not READY any more.
	errBootEnded = errors.New("lifecycle: the VM stopped during its start")
	// errBootedAnew means that the VM is READY in another boot than the one the
	// environment was applied to.
	errBootedAnew = errors.New("lifecycle: the VM booted again during its start")
	// errLoginsNotWiped means that the call that had to wipe the creator's logins
	// did not say it did.
	errLoginsNotWiped = errors.New("lifecycle: the creator's logins were not wiped")
)

// environmentBoot is one boot, as the job that made it sees it.
type environmentBoot struct {
	job    db.Job
	lease  *Lease
	guard  interface{ Err() error }
	client NodeClient
	// sbx is the canonical row, read under the guard. Its lifecycle generation is
	// the boot's.
	sbx db.Sandbox
	// vm is the READY VM the boot call returned.
	vm *nodev1.VM
	// feature is whether the node has ApplyEnvironment and hold_ingress.
	feature bool
	// upgrade is set when the call moves a running sandbox to another version, or
	// puts its pinned one back after that failed. Nil for a start and a repair.
	upgrade *upgradeRun
	// fromMemory is set by a resume whose StartVM resumed the VM from its
	// memory snapshot: the guest kept everything it had (memory_resume.go).
	fromMemory bool
	// credentials is set when the call puts the pin's set in force again in a
	// running sandbox because its AI credential profile changed
	// (environment_credentials.go).
	credentials bool
}

func (b environmentBoot) claim(w *Worker) db.JobClaim {
	return db.JobClaim{JobID: b.job.ID, Worker: w.workerID, Token: b.job.LeaseToken}
}

// bootOptions is what a CreateVM or StartVM carries for the environment.
type bootOptions struct {
	// feature is whether the node has ApplyEnvironment. The VM then boots with
	// its ingress held and without env: the node writes a VM's env to its disk.
	feature bool
	env     map[string]string
}

// bootOptions asks the node what it can do, before anything boots. A sandbox that
// needs the feature on a node that lost it is an [environmentError], and so is one
// that waits for a wipe on a node that would ignore it.
func (w *Worker) bootOptions(ctx context.Context, client NodeClient, sbx db.Sandbox) (bootOptions, error) {
	ictx, cancel := context.WithTimeout(ctx, w.cleanupTimeout)
	defer cancel()
	info, err := client.Info(ictx, &nodev1.InfoRequest{})
	if err != nil {
		return bootOptions{}, err
	}
	if sbx.WipesLogins() && !info.GetLogins() {
		return bootOptions{}, &environmentError{reasonLoginsNotWiped}
	}
	if info.GetEnvironment() {
		return bootOptions{feature: true}, nil
	}
	needs, err := w.store.SandboxNeedsEnvironment(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return bootOptions{}, err
	}
	if needs {
		return bootOptions{}, &environmentError{reasonEnvironmentUnsupported}
	}
	env, err := w.store.DecryptSandboxEnvForNode(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return bootOptions{}, err
	}
	return bootOptions{env: env}, nil
}

// cleanedDisk tells a start's last transaction what the start removed from the
// disk.
type cleanedDisk struct {
	// scrubbed: everything another environment left.
	scrubbed bool
	// wiped: the logins its creator left.
	wiped bool
}

func (c cleanedDisk) and(a appliedEnvironment) cleanedDisk {
	return cleanedDisk{scrubbed: c.scrubbed || a.scrubbed, wiped: c.wiped || a.wiped}
}

// startEnvironment puts the sandbox's environment in force in the boot b and
// opens its ingress.
//
// Its error is an [environmentError] (end the start with that reason),
// errStartSuperseded, errBootEnded, or a [RetryError] with the VM left as it is.
func (w *Worker) startEnvironment(ctx, opCtx context.Context, b environmentBoot) (cleanedDisk, error) {
	none := cleanedDisk{}
	if b.fromMemory && db.StartingState(b.sbx.State) {
		err := w.memoryEnvironment(ctx, opCtx, &b)
		if !errors.Is(err, errBootedAnew) {
			return none, err
		}
		// The VM booted again under the resume and lost its RAM: the
		// ordinary start follows.
		w.log.Info("VM booted again during its start", "sandbox", b.sbx.ID)
		if b.vm, err = w.readyVM(ctx, opCtx, b); err != nil {
			return none, err
		}
		b.fromMemory = false
	}
	if db.StartingState(b.sbx.State) {
		// The disk boots: a new boot for the AI proxy's placeholders. A
		// memory resume is the boot it was suspended in and has returned
		// above, unless its VM lost its RAM and booted the disk; a repair
		// (a ready sandbox) is no boot.
		if err := w.beginAIBoot(ctx, b); err != nil {
			return none, err
		}
	}
	if !b.feature {
		// Its variables are the VM's own, nothing is held.
		setup, err := w.beginSetup(ctx, opCtx, b)
		if err != nil {
			return none, err
		}
		if err := w.recordEnvironment(ctx, b, db.EnvironmentRecord{Delivery: db.EnvDeliveryVM}); err != nil {
			return none, err
		}
		applied := appliedEnvironment{delivery: db.EnvDeliveryVM}
		if setup.cloning() {
			if err := w.runClones(ctx, opCtx, setup, applied); err != nil {
				return none, err
			}
		}
		return none, w.writeSetupFiles(ctx, opCtx, setup, applied)
	}
	for range environmentRounds {
		cleaned, err := w.environmentRound(ctx, opCtx, &b)
		if !errors.Is(err, errBootedAnew) {
			return cleaned, err
		}
		w.log.Info("VM booted again during its start", "sandbox", b.sbx.ID)
		if b.vm, err = w.readyVM(ctx, opCtx, b); err != nil {
			return none, err
		}
	}
	return none, retry("vm keeps rebooting", w.backoff(b.job.Attempts))
}

func (w *Worker) environmentRound(ctx, opCtx context.Context, b *environmentBoot) (cleanedDisk, error) {
	none := cleanedDisk{}
	setup, err := w.beginSetup(ctx, opCtx, *b)
	if err != nil {
		return none, err
	}
	applied, err := w.applyEnvironment(ctx, opCtx, b)
	if err != nil {
		return none, err
	}
	cleaned := none.and(applied)
	if setup.cloning() {
		if err := w.runClones(ctx, opCtx, setup, applied); err != nil {
			return none, err
		}
		// The secret files inside the repositories were left out so far.
		if applied, err = w.applyEnvironment(ctx, opCtx, b); err != nil {
			return none, err
		}
		cleaned = cleaned.and(applied)
	}
	if err := w.writeSetupFiles(ctx, opCtx, setup, applied); err != nil {
		return none, err
	}
	return cleaned, w.openIngress(ctx, opCtx, *b, applied)
}

// appliedEnvironment is the set in force.
type appliedEnvironment struct {
	revision uint64
	delivery db.EnvDelivery
	scrubbed bool
	wiped    bool
	// callEnv are the variables to send with each call, for an old guest.
	callEnv map[string]string
}

// applyEnvironment begins, applies and records the environment of a boot. With
// more scrub paths than one call takes, it makes several calls, each with its own
// revision and the whole set; only after the last one is the disk scrubbed.
func (w *Worker) applyEnvironment(ctx, opCtx context.Context, b *environmentBoot) (appliedEnvironment, error) {
	limits := b.applyLimits(w)
	deadline := time.Now().Add(limits.step)
	var (
		removed    = map[string]bool{} // scrub paths already asked for
		restarted  bool
		refused    int
		tries      int
		lastReason string
	)
	for {
		if time.Until(deadline) < limits.try {
			return appliedEnvironment{}, retry("environment timeout", w.backoff(b.job.Attempts))
		}
		plan, err := w.beginEnvironment(ctx, *b)
		if err != nil {
			return appliedEnvironment{}, err
		}
		if plan.AIProxyUnavailable {
			w.log.Warn("the AI credentials of the sandbox's profile were left out: they go through the AI credentials proxy, "+
				"which this server has off", "sandbox", b.sbx.ID, "revision", plan.Revision)
			w.aiCredentialsWithheld(ctx, *b, db.AIWithheldProxyOff)
		}
		if plan.CredentialsWithheld {
			w.log.Warn("the AI credentials of the sandbox's profile were left out: they do not fit with its variables",
				"sandbox", b.sbx.ID, "revision", plan.Revision)
			w.aiCredentialsWithheld(ctx, *b, db.AIWithheldTooLarge)
		}
		if plan.Scrub && !b.vm.GetIngressHeld() && db.StartingState(b.sbx.State) {
			// Booted before the node or the server knew the hold: someone may
			// already be in. Nobody can see what the scrub is about to remove.
			if restarted {
				return appliedEnvironment{}, retry("ingress not held", w.backoff(b.job.Attempts))
			}
			restarted = true
			if err := w.restartHeld(ctx, opCtx, b); err != nil {
				return appliedEnvironment{}, err
			}
			continue
		}
		paths := slices.DeleteFunc(slices.Clone(plan.ScrubPaths), func(p string) bool { return removed[p] })
		last := len(paths) <= maxScrubPaths
		paths = paths[:min(len(paths), maxScrubPaths)]

		record, err := w.callApply(opCtx, *b, plan, paths)
		if stop := w.interrupted(ctx, *b); stop != nil {
			return appliedEnvironment{}, stop
		}
		if err == nil {
			for _, p := range paths {
				removed[p] = true
			}
			if !last {
				continue
			}
			record.Scrubbed = plan.Scrub
			if b.upgrade.forward() {
				record.PinTo, record.EndsAt = &b.upgrade.target.Version, plan.EndsAt
			}
			if plan.MissingVersions > 0 {
				w.log.Warn("scrubbed a disk whose environment versions are gone; links of them may be left",
					"sandbox", b.sbx.ID, "versions", plan.MissingVersions)
			}
			if err := w.recordEnvironment(ctx, *b, record); err != nil {
				return appliedEnvironment{}, err
			}
			// With a wipe callApply only succeeds on the answer that it was done.
			applied := appliedEnvironment{revision: plan.Revision, delivery: record.Delivery, scrubbed: plan.Scrub, wiped: plan.Wipe}
			if record.Delivery == db.EnvDeliveryCall {
				applied.callEnv = plan.Env
			}
			return applied, nil
		}

		if errors.Is(err, errLoginsNotWiped) {
			w.log.Warn("the node or the guest agent cannot wipe the creator's logins; the sandbox does not start",
				"sandbox", b.sbx.ID, "revision", plan.Revision)
			return appliedEnvironment{}, &environmentError{reasonLoginsNotWiped}
		}
		code := status.Code(err)
		if code == codes.FailedPrecondition || code == codes.NotFound {
			return appliedEnvironment{}, w.bootLost(ctx, opCtx, *b)
		}
		// The node's message may quote a path or a name.
		w.log.Warn("applying the environment failed", "sandbox", b.sbx.ID, "revision", plan.Revision,
			"code", code.String(), "scrub", plan.Scrub)
		lastReason = classify(err)
		tries++
		if environmentRefused(err) {
			refused++
		}
		if tries == limits.tries {
			if refused == tries {
				reason := reasonEnvironmentFailed
				if plan.Scrub {
					reason = reasonScrubFailed
				}
				return appliedEnvironment{}, &environmentError{reason}
			}
			return appliedEnvironment{}, retry(lastReason, w.backoff(b.job.Attempts))
		}
		if !sleepCtx(opCtx, w.backoff(tries)) {
			return appliedEnvironment{}, w.interruptedOrRetry(ctx, *b)
		}
	}
}

// environmentRefused reports whether the node answered that the set cannot be
// applied. Every other error says nothing about the set: the link broke, the
// call was cut off, or the guest did not answer in time.
func environmentRefused(err error) bool {
	if errors.Is(err, errOldGuestScrub) {
		return true
	}
	switch status.Code(err) {
	case codes.Internal, codes.InvalidArgument, codes.AlreadyExists, codes.ResourceExhausted, codes.Aborted:
		return true
	default:
		return false
	}
}

// beginEnvironment commits the revision of the next call.
func (w *Worker) beginEnvironment(ctx context.Context, b environmentBoot) (db.EnvironmentPlan, error) {
	if stop := w.interrupted(ctx, b); stop != nil {
		return db.EnvironmentPlan{}, stop
	}
	var (
		plan db.EnvironmentPlan
		err  error
	)
	if b.upgrade.forward() {
		plan, err = w.store.BeginUpgrade(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, b.upgrade.target)
	} else {
		plan, err = w.store.BeginEnvironment(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration)
	}
	if err == nil {
		return plan, nil
	}
	if _, ok := errors.AsType[*environments.ValidationError](err); ok {
		return db.EnvironmentPlan{}, &environmentError{reasonEnvironmentTooLarge}
	}
	return db.EnvironmentPlan{}, w.storeFailure(b, err, "environment begin failed")
}

// aiCredentialsWithheld records the event that tells the user why the boot's
// AI credentials were left out. A failure costs the event only.
func (w *Worker) aiCredentialsWithheld(ctx context.Context, b environmentBoot, reason string) {
	if err := w.store.RecordAICredentialsWithheld(ctx, b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, reason); err != nil {
		w.log.Warn("recording that AI credentials were left out failed", "sandbox", b.sbx.ID, "reason", classify(err))
	}
}

// beginAIBoot records that b boots the disk (see startEnvironment).
func (w *Worker) beginAIBoot(ctx context.Context, b environmentBoot) error {
	if stop := w.interrupted(ctx, b); stop != nil {
		return stop
	}
	if err := w.store.BeginAIBoot(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration); err != nil {
		return w.storeFailure(b, err, "ai boot failed")
	}
	return nil
}

// recordEnvironment stores that the environment is in force.
func (w *Worker) recordEnvironment(ctx context.Context, b environmentBoot, r db.EnvironmentRecord) error {
	r.LifecycleGeneration = b.sbx.LifecycleGeneration
	_, err := w.store.RecordEnvironment(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, r)
	if err != nil {
		return w.storeFailure(b, err, "environment record failed")
	}
	return nil
}

// storeFailure turns a store error of this boot's job into what the start does.
func (w *Worker) storeFailure(b environmentBoot, err error, reason string) error {
	if errors.Is(err, db.ErrJobNotLeased) || errors.Is(err, db.ErrNotFound) || errors.Is(err, db.ErrConflict) {
		return errStartSuperseded
	}
	if errors.Is(err, db.ErrUpgradeStale) {
		return errUpgradeStale
	}
	if errors.Is(err, db.ErrUpgradeExpired) {
		return errUpgradeExpired
	}
	return retry(reason, w.backoff(b.job.Attempts))
}

// callApply is one ApplyEnvironment with contents. A guest agent that predates it
// gets the scrub through Exec and no secret file. The wipe of a creator's logins
// has no such replacement: anything but the answer that it was done is
// errLoginsNotWiped.
func (w *Worker) callApply(ctx context.Context, b environmentBoot, plan db.EnvironmentPlan, paths []string) (db.EnvironmentRecord, error) {
	actx, cancel := context.WithTimeout(ctx, b.applyLimits(w).try)
	defer cancel()
	plan, err := w.leaveOutLinked(actx, b, plan)
	if err != nil {
		return db.EnvironmentRecord{}, err
	}
	req := &nodev1.ApplyEnvironmentRequest{
		SandboxId:         b.sbx.ID,
		Revision:          plan.Revision,
		Env:               plan.Env,
		Scrub:             plan.Scrub,
		ScrubPaths:        paths,
		GitCredentials:    plan.GitCredentials,
		WipeCreatorLogins: plan.Wipe,
	}
	for _, f := range plan.Files {
		req.Files = append(req.Files, &nodev1.SecretFile{Path: f.Path, Contents: []byte(f.Contents)})
	}
	resp, err := b.client.ApplyEnvironment(actx, req)
	record := db.EnvironmentRecord{Revision: plan.Revision, Delivery: db.EnvDeliveryApplied}
	switch {
	case plan.Wipe && (status.Code(err) == codes.Unimplemented || err == nil && !resp.GetWiped()):
		return record, errLoginsNotWiped
	case status.Code(err) == codes.Unimplemented:
		record.Delivery = db.EnvDeliveryCall
		record.Results = append(notSupported(plan), plan.LeftOut...)
		if plan.Scrub {
			err = scrubOldGuest(actx, b.client, b.sbx.ID, paths)
		} else {
			err = nil
		}
		return record, err
	case err != nil:
		return record, err
	case resp.GetRevision() != plan.Revision:
		return record, status.Error(codes.Internal, "another revision is in force")
	}
	results, dropped := skippedFiles(plan, resp.GetSkipped())
	record.Results = append(results, plan.LeftOut...)
	if len(results)+dropped > 0 {
		w.log.Info("environment applied with skipped paths", "sandbox", b.sbx.ID,
			"files", len(results), "scrub_paths", dropped)
	}
	return record, nil
}

// skippedFiles keeps the skips of the sandbox's own secret files and counts the
// others: those come from scrub_paths, which can be another account's.
func skippedFiles(plan db.EnvironmentPlan, skipped []*nodev1.SkippedFile) (results []db.SetupResult, dropped int) {
	own := make(map[string]bool, len(plan.Files))
	for _, f := range plan.Files {
		own[f.Path] = true
	}
	for _, s := range skipped {
		// The answer lists the files first, so the first entry of a path is the
		// file's own.
		if !own[s.GetPath()] {
			dropped++
			continue
		}
		delete(own, s.GetPath())
		results = append(results, db.SetupResult{Path: s.GetPath(), Reason: skipReason(s.GetReason())})
	}
	return results, dropped
}

// skipReason is the name of a skip in the stored setup results.
func skipReason(r nodev1.SkipReason) string {
	switch r {
	case nodev1.SkipReason_SKIP_REASON_INVALID:
		return "invalid"
	case nodev1.SkipReason_SKIP_REASON_ABSOLUTE:
		return "absolute"
	case nodev1.SkipReason_SKIP_REASON_ESCAPES:
		return "escapes"
	case nodev1.SkipReason_SKIP_REASON_EXISTS:
		return "exists"
	case nodev1.SkipReason_SKIP_REASON_NOT_A_DIRECTORY:
		return "not_a_directory"
	case nodev1.SkipReason_SKIP_REASON_IS_A_DIRECTORY:
		return "is_a_directory"
	case nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE:
		return "not_writable"
	default:
		return "unknown"
	}
}

// openIngress ends the hold of the boot that applied was put in force in. Every
// start and repair of a held VM comes through here, so this is where the SSH keys
// of people who may not use the sandbox go, and the SSH ingress of a suspended
// account is closed, before anyone gets in.
func (w *Worker) openIngress(ctx, opCtx context.Context, b environmentBoot, applied appliedEnvironment) error {
	warned := false
	for try := 1; ; try++ {
		if err := w.removeKeysBeforeOpen(ctx, opCtx, b); err != nil {
			return err
		}
		if err := w.setSSHIngressBeforeOpen(ctx, opCtx, b, &warned); err != nil {
			return err
		}
		err := w.store.CheckOpenIngress(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, applied.revision)
		if err != nil {
			return w.storeFailure(b, err, "ingress check failed")
		}
		if stop := w.interrupted(ctx, b); stop != nil {
			return stop
		}
		octx, cancel := context.WithTimeout(opCtx, openIngressTimeout)
		resp, err := b.client.ApplyEnvironment(octx, &nodev1.ApplyEnvironmentRequest{SandboxId: b.sbx.ID, OpenIngress: true})
		cancel()
		if stop := w.interrupted(ctx, b); stop != nil {
			return stop // it may have worked; the next delivery repeats the start
		}
		switch code := status.Code(err); {
		case err == nil && applied.delivery == db.EnvDeliveryApplied && resp.GetRevision() != applied.revision:
			return errBootedAnew
		case err == nil:
			return nil
		case code == codes.FailedPrecondition || code == codes.NotFound:
			return w.bootLost(ctx, opCtx, b)
		}
		w.log.Warn("opening the ingress failed", "sandbox", b.sbx.ID, "try", try, "code", status.Code(err).String())
		if try == environmentTries {
			return retry(classify(err), w.backoff(b.job.Attempts))
		}
		if !sleepCtx(opCtx, w.backoff(try)) {
			return w.interruptedOrRetry(ctx, b)
		}
	}
}

// bootLost decides what a call means that found no READY VM, or not the one it
// was for: somebody else's work now, a boot to begin again in, or the end of it.
func (w *Worker) bootLost(ctx, opCtx context.Context, b environmentBoot) error {
	err := w.store.CheckOpenIngress(ctx, b.claim(w), b.sbx.OwnerID, b.sbx.ID, b.sbx.LifecycleGeneration, 0)
	if err != nil {
		return w.storeFailure(b, err, "sandbox read failed")
	}
	if _, err := w.readyVM(ctx, opCtx, b); err != nil {
		return err
	}
	return errBootedAnew
}

// readyVM reads the VM of a boot, and answers errBootEnded when it is not READY.
func (w *Worker) readyVM(ctx, opCtx context.Context, b environmentBoot) (*nodev1.VM, error) {
	vctx, cancel := context.WithTimeout(opCtx, nodeInventoryTimeout)
	defer cancel()
	vm, err := b.client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: b.sbx.ID})
	if stop := w.interrupted(ctx, b); stop != nil {
		return nil, stop
	}
	switch {
	case status.Code(err) == codes.NotFound:
		return nil, errBootEnded
	case err != nil:
		return nil, retry(classify(err), w.backoff(b.job.Attempts))
	case vm.GetState() != nodev1.VMState_VM_STATE_READY:
		return nil, errBootEnded
	}
	return vm, nil
}

// restartHeld boots a running VM again with its ingress held. Its disk is kept.
func (w *Worker) restartHeld(ctx, opCtx context.Context, b *environmentBoot) error {
	w.log.Info("restarting a VM that was not held before its scrub", "sandbox", b.sbx.ID)
	if _, err := w.stopVMConfirmed(opCtx, derefNode(b.sbx.NodeID), b.sbx.ID, 0); err != nil {
		if stop := w.interrupted(ctx, *b); stop != nil {
			return stop
		}
		return retry(classify(err), w.backoff(b.job.Attempts))
	}
	bctx, cancel := context.WithTimeout(opCtx, w.bootTimeout)
	defer cancel()
	vm, err := b.client.StartVM(bctx, &nodev1.StartVMRequest{SandboxId: b.sbx.ID, HoldIngress: true})
	if stop := w.interrupted(ctx, *b); stop != nil {
		return stop
	}
	if err != nil {
		return retry(classify(err), w.backoff(b.job.Attempts))
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		return errBootEnded
	}
	b.vm = vm
	return nil
}

// interrupted is the error of a job that may not go on: its claim or the worker
// ended, or its guard was lost.
func (w *Worker) interrupted(ctx context.Context, b environmentBoot) error {
	if b.lease.Lost() || ctx.Err() != nil {
		return errStartSuperseded
	}
	if b.guard.Err() != nil {
		return retry("sandbox guard lost", w.backoff(b.job.Attempts))
	}
	return nil
}

// interruptedOrRetry is interrupted for a pause that was cut short.
func (w *Worker) interruptedOrRetry(ctx context.Context, b environmentBoot) error {
	if err := w.interrupted(ctx, b); err != nil {
		return err
	}
	return retry("cancelled", w.backoff(b.job.Attempts))
}
