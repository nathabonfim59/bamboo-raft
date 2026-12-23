package node

import "time"

// snapshotStep names the part of a SaveSnapshot or SnapshotVM call that was
// running, for the one WARN a failed call logs (logSnapshotFailure). The
// empty step is before any work: a refused request (its arguments, the VM's
// state, a name already taken, QEMU without Phase 2 support) is not a failed
// snapshot and logs nothing.
type snapshotStep string

const (
	// snapStepStage: SaveSnapshot created its local stage.
	snapStepStage snapshotStep = "stage"
	// snapStepFreeze: the guest's first Freeze.
	snapStepFreeze snapshotStep = "freeze"
	// snapStepPause: SaveSnapshot pauses QEMU's vCPUs.
	snapStepPause snapshotStep = "pause"
	// snapStepCopy: SaveSnapshot copies the disk into its stage.
	snapStepCopy snapshotStep = "copy"
	// snapStepResume: SaveSnapshot resumes QEMU's vCPUs.
	snapStepResume snapshotStep = "resume"
	// snapStepVerifyLease: the second Freeze, which proves the first one's
	// lease held through the copy or the cut.
	snapStepVerifyLease snapshotStep = "verify-lease"
	// snapStepThaw: the guest's Thaw.
	snapStepThaw snapshotStep = "thaw"
	// snapStepPublish: SaveSnapshot makes its stage a snapshot.
	snapStepPublish snapshotStep = "publish"
	// snapStepPrepare: SnapshotVM sets up its cut (hydration pause, dirty
	// bitmap, marker, fleece).
	snapStepPrepare snapshotStep = "prepare"
	// snapStepCut: SnapshotVM's cut transaction.
	snapStepCut snapshotStep = "cut"
	// snapStepExport: SnapshotVM exports the cut and opens it.
	snapStepExport snapshotStep = "export"
	// snapStepUpload: SnapshotVM reads the cut and writes chunks and the
	// manifest to the object store.
	snapStepUpload snapshotStep = "upload"
	// snapStepFinish: SnapshotVM settles the written cut and records the
	// last manifest.
	snapStepFinish snapshotStep = "finish"
)

// snapshotTrace follows one snapshot call's step. Only the call's own
// goroutine sets and reads it; a nil trace ignores the steps.
type snapshotTrace struct {
	step snapshotStep
}

// at records that the call entered step.
func (t *snapshotTrace) at(step snapshotStep) {
	if t != nil {
		t.step = step
	}
}

// logSnapshotFailure logs the one WARN of a snapshot call that failed after
// its work began: the call, the sandbox, the snapshot's name (SaveSnapshot's
// id, SnapshotVM's manifest key), the step, the time since the call began and
// the error as the caller gets it. Nothing for a success or a refusal.
func (m *Manager) logSnapshotFailure(rpc, sandbox, snapshot string, t *snapshotTrace, start time.Time, err error) {
	if err == nil || t.step == "" {
		return
	}
	m.log.Warn("node: snapshot failed", "rpc", rpc, "sandbox", sandbox, "snapshot", snapshot,
		"step", string(t.step), "elapsed", time.Since(start), "error", err)
}
