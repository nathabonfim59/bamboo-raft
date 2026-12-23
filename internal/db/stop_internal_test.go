package db_test

// Internal stops against real PostgreSQL (dbtest.Open, gated by
// BBRAFT_TEST_DATABASE_URL): which rows may be archived by the server itself,
// and that the reason survives to the end.

import (
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestAcceptInternalStopRefusals(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 16, MemoryMiB: 16384, DiskGiB: 200})
	accept := func(o uuid.UUID, sbx db.Sandbox, version int64, reason string) error {
		_, _, err := s.AcceptInternalStop(t.Context(), db.InternalStopParams{
			Owner: o, SandboxID: sbx.ID, ExpectedVersion: version, Reason: reason,
		})
		return err
	}
	ready := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
	if err := accept(own, ready, ready.Version, ""); err == nil {
		t.Error("accepted without a reason")
	}
	if err := accept(own, ready, 0, "vm_failed"); err == nil {
		t.Error("accepted without a version")
	}
	if err := accept(own, ready, ready.Version+1, "vm_failed"); !errors.Is(err, db.ErrConflict) {
		t.Errorf("stale version: %v, want ErrConflict", err)
	}
	if err := accept(owner(t, s), ready, ready.Version, "vm_failed"); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("foreign owner: %v, want ErrNotFound", err)
	}

	// A first boot that failed has no disk to keep.
	res, err := s.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: "bx_22222222", Owner: own, MachineType: "small", Name: "never ready", NodeID: "node-a",
		Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}, MaxAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := accept(own, res.Sandbox, res.Sandbox.Version, "vm_failed"); !errors.Is(err, db.ErrInvalidState) {
		t.Errorf("provisioning row: %v, want ErrInvalidState", err)
	}
	failed, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
		SandboxID: res.Sandbox.ID, Owner: own, FromStates: []db.SandboxState{db.StateProvisioning},
		ExpectedVersion: res.Sandbox.Version, To: db.StateError, ErrorReason: "boot_failed",
	})
	if err != nil {
		t.Fatal(err)
	}
	if was, err := s.SandboxWasReady(t.Context(), own, failed.ID); err != nil || was {
		t.Errorf("SandboxWasReady of a failed first boot = %v, %v", was, err)
	}
	if err := accept(own, failed, failed.Version, "vm_failed"); !errors.Is(err, db.ErrInvalidState) {
		t.Errorf("never-ready error row: %v, want ErrInvalidState", err)
	}
	if _, err := s.SandboxWasReady(t.Context(), owner(t, s), failed.ID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("SandboxWasReady of a foreign sandbox: %v, want ErrNotFound", err)
	}

	op, sbx, err := s.AcceptInternalStop(t.Context(), db.InternalStopParams{
		Owner: own, SandboxID: ready.ID, ExpectedVersion: ready.Version, Reason: "vm_failed",
	})
	if err != nil || sbx.State != db.StateArchiving || sbx.ErrorReason != "vm_failed" || sbx.Reserved != ready.Reserved {
		t.Fatalf("accepted = %+v, %v", sbx, err)
	}
	if err := accept(own, sbx, sbx.Version, "vm_failed"); !errors.Is(err, db.ErrInvalidState) {
		t.Errorf("second acceptance: %v, want ErrInvalidState", err)
	}
	// A user's stop joins it and leaves the reason.
	joined, after, _, created, err := s.AcceptSandboxStop(t.Context(), own, ready.ID, true)
	if err != nil || created || joined.ID != op.ID || after.ErrorReason != "vm_failed" {
		t.Errorf("joining stop = %+v created=%v reason %q, %v", joined, created, after.ErrorReason, err)
	}
}

// TestInternalStopRecordsDiskNode: a row that was in error when migration 00007
// ran has no disk_node_id although its disk exists. The internal stop records
// the node, so a resume that takes the stop over and does not boot leaves the
// disk findable and marked as the only copy.
func TestInternalStopRecordsDiskNode(t *testing.T) {
	for _, reserved := range []bool{false, true} {
		t.Run(map[bool]string{false: "reservation released", true: "still reserved"}[reserved], func(t *testing.T) {
			s, own := genStore(t)
			sbx := phase1CreateReady(t, s, own, db.CreateSandboxParams{})
			sbx, err := s.TransitionSandbox(t.Context(), db.TransitionParams{
				SandboxID: sbx.ID, Owner: own, FromStates: []db.SandboxState{db.StateReady},
				ExpectedVersion: sbx.Version, To: db.StateError, ErrorReason: "vm_failed",
			})
			if err != nil {
				t.Fatal(err)
			}
			if !reserved {
				if err := s.ReleaseSandboxReservation(t.Context(), own, sbx.ID); err != nil {
					t.Fatal(err)
				}
			}
			genExec(t, s, `UPDATE sandboxes SET disk_node_id = NULL WHERE id = $1`, sbx.ID)
			sbx, err = s.Sandbox(t.Context(), own, sbx.ID)
			if err != nil {
				t.Fatal(err)
			}

			op, out, err := s.AcceptInternalStop(t.Context(), db.InternalStopParams{
				Owner: own, SandboxID: sbx.ID, ExpectedVersion: sbx.Version, Reason: "vm_failed",
			})
			if err != nil {
				t.Fatal(err)
			}
			if out.DiskNodeID == nil || *out.DiskNodeID != "node-a" || out.Reserved.DiskGiB != sbx.Desired.DiskGiB {
				t.Fatalf("after the acceptance: disk on %v, %d GiB reserved; want node-a and %d",
					out.DiskNodeID, out.Reserved.DiskGiB, sbx.Desired.DiskGiB)
			}
			phase1ClaimKind(t, s, "kd-worker", db.JobStop) // also ends the first boot's job
			acc, err := s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID, SupersedeStopID: op.ID})
			if err != nil {
				t.Fatal(err)
			}
			job := phase1ClaimKind(t, s, "kd-worker", db.JobResume)
			got, err := s.FinalizeSandboxResumeFailure(t.Context(), job.ID, "kd-worker", job.LeaseToken, db.FinalizeResumeFailureParams{
				Owner: own, SandboxID: sbx.ID, Generation: acc.Sandbox.LifecycleGeneration, Version: acc.Sandbox.Version,
			}, "boot_failed")
			if err != nil || got.DiskNodeID == nil || *got.DiskNodeID != "node-a" || !got.KeptDiskUnsaved {
				t.Fatalf("after the failed boot: disk on %v, unsaved %v, %v", got.DiskNodeID, got.KeptDiskUnsaved, err)
			}
		})
	}
}
