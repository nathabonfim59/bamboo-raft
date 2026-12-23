package lifecycle_test

// Starts of rows that a server of the build before migration 00026 wrote, and
// which starts leave the user's files alone. PostgreSQL plus nodefakes; the tests
// skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// forgetEnvironment makes a row what the build before writes: it knows no pin and
// no disk record.
func (r *startRig) forgetEnvironment(t *testing.T, sandboxID string) {
	t.Helper()
	rsmExec(t, r.rsmEnv, `UPDATE sandboxes SET environment_version_id = NULL, disk_env_versions = NULL, disk_foreign = false
		WHERE id = $1`, sandboxID)
}

// oldCopy is a copy of a saved sandbox of r.own on node-b, made by own through a
// share code on a server of the build before. Its provision job is queued.
func (r *startRig) oldCopy(t *testing.T, own uuid.UUID) (db.Sandbox, db.SnapshotShare) {
	t.Helper()
	source, gen := r.saved(t)
	saved := pfSave(t, r.rsmEnv, "web", source, gen)
	share, _, err := r.store.CreateSnapshotShare(t.Context(), r.own, "web")
	if err != nil {
		t.Fatal(err)
	}
	sbx := pfCreate(t, r.rsmEnv, own, "node-b", gen, saved, share.ID)
	r.forgetEnvironment(t, sbx.ID)
	return r.sandbox(t, own, sbx.ID), share
}

// TestStartOldCopy: a copy of another account's disk that the build before
// admitted is scrubbed before its ingress opens, also when its share is gone. A
// copy of the account's own disk keeps its files.
func TestStartOldCopy(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ownShare  bool
		dropShare bool
		scrubs    bool
	}{
		{name: "another account's", scrubs: true},
		{name: "another account's, share gone", dropShare: true, scrubs: true},
		{name: "its own", ownShare: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newStartRig(t)
			own := r.own
			if !tc.ownShare {
				own = r.owner(t)
			}
			sbx, share := r.oldCopy(t, own)
			if tc.dropShare {
				rsmExec(t, r.rsmEnv, `DELETE FROM snapshot_shares WHERE id = $1`, share.ID)
			}
			p := startPath{node: "node-b", planted: true, scrubs: tc.scrubs}
			probe := &startProbe{at: -1}
			r.attempt(t, sbx, p, probe) // looks at the key around every step
			if !slices.Equal(probe.steps, pathFork.steps) {
				t.Fatalf("the worker did %q, want %q", probe.steps, pathFork.steps)
			}
			n := r.nodes["node-b"]
			got := r.sandbox(t, own, sbx.ID)
			env, _ := n.Node.Environment(sbx.ID)
			if got.State != db.StateReady || got.Disk.Foreign || env.IngressHeld || env.Revision == 0 {
				t.Fatalf("%s (%q), foreign=%v held=%v revision=%d", got.State, got.ErrorReason, got.Disk.Foreign, env.IngressHeld, env.Revision)
			}
			if len(env.Env) != 0 || len(env.Files) != 0 {
				t.Errorf("an unpinned copy got %d variables and %d files", len(env.Env), len(env.Files))
			}
			if kept := startExists(startHome(n, sbx.ID, startPlanted)); kept == tc.scrubs {
				t.Errorf("the key in the copy is there: %v, scrubs: %v", kept, tc.scrubs)
			}
		})
	}
}

// TestStartOldCopyWithoutTheFeature: a node without the environment feature cannot
// scrub, so a copy of another account's disk that the build before admitted ends
// there in error, before anything boots. A copy of the account's own disk needs
// no scrub and starts with its files.
func TestStartOldCopyWithoutTheFeature(t *testing.T) {
	for _, ownShare := range []bool{false, true} {
		t.Run(fmt.Sprintf("own share=%v", ownShare), func(t *testing.T) {
			r := newStartRig(t)
			own := r.own
			if !ownShare {
				own = r.owner(t)
			}
			sbx, _ := r.oldCopy(t, own)
			n := r.nodes["node-b"]
			rsmExec(t, r.rsmEnv, `UPDATE nodes SET features = '{}' WHERE id = 'node-b'`)
			n.Node.DisablePhase4 = true
			r.settle(t)
			got := r.sandbox(t, own, sbx.ID)
			if !ownShare {
				if got.State != db.StateError || got.ErrorReason != "environment_unsupported" {
					t.Fatalf("%s (%q), want error (environment_unsupported)", got.State, got.ErrorReason)
				}
				if n.hasVM(t, sbx.ID) {
					t.Error("a VM with the unscrubbed disk is there")
				}
				return
			}
			if got.State != db.StateReady || got.EnvDelivery != db.EnvDeliveryVM || got.Disk.Foreign {
				t.Fatalf("%s (%q), delivery %s, foreign=%v", got.State, got.ErrorReason, got.EnvDelivery, got.Disk.Foreign)
			}
			if !startExists(startHome(n, sbx.ID, startPlanted)) {
				t.Error("something removed the key")
			}
		})
	}
}

// TestStartOldSandbox: a job that the build before queued runs on this one, and
// the sandbox, unpinned, gets its own variables and nothing else. Its resume keeps
// the user's files.
func TestStartOldSandbox(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "start", NodeID: "node-a",
		Env: map[string]string{"MINE": "yes"}, Reserve: startSize, MaxAttempts: startAttempts,
	})
	if err != nil {
		t.Fatal(err)
	}
	id := res.Sandbox.ID
	r.forgetEnvironment(t, id)
	check := func(when string) {
		t.Helper()
		got := r.sandbox(t, r.own, id)
		env, _ := n.Node.Environment(id)
		if got.State != db.StateReady || got.EnvironmentVersionID != nil || got.Disk.Foreign || got.Disk.Versions != nil {
			t.Fatalf("%s: %s (%q), pinned=%v, disk %+v", when, got.State, got.ErrorReason, got.EnvironmentVersionID != nil, got.Disk)
		}
		if env.Revision == 0 || env.IngressHeld || !maps.Equal(env.Env, map[string]string{"MINE": "yes"}) || len(env.Files) != 0 {
			t.Fatalf("%s: revision %d, held=%v, %d variables, %d files", when, env.Revision, env.IngressHeld, len(env.Env), len(env.Files))
		}
	}
	probe := &startProbe{at: -1}
	r.attempt(t, res.Sandbox, pathProvision, probe)
	if !slices.Equal(probe.steps, pathProvision.steps) {
		t.Fatalf("the worker did %q", probe.steps)
	}
	check("first start")

	r.plantKey(t, n, id)
	r.stop(t, id)
	r.resume(t, id)
	r.settle(t)
	check("resume")
	if !startExists(startHome(n, id, startPlanted)) {
		t.Error("the resume removed the user's key")
	}
}

// plantKey writes a key of the user's, which a scrub removes.
func (r *startRig) plantKey(t *testing.T, n *rsmNode, sandboxID string) {
	t.Helper()
	path := startHome(n, sandboxID, startPlanted)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("a key"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestStartKeepsTheUsersFiles: a resume and a fork in the same environment scrub
// nothing. The tables of both paths show that another environment does.
func TestStartKeepsTheUsersFiles(t *testing.T) {
	t.Run("resume", func(t *testing.T) {
		r := newStartRig(t)
		sbx, _ := r.saved(t)
		r.resume(t, sbx.ID)
		r.settle(t)
		p := pathResume
		p.env, p.scrubs = "base", false
		r.started(t, sbx, p)
	})
	t.Run("fork", func(t *testing.T) {
		r := newStartRig(t)
		source, gen := r.saved(t)
		res, err := r.store.AdmitFork(t.Context(), db.ForkAdmitParams{
			ID: ids.Sandbox(), Owner: r.own, SourceID: source.ID, MachineType: source.MachineType, Name: "fork",
			InheritEnv: true, NodeID: "node-b", Reserve: startSize, MaxAttempts: startAttempts, SourceGenerationID: &gen.ID,
		})
		if err != nil {
			t.Fatal(err)
		}
		r.settle(t)
		p := pathFork
		p.env, p.scrubs = "base", false
		r.started(t, res.Sandbox, p)
	})
}

// TestRepairOnlyLackedTheFeature: a pinned sandbox ran on a node without the
// feature, its variables as the VM's own env. When the node has the feature, the
// running VM gets its environment, and nothing of the user's is removed.
func TestRepairOnlyLackedTheFeature(t *testing.T) {
	r := newStartRig(t)
	n := r.nodes["node-a"]
	// It passes nothing, so the old node takes the sandbox.
	if _, err := r.store.CreateEnvironment(t.Context(), r.own, "plain"); err != nil {
		t.Fatal(err)
	}
	r.environmentFeature(t, false)
	res, err := r.store.CreateSandbox(t.Context(), db.CreateSandboxParams{
		ID: ids.Sandbox(), Owner: r.own, MachineType: "small", Name: "start", NodeID: "node-a",
		Env: map[string]string{"MINE": "yes"}, Environment: db.EnvironmentChoice{Name: "plain"},
		Reserve: startSize, MaxAttempts: startAttempts,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.settle(t)
	sbx := r.sandbox(t, r.own, res.Sandbox.ID)
	if sbx.State != db.StateReady || sbx.EnvironmentVersionID == nil || sbx.EnvDelivery != db.EnvDeliveryVM || sbx.EnvironmentRevision != 0 {
		t.Fatalf("%s (%q), pinned=%v, delivery %s, revision %d", sbx.State, sbx.ErrorReason,
			sbx.EnvironmentVersionID != nil, sbx.EnvDelivery, sbx.EnvironmentRevision)
	}
	r.plantKey(t, n, sbx.ID)

	r.environmentFeature(t, true)
	r.w.ReapOnce(t.Context())
	if got := r.repairJobs(t, sbx, db.JobQueued); got != 1 {
		t.Fatalf("%d repair jobs, want 1", got)
	}
	probe := &startProbe{at: -1}
	r.attempt(t, sbx, pathRepair, probe)
	if !slices.Equal(probe.steps, pathRepair.steps) { // no stop and no boot among them
		t.Fatalf("the worker did %q, want %q", probe.steps, pathRepair.steps)
	}
	got := r.sandbox(t, r.own, sbx.ID)
	env, _ := n.Node.Environment(sbx.ID)
	if got.State != db.StateReady || got.EnvDelivery != db.EnvDeliveryApplied || env.Revision == 0 ||
		env.IngressHeld || !maps.Equal(env.Env, map[string]string{"MINE": "yes"}) {
		t.Fatalf("%s, delivery %s, revision %d, held=%v, %d variables", got.State, got.EnvDelivery, env.Revision, env.IngressHeld, len(env.Env))
	}
	if !startExists(startHome(n, sbx.ID, startPlanted)) {
		t.Error("the user's key is gone")
	}
	r.w.ReapOnce(t.Context())
	if got := r.repairJobs(t, sbx, db.JobQueued); got != 0 {
		t.Errorf("%d more repair jobs", got)
	}
}
