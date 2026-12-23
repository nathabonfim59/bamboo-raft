package node

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	nodev1 "github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestKVMEraseKeepsCopies erases a real sandbox that has a committed snapshot,
// a fork booted from it and a quarantined copy of its own: the erase answers
// 0, the copy is gone and nothing of the id is left, while the fork still
// boots and reads the file the source wrote and a new VM from the snapshot
// does too. Needs BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR; skips without.
func TestKVMEraseKeepsCopies(t *testing.T) {
	imageDir := requireKVM(t)
	m := newKVMManager(t, imageDir)
	dataDir := m.store.DataDir()
	c := startNodeClient(t, &harness{mg: m})
	ctx := t.Context()
	res := &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}
	created := []string{}
	t.Cleanup(func() {
		for _, id := range created {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			_, _ = m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
			cancel()
		}
	})
	create := func(req *nodev1.CreateVMRequest) string {
		t.Helper()
		req.SandboxId = ids.Sandbox()
		req.Resources = res
		created = append(created, req.SandboxId)
		cctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		if _, err := m.CreateVM(cctx, req); err != nil {
			t.Fatalf("CreateVM: %v", err)
		}
		return req.SandboxId
	}
	const file, content = "erasek/kept.txt", "kept by the copies\n"
	read := func(id, what string) {
		t.Helper()
		got := envkExec(t, c, id, "cat "+file, nil)
		if got.Stdout != content {
			t.Fatalf("%s reads %q, want %q", what, got.Stdout, content)
		}
	}

	source := create(&nodev1.CreateVMRequest{})
	envkPut(t, c, source, file, []byte(content))
	envkExec(t, c, source, "sync", nil)
	snap := "erasek-" + source
	if _, err := m.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: source, SnapshotId: snap}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	t.Cleanup(func() {
		_, _ = m.DeleteSnapshot(context.Background(), &nodev1.DeleteSnapshotRequest{SnapshotId: snap})
	})
	fork := create(&nodev1.CreateVMRequest{FromSnapshot: snap})
	read(fork, "the fork before the erase")
	if err := erasePlantOrphan(dataDir)(ctx, t, source); err != nil {
		t.Fatalf("plant an orphan: %v", err)
	}
	if orphans, _ := filepath.Glob(filepath.Join(dataDir, "orphans", source+"-*")); len(orphans) == 0 {
		t.Fatal("the planted orphan is not there")
	}

	ectx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	resp, err := m.EraseSandbox(ectx, &nodev1.EraseSandboxRequest{SandboxId: source})
	cancel()
	if err != nil || resp.GetRemainingItems() != 0 {
		t.Fatalf("EraseSandbox = %d, %v; want 0", resp.GetRemainingItems(), err)
	}
	if orphans, _ := filepath.Glob(filepath.Join(dataDir, "orphans", source+"-*")); len(orphans) != 0 {
		t.Errorf("the orphan is still there: %d entries", len(orphans))
	}
	if found, err := eraseTracesOf(dataDir)(ctx, t, source); err != nil || len(found) != 0 {
		t.Errorf("traces of the erased sandbox: %v, %v", found, err)
	}

	// The fork boots again from its own disk and still reads the file.
	if _, err := m.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: fork, GraceSeconds: 30}); err != nil {
		t.Fatalf("StopVM (fork): %v", err)
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	_, err = m.StartVM(sctx, &nodev1.StartVMRequest{SandboxId: fork})
	cancel()
	if err != nil {
		t.Fatalf("StartVM (fork) after the erase: %v", err)
	}
	read(fork, "the fork after the erase")

	// A new VM from the saved snapshot boots and reads it too.
	fresh := create(&nodev1.CreateVMRequest{FromSnapshot: snap})
	read(fresh, "a new VM from the snapshot after the erase")
}
