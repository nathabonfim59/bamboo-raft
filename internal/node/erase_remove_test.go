package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// eraseRun erases id with a bounded context.
func eraseRun(t *testing.T, m *Manager, id string) (uint32, error) {
	t.Helper()
	resp, err := m.EraseSandbox(eraseCtx(t), &nodev1.EraseSandboxRequest{SandboxId: id})
	return resp.GetRemainingItems(), err
}

// eraseDone erases id and requires 0 and no trace of it.
func eraseDone(t *testing.T, m *Manager, dataDir, id string) {
	t.Helper()
	left, err := eraseRun(t, m, id)
	if err != nil || left != 0 {
		t.Fatalf("EraseSandbox = %d, %v; want 0", left, err)
	}
	if found := eraseTraces(t, id, dataDir); len(found) != 0 {
		t.Fatalf("an erase that answered 0 left traces of %s: %v", id, found)
	}
}

// eraseTraces is a dumb check, sharing nothing with the erase: every name
// below the roots that contains id, and every file whose content does (big
// files in overlapping pieces), except the committed snapshots, the chunk
// cache (DropChunks's) and the files of other sandboxes.
func eraseTraces(t *testing.T, id string, roots ...string) []string {
	t.Helper()
	found, err := eraseFind(id, roots...)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// eraseFind is eraseTraces with its error.
func eraseFind(id string, roots ...string) ([]string, error) {
	var found []string
	for _, root := range roots {
		err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, p)
			if rel == "." {
				return nil
			}
			parent, name := filepath.Dir(rel), d.Name()
			owner, _, _ := strings.Cut(name, "-")
			switch {
			case rel == "chunks" || rel == filepath.Join("snapshots", "committed"):
				return fs.SkipDir
			case (parent == "vms" || parent == "output" || parent == "jails" || parent == filepath.Join("jailer", "jails")) &&
				name != id && ids.ValidSandbox(name):
				return fs.SkipDir
			case (parent == "orphans" || parent == "removing") && owner != id && ids.ValidSandbox(owner):
				return fs.SkipDir
			}
			if strings.Contains(name, id) {
				found = append(found, rel)
			}
			if d.Type().IsRegular() {
				has, err := eraseFileHas(p, id)
				if err != nil {
					return err
				}
				if has {
					found = append(found, rel+" (content)")
				}
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s: %w", root, err)
		}
	}
	return found, nil
}

// eraseFileHas searches the file in 1 MiB pieces that overlap by the length
// of id less one.
func eraseFileHas(name, id string) (bool, error) {
	f, err := os.Open(name)
	if err != nil {
		return false, err
	}
	defer f.Close()
	buf := make([]byte, 1<<20)
	carry := 0
	for {
		n, err := io.ReadFull(f, buf[carry:])
		if bytes.Contains(buf[:carry+n], []byte(id)) {
			return true, nil
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		keep := len(id) - 1
		copy(buf, buf[carry+n-keep:carry+n])
		carry = keep
	}
}

// erasePlantOrphan is the suite's PlantOrphan for a node whose data
// directory is dataDir: a quarantined copy as reconcile leaves one, owned
// like the directory that holds it.
func erasePlantOrphan(dataDir string) nodetest.PlantOrphanFunc {
	return func(_ context.Context, _ *testing.T, id string) error {
		orphans := filepath.Join(dataDir, "orphans")
		info, err := os.Stat(orphans)
		if err != nil {
			return err
		}
		st, _ := info.Sys().(*syscall.Stat_t)
		dir := filepath.Join(orphans, fmt.Sprintf("%s-%d-0e0e0e0e", id, time.Now().Unix()))
		disk := filepath.Join(dir, "disk.qcow2")
		if err := os.Mkdir(dir, 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(disk, []byte("a quarantined disk of "+id), 0o600); err != nil {
			return err
		}
		for _, name := range []string{dir, disk} {
			if err := os.Lchown(name, int(st.Uid), int(st.Gid)); err != nil {
				return err
			}
		}
		return nil
	}
}

// eraseTracesOf is the suite's Traces for a node whose data directory, with
// the jailer's directory in it, is dataDir.
func eraseTracesOf(dataDir string) nodetest.TracesFunc {
	return func(_ context.Context, _ *testing.T, id string) ([]string, error) {
		return eraseFind(id, dataDir)
	}
}

// erasePlant writes a file below the data directory, making its parents.
func erasePlant(t *testing.T, dataDir, rel, content string) {
	t.Helper()
	name := filepath.Join(dataDir, rel)
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// eraseExists reports whether rel exists below the data directory, as a
// name: a symlink is not followed.
func eraseExists(t *testing.T, dataDir, rel string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(dataDir, rel))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return err == nil
}

// eraseLogs is a log the manager writes from several goroutines.
type eraseLogs struct{ portLogBuffer }

func (l *eraseLogs) configure(cfg *Config) {
	cfg.Log = slog.New(slog.NewTextHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// TestEraseSandboxRemovesAll: a READY VM with an environment, output and a
// network allocation, a quarantined copy, a half-removed copy, an abandoned
// stage of its own and a recent manifest: after the erase nothing names it,
// the answer is 0, nothing logs the environment's value, and the id can be
// created again.
func TestEraseSandboxRemovesAll(t *testing.T) {
	var logs eraseLogs
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: net, configure: logs.configure})
	const secret = "erase-secret-3c9f0e"
	id := ids.Sandbox()
	if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB},
		Env: map[string]string{"ERASE_TEST": secret},
	}); err != nil {
		t.Fatal(err)
	}
	e := &capVM{t: t, h: h, id: id}
	e.start(e.startReq(1, "cmd", "echo up"))
	e.wantEnd("cmd", capExited, false)
	erasePlant(t, h.dataDir, "orphans/"+id+"-1700000000-00ff/disk.qcow2", "a copy")
	erasePlant(t, h.dataDir, "removing/"+id+"-1700000001-0aff/guest/x", "half removed")
	erasePlant(t, h.dataDir, "snapshots/staging/"+storage.SnapshotKey("erase-s1")+"/snapshot.json", `{"sourceSandboxId":"`+id+`"}`)
	key := snapformat.ManifestKey(eraseChain, 1)
	h.mg.recent.note(key, id)
	eraseDone(t, h.mg, h.dataDir, id)
	if slices.Contains(h.mg.recent.list(), key) {
		t.Fatal("the recent manifests still list the erased sandbox's key")
	}
	if n, _ := net.Leftovers(t.Context(), id); n != 0 {
		t.Fatal("the network allocation is still there")
	}
	if strings.Contains(logs.String(), secret) {
		t.Fatal("a log line holds the environment's value")
	}
	h.create(id, nil)
}

// TestEraseSandboxIDs: an unknown id is looked for and answers 0; an
// invalid one is INVALID_ARGUMENT.
func TestEraseSandboxIDs(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	eraseDone(t, h.mg, h.dataDir, ids.Sandbox())
	for _, id := range []string{"", "bx_1", "../vms", "bx_23456789/x"} {
		if _, err := eraseRun(t, h.mg, id); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("EraseSandbox(%q) = %v, want INVALID_ARGUMENT", id, err)
		}
	}
}

// TestEraseCopiesExactly: only the id's own copies go. Another id that
// shares all but its last character, names that begin like the id but name
// no sandbox, and the target of a symlink stay; a name that names no sandbox
// is logged once.
func TestEraseCopiesExactly(t *testing.T) {
	var logs eraseLogs
	h := newHarness(t, harnessOptions{configure: logs.configure})
	const id, other = "bx_2345678a", "bx_2345678b"
	outside := t.TempDir()
	erasePlant(t, outside, "keep", id)
	keep := []string{
		"orphans/" + other + "-1700000000-00ff/disk.qcow2",
		"removing/" + other + "-1700000000-00ff/disk.qcow2",
		"orphans/" + id + "c-1700000000-00ff/disk.qcow2",
		"orphans/bx_2345678-1700000000-00ff/disk.qcow2",
		"orphans/garbage",
	}
	for _, rel := range keep {
		erasePlant(t, h.dataDir, rel, "x")
	}
	erasePlant(t, h.dataDir, "orphans/"+id+"-1700000000-00ff/disk.qcow2", "mine")
	erasePlant(t, h.dataDir, "orphans/"+id, "mine, without a suffix")
	if err := os.Symlink(outside, filepath.Join(h.dataDir, "orphans", id+"-1700000002-0bff")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if left, err := eraseRun(t, h.mg, id); err != nil || left != 0 {
			t.Fatalf("EraseSandbox = %d, %v; want 0", left, err)
		}
	}
	for _, rel := range keep {
		if !eraseExists(t, h.dataDir, rel) {
			t.Errorf("%s was removed", rel)
		}
	}
	for _, rel := range []string{"orphans/" + id + "-1700000000-00ff", "orphans/" + id, "orphans/" + id + "-1700000002-0bff"} {
		if eraseExists(t, h.dataDir, rel) {
			t.Errorf("%s is still there", rel)
		}
	}
	if !eraseExists(t, outside, "keep") {
		t.Error("the erase followed a symlink")
	}
	for _, name := range []string{"orphans/garbage", "orphans/bx_2345678-1700000000-00ff"} {
		if n := strings.Count(logs.String(), "name="+name); n != 1 {
			t.Errorf("%s logged %d times, want once", name, n)
		}
	}
}

// TestEraseRefusesLiveProcess: a process whose command line names a copy of
// the sandbox keeps it: the erase is an error and removes nothing; once the
// process is gone, the next erase finishes.
func TestEraseRefusesLiveProcess(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	rel := "orphans/" + id + "-1700000000-00ff/disk.qcow2"
	erasePlant(t, h.dataDir, rel, "in use")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	cmd := exec.CommandContext(ctx, "sh", "-c", "sleep 60; :", "erase-test", filepath.Join(h.dataDir, rel))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			_ = cmd.Wait()
		}
	}
	t.Cleanup(stop)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if left, err := eraseRun(t, h.mg, id); err == nil {
		t.Fatalf("EraseSandbox under a live process = %d, nil; want an error", left)
	}
	if !eraseExists(t, h.dataDir, rel) {
		t.Fatal("the copy was removed under a live process")
	}
	stop()
	eraseDone(t, h.mg, h.dataDir, id)
}

// TestEraseRemovalFails: a copy that can't be removed makes the erase an
// error, never a 0; once it can, the next erase finishes.
func TestEraseRemovalFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes what a mode forbids")
	}
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	erasePlant(t, h.dataDir, "orphans/"+id+"-1700000000-00ff/sub/file", "x")
	sub := filepath.Join(h.dataDir, "orphans", id+"-1700000000-00ff", "sub")
	if err := os.Chmod(sub, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(sub, 0o700) })
	if left, err := eraseRun(t, h.mg, id); err == nil {
		t.Fatalf("EraseSandbox with a copy it can't remove = %d, nil; want an error", left)
	}
	if err := os.Chmod(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	eraseDone(t, h.mg, h.dataDir, id)
}

// TestEraseLookFails: a directory the second look can't read makes the
// erase an error, never a 0.
func TestEraseLookFails(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads what a mode forbids")
	}
	h := newHarness(t, harnessOptions{})
	locked := filepath.Join(h.dataDir, "erase-locked")
	if err := os.Mkdir(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o700) })
	id := ids.Sandbox()
	if left, err := eraseRun(t, h.mg, id); err == nil {
		t.Fatalf("EraseSandbox with an unreadable directory = %d, nil; want an error", left)
	}
	if err := os.Chmod(locked, 0o700); err != nil {
		t.Fatal(err)
	}
	eraseDone(t, h.mg, h.dataDir, id)
}

// TestEraseStages: an abandoned stage that names the sandbox or can't tell
// goes; one that names another sandbox, and one a SaveSnapshot owns, stay
// and are not counted.
func TestEraseStages(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id, other := ids.Sandbox(), ids.Sandbox()
	stage := func(snapshotID string) string {
		return "snapshots/staging/" + storage.SnapshotKey(snapshotID)
	}
	erasePlant(t, h.dataDir, stage("mine")+"/snapshot.json", `{"sourceSandboxId":"`+id+`"}`)
	erasePlant(t, h.dataDir, stage("unknown")+"/disk.qcow2", "a copy in progress")
	erasePlant(t, h.dataDir, stage("other")+"/snapshot.json", `{"sourceSandboxId":"`+other+`"}`)
	erasePlant(t, h.dataDir, stage("owned")+"/disk.qcow2", "a running save")
	release, err := h.mg.acquireSnapshotID(t.Context(), "owned")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	eraseDone(t, h.mg, h.dataDir, id)
	for name, want := range map[string]bool{"mine": false, "unknown": false, "other": true, "owned": true} {
		if got := eraseExists(t, h.dataDir, stage(name)); got != want {
			t.Errorf("stage %s exists = %t, want %t", name, got, want)
		}
	}
}

// TestEraseStageClaim: while an erase removes a stage, a SaveSnapshot of the
// same snapshot id can't begin it again.
func TestEraseStageClaim(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	h.mg.mu.Lock()
	h.mg.stageClaims = map[string]int{storage.SnapshotKey("claimed"): 1}
	h.mg.mu.Unlock()
	if _, err := h.mg.beginStage("claimed"); err != storage.ErrSnapshotExists {
		t.Fatalf("beginStage of a claimed stage = %v, want ErrSnapshotExists", err)
	}
	if eraseExists(t, h.dataDir, "snapshots/staging/"+storage.SnapshotKey("claimed")) {
		t.Fatal("the claimed stage was begun")
	}
	st, err := h.mg.beginStage("free")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Abort(); err != nil {
		t.Fatal(err)
	}
}

// TestEraseRecentManifests: the erase takes out the keys the sandbox noted
// last, keeps a key a fork noted after it, and replaces a temporary file a
// crashed write left.
func TestEraseRecentManifests(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id, fork := ids.Sandbox(), ids.Sandbox()
	mine, forks, shared := snapformat.ManifestKey(eraseChain, 1), snapformat.ManifestKey(eraseChain, 2), snapformat.ManifestKey(eraseChain, 3)
	h.mg.recent.note(mine, id)
	h.mg.recent.note(forks, fork)
	h.mg.recent.note(shared, id)
	h.mg.recent.note(shared, fork)
	erasePlant(t, h.dataDir, "phase2/recent-manifests.json.tmp", `{"version":2,"manifests":[{"key":"`+mine+`","sandbox":"`+id+`"}]}`)
	eraseDone(t, h.mg, h.dataDir, id)
	if got, want := h.mg.recent.list(), []string{shared, forks}; !slices.Equal(got, want) {
		t.Fatalf("recent manifests = %v, want %v", got, want)
	}
	stored, err := h.mg.store.ReadRecentManifests()
	if err != nil || len(stored) != 2 {
		t.Fatalf("stored recent manifests = %v, %v", stored, err)
	}
}

// TestEraseLookCounts is the control of the second look: each kind of trace
// counts on its own, and what belongs to others does not.
func TestEraseLookCounts(t *testing.T) {
	id, other := "bx_2345678a", "bx_2345678b"
	for kind, rel := range map[string]string{
		"vm directory":     "vms/" + id + "/disk.qcow2",
		"copy":             "orphans/" + id + "-1700000000-00ff/disk.qcow2",
		"journal":          "output/" + id + "/0001",
		"jail":             "jailer/records/" + id + ".json.tmp-00ff",
		"network":          "net/.tmp-" + id + ".json",
		"stage":            "snapshots/staging/" + storage.SnapshotKey("s") + "/snapshot.json",
		"recent manifests": "phase2/recent-manifests.json",
		"other":            "somewhere/new",
	} {
		t.Run(kind, func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			content := "nothing"
			if kind == "stage" || kind == "recent manifests" || kind == "other" {
				content = `{"sandbox":"` + id + `"}`
			}
			erasePlant(t, h.dataDir, rel, content)
			left, err := h.mg.eraseLook(t.Context(), id)
			if err != nil || left[kind] == 0 || len(left) != 1 {
				t.Fatalf("eraseLook = %v, %v; want only %q", left, err, kind)
			}
		})
	}
	t.Run("others", func(t *testing.T) {
		h := newHarness(t, harnessOptions{})
		for _, rel := range []string{
			"vms/" + other + "/vm.json",
			"output/" + other + "/0001",
			"orphans/" + other + "-1700000000-00ff/vm.json",
			"removing/" + other + "-1700000000-00ff/vm.json",
			"jailer/jails/" + other + "/root/x",
			"chunks/ab/cd",
			"snapshots/committed/" + storage.SnapshotKey("s") + "/snapshot.json",
		} {
			erasePlant(t, h.dataDir, rel, `{"source":"`+id+`"}`)
		}
		// Names a longer word holds: not the id.
		erasePlant(t, h.dataDir, "somewhere/"+id+"c", "x")
		erasePlant(t, h.dataDir, "somewhere/x"+id, "x")
		if err := os.Symlink(t.TempDir(), filepath.Join(h.dataDir, "link")); err != nil {
			t.Fatal(err)
		}
		erasePlant(t, filepath.Join(h.dataDir, "link"), id, id)
		left, err := h.mg.eraseLook(t.Context(), id)
		if err != nil || len(left) != 0 {
			t.Fatalf("eraseLook = %v, %v; want nothing", left, err)
		}
	})
}

// TestEraseHalfRemovedRestart: what a crash in the middle of a removal
// leaves never keeps the node from starting, and the next erase finishes it.
func TestEraseHalfRemovedRestart(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	h.create(id, nil)
	h.delete(id)
	if eraseExists(t, h.dataDir, "vms/"+id) || len(eraseTraces(t, id, filepath.Join(h.dataDir, "removing"))) != 0 {
		t.Fatal("DeleteVM left the VM's directory")
	}
	// A removal cut off after the rename: a disk without vm.json.
	erasePlant(t, h.dataDir, "removing/"+id+"-1700000000-00ff/disk.qcow2", "half")
	h = stopStartReopen(t, h, "", nil, nil)
	eraseDone(t, h.mg, h.dataDir, id)
}

// eraseCaptured makes the output journal of a finished command.
func eraseCaptured(t *testing.T, h *harness, id string) {
	t.Helper()
	e := &capVM{t: t, h: h, id: id}
	e.start(e.startReq(1, "cmd", "echo up"))
	e.wantEnd("cmd", capExited, false)
	e.wantOutput("cmd", outjournal.Stdout, "up\n")
}

// eraseJailedReopen shuts the jailed harness's manager down and starts a new
// one on the same directories, jail and network, as a node restart does.
func eraseJailedReopen(t *testing.T, j *jailedHarness) *Manager {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := j.mg.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown before reopen: %v", err)
	}
	host := qemu.HostCPU{Vendor: "GenuineIntel", Vmx: true, CPUs: 8}
	cfg := Config{
		NodeID: "node-reopened", DataDir: j.dataDir, ImageDir: j.imageDir, DefaultImage: testImageID, QemuVersion: "test",
		Capacity: &nodev1.Resources{Vcpus: 8, MemoryMib: 8192, DiskGib: 100}, HostVCPUs: 8, MinCID: 3, MaxCID: 64,
		localCID: func(context.Context) (uint32, error) { return 2, nil },
		Network:  j.net, Imager: jailImager{}, GuestDialer: newFakeGuestDialer(t),
		jail: j.jail, JailBinary: "/usr/bin/qemu-system-x86_64", HostCPU: &host, Nested: qemu.NestedOff,
		JailIO:   jailer.IOLimits{Device: jailer.BlockDevice{Major: 8}, ReadBPS: 1},
		diskFree: func() (uint64, error) { return 1 << 40, nil },
		jailDial: func(context.Context, string, int, <-chan struct{}) (*qmp.Client, error) { return nil, nil },
	}
	m, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatalf("New after the crash: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = m.Shutdown(ctx)
	})
	return m
}

// eraseCrashAt sets up a sandbox with something for every step of the
// removal, crashes its erase before step, restarts the node and erases
// again. It reports false when the erase had fewer steps.
func eraseCrashAt(t *testing.T, jailed bool, step int) bool {
	t.Helper()
	calls := 0
	var steps []string
	fault := func(cfg *Config) {
		cfg.eraseFault = func(name string) error {
			steps = append(steps, name)
			if calls++; calls == step+1 {
				return errors.New("the node crashed")
			}
			return nil
		}
	}
	var h *harness
	var j *jailedHarness
	if jailed {
		j = newJailedHarness(t, jailedOptions{configure: fault})
		h = j.harness
	} else {
		h = newHarness(t, harnessOptions{network: newFakeNetwork(), configure: fault})
	}
	id := ids.Sandbox()
	h.create(id, nil)
	eraseCaptured(t, h, id)
	erasePlant(t, h.dataDir, "orphans/"+id+"-1700000000-00ff/disk.qcow2", "a copy")
	erasePlant(t, h.dataDir, "removing/"+id+"-1700000001-0aff/disk.qcow2", "half removed")
	erasePlant(t, h.dataDir, "snapshots/staging/"+storage.SnapshotKey("erase-s1")+"/snapshot.json", `{"sourceSandboxId":"`+id+`"}`)
	h.mg.recent.note(snapformat.ManifestKey(eraseChain, 1), id)
	_, err := eraseRun(t, h.mg, id)
	if err == nil {
		if found := eraseTraces(t, id, h.dataDir); len(found) != 0 {
			t.Fatalf("traces after the erase: %v", found)
		}
		t.Logf("steps: %v", steps)
		return false
	}
	var m *Manager
	if jailed {
		m = eraseJailedReopen(t, j)
	} else {
		m = stopStartReopen(t, h, "", nil, nil).mg
	}
	eraseDone(t, m, h.dataDir, id)
	return true
}

// TestEraseCrashEveryStep: a crash before any step of the removal leaves
// a node that starts, and an erase that ends at 0 with no traces.
func TestEraseCrashEveryStep(t *testing.T) {
	for _, jailed := range []bool{false, true} {
		t.Run(map[bool]string{false: "unjailed", true: "jailed"}[jailed], func(t *testing.T) {
			want := map[bool]int{false: 6, true: 7}[jailed]
			for step := 0; ; step++ {
				var crashed bool
				t.Run(strconv.Itoa(step), func(t *testing.T) { crashed = eraseCrashAt(t, jailed, step) })
				if t.Failed() {
					return
				}
				if !crashed {
					if step != want {
						t.Fatalf("the erase had %d steps, want %d", step, want)
					}
					return
				}
			}
		})
	}
}

// TestEraseJailRecord: a jail reservation of the id that no VM holds is
// released before anything is removed, which proves its process dead; a
// release that fails is the erase's error, and removes nothing.
func TestEraseJailRecord(t *testing.T) {
	j := newJailedHarness(t, jailedOptions{})
	id := ids.Sandbox()
	rel := "orphans/" + id + "-1700000000-00ff/disk.qcow2"
	erasePlant(t, j.dataDir, rel, "a copy")
	j.jail.mu.Lock()
	j.jail.records[id] = jailer.Record{SandboxID: id, Attempt: "a1", Kind: jailer.KindVM}
	j.jail.releaseErr = errors.New("the cgroup is not empty")
	j.jail.mu.Unlock()
	if left, err := eraseRun(t, j.mg, id); err == nil {
		t.Fatalf("EraseSandbox with a reservation it can't release = %d, nil; want an error", left)
	}
	if !eraseExists(t, j.dataDir, rel) {
		t.Fatal("the copy was removed before the process was proven dead")
	}
	j.jail.mu.Lock()
	j.jail.releaseErr = nil
	j.jail.mu.Unlock()
	eraseDone(t, j.mg, j.dataDir, id)
	if _, ok := j.jail.Record(id); ok {
		t.Fatal("the reservation is still there")
	}
}

// TestEraseHeldStage: a stage of unknown source that a jailed tool keeps is
// counted, so the erase does not answer 0; once the tool lets go, it goes.
func TestEraseHeldStage(t *testing.T) {
	j := newJailedHarness(t, jailedOptions{})
	id := ids.Sandbox()
	rel := "snapshots/staging/" + storage.SnapshotKey("held") + "/disk.qcow2"
	erasePlant(t, j.dataDir, rel, "a copy in progress")
	var st syscall.Stat_t
	if err := syscall.Stat(filepath.Join(j.dataDir, rel), &st); err != nil {
		t.Fatal(err)
	}
	const tool = "tool_erase"
	j.jail.mu.Lock()
	j.jail.records[tool] = jailer.Record{SandboxID: tool, Attempt: "a1", Kind: jailer.KindTool, TargetDev: uint64(st.Dev), TargetIno: st.Ino}
	j.jail.mu.Unlock()
	if left, err := eraseRun(t, j.mg, id); err != nil || left == 0 {
		t.Fatalf("EraseSandbox with a held stage = %d, %v; want above 0", left, err)
	}
	if !eraseExists(t, j.dataDir, rel) {
		t.Fatal("the held stage was removed")
	}
	j.jail.mu.Lock()
	delete(j.jail.records, tool)
	j.jail.mu.Unlock()
	eraseDone(t, j.mg, j.dataDir, id)
}

// TestEraseQuarantined: a sandbox whose record a start found corrupt is
// quarantined and refused; its erase removes the copy and, after a 0, lets
// the id be created again.
func TestEraseQuarantined(t *testing.T) {
	h := newHarness(t, harnessOptions{})
	id := ids.Sandbox()
	erasePlant(t, h.dataDir, "vms/"+id+"/vm.json", "{")
	h = stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", nil, nil)
	if _, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}}); err == nil {
		t.Fatal("a quarantined id was created")
	}
	if copies, _, err := h.mg.store.Copies(id); err != nil || len(copies) != 1 {
		t.Fatalf("copies = %v, %v; want the quarantined one", copies, err)
	}
	eraseDone(t, h.mg, h.dataDir, id)
	h.create(id, nil)
}

// eraseLeakyNet is a network whose Release answers OK and keeps everything.
type eraseLeakyNet struct{ *fakeNetwork }

func (eraseLeakyNet) Release(context.Context, string) error { return nil }

// eraseCgroupJail is a jail whose cgroup tree still has every id's cgroup.
type eraseCgroupJail struct{ *fakeJail }

func (eraseCgroupJail) CgroupExists(string) (bool, error) { return true, nil }

// TestEraseNetworkWithoutVM: an allocation kept for a sandbox without a VM
// (a quarantined one) goes with its erase; one the network keeps although
// it answered OK is counted.
func TestEraseNetworkWithoutVM(t *testing.T) {
	// Planted after the start, whose reconcile would release it.
	plant := func(net *fakeNetwork, id string) {
		t.Helper()
		lease, err := net.Setup(t.Context(), id, false)
		if err != nil {
			t.Fatal(err)
		}
		lease.Close()
	}
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: net})
	id := ids.Sandbox()
	plant(net, id)
	eraseDone(t, h.mg, h.dataDir, id)
	if n, _ := net.Leftovers(t.Context(), id); n != 0 {
		t.Fatal("the allocation is still there")
	}
	leakyNet := newFakeNetwork()
	leaky := newHarness(t, harnessOptions{network: eraseLeakyNet{leakyNet}})
	other := ids.Sandbox()
	plant(leakyNet, other)
	if left, err := eraseRun(t, leaky.mg, other); err != nil || left == 0 {
		t.Fatalf("EraseSandbox with an allocation left = %d, %v; want above 0", left, err)
	}
}

// TestEraseCgroupCounted: a cgroup of the id that is still there counts.
func TestEraseCgroupCounted(t *testing.T) {
	j := newJailedHarness(t, jailedOptions{configure: func(cfg *Config) { cfg.jail = eraseCgroupJail{cfg.jail.(*fakeJail)} }})
	if left, err := eraseRun(t, j.mg, ids.Sandbox()); err != nil || left == 0 {
		t.Fatalf("EraseSandbox with a cgroup left = %d, %v; want above 0", left, err)
	}
}

// TestEraseQuarantineKeptWhileLeft: a quarantined id whose erase still finds
// something stays refused; only an erase that answers 0 lets it be created.
func TestEraseQuarantineKeptWhileLeft(t *testing.T) {
	net := newFakeNetwork()
	h := newHarness(t, harnessOptions{network: eraseLeakyNet{net}})
	id := ids.Sandbox()
	erasePlant(t, h.dataDir, "vms/"+id+"/vm.json", "{")
	h = stopStartReopen(t, h, "/nonexistent/qemu-system-x86_64", nil, nil)
	lease, err := net.Setup(t.Context(), id, false)
	if err != nil {
		t.Fatal(err)
	}
	lease.Close()
	create := func() error {
		_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}})
		return err
	}
	if left, err := eraseRun(t, h.mg, id); err != nil || left == 0 {
		t.Fatalf("EraseSandbox with an allocation left = %d, %v; want above 0", left, err)
	}
	if err := create(); err == nil || !strings.Contains(err.Error(), "quarantined") {
		t.Fatalf("CreateVM after an erase that left items = %v, want the quarantine refusal", err)
	}
	if err := net.Release(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if left, err := eraseRun(t, h.mg, id); err != nil || left != 0 {
		t.Fatalf("EraseSandbox = %d, %v; want 0", left, err)
	}
	if err := create(); err != nil {
		t.Fatalf("CreateVM after an erase of 0: %v", err)
	}
}
