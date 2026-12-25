package node

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"log/slog"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/outjournal"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// resumeEnv is a memEnv whose fake QEMU launches are recorded, and whose
// resume launches (-incoming) keep the guest agent of the suspended boot, as a
// memory resume keeps the guest's RAM: its processes and their logs.
type resumeEnv struct {
	*memEnv
	logs *lazyKVMLog

	mu       sync.Mutex
	launches []qemu.Config
	// atLaunch is vm.json as each launch saw it.
	atLaunch []storage.VMMeta
}

func resumeSetup(t *testing.T, configure func(*Config)) *resumeEnv {
	t.Helper()
	logs := &lazyKVMLog{}
	r := &resumeEnv{logs: logs}
	r.memEnv = memSetup(t, func(cfg *Config) {
		cfg.Log = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
		if configure != nil {
			configure(cfg)
		}
	})
	l := r.h.launcher
	l.mu.Lock()
	boot := l.onStart
	l.onStart = func(cfg qemu.Config) {
		meta, err := r.h.mg.store.ReadVM(cfg.SandboxID)
		if err != nil {
			t.Errorf("read vm.json at the launch: %v", err)
		}
		r.mu.Lock()
		r.launches = append(r.launches, cfg)
		r.atLaunch = append(r.atLaunch, meta)
		r.mu.Unlock()
		if !cfg.Incoming {
			boot(cfg)
		}
	}
	l.mu.Unlock()
	return r
}

// launch returns the i-th launch's config and vm.json (negative: from the end).
func (r *resumeEnv) launch(i int) (qemu.Config, storage.VMMeta) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if i < 0 {
		i += len(r.launches)
	}
	if i < 0 || i >= len(r.launches) {
		r.t.Fatalf("launch %d of %d", i, len(r.launches))
	}
	return r.launches[i], r.atLaunch[i]
}

func (r *resumeEnv) launchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.launches)
}

// start runs StartVM and requires READY from want.
func (r *resumeEnv) start(req *nodev1.StartVMRequest, want nodev1.RestoredFrom) *nodev1.VM {
	r.t.Helper()
	vm, err := r.h.mg.StartVM(r.t.Context(), req)
	if err != nil {
		r.t.Fatalf("StartVM: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != want || vm.Memory != nil {
		r.t.Fatalf("StartVM = %s from %s memory %v (refused %q); want READY from %s", vm.State, vm.RestoredFrom, vm.Memory, vm.MemoryRefused, want)
	}
	return vm
}

// stop stops a READY VM plainly.
func (r *resumeEnv) stop(id string) {
	r.t.Helper()
	if _, err := r.h.mg.StopVM(r.t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
		r.t.Fatalf("StopVM: %v", err)
	}
}

// meta reads vm.json.
func (r *resumeEnv) meta(id string) storage.VMMeta {
	r.t.Helper()
	meta, err := r.h.mg.store.ReadVM(id)
	if err != nil {
		r.t.Fatal(err)
	}
	return meta
}

// wantGone requires no snapshot left: no file, no record, no loading mark,
// and a later resume with mk is "missing".
func (r *resumeEnv) wantGone(id string, mk *nodev1.MemoryKey) {
	r.t.Helper()
	if files := r.memoryFiles(id); len(files) != 0 {
		r.t.Fatalf("memory files left: %q", files)
	}
	if meta := r.meta(id); meta.Memory != nil || meta.Loading != nil || meta.Saving != nil {
		r.t.Fatalf("vm.json memory %+v loading %+v saving %+v", meta.Memory, meta.Loading, meta.Saving)
	}
	r.stop(id)
	vm := r.start(&nodev1.StartVMRequest{SandboxId: id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if vm.MemoryRefused != refusedMissing {
		r.t.Fatalf("a second resume refused %q, want missing", vm.MemoryRefused)
	}
}

// resumeRewrite replaces the snapshot file of mk with one sealed with raw
// whose header edit changed; the record stays.
func (r *resumeEnv) resumeRewrite(id string, mk *nodev1.MemoryKey, raw []byte, edit func(*memsnap.Header)) {
	r.t.Helper()
	path := filepath.Join(r.h.dataDir, "vms", id, "memory", mk.MemoryId+storage.MemoryFileExt)
	h, data := memOpenFile(r.t, path, raw)
	edit(&h)
	var buf bytes.Buffer
	w, err := memsnap.NewWriter(&buf, raw, h, 1)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		r.t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// TestResumeFromMemory: a StartVM with the snapshot's key resumes it, in D1's
// order, and the snapshot is gone afterwards (single use).
func TestResumeFromMemory(t *testing.T) {
	r := resumeSetup(t, nil)
	mk, _ := r.key(r.id)
	sus := r.suspend(r.id, mk)
	if sus.Memory == nil {
		t.Fatalf("no memory kept: %q", sus.MemoryRefused)
	}
	suspended := r.meta(r.id)
	if suspended.Memory.LeaseToken != "memtest-token" || suspended.Memory.LeaseRemainingMs == 0 {
		t.Fatalf("the record keeps lease %q with %d ms", suspended.Memory.LeaseToken, suspended.Memory.LeaseRemainingMs)
	}
	path := filepath.Join(r.h.dataDir, "vms", r.id, "memory", mk.MemoryId+storage.MemoryFileExt)
	var loadSaw struct {
		fileErr error
		meta    storage.VMMeta
	}
	r.helper.mu.Lock()
	r.helper.onLoad = func(spec memhelper.Spec) {
		_, loadSaw.fileErr = os.Stat(path)
		loadSaw.meta, _ = r.h.mg.store.ReadVM(spec.SandboxID)
	}
	r.helper.mu.Unlock()
	launches := r.launchCount()

	before := time.Now()
	vm := r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	if vm.MemoryRefused != "" || vm.EnvironmentRevision != 7 {
		t.Fatalf("resumed VM: refused %q environment revision %d", vm.MemoryRefused, vm.EnvironmentRevision)
	}
	if got := r.launchCount() - launches; got != 1 {
		t.Fatalf("%d launches for a resume, want 1", got)
	}
	// The epoch is raised, the loading mark written and the record dropped
	// before the launch, which is the resume's (-incoming).
	cfg, atLaunch := r.launch(-1)
	if !cfg.Incoming || atLaunch.DiskEpoch != suspended.DiskEpoch+1 || atLaunch.Loading == nil ||
		atLaunch.Loading.MemoryID != mk.MemoryId || atLaunch.Loading.DiskEpoch != atLaunch.DiskEpoch ||
		atLaunch.Memory != nil || atLaunch.RestoredFrom != storage.RestoredMemory {
		t.Fatalf("at the launch: incoming %v, vm.json %+v", cfg.Incoming, atLaunch)
	}
	// The file is gone before the helper reads a byte (D1).
	if !errors.Is(loadSaw.fileErr, fs.ErrNotExist) || loadSaw.meta.Loading == nil {
		t.Fatalf("at the load: file %v, loading mark %+v", loadSaw.fileErr, loadSaw.meta.Loading)
	}
	if !bytes.Equal(r.q.loaded, r.q.payload) {
		t.Fatalf("QEMU loaded %d bytes, the snapshot held %d", len(r.q.loaded), len(r.q.payload))
	}
	cmds := r.q.commands()
	at := slices.Index(cmds, "migrate-incoming")
	if at < 1 || cmds[at-1] != "getfd" || cmds[len(cmds)-1] != "cont" || slices.Index(cmds[at:], "query-migrate") < 0 {
		t.Fatalf("QMP commands %q", cmds)
	}
	r.guest.mu.Lock()
	resumed, seeds := slices.Clone(r.guest.resumed), slices.Clone(r.guest.seeds)
	r.guest.mu.Unlock()
	if len(resumed) != 1 || resumed[0].LeaseToken != "memtest-token" || len(seeds[0]) != resumeSeedLen ||
		bytes.Equal(seeds[0], make([]byte, resumeSeedLen)) || resumed[0].Network != nil {
		t.Fatalf("Resumed %v with a seed of %d bytes", resumed, len(seeds[0]))
	}
	if now := time.Unix(0, resumed[0].NowUnixNs); now.Before(before.Add(-time.Second)) || now.After(time.Now().Add(time.Second)) {
		t.Fatalf("Resumed now %v, not the node's time", now)
	}
	if meta := r.meta(r.id); meta.Loading != nil || meta.MemoryRefused != "" || meta.RestoredFrom != storage.RestoredMemory {
		t.Fatalf("vm.json after the resume: %+v", meta)
	}
	// Neither the seed nor the lease token reaches a log line.
	logs := r.logs.tail(1 << 22)
	for _, secret := range []string{"memtest-token", hex.EncodeToString(seeds[0]), string(seeds[0])} {
		if strings.Contains(logs, secret) {
			t.Fatalf("a log line carries a secret of the resume")
		}
	}
	if !strings.Contains(logs, "lease_remaining_ms_at_suspend=") {
		t.Error("the resume does not log the lease's margin")
	}
	r.wantGone(r.id, mk)
}

// TestResumeJournals: a detached command's journal goes on after a memory
// resume without a gap or a repeat, and ends LOST after a fallback.
func TestResumeJournals(t *testing.T) {
	t.Run("Resume", func(t *testing.T) {
		r := resumeSetup(t, nil)
		c := &capVM{t: t, h: r.h, id: r.id}
		c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
		c.waitSize("proc", 3)
		mk, _ := r.key(r.id)
		if vm := r.suspend(r.id, mk); vm.Memory == nil {
			t.Fatalf("no memory kept: %q", vm.MemoryRefused)
		}
		r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		if j := c.journal("proc"); j.Suspended() || j.Ended() {
			t.Fatalf("after the resume: suspended %v ended %v", j.Suspended(), j.Ended())
		}
		c.touch("go")
		c.wantEnd("proc", capExited, false)
		c.wantOutput("proc", outjournal.Stdout, "up\ndown\n")
	})
	t.Run("Fallback", func(t *testing.T) {
		r := resumeSetup(t, nil)
		c := &capVM{t: t, h: r.h, id: r.id}
		c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
		c.waitSize("proc", 3)
		mk, _ := r.key(r.id)
		r.suspend(r.id, mk)
		r.faults.set(r.id, MemoryStepResumed, refusedGuest)
		vm := r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
		if vm.MemoryRefused != refusedGuest {
			t.Fatalf("refused %q", vm.MemoryRefused)
		}
		c.wantEnd("proc", capLost, true)
	})
}

// TestResumeRefusedBeforeLoad: what the header, the record and the request
// show without the key refuses the snapshot before anything launches: it is
// erased and the disk boots, with the reason.
func TestResumeRefusedBeforeLoad(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		// prepare changes the setup after the suspend and returns the
		// StartVM to send.
		prepare func(r *resumeEnv, mk *nodev1.MemoryKey, raw []byte) *nodev1.StartVMRequest
	}{
		{"OtherID", refusedMissing, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			other, _ := r.key(r.id)
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: other}
		}},
		{"FileGone", refusedMissing, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			for _, f := range r.memoryFiles(r.id) {
				if err := os.Remove(f); err != nil {
					r.t.Fatal(err)
				}
			}
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"OtherKeyPair", refusedVersion, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: &nodev1.MemoryKey{MemoryId: mk.MemoryId, SealedKey: mk.SealedKey, KeyId: "0000000000000000"}}
		}},
		{"OtherQEMU", refusedVersion, func(r *resumeEnv, mk *nodev1.MemoryKey, raw []byte) *nodev1.StartVMRequest {
			r.resumeRewrite(r.id, mk, raw, func(h *memsnap.Header) { h.QEMUVersion = "other" })
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"OtherMachine", refusedVersion, func(r *resumeEnv, mk *nodev1.MemoryKey, raw []byte) *nodev1.StartVMRequest {
			r.resumeRewrite(r.id, mk, raw, func(h *memsnap.Header) { h.Machine = "pc-q35-1.0" })
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"OtherFormat", refusedVersion, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			// A format this node does not know: the header's version, same length.
			f := r.memoryFiles(r.id)[0]
			data, err := os.ReadFile(f)
			if err != nil {
				r.t.Fatal(err)
			}
			at := bytes.Index(data, []byte(`"format":1`))
			if at < 0 {
				r.t.Fatal("no format field in the header")
			}
			data[at+len(`"format":`)] = '9'
			if err := os.WriteFile(f, data, 0o600); err != nil {
				r.t.Fatal(err)
			}
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"OtherSize", refusedResources, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 4096, DiskGib: defaultTestBaseGiB}}
		}},
		{"OtherEpoch", refusedEpoch, func(r *resumeEnv, mk *nodev1.MemoryKey, raw []byte) *nodev1.StartVMRequest {
			r.resumeRewrite(r.id, mk, raw, func(h *memsnap.Header) { h.DiskEpoch++ })
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"AnotherSnapshotsFile", refusedCorrupt, func(r *resumeEnv, mk *nodev1.MemoryKey, raw []byte) *nodev1.StartVMRequest {
			r.resumeRewrite(r.id, mk, raw, func(h *memsnap.Header) { h.MemoryID = "mem_other" })
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"HeaderCut", refusedCorrupt, func(r *resumeEnv, mk *nodev1.MemoryKey, _ []byte) *nodev1.StartVMRequest {
			if err := os.Truncate(r.memoryFiles(r.id)[0], 10); err != nil {
				r.t.Fatal(err)
			}
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := resumeSetup(t, nil)
			mk, raw := r.key(r.id)
			r.suspend(r.id, mk)
			epoch := r.meta(r.id).DiskEpoch
			req := tc.prepare(r, mk, raw)
			launches := r.launchCount()
			vm := r.start(req, nodev1.RestoredFrom_RESTORED_FROM_DISK)
			if vm.MemoryRefused != tc.reason {
				t.Fatalf("refused %q, want %q", vm.MemoryRefused, tc.reason)
			}
			if r.helper.loadCount() != 0 || r.launchCount()-launches != 1 {
				t.Fatalf("%d loads, %d launches; want none, one disk boot", r.helper.loadCount(), r.launchCount()-launches)
			}
			if cfg, at := r.launch(-1); cfg.Incoming || at.DiskEpoch != epoch+1 || at.RestoredFrom != storage.RestoredDisk {
				t.Fatalf("the disk boot: incoming %v vm.json %+v", cfg.Incoming, at)
			}
			if meta := r.meta(r.id); meta.MemoryRefused != tc.reason {
				t.Fatalf("vm.json refused %q", meta.MemoryRefused)
			}
			r.wantGone(r.id, mk)
		})
	}
}

// TestResumeFailsAfterUnlink: a failure once the file is unlinked kills the
// resume's QEMU and boots the disk in the same call, with the reason.
// Resumed is never retried.
func TestResumeFailsAfterUnlink(t *testing.T) {
	cases := []struct {
		name    string
		reason  string
		resumed int // Resumed calls
		prepare func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest
	}{
		{"FaultLoad", refusedLoadFailed, 0, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			r.faults.set(r.id, MemoryStepLoad, refusedLoadFailed)
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"FaultResumed", refusedGuest, 0, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			r.faults.set(r.id, MemoryStepResumed, refusedGuest)
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"ResumedFails", refusedGuest, 1, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			r.guest.mu.Lock()
			r.guest.resumedErr = status.Error(codes.Unavailable, "lost answer")
			r.guest.mu.Unlock()
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"MigrationFails", refusedLoadFailed, 0, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			r.q.mu.Lock()
			r.q.inMode = memMigrateFailed
			r.q.mu.Unlock()
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
		{"OtherKey", refusedCorrupt, 0, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			raw := make([]byte, memkey.KeySize)
			sealed, err := memkey.Seal(r.helper.public, r.id, mk.MemoryId, raw)
			if err != nil {
				r.t.Fatal(err)
			}
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: &nodev1.MemoryKey{MemoryId: mk.MemoryId, SealedKey: sealed, KeyId: mk.KeyId}}
		}},
		{"BodyFlipped", refusedCorrupt, 0, func(r *resumeEnv, mk *nodev1.MemoryKey) *nodev1.StartVMRequest {
			f := r.memoryFiles(r.id)[0]
			data, err := os.ReadFile(f)
			if err != nil {
				r.t.Fatal(err)
			}
			data[len(data)-40] ^= 1
			if err := os.WriteFile(f, data, 0o600); err != nil {
				r.t.Fatal(err)
			}
			return &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := resumeSetup(t, nil)
			mk, _ := r.key(r.id)
			r.suspend(r.id, mk)
			epoch := r.meta(r.id).DiskEpoch
			req := tc.prepare(r, mk)
			launches := r.launchCount()
			vm := r.start(req, nodev1.RestoredFrom_RESTORED_FROM_DISK)
			if vm.MemoryRefused != tc.reason {
				t.Fatalf("refused %q, want %q", vm.MemoryRefused, tc.reason)
			}
			if got := r.launchCount() - launches; got != 2 {
				t.Fatalf("%d launches, want the resume's and the disk boot's", got)
			}
			resumeCfg, resumeMeta := r.launch(-2)
			diskCfg, diskMeta := r.launch(-1)
			if !resumeCfg.Incoming || diskCfg.Incoming || resumeMeta.DiskEpoch != epoch+1 || diskMeta.DiskEpoch != epoch+2 ||
				diskMeta.RestoredFrom != storage.RestoredDisk || diskMeta.MemoryRefused != tc.reason {
				t.Fatalf("launches: resume %v %+v, disk %v %+v", resumeCfg.Incoming, resumeMeta, diskCfg.Incoming, diskMeta)
			}
			// The resume's QEMU is gone before the disk boots.
			r.h.launcher.mu.Lock()
			procs := slices.Clone(r.h.launcher.processes)
			r.h.launcher.mu.Unlock()
			if p := procs[len(procs)-2]; !procDone(p) {
				t.Fatal("the refused resume's QEMU still runs")
			}
			r.guest.mu.Lock()
			calls := len(r.guest.resumed)
			r.guest.mu.Unlock()
			if calls != tc.resumed {
				t.Fatalf("Resumed called %d times, want %d", calls, tc.resumed)
			}
			r.wantGone(r.id, mk)
		})
	}
}

// TestResumeWithoutMemory: a StartVM without memory of a VM that holds a
// snapshot boots the disk and erases it; the latest refusal stays.
func TestResumeWithoutMemory(t *testing.T) {
	r := resumeSetup(t, nil)
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	vm := r.start(&nodev1.StartVMRequest{SandboxId: r.id}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if vm.MemoryRefused != "" || r.helper.loadCount() != 0 {
		t.Fatalf("refused %q, %d loads", vm.MemoryRefused, r.helper.loadCount())
	}
	r.wantGone(r.id, mk)
}

// TestResumeInvalidMemory: a malformed memory is INVALID_ARGUMENT and erases
// nothing; a READY VM ignores the field.
func TestResumeInvalidMemory(t *testing.T) {
	r := resumeSetup(t, nil)
	good, _ := r.key(r.id)
	if _, err := r.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: r.id, Memory: &nodev1.MemoryKey{MemoryId: "bad id"}}); err != nil {
		t.Fatalf("StartVM of a READY VM with a bad memory: %v", err)
	}
	r.suspend(r.id, good)
	for _, mk := range []*nodev1.MemoryKey{
		{MemoryId: "bad id", SealedKey: good.SealedKey, KeyId: good.KeyId},
		{MemoryId: good.MemoryId, SealedKey: good.SealedKey},
		{MemoryId: good.MemoryId, KeyId: good.KeyId},
	} {
		_, err := r.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("StartVM with memory %v: %v", mk, err)
		}
		if strings.Contains(err.Error(), string(good.SealedKey)) {
			t.Fatal("the error quotes the sealed key")
		}
	}
	if len(r.memoryFiles(r.id)) != 1 || r.meta(r.id).Memory == nil {
		t.Fatal("a refused request erased the snapshot")
	}
	r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: good}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
}

// TestResumePrecheck: each fact refuses with its reason; an equal snapshot
// passes.
func TestResumePrecheck(t *testing.T) {
	mk := &nodev1.MemoryKey{MemoryId: "mem_a", KeyId: "k1"}
	base := func() resumeFacts {
		return resumeFacts{
			hdr: memsnap.Header{SandboxID: "bx_a", MemoryID: "mem_a", DiskEpoch: 4, QEMUVersion: "q", Machine: "pc-q35-10.0",
				CPUModel: "c", VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10, KeyID: "k1"},
			rec: storage.MemoryRecord{MemoryID: "mem_a", DiskEpoch: 4}, mk: mk, sandboxID: "bx_a",
			res: storage.Resources{VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10}, epoch: 4,
			nodeKeyID: "k1", qemu: "q", cpuModel: "c", machine: "pc-q35-10.0",
		}
	}
	tests := []struct {
		name string
		edit func(*resumeFacts)
		want string
	}{
		{"Equal", func(*resumeFacts) {}, ""},
		{"OtherSandbox", func(f *resumeFacts) { f.hdr.SandboxID = "bx_b" }, refusedCorrupt},
		{"OtherMemoryID", func(f *resumeFacts) { f.hdr.MemoryID = "mem_b" }, refusedCorrupt},
		{"RequestKeyID", func(f *resumeFacts) { f.mk = &nodev1.MemoryKey{MemoryId: "mem_a", KeyId: "k2"} }, refusedVersion},
		{"HeaderKeyID", func(f *resumeFacts) { f.hdr.KeyID = "k0" }, refusedVersion},
		{"QEMU", func(f *resumeFacts) { f.qemu = "q2" }, refusedVersion},
		{"CPU", func(f *resumeFacts) { f.cpuModel = "c2" }, refusedVersion},
		{"Machine", func(f *resumeFacts) { f.machine = "pc-q35-11.0" }, refusedVersion},
		{"VCPUs", func(f *resumeFacts) { f.res.VCPUs = 4 }, refusedResources},
		{"Memory", func(f *resumeFacts) { f.res.MemoryMiB = 4096 }, refusedResources},
		{"Disk", func(f *resumeFacts) { f.res.DiskGiB = 20 }, refusedResources},
		{"Epoch", func(f *resumeFacts) { f.epoch = 5 }, refusedEpoch},
		{"RecordEpoch", func(f *resumeFacts) { f.rec.DiskEpoch = 3 }, refusedEpoch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := base()
			tt.edit(&f)
			if got := resumePrecheck(f); got != tt.want {
				t.Fatalf("resumePrecheck = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestResumedNetwork: the guest gets the NIC of the boot as a disk boot would.
func TestResumedNetwork(t *testing.T) {
	if resumedNetwork(nil) != nil {
		t.Fatal("user-mode networking got an address")
	}
	n := resumedNetwork(&qemu.Network{
		GuestIP: netip.MustParseAddr("10.0.0.5"), PrefixLen: 24, Gateway: netip.MustParseAddr("10.0.0.1"),
		MAC: "52:54:00:0a:00:05", Resolvers: []netip.Addr{netip.MustParseAddr("1.1.1.1"), netip.MustParseAddr("9.9.9.9")},
	})
	if n.Address != "10.0.0.5/24" || n.Gateway != "10.0.0.1" || n.Mac != "52:54:00:0a:00:05" || !slices.Equal(n.Resolvers, []string{"1.1.1.1", "9.9.9.9"}) {
		t.Fatalf("network %v", n)
	}
}

// TestMemoryStepsResumeMatchNodetest: the resume's steps are nodetest's.
func TestMemoryStepsResumeMatchNodetest(t *testing.T) {
	if string(MemoryStepLoad) != nodetest.MemoryStepLoad || string(MemoryStepResumed) != nodetest.MemoryStepResumed {
		t.Fatalf("steps %q %q, nodetest's %q %q", MemoryStepLoad, MemoryStepResumed, nodetest.MemoryStepLoad, nodetest.MemoryStepResumed)
	}
}

// TestMemoryMutationsOffInProduction: New leaves both of D1's mutation
// switches off for a config without the test-only field, as cmd/bbraft-node
// builds it (it can't set an unexported field).
func TestMemoryMutationsOffInProduction(t *testing.T) {
	for name, configure := range map[string]func(*Config){
		"Plain":            nil,
		"MemorySnapshotOn": func(cfg *Config) { cfg.MemorySnapshotsMax = 1 << 40; cfg.memoryRun = newMemTestHelper(t).run },
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{configure: configure})
			if h.mg.memMut != (memoryMutations{}) {
				t.Fatalf("mutations %+v in a production config", h.mg.memMut)
			}
			if h.mg.resumeBound != resumeGuestBound {
				t.Fatalf("resume bound %v, want the constant %v", h.mg.resumeBound, resumeGuestBound)
			}
			if h.mg.memoryRestartRefusal(storage.VMMeta{Loading: &storage.LoadingRecord{MemoryID: "m"}}) != refusedInterrupted {
				t.Fatal("the restart rule is off")
			}
		})
	}
}

// TestResumeRestartLoadingWithoutQEMU: a node that went down during a load
// whose QEMU is gone recovers the VM STOPPED without memory, "interrupted";
// the next StartVM boots the disk.
func TestResumeRestartLoadingWithoutQEMU(t *testing.T) {
	r := resumeSetup(t, nil)
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	machine := r.meta(r.id).Machine
	// What a crash right after the resume's launch intent leaves: the mark,
	// a launch record, and the file (not unlinked yet).
	if err := r.h.mg.store.WriteResumeLaunchIntent(r.id, machine, mk.MemoryId); err != nil {
		t.Fatal(err)
	}
	h2 := stopStartReopen(t, r.h, "/nonexistent/qemu-system-x86_64", r.memConfigure, nil)
	got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: r.id})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory != nil || got.MemoryRefused != refusedInterrupted {
		t.Fatalf("after the restart: %s memory %v refused %q", got.State, got.Memory, got.MemoryRefused)
	}
	if files := r.memoryFiles(r.id); len(files) != 0 {
		t.Fatalf("files left: %q", files)
	}
	meta, err := h2.mg.store.ReadVM(r.id)
	if err != nil || meta.Loading != nil || meta.Memory != nil || meta.MemoryRefused != refusedInterrupted || !meta.Stopped() {
		t.Fatalf("vm.json %+v, %v", meta, err)
	}
	vm, err := h2.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk})
	if err != nil || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK || vm.MemoryRefused != refusedMissing {
		t.Fatalf("StartVM after the restart: %v, %v", vm, err)
	}
}

// TestSuspendRestartSavingWithoutQEMU: a node that went down during a save
// whose QEMU is gone (after the quit, before the STOPPED commit) recovers the
// VM STOPPED without memory, "save_failed", the file removed: a cut one, and
// a complete one whose record was never written.
func TestSuspendRestartSavingWithoutQEMU(t *testing.T) {
	for _, tc := range []struct {
		name               string
		complete, rebooted bool
	}{{"CutFile", false, false}, {"CompleteFileNoRecord", true, false}, {"HostRebooted", false, true}} {
		complete := tc.complete
		t.Run(tc.name, func(t *testing.T) {
			r := resumeSetup(t, nil)
			mk, raw := r.key(r.id)
			if err := r.h.mg.store.MarkSaving(r.id, mk.MemoryId); err != nil {
				t.Fatal(err)
			}
			f, err := r.h.mg.store.CreateMemoryFile(r.id, mk.MemoryId)
			if err != nil {
				t.Fatal(err)
			}
			if complete {
				w, err := memsnap.NewWriter(f, raw, memsnap.Header{Format: memsnap.FormatVersion, SandboxID: r.id, MemoryID: mk.MemoryId, KeyID: mk.KeyId, VCPUs: 2, MemoryMiB: 2048, DiskGiB: 10}, 1)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(r.q.payload); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			} else if _, err := f.Write([]byte("cut")); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.rebooted {
				// The QEMU record is from a previous host boot.
				path := filepath.Join(r.h.dataDir, "vms", r.id, "vm.json")
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var meta storage.VMMeta
				if err := json.Unmarshal(raw, &meta); err != nil {
					t.Fatal(err)
				}
				meta.QEMU.BootID = "00000000-0000-0000-0000-000000000000"
				if raw, err = json.Marshal(meta); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, raw, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			// The fake QEMU ends with the old node (the shutdown keeps it,
			// but it is not in /proc: a restart finds none).
			h2 := stopStartReopen(t, r.h, "/nonexistent/qemu-system-x86_64", r.memConfigure, nil)
			got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: r.id})
			if err != nil {
				t.Fatal(err)
			}
			if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory != nil || got.MemoryRefused != refusedSaveFailed {
				t.Fatalf("after the restart: %s memory %v refused %q (%s)", got.State, got.Memory, got.MemoryRefused, got.Error)
			}
			if files := r.memoryFiles(r.id); len(files) != 0 {
				t.Fatalf("files left: %q", files)
			}
			meta, err := h2.mg.store.ReadVM(r.id)
			if err != nil || meta.Saving != nil || meta.Memory != nil || !meta.Stopped() {
				t.Fatalf("vm.json %+v, %v", meta, err)
			}
		})
	}
}

// b5HoldRSS is an RSS reader that holds the suspend at its first read (the
// guest prepared, the journals marked, the save not begun) until gate closes.
type b5HoldRSS struct {
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
}

func (r *b5HoldRSS) RSS(int) (uint64, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.gate
	return 1 << 30, nil
}

// TestSuspendRestartPreparedBeforeSave: a node that went down after the
// guest's PrepareSuspend but before the save began (here: during the RSS
// wait) left vm.json with the saving mark, so the restart settles the VM
// STOPPED without memory, refused "save_failed", and the journals the
// suspend marked end LOST, instead of adopting a READY VM whose guest stays
// frozen and whose journals stay suspended. The test takes vm.json as the
// crash left it, lets the suspend end, then puts it back before the restart.
func TestSuspendRestartPreparedBeforeSave(t *testing.T) {
	hold := &b5HoldRSS{entered: make(chan struct{}), gate: make(chan struct{})}
	r := resumeSetup(t, func(cfg *Config) { cfg.memoryRSS = hold })
	c := &capVM{t: t, h: r.h, id: r.id}
	c.start(c.startReq(1, "proc", "echo up; "+capWait("go")+"echo down"))
	c.waitSize("proc", 3)
	mk, _ := r.key(r.id)
	done := make(chan *nodev1.VM, 1)
	go func() {
		vm, err := r.h.mg.SuspendVM(t.Context(), &nodev1.SuspendVMRequest{SandboxId: r.id, Memory: mk, GraceSeconds: 1})
		if err != nil {
			t.Errorf("SuspendVM: %v", err)
		}
		done <- vm
	}()
	select {
	case <-hold.entered:
	case <-time.After(30 * time.Second):
		close(hold.gate)
		t.Fatal("the suspend never reached the RSS wait")
	}
	vmJSON := filepath.Join(r.h.dataDir, "vms", r.id, "vm.json")
	crashed, readErr := os.ReadFile(vmJSON)
	prepares, _ := r.guest.counts()
	close(hold.gate)
	<-done
	if readErr != nil {
		t.Fatal(readErr)
	}
	if prepares != 1 {
		t.Fatalf("%d PrepareSuspend calls at the RSS wait, want 1", prepares)
	}
	var atCrash storage.VMMeta
	if err := json.Unmarshal(crashed, &atCrash); err != nil {
		t.Fatal(err)
	}
	if atCrash.Saving == nil || atCrash.Saving.MemoryID != mk.MemoryId {
		t.Errorf("vm.json at the RSS wait has saving mark %+v, want memory id %s", atCrash.Saving, mk.MemoryId)
	}
	// The crash: the node is gone with vm.json as it was, no snapshot written.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.h.mg.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(vmJSON, crashed, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, f := range r.memoryFiles(r.id) {
		if err := os.Remove(f); err != nil {
			t.Fatal(err)
		}
	}
	h2 := stopStartReopen(t, r.h, "/nonexistent/qemu-system-x86_64", r.memConfigure, nil)
	got, err := h2.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: r.id})
	if err != nil {
		t.Fatal(err)
	}
	if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory != nil || got.MemoryRefused != refusedSaveFailed {
		t.Fatalf("after the restart: %s memory %v refused %q (%s)", got.State, got.Memory, got.MemoryRefused, got.Error)
	}
	meta, err := h2.mg.store.ReadVM(r.id)
	if err != nil || meta.Saving != nil || meta.Memory != nil || !meta.Stopped() {
		t.Fatalf("vm.json %+v, %v", meta, err)
	}
	c2 := &capVM{t: t, h: h2, id: r.id}
	c2.wantEnd("proc", capLost, true)
}

// TestVerifyQMPMemoryRestartRule: verification of a QEMU found with a loading
// or saving mark proves its identity and never continues it: no bitmap step,
// no cont, whatever its status. With the rule removed (the mutation) a
// loading QEMU is continued, so the KVM kill test's mutation run fails.
func TestVerifyQMPMemoryRestartRule(t *testing.T) {
	tests := []struct {
		name      string
		loading   bool
		prelaunch bool
		mutation  bool
		cont      int
	}{
		{"LoadingPaused", true, false, false, 0},
		{"LoadingPrelaunch", true, true, false, 0},
		{"SavingPaused", false, false, false, 0},
		{"LoadingPausedMutation", true, false, true, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
				cfg.memoryMutations = memoryMutations{adoptLoading: tt.mutation}
			}})
			pinned, rec := bitmapPinSelf(t)
			meta := bitmapAdoptMeta(t, h, rec)
			if tt.loading {
				meta.Loading = &storage.LoadingRecord{MemoryID: "mem_x", DiskEpoch: meta.DiskEpoch}
			} else {
				meta.Saving = &storage.SavingRecord{MemoryID: "mem_x"}
			}
			srv := bitmapFakeQMP(t, meta.SandboxID)
			srv.p2.prelaunch = tt.prelaunch
			srv.startPaused = !tt.prelaunch
			client, err := h.mg.verifyQMPAt(t.Context(), pinned, meta, srv.path, true)
			if err != nil {
				t.Fatalf("verifyQMPAt: %v", err)
			}
			client.Close()
			if got := srv.contCount(); got != tt.cont {
				t.Fatalf("cont sent %d times, want %d (commands %q)", got, tt.cont, srv.p2Commands())
			}
			if !tt.mutation && slices.ContainsFunc(srv.p2Commands(), func(c string) bool { return strings.HasPrefix(c, "block-dirty-bitmap") }) {
				t.Fatalf("a bitmap step on a QEMU the rule kills: %q", srv.p2Commands())
			}
		})
	}
}

// TestAdoptMemoryRestartRule: a restarted node kills a live QEMU it finds
// with a loading mark (or a saving one) instead of adopting it, and leaves
// the VM STOPPED without memory with the reason.
func TestAdoptMemoryRestartRule(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mark   func(*storage.VMMeta)
		reason string
	}{
		{"Loading", func(m *storage.VMMeta) {
			m.Loading = &storage.LoadingRecord{MemoryID: "mem_x", DiskEpoch: m.DiskEpoch}
			m.RestoredFrom = storage.RestoredMemory
			m.StoppedAtUnixMs = 1 // a StartVM in flight keeps the stop marker
		}, refusedInterrupted},
		{"Saving", func(m *storage.VMMeta) { m.Saving = &storage.SavingRecord{MemoryID: "mem_x"} }, refusedSaveFailed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := resumeSetup(t, nil)
			// The stand-in QEMU: an idle child the restart rule must kill.
			child := exec.Command("sleep", "60")
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			exited := make(chan struct{})
			go func() {
				_ = child.Wait() // killed: the exit status says nothing more
				close(exited)
			}()
			t.Cleanup(func() {
				_ = child.Process.Kill()
				<-exited
			})
			pinned, err := pinProc(child.Process.Pid)
			if err != nil {
				t.Fatal(err)
			}
			meta := r.meta(r.id)
			tt.mark(&meta)
			// The file a cut step leaves.
			f, err := r.h.mg.store.CreateMemoryFile(r.id, "mem_x")
			if err != nil {
				t.Fatal(err)
			}
			f.Close()
			srv := bitmapFakeQMP(t, r.id)
			srv.startPaused = true
			client, err := qmp.Dial(t.Context(), srv.path, quietLog())
			if err != nil {
				t.Fatal(err)
			}
			// The VM's old record leaves the map, as before a restart.
			r.h.mg.mu.Lock()
			delete(r.h.mg.vms, r.id)
			r.h.mg.mu.Unlock()
			r.h.mg.adoptRef(t.Context(), meta, pinned, client, jailer.Ref{})
			select {
			case <-exited:
			case <-time.After(10 * time.Second):
				t.Fatal("the QEMU with a cut memory step still runs")
			}
			if srv.contCount() != 0 {
				t.Fatal("the QEMU was continued")
			}
			got, err := r.h.mg.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: r.id})
			if err != nil {
				t.Fatal(err)
			}
			if got.State != nodev1.VMState_VM_STATE_STOPPED || got.Memory != nil || got.MemoryRefused != tt.reason {
				t.Fatalf("after the rule: %s memory %v refused %q (%s)", got.State, got.Memory, got.MemoryRefused, got.Error)
			}
			if files := r.memoryFiles(r.id); len(files) != 0 {
				t.Fatalf("files left: %q", files)
			}
			m := r.meta(r.id)
			if m.Loading != nil || m.Saving != nil || m.MemoryRefused != tt.reason || !m.Stopped() {
				t.Fatalf("vm.json %+v", m)
			}
		})
	}
}

// TestResumeGuestSilentAfterCont: a guest that never answers Resumed after
// the cont is given up at the bound (note 1's resumeGuestBound, shortened
// here): its QEMU is killed and the disk boots in the same call, refused
// "guest", and Resumed was called once.
func TestResumeGuestSilentAfterCont(t *testing.T) {
	const bound = 2 * time.Second
	if resumeGuestBound < 10*time.Second || resumeGuestBound > time.Minute {
		t.Fatalf("resumeGuestBound %v: the design wants tens of seconds", resumeGuestBound)
	}
	r := resumeSetup(t, func(cfg *Config) { cfg.resumeGuestBound = bound })
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	r.guest.mu.Lock()
	r.guest.resumedHang = true
	r.guest.mu.Unlock()
	launches := r.launchCount()
	began := time.Now()
	vm := r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	took := time.Since(began)
	if vm.MemoryRefused != refusedGuest {
		t.Fatalf("refused %q, want guest", vm.MemoryRefused)
	}
	if took < bound || took > bound+20*time.Second {
		t.Fatalf("StartVM took %v with a bound of %v", took, bound)
	}
	if got := r.launchCount() - launches; got != 2 {
		t.Fatalf("%d launches, want the resume's and the disk boot's", got)
	}
	r.h.launcher.mu.Lock()
	procs := slices.Clone(r.h.launcher.processes)
	r.h.launcher.mu.Unlock()
	if !procDone(procs[len(procs)-2]) {
		t.Fatal("the silent resume's QEMU still runs")
	}
	r.guest.mu.Lock()
	r.guest.resumedHang = false
	calls := r.guest.resumedCalls
	r.guest.mu.Unlock()
	if calls != 1 {
		t.Fatalf("Resumed called %d times, want 1", calls)
	}
	r.wantGone(r.id, mk)
}

// TestResumeHoldsConsole: a guest whose processes flood the console once
// Resumed thawed them can't answer while the node reads it, so the node reads
// it only after the answer, and the guest's RAM is kept.
func TestResumeHoldsConsole(t *testing.T) {
	var reads consoleReads
	r := resumeSetup(t, func(cfg *Config) {
		cfg.consoleConnect = reads.connect
		cfg.resumeGuestBound = 2 * time.Second
	})
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	r.guest.mu.Lock()
	r.guest.onResumed = func(ctx context.Context) error {
		select {
		case <-reads.last():
			t.Error("the node reads the console before Resumed answered")
			<-ctx.Done() // the flood holds the agent
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
			return nil
		}
	}
	r.guest.mu.Unlock()
	r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	if !reads.soon() {
		t.Fatal("the console is not read after the resume")
	}
}

// consoleStopProcess is a QEMU that calls stopping before it stops.
type consoleStopProcess struct {
	*fakeProcess
	stopping func()
}

func (p *consoleStopProcess) Stop(ctx context.Context) error {
	p.stopping()
	return p.fakeProcess.Stop(ctx)
}

// TestResumeReleasesConsole: the console's hold ends with Resumed's answer,
// before the node commits the resume; with its error; and with the bound of
// the resume's calls when the guest does not even answer Ping, both before the
// node kills QEMU. The disk boot that follows reads its console, and a delete
// goes through.
func TestResumeReleasesConsole(t *testing.T) {
	t.Run("answered", func(t *testing.T) {
		var reads consoleReads
		r := resumeSetup(t, func(cfg *Config) {
			cfg.consoleConnect = reads.connect
			cfg.memoryProbe = func(_ string, p memoryPoint) {
				if p == pointResumeResumed && !reads.soon() {
					t.Error("the console is still held after Resumed answered")
				}
			}
		})
		mk, _ := r.key(r.id)
		r.suspend(r.id, mk)
		r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	})
	for _, tt := range []struct {
		name  string
		bound time.Duration
		fail  func(g *memGuestState, err error)
	}{
		{"Resumed fails", time.Minute, func(g *memGuestState, err error) { g.resumedErr = err }},
		{"Ping fails", time.Second, func(g *memGuestState, err error) { g.pingErr = err }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var reads consoleReads
			r := resumeSetup(t, func(cfg *Config) {
				cfg.consoleConnect = reads.connect
				cfg.resumeGuestBound = tt.bound
			})
			mk, _ := r.key(r.id)
			r.suspend(r.id, mk)
			script := func(err error) {
				r.guest.mu.Lock()
				defer r.guest.mu.Unlock()
				tt.fail(r.guest, err)
			}
			script(status.Error(codes.Unavailable, "no answer"))
			stopping := sync.OnceFunc(func() {
				if !reads.soon() {
					t.Error("the console is still held when the refused resume's QEMU is killed")
				}
				script(nil) // the disk boot's guest answers
			})
			r.h.launcher.mu.Lock()
			r.h.launcher.wrapProcess = func(p VMProcess) VMProcess {
				return &consoleStopProcess{fakeProcess: p.(*fakeProcess), stopping: stopping}
			}
			r.h.launcher.mu.Unlock()
			vm := r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
			if vm.MemoryRefused != refusedGuest {
				t.Fatalf("refused %q, want guest", vm.MemoryRefused)
			}
			if !reads.soon() {
				t.Error("the console of the disk boot is not read")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if _, err := r.h.mg.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: r.id}); err != nil {
				t.Fatalf("DeleteVM after a refused resume: %v", err)
			}
		})
	}
}

// TestResumeLaunchFailsLeavesNoFile: a resume whose launch fails before the
// file is unlinked (the launch intent already dropped the record) removes the
// snapshot's file: no encrypted RAM stays behind without a record.
func TestResumeLaunchFailsLeavesNoFile(t *testing.T) {
	r := resumeSetup(t, nil)
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	r.h.launcher.mu.Lock()
	r.h.launcher.failOnce = errors.New("launch refused")
	r.h.launcher.mu.Unlock()
	vm, err := r.h.mg.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk})
	if err == nil && vm.State == nodev1.VMState_VM_STATE_READY {
		t.Fatalf("StartVM succeeded although the launch failed: %v", vm)
	}
	if r.helper.loadCount() != 0 {
		t.Fatal("the helper loaded although QEMU never launched")
	}
	if files := r.memoryFiles(r.id); len(files) != 0 {
		t.Fatalf("a failed resume launch left the snapshot file: %q", files)
	}
	if meta := r.meta(r.id); meta.Memory != nil {
		t.Fatalf("a failed resume launch left the record %+v", meta.Memory)
	}
}

// TestDiskBootRemovesStrayMemoryFile: a plain StartVM of a VM whose directory
// holds a snapshot file without a record removes the file.
func TestDiskBootRemovesStrayMemoryFile(t *testing.T) {
	r := resumeSetup(t, nil)
	r.stop(r.id)
	f, err := r.h.mg.store.CreateMemoryFile(r.id, "mem_stray")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("encrypted ram")); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if meta := r.meta(r.id); meta.Memory != nil {
		t.Fatalf("the VM has a record %+v; the test needs none", meta.Memory)
	}
	r.start(&nodev1.StartVMRequest{SandboxId: r.id}, nodev1.RestoredFrom_RESTORED_FROM_DISK)
	if files := r.memoryFiles(r.id); len(files) != 0 {
		t.Fatalf("a disk boot left a snapshot file without a record: %q", files)
	}
}
