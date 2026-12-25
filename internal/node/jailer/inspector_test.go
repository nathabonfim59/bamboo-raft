package jailer

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"golang.org/x/sys/unix"
)

// jailerInspectorSpec builds an inspector on pinned scratch resources, with a
// real listener at lazy.sock.
func jailerInspectorSpec(t *testing.T) InspectorSpec {
	t.Helper()
	dir := t.TempDir()
	control := filepath.Join(dir, "control")
	if err := os.Mkdir(control, 0o700); err != nil {
		t.Fatal(err)
	}
	sock := filepath.Join(control, LazySocketName)
	jailerListen(t, sock)
	if err := os.Chmod(sock, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string][]byte{
		"kernel": []byte("kernel"), "inspector.cpio.zst": []byte("initramfs"), "root.qcow2": jailerQCOW("", 0),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o444); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "serial.log"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	controlDir := jailerOpen(t, control, os.O_RDONLY)
	id, err := statLazySocket(controlDir, uint32(os.Geteuid()))
	if err != nil {
		t.Fatal(err)
	}
	return InspectorSpec{
		Attempt:          jailerAttempt(),
		Binary:           jailerTestBinary,
		CPU:              "Haswell-noTSX,+vmx,enforce",
		CID:              7,
		ReconnectSeconds: 30,
		Kernel:           jailerOpen(t, filepath.Join(dir, "kernel"), os.O_RDONLY),
		Initramfs:        jailerOpen(t, filepath.Join(dir, "inspector.cpio.zst"), os.O_RDONLY),
		Base:             jailerOpen(t, filepath.Join(dir, "root.qcow2"), os.O_RDONLY),
		Vsock:            jailerOpen(t, jailerDevice(VhostVsockName), os.O_RDWR),
		ControlDir:       controlDir,
		SerialLog:        jailerOpen(t, filepath.Join(dir, "serial.log"), os.O_RDWR),
		LazySocket:       LazySocketID(id),
		Limits: Limits{
			CPUQuotaPercent: 100, MemoryBytes: 768 << 20, Pids: 64,
			IO: IOLimits{Device: BlockDevice{Major: 8, Minor: 0}, ReadBPS: 1 << 20},
		},
	}
}

// jailerInspectorOpen opens env's Manager with the lazy.sock hand-over
// recorded like every other chown.
func jailerInspectorOpen(t *testing.T, env *jailerEnv) *Manager {
	t.Helper()
	m := env.open(t)
	m.hooks.chownLazy = func(_ *LazySocket, uid int) error {
		env.mu.Lock()
		defer env.mu.Unlock()
		env.chowned = append(env.chowned, fmt.Sprintf("%s:%d", LazySocketName, uid))
		return nil
	}
	return m
}

// jailerCaptureConfig records the helper config of every launch of m that has
// a control directory and a log.
func jailerCaptureConfig(t *testing.T, m *Manager) *[]helperConfig {
	t.Helper()
	var seen []helperConfig
	command := m.hooks.command
	m.hooks.command = func(cmd *exec.Cmd) {
		file := cmd.ExtraFiles[len(cmd.ExtraFiles)-5]
		var cfg helperConfig
		raw, err := io.ReadAll(file)
		if err == nil {
			err = json.Unmarshal(raw, &cfg)
		}
		if _, serr := file.Seek(0, io.SeekStart); err == nil {
			err = serr
		}
		if err != nil {
			t.Errorf("read helper config: %v", err)
		}
		seen = append(seen, cfg)
		command(cmd)
	}
	return &seen
}

func TestStartInspectorFixedArgvAndOwnership(t *testing.T) {
	jailerNeedBinary(t)
	env := newJailerEnv(t)
	m := jailerInspectorOpen(t, env)
	defer m.Close()
	configs := jailerCaptureConfig(t, m)
	spec := jailerInspectorSpec(t)
	base := jailerStatFile(t, spec.Base)
	child, err := m.StartInspector(t.Context(), spec)
	if child == nil {
		t.Fatalf("StartInspector = %v", err)
	}
	owner := jailerOwn(t, child)
	if err != nil {
		t.Fatal(err)
	}
	id := InspectorID(spec.Attempt)
	want, err := qemu.InspectorArgs(qemu.InspectorConfig{ID: id, CPU: spec.CPU, CID: spec.CID, ReconnectSeconds: spec.ReconnectSeconds})
	if err != nil {
		t.Fatal(err)
	}
	if len(*configs) != 1 || !slices.Equal((*configs)[0].Args, want) {
		t.Fatalf("the jailer's inspector argv differs from qemu.InspectorArgs\n got %+v\nwant %q", *configs, want)
	}

	record := child.Identity()
	if record.SandboxID != id || record.Kind != KindInspector || record.Attempt != spec.Attempt {
		t.Fatalf("inspector record = %+v", record)
	}
	if record.TargetDev != 0 || record.TargetIno != 0 || record.TargetPath != "" || record.TargetAccess != "" || record.TargetRoot != "" {
		t.Fatalf("the inspector record names the base as a target: %+v", record)
	}
	dev, ino := jailerInode(t, spec.Base)
	if holder, held := m.TargetHolder(dev, ino); held {
		t.Fatalf("the shared base is held by %v", holder)
	}
	uid := int(record.UID)
	owned := []string{fmt.Sprintf("control:%d", uid), fmt.Sprintf("lazy.sock:%d", uid)}
	if !slices.Equal(env.chowned, owned) {
		t.Fatalf("an inspector chowned %q, want only its sockets' directory and lazy.sock %q", env.chowned, owned)
	}
	if after := jailerStatFile(t, spec.Base); after.Mode() != base.Mode() || !after.ModTime().Equal(base.ModTime()) {
		t.Fatalf("the base changed: %v %v, was %v %v", after.Mode(), after.ModTime(), base.Mode(), base.ModTime())
	}

	if err := child.Kill(); err != nil {
		t.Fatal(err)
	}
	owner.waitKilled(t)
	if err := m.ReleaseAttempt(t.Context(), record.Ref()); err != nil {
		t.Fatal(err)
	}
	if got := env.reclaims(); len(got) != 1 || got[0] != record {
		t.Fatalf("inspector reclaims = %+v", got)
	}
	if len(m.Records()) != 0 || env.cgroups.has(id) {
		t.Fatal("a released inspector left a record or a cgroup")
	}
}

// TestInspectorsShareOneBase: two inspectors (and any VM) open the same image
// files, so neither may hold them against the other.
func TestInspectorsShareOneBase(t *testing.T) {
	jailerNeedBinary(t)
	env := newJailerEnv(t)
	m := jailerInspectorOpen(t, env)
	defer m.Close()
	first := jailerInspectorSpec(t)
	second := jailerInspectorSpec(t)
	second.Kernel, second.Initramfs, second.Base = first.Kernel, first.Initramfs, first.Base
	for _, spec := range []InspectorSpec{first, second} {
		child, err := m.StartInspector(t.Context(), spec)
		if child != nil {
			jailerOwn(t, child)
		}
		if err != nil {
			t.Fatalf("StartInspector on a shared base: %v", err)
		}
	}
	if n := len(m.Records()); n != 2 {
		t.Fatalf("%d records, want 2", n)
	}
}

// TestOnlyInspectorsBoundTheirLog: the file size limit is the inspector's own.
// A VM writes its overlay through the same process, so a limit there would
// break the disk.
func TestOnlyInspectorsBoundTheirLog(t *testing.T) {
	jailerNeedBinary(t)
	env := newJailerEnv(t)
	m := jailerInspectorOpen(t, env)
	defer m.Close()
	configs := jailerCaptureConfig(t, m)
	launches := []struct {
		name  string
		start func() (*Child, error)
		want  uint64
	}{
		{"vm", func() (*Child, error) { return m.Start(t.Context(), jailerSpec(t, "bx_33333333")) }, 0},
		{"maintenance", func() (*Child, error) { return m.Start(t.Context(), jailerMaintSpec(t, "bx_22222222")) }, 0},
		{"inspector", func() (*Child, error) { return m.StartInspector(t.Context(), jailerInspectorSpec(t)) }, InspectorLogBytes},
	}
	for i, l := range launches {
		child, err := l.start()
		if child != nil {
			jailerOwn(t, child)
		}
		if err != nil {
			t.Fatalf("%s: %v", l.name, err)
		}
		if got := (*configs)[i].LogBytes; got != l.want {
			t.Errorf("%s: helper log limit = %d, want %d", l.name, got, l.want)
		}
	}
}

func TestStartInspectorRefusals(t *testing.T) {
	reopen := func(t *testing.T, f *os.File, flag int) *os.File {
		t.Helper()
		if err := os.Chmod(f.Name(), 0o600); err != nil {
			t.Fatal(err)
		}
		return jailerOpen(t, f.Name(), flag)
	}
	disk := func(t *testing.T, content []byte) *os.File {
		t.Helper()
		p := filepath.Join(t.TempDir(), "base")
		if err := os.WriteFile(p, content, 0o444); err != nil {
			t.Fatal(err)
		}
		return jailerOpen(t, p, os.O_RDONLY)
	}
	tests := []struct {
		name   string
		edit   func(*testing.T, *InspectorSpec)
		reason string
	}{
		{"writable base", func(t *testing.T, s *InspectorSpec) { s.Base = reopen(t, s.Base, os.O_RDWR) }, "inspector base: must be opened read-only"},
		{"writable kernel", func(t *testing.T, s *InspectorSpec) { s.Kernel = reopen(t, s.Kernel, os.O_RDWR) }, "inspector kernel: must be opened read-only"},
		{"writable initramfs", func(t *testing.T, s *InspectorSpec) { s.Initramfs = reopen(t, s.Initramfs, os.O_RDWR) }, "inspector initramfs: must be opened read-only"},
		{"no base", func(_ *testing.T, s *InspectorSpec) { s.Base = nil }, "inspector base: descriptor is required"},
		{"raw base", func(t *testing.T, s *InspectorSpec) { s.Base = disk(t, []byte("not a qcow2 image")) }, "standalone qcow2"},
		{"base with a backing file", func(t *testing.T, s *InspectorSpec) { s.Base = disk(t, jailerQCOW("stored/base", 0)) }, "standalone qcow2"},
		{"dirty base", func(t *testing.T, s *InspectorSpec) { s.Base = disk(t, jailerQCOW("", qcowIncompatibleDirty)) }, "standalone qcow2"},
		{"base is the kernel", func(_ *testing.T, s *InspectorSpec) { s.Kernel = s.Base }, "aliases"},
		{"other device as vsock", func(t *testing.T, s *InspectorSpec) {
			s.Vsock = jailerOpen(t, jailerDevice(VhostNetName), os.O_RDWR)
		}, "not /dev/vhost-vsock"},
		{"no vsock", func(_ *testing.T, s *InspectorSpec) { s.Vsock = nil }, "vhost-vsock descriptor is required"},
		{"cpu with a key", func(_ *testing.T, s *InspectorSpec) { s.CPU = "host,file=/etc/passwd" }, "-cpu value"},
		{"host cid", func(_ *testing.T, s *InspectorSpec) { s.CID = 2 }, "vsock cid"},
		{"any cid", func(_ *testing.T, s *InspectorSpec) { s.CID = unix.VMADDR_CID_ANY }, "vsock cid"},
		{"no reconnect delay", func(_ *testing.T, s *InspectorSpec) { s.ReconnectSeconds = 0 }, "reconnect delay"},
		{"no lazy identity", func(_ *testing.T, s *InspectorSpec) { s.LazySocket = LazySocketID{} }, "the node's listener"},
		{"another listener", func(_ *testing.T, s *InspectorSpec) { s.LazySocket.Ino++ }, "is not the node's listener"},
		{"nil attempt", func(_ *testing.T, s *InspectorSpec) { s.Attempt = "" }, "invalid inspector attempt"},
		{"no memory limit", func(_ *testing.T, s *InspectorSpec) { s.Limits.MemoryBytes = 0 }, "memory limit"},
		{"a stale control entry", func(t *testing.T, s *InspectorSpec) {
			if err := os.WriteFile(filepath.Join(s.ControlDir.Name(), "nbd.sock"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}, "non-control entry"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := newJailerEnv(t)
			m := jailerInspectorOpen(t, env)
			defer m.Close()
			spec := jailerInspectorSpec(t)
			tt.edit(t, &spec)
			child, err := m.StartInspector(t.Context(), spec)
			if child != nil {
				jailerOwn(t, child)
			}
			if err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("StartInspector = %v, want an error naming %q", err, tt.reason)
			}
			if len(m.Records()) != 0 || len(env.chowned) != 0 {
				t.Fatalf("a refused inspector left records %+v, chowns %q", m.Records(), env.chowned)
			}
		})
	}
}

// TestInspectorArgvIsNoVMForm: the validators of VMs and maintenance sessions,
// at launch and at recovery, keep refusing the inspector's shape, also under a
// valid sandbox id.
func TestInspectorArgvIsNoVMForm(t *testing.T) {
	args := inspectorArgs(jailerArgvID, "Haswell-noTSX,enforce", 7, 30)
	for _, disks := range [][]string{{"base"}, {"base", "overlay"}} {
		for name, validate := range map[string]func() error{
			"vm":               func() error { return ValidateArgv(jailerArgvID, args, disks) },
			"maintenance":      func() error { return ValidateMaintenanceArgv(jailerArgvID, args, disks) },
			"lazy maintenance": func() error { return ValidateLazyMaintenanceArgv(jailerArgvID, args, disks) },
		} {
			if err := validate(); err == nil {
				t.Errorf("the %s validator accepted an inspector argv with disks %q", name, disks)
			}
		}
	}
	spec := jailerInspectorSpec(t).launchSpec()
	if err := spec.Validate(); err == nil || !strings.Contains(err.Error(), "invalid sandbox id") {
		t.Errorf("LaunchSpec.Validate of an inspector launch = %v", err)
	}
	spec.SandboxID, spec.Args = jailerArgvID, args
	spec.Disks = []string{inspectorBaseName}
	if err := spec.Validate(); err == nil {
		t.Error("LaunchSpec.Validate accepted an inspector launch as a VM")
	}
	spec.Maintenance = true
	if err := spec.Validate(); err == nil {
		t.Error("LaunchSpec.Validate accepted an inspector launch as a maintenance session")
	}
}

func TestInspectorRecordValidate(t *testing.T) {
	valid := jailerReviewRecord(jailerReviewID, 50000)
	valid.Kind, valid.SandboxID = KindInspector, InspectorID(valid.Attempt)
	valid.TargetDev, valid.TargetIno = 0, 0
	if err := valid.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, tt := range map[string]struct {
		edit   func(*Record)
		reason string
	}{
		"base as target":       {func(r *Record) { r.TargetDev, r.TargetIno = 13, 300 }, "names a target"},
		"target path":          {func(r *Record) { r.TargetRoot, r.TargetPath = TargetRootImages, "x/root.qcow2" }, "names a target"},
		"id not of attempt":    {func(r *Record) { r.SandboxID = InspectorID(jailerAttempt()) }, "not its attempt's"},
		"sandbox id":           {func(r *Record) { r.SandboxID = jailerReviewID }, "record id"},
		"tool id":              {func(r *Record) { r.SandboxID = ToolID(r.Attempt) }, "record id"},
		"no control directory": {func(r *Record) { r.ControlIno = 0 }, "control identity"},
		"no log":               {func(r *Record) { r.LogIno = 0 }, "control identity"},
		"inspector id as vm":   {func(r *Record) { r.Kind, r.TargetIno = KindVM, 300 }, "record id"},
	} {
		record := valid
		tt.edit(&record)
		if err := record.Validate(); err == nil || !strings.Contains(err.Error(), tt.reason) {
			t.Errorf("%s: Validate = %v, want %q", name, err, tt.reason)
		}
	}
}

// jailerInspectorRecord is a valid inspector record with pid identity.
func jailerInspectorRecord(env *jailerEnv, pid int, ticks uint64, boot string) Record {
	record := jailerReviewRecord(jailerReviewID, env.cfg.UIDs.Min)
	record.Kind, record.SandboxID = KindInspector, InspectorID(record.Attempt)
	record.TargetDev, record.TargetIno = 0, 0
	record.PID, record.StartTicks, record.BootID = pid, ticks, boot
	return record
}

func TestSettleInspectors(t *testing.T) {
	t.Run("releases an attempt proven gone and only its kind", func(t *testing.T) {
		env := jailerToolEnvOnly(t, jailerModeExec)
		inspector := jailerInspectorRecord(env, 0, 0, "")
		jailerPlantToolRecord(t, env, inspector)
		tool := jailerToolRecord(t, env, jailerToolTarget(t, os.O_RDONLY), 0, 0, "")
		tool.UID++
		jailerPlantToolRecord(t, env, tool)
		m := jailerToolOpen(t, env)
		report, err := m.SettleInspectors(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Settled, []Ref{inspector.Ref()}) || len(report.Retained) != 0 {
			t.Fatalf("report %+v", report)
		}
		if _, ok := m.Record(tool.SandboxID); !ok {
			t.Fatal("settling inspectors released a tool")
		}
		if got := env.reclaims(); len(got) != 1 || got[0] != inspector {
			t.Fatalf("reclaims %+v", got)
		}
		if env.cgroups.has(inspector.SandboxID) {
			t.Fatal("the settled inspector's cgroup survived")
		}
	})
	t.Run("retains a live process it cannot verify", func(t *testing.T) {
		env := jailerToolEnvOnly(t, jailerModeExec)
		live := exec.Command("/usr/bin/sleep", "60")
		if err := live.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = live.Process.Kill(); _ = live.Wait() })
		identity, err := readProcIdentity(live.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		boot, err := hostBootID()
		if err != nil {
			t.Fatal(err)
		}
		record := jailerInspectorRecord(env, live.Process.Pid, identity.startTicks, boot)
		jailerPlantToolRecord(t, env, record, live.Process.Pid)
		m := jailerToolOpen(t, env)
		report, err := m.SettleInspectors(t.Context())
		if err != nil {
			t.Fatalf("SettleInspectors failed instead of retaining: %v", err)
		}
		if !slices.Equal(report.Retained, []Ref{record.Ref()}) || len(report.Settled) != 0 {
			t.Fatalf("report %+v", report)
		}
		if syscall.Kill(live.Process.Pid, 0) != nil {
			t.Fatal("an unverifiable process was killed")
		}
		if len(env.reclaims()) != 0 {
			t.Fatal("an unverifiable inspector was reclaimed")
		}
	})
}

// jailerLogLimitProbeEnv selects jailerLogLimitProbe in a re-executed test
// binary; its value is the file to write.
const jailerLogLimitProbeEnv = "BBRAFT_JAILER_LOG_LIMIT_PROBE"

// jailerLogLimitProbe applies the inspector helper's log limit, then writes
// twice as much to the named file.
func jailerLogLimitProbe(name string) int {
	runtime.LockOSThread()
	// QEMU is PID 1 of its namespace, where the default action of the limit's
	// signal does not apply; ignoring it here leaves the same failed write.
	signal.Ignore(unix.SIGXFSZ)
	if err := applyLogLimit(helperConfig{LogBytes: InspectorLogBytes}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 9
	}
	var core, size unix.Rlimit
	if unix.Getrlimit(unix.RLIMIT_CORE, &core) != nil || unix.Getrlimit(unix.RLIMIT_FSIZE, &size) != nil {
		return 9
	}
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return 9
	}
	defer f.Close()
	_, err = f.Write(make([]byte, 2*InspectorLogBytes))
	fmt.Printf("core=%d/%d fsize=%d/%d efbig=%v\n", core.Cur, core.Max, size.Cur, size.Max, errors.Is(err, unix.EFBIG))
	return 0
}

// TestLogLimitStopsTheFile applies the limit in a real subprocess: the log
// never grows past InspectorLogBytes.
func TestLogLimitStopsTheFile(t *testing.T) {
	log := filepath.Join(t.TempDir(), "serial.log")
	if err := os.WriteFile(log, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = []string{jailerLogLimitProbeEnv + "=" + log, jailerRaceEnv}
	cmd.WaitDelay = 10 * time.Second
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("log limit probe: %v (%s)", err, stderr.String())
	}
	want := fmt.Sprintf("core=0/0 fsize=%d/%d efbig=true", InspectorLogBytes, InspectorLogBytes)
	if got := strings.TrimSpace(string(out)); got != want {
		t.Fatalf("limits %q, want %q", got, want)
	}
	info, err := os.Stat(log)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != InspectorLogBytes {
		t.Fatalf("the log holds %d bytes, want it stopped at %d", info.Size(), InspectorLogBytes)
	}
}

// TestNoLogLimitChangesNothing: a config without a bound (every VM) leaves
// this process's limits alone.
func TestNoLogLimitChangesNothing(t *testing.T) {
	limits := func() [2]unix.Rlimit {
		var out [2]unix.Rlimit
		if err := errors.Join(unix.Getrlimit(unix.RLIMIT_CORE, &out[0]), unix.Getrlimit(unix.RLIMIT_FSIZE, &out[1])); err != nil {
			t.Fatal(err)
		}
		return out
	}
	before := limits()
	if err := applyLogLimit(helperConfig{}); err != nil {
		t.Fatal(err)
	}
	if after := limits(); after != before {
		t.Fatalf("limits changed from %+v to %+v", before, after)
	}
}
