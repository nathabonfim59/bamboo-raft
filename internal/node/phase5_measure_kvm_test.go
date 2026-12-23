package node

// Measurements of memory snapshots on real VMs (Phase 5, milestone 4,
// package D4): what a suspend, a resume, a stop and a disk boot cost at
// 0.5, 2 and 4 GiB of used RAM, and what an idle warm-pool VM holds.
//
// Both tests skip without BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR, like
// the other in-process KVM tests (requireKVM), and run as the node's
// unprivileged user. TestKVMMemoryTimes needs a guest image with the Phase 5
// agent (PrepareSuspend, Resumed) and passwordless sudo in the guest (the
// image has it), a host with 8 GiB of RAM for the 4 GiB case, and room for a
// 4 GiB snapshot file under the temporary directory:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	go test ./internal/node -run '^TestKVMMemoryTimes$' -v -timeout 60m
//
// TestKVMPoolIdleRAM costs real time and also needs BBRAFT_TEST_POOL_IDLE,
// a Go duration (1h is the design's number, 20m the round's default):
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	BBRAFT_TEST_POOL_IDLE=1h go test ./internal/node -run '^TestKVMPoolIdleRAM$' -v -timeout 90m
//
// The numbers go to the log, one machine-readable line per size
// ("KVM-MEMORY-TIMES ...") and one per sample of the idle test
// ("KVM-POOL-IDLE ..."); docs/node.md, "Memory snapshot times", holds the
// table made from them.

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// timesRuns is how many times each size is measured.
	timesRuns = 5
	// timesHeadroomMiB is what a VM holds beyond the used RAM it is given:
	// the guest's own use and its page cache.
	timesHeadroomMiB = 2048
	// timesPoolIdleEnv switches TestKVMPoolIdleRAM on.
	timesPoolIdleEnv = "BBRAFT_TEST_POOL_IDLE"
)

// timesSizesMiB are the used RAM sizes measured.
var timesSizesMiB = []int{512, 2048, 4096}

// timesStats is the median and the spread of a series, in the series' unit.
type timesStats struct{ Median, Min, Max int64 }

// timesStatsOf is the median (the mean of the middle two for an even count,
// rounded down), the minimum and the maximum of vals; zeros for no values.
func timesStatsOf(vals []int64) timesStats {
	if len(vals) == 0 {
		return timesStats{}
	}
	s := slices.Sorted(slices.Values(vals))
	n := len(s)
	med := s[n/2]
	if n%2 == 0 {
		med = (s[n/2-1] + s[n/2]) / 2
	}
	return timesStats{Median: med, Min: s[0], Max: s[n-1]}
}

// timesField is "name_median=M name_min=L name_max=H".
func timesField(name string, vals []int64) string {
	st := timesStatsOf(vals)
	return fmt.Sprintf("%s_median=%d %s_min=%d %s_max=%d", name, st.Median, name, st.Min, name, st.Max)
}

// timesFillScript fills a tmpfs file with used MiB of random bytes in the
// guest and prints what the guest then holds, one name=value a line: the
// hashes of the first and the last MiB of the file, its size, and the
// guest's used RAM in MiB. The mount is made again when the guest booted
// from disk since the last fill.
func timesFillScript(used int) string {
	return fmt.Sprintf(`set -eu
sudo -n mkdir -p /mnt/ram
mountpoint -q /mnt/ram || sudo -n mount -t tmpfs -o size=%dm tmpfs /mnt/ram
sudo -n chown "$(id -u)" /mnt/ram
dd if=/dev/urandom of=/mnt/ram/fill bs=1M count=%d iflag=fullblock status=none
`, used+64, used) + timesCheckScript
}

// timesCheckScript prints what a resume must keep.
const timesCheckScript = `echo "head=$(head -c 1048576 /mnt/ram/fill | sha256sum | cut -d' ' -f1)"
echo "tail=$(tail -c 1048576 /mnt/ram/fill | sha256sum | cut -d' ' -f1)"
echo "size=$(stat -c %s /mnt/ram/fill)"
echo "used_mib=$(free -m | awk '/^Mem:/ {print $3}')"`

// timesRun is one pass over a size: the time of each step.
type timesRun struct {
	suspend, resume, stop, disk time.Duration
	fileBytes                   uint64
	usedMiB                     int64
}

// TestKVMMemoryTimes measures, for used RAM of 0.5, 2 and 4 GiB in the guest
// (a tmpfs file of random bytes), five times each on one VM per size: the
// SuspendVM time, the size of the snapshot file, the StartVM time with the
// memory until READY (the resume), and then, on the same VM, the StopVM time
// and the StartVM time without memory until READY (the disk boot). The RAM
// survives the resume (the file's first and last MiB hash the same); the disk
// boot loses it, so the file is written again before the next pass. One
// "KVM-MEMORY-TIMES" line per size holds the medians and spreads, times in
// milliseconds and the file in MiB.
func TestKVMMemoryTimes(t *testing.T) {
	imageDir := requireKVM(t)
	_, client := resumekvmManager(t, imageDir, nil)
	for _, used := range timesSizesMiB {
		t.Run(fmt.Sprintf("%dMiB", used), func(t *testing.T) {
			vmMiB := used + timesHeadroomMiB
			id := ids.Sandbox()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
			_, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
				SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: uint64(vmMiB), DiskGib: 10},
			})
			cancel()
			if err != nil {
				t.Fatalf("CreateVM (%d MiB): %v", vmMiB, err)
			}
			t.Cleanup(func() {
				dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer dcancel()
				if _, err := client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
					t.Errorf("DeleteVM(%s): %v", id, err)
				}
			})
			var runs []timesRun
			for i := range timesRuns {
				r := timesPass(t, client, id, used)
				t.Logf("run %d: suspend %v, file %d MiB, resume %v, stop %v, disk boot %v, guest used %d MiB",
					i+1, r.suspend.Round(time.Millisecond), r.fileBytes>>20, r.resume.Round(time.Millisecond),
					r.stop.Round(time.Millisecond), r.disk.Round(time.Millisecond), r.usedMiB)
				runs = append(runs, r)
			}
			series := func(f func(timesRun) int64) []int64 {
				out := make([]int64, 0, len(runs))
				for _, r := range runs {
					out = append(out, f(r))
				}
				return out
			}
			t.Logf("KVM-MEMORY-TIMES used_mib=%d vm_mib=%d runs=%d %s %s %s %s %s %s", used, vmMiB, len(runs),
				timesField("guest_used_mib", series(func(r timesRun) int64 { return r.usedMiB })),
				timesField("suspend_ms", series(func(r timesRun) int64 { return r.suspend.Milliseconds() })),
				timesField("file_mib", series(func(r timesRun) int64 { return int64(r.fileBytes >> 20) })),
				timesField("resume_ms", series(func(r timesRun) int64 { return r.resume.Milliseconds() })),
				timesField("stop_ms", series(func(r timesRun) int64 { return r.stop.Milliseconds() })),
				timesField("disk_boot_ms", series(func(r timesRun) int64 { return r.disk.Milliseconds() })))
		})
	}
}

// timesPass fills the guest's RAM to used MiB, then times a suspend, a
// resume (checking the RAM came back), a stop and a disk boot of id.
func timesPass(t *testing.T, client nodev1.NodeClient, id string, used int) timesRun {
	t.Helper()
	var r timesRun
	before := resumekvmExec(t, client, id, timesFillScript(used))
	if got, _ := strconv.ParseInt(resumekvmField(t, before, "size"), 10, 64); got != int64(used)<<20 {
		t.Fatalf("the fill wrote %d bytes, want %d MiB", got, used)
	}
	r.usedMiB, _ = strconv.ParseInt(resumekvmField(t, before, "used_mib"), 10, 64)
	if r.usedMiB < int64(used) {
		t.Fatalf("the guest uses %d MiB with a %d MiB file in RAM", r.usedMiB, used)
	}

	mk := resumekvmKey(t, client, id)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	t0 := time.Now()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	r.suspend = time.Since(t0)
	if err != nil {
		t.Fatalf("SuspendVM: %v", err)
	}
	if vm.GetMemory() == nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("SuspendVM: %s, no memory kept: refused %q", vm.State, vm.GetMemoryRefused())
	}
	r.fileBytes = vm.Memory.SizeBytes

	t0 = time.Now()
	vm, err = client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
	r.resume = time.Since(t0)
	if err != nil {
		t.Fatalf("StartVM with memory: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		t.Fatalf("StartVM with memory: %s from %s (refused %q), want READY from memory", vm.State, vm.RestoredFrom, vm.MemoryRefused)
	}
	after := resumekvmExec(t, client, id, timesCheckScript)
	for _, name := range []string{"head", "tail", "size"} {
		if a, b := resumekvmField(t, after, name), resumekvmField(t, before, name); a != b {
			t.Fatalf("after the resume %s=%s, before %s: the RAM did not come back", name, a, b)
		}
	}

	t0 = time.Now()
	if _, err := client.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	r.stop = time.Since(t0)

	t0 = time.Now()
	vm, err = client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id})
	r.disk = time.Since(t0)
	if err != nil {
		t.Fatalf("StartVM without memory: %v", err)
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_DISK {
		t.Fatalf("StartVM without memory: %s from %s, want READY from disk", vm.State, vm.RestoredFrom)
	}
	return r
}

// timesRSSKiB is the resident set of pid in KiB, from /proc/<pid>/status.
func timesRSSKiB(pid int) (int64, error) {
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "status"))
	if err != nil {
		return 0, err
	}
	return timesStatusKiB(string(raw), "VmRSS")
}

// timesStatusKiB finds the "<key>: N kB" line of a /proc status file.
func timesStatusKiB(status, key string) (int64, error) {
	for line := range strings.SplitSeq(status, "\n") {
		rest, ok := strings.CutPrefix(line, key+":")
		if !ok {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, fmt.Errorf("%s line %q: want \"N kB\"", key, line)
		}
		return strconv.ParseInt(fields[0], 10, 64)
	}
	return 0, fmt.Errorf("no %s line", key)
}

// TestKVMPoolIdleRAM measures the memory an idle warm-pool VM (2 vCPUs,
// 2 GiB) holds on the host: the resident set of its QEMU process one minute
// after the create and then every five minutes for BBRAFT_TEST_POOL_IDLE
// (a Go duration; the test skips without it), one "KVM-POOL-IDLE" line per
// sample, with the guest's own view in the last. The run fails when the
// VM stops being READY or its QEMU goes away.
func TestKVMPoolIdleRAM(t *testing.T) {
	raw := os.Getenv(timesPoolIdleEnv)
	if raw == "" {
		t.Skipf("set %s=<duration, e.g. 1h> (costs that much time)", timesPoolIdleEnv)
	}
	idle, err := time.ParseDuration(raw)
	if err != nil || idle < time.Minute {
		t.Fatalf("%s=%q: want a Go duration of at least 1m: %v", timesPoolIdleEnv, raw, err)
	}
	imageDir := requireKVM(t)
	m := newKVMManager(t, imageDir)
	client := startNodeClient(t, &harness{mg: m})

	id := ids.Sandbox()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	vm, err := client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId: id, Pool: true, MachineId: "0123456789abcdef0123456789abcdef",
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	})
	cancel()
	if err != nil {
		t.Fatalf("CreateVM(pool): %v", err)
	}
	t.Cleanup(func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer dcancel()
		if _, err := client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM(%s): %v", id, err)
		}
	})
	if vm.GetState() != nodev1.VMState_VM_STATE_READY || !vm.GetPool() {
		t.Fatalf("pool VM: state %s, pool %v; want READY, true", vm.GetState(), vm.GetPool())
	}
	pid := timesQEMUPID(t, m.store.DataDir(), id)

	created := time.Now()
	for _, at := range timesSchedule(idle) {
		select {
		case <-t.Context().Done():
			t.Fatalf("stopped after %v: %v", time.Since(created).Round(time.Second), t.Context().Err())
		case <-time.After(max(0, at-time.Since(created))):
		}
		rss, err := timesRSSKiB(pid)
		if err != nil {
			t.Fatalf("QEMU (pid %d) after %v: %v", pid, time.Since(created).Round(time.Second), err)
		}
		line := fmt.Sprintf("KVM-POOL-IDLE after_s=%d rss_mib=%d vm_mib=2048", int(time.Since(created).Seconds()), rss>>10)
		if at == idle {
			line += " guest_used_mib=" + strings.TrimSpace(resumekvmExec(t, client, id, `free -m | awk '/^Mem:/ {print $3}'`))
		}
		t.Log(line)
	}
}

// timesSchedule is when TestKVMPoolIdleRAM samples: after one minute, then
// at every multiple of five minutes below idle, and at idle.
func timesSchedule(idle time.Duration) []time.Duration {
	at := []time.Duration{time.Minute}
	for d := 5 * time.Minute; d < idle; d += 5 * time.Minute {
		at = append(at, d)
	}
	if idle > time.Minute {
		at = append(at, idle)
	} else {
		at[0] = idle
	}
	return at
}

// timesQEMUPID is the pid of id's QEMU process, from its vm.json.
func timesQEMUPID(t *testing.T, dataDir, id string) int {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dataDir, "vms", id, "vm.json"))
	if err != nil {
		t.Fatal(err)
	}
	var meta storage.VMMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("vm.json: %v", err)
	}
	if meta.QEMU == nil || meta.QEMU.PID == 0 {
		t.Fatalf("vm.json has no QEMU pid: %+v", meta)
	}
	return meta.QEMU.PID
}

// TestTimesHelpers covers the measurement tests' arithmetic and parsing; it
// needs no VM.
func TestTimesHelpers(t *testing.T) {
	t.Run("Stats", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			in   []int64
			want timesStats
		}{
			{"none", nil, timesStats{}},
			{"one", []int64{7}, timesStats{7, 7, 7}},
			{"odd", []int64{9, 1, 5, 3, 7}, timesStats{5, 1, 9}},
			{"even", []int64{4, 1, 3, 2}, timesStats{2, 1, 4}},
		} {
			if got := timesStatsOf(tc.in); got != tc.want {
				t.Errorf("%s: timesStatsOf(%v) = %+v, want %+v", tc.name, tc.in, got, tc.want)
			}
		}
		if got, want := timesField("x_ms", []int64{3, 1, 2}), "x_ms_median=2 x_ms_min=1 x_ms_max=3"; got != want {
			t.Errorf("timesField = %q, want %q", got, want)
		}
	})
	t.Run("Schedule", func(t *testing.T) {
		m := time.Minute
		for _, tc := range []struct {
			idle time.Duration
			want []time.Duration
		}{
			{m, []time.Duration{m}},
			{12 * m, []time.Duration{m, 5 * m, 10 * m, 12 * m}},
			{10 * m, []time.Duration{m, 5 * m, 10 * m}},
		} {
			if got := timesSchedule(tc.idle); !slices.Equal(got, tc.want) {
				t.Errorf("timesSchedule(%v) = %v, want %v", tc.idle, got, tc.want)
			}
		}
	})
	t.Run("Status", func(t *testing.T) {
		const status = "Name:\tqemu\nVmRSS:\t  123456 kB\nVmSwap:\t0 kB\n"
		if got, err := timesStatusKiB(status, "VmRSS"); err != nil || got != 123456 {
			t.Errorf("VmRSS = %d, %v; want 123456", got, err)
		}
		if _, err := timesStatusKiB(status, "VmHWM"); err == nil {
			t.Error("a missing key was accepted")
		}
		if _, err := timesStatusKiB("VmRSS: 5 MB\n", "VmRSS"); err == nil {
			t.Error("a wrong unit was accepted")
		}
	})
}
