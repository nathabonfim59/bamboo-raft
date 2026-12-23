package node

// The freeze report (freeze_report_test.go) in the jailed acceptance
// (TestKVMJailAcceptance). The node runs in its unit, not in this process, so
// the reporter reads a VM's CID from its manifest and its console from the
// VM's directory, and tells whether the guest's vCPUs run from the CPU time
// of QEMU's vCPU threads (the QMP socket is the node's). A report also has
// the node's own lines that name the sandbox, from every run of the unit: a
// restart or a host crash starts a new run, and the journal tail
// (logNodeJournal) shows only the last one. Lead-owned root throwaway VM only.

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// jailKVMFreezeReporter is the freezeReporter of a jailed attempt: the
// helper over vsock as in the KVM tests, with the outside read as root.
type jailKVMFreezeReporter struct {
	*kvmFreezeReporter
	a *jailKVMAttempt
}

// freezeReportClient wraps client so that a snapshot of a READY VM that
// fails with a freeze, thaw or lease error explains itself. The helper is
// BBRAFT_TEST_FREEZEREPORT, which jail-acceptance.sh builds.
func (a *jailKVMAttempt) freezeReportClient(t *testing.T, client nodev1.NodeClient) *freezeReportClient {
	t.Helper()
	r := &jailKVMFreezeReporter{a: a, kvmFreezeReporter: &kvmFreezeReporter{t: t, client: client, cidOf: a.vmCID}}
	return newFreezeReportClient(client, r, t.Logf)
}

// Context is the end of the console, whether the vCPUs run and the node's
// lines that name the sandbox.
func (r *jailKVMFreezeReporter) Context(_ context.Context, id string) string {
	return freezeReportConsoleEnd(filepath.Join(r.a.rendered.DataDir, "vms", id, qemu.SerialFilename)) +
		"== qemu vCPU threads: " + r.a.vcpuProgress(id) + "\n" +
		r.a.nodeLinesOf(id, 60)
}

// vmCID reads the vsock CID of VM id from its manifest.
func (a *jailKVMAttempt) vmCID(id string) (uint32, error) {
	raw, err := jailKVMReadSmall(filepath.Join(a.rendered.DataDir, "vms", id, "vm.json"))
	if err != nil {
		return 0, err
	}
	var meta storage.VMMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return 0, fmt.Errorf("vm manifest of %s: %w", id, err)
	}
	if meta.VsockCID == 0 {
		return 0, fmt.Errorf("vm manifest of %s has no vsock CID", id)
	}
	return meta.VsockCID, nil
}

// vcpuProgress says whether the vCPUs of VM id run: the CPU time of QEMU's
// vCPU threads, sampled twice one second apart. Paused vCPUs do not move; a
// hung guest kernel or agent on running vCPUs may.
func (a *jailKVMAttempt) vcpuProgress(id string) string {
	raw, err := jailKVMReadSmall(filepath.Join(a.rendered.DataDir, "jailer", "records", id+".json"))
	if err != nil {
		return "jail record: " + err.Error()
	}
	rec, err := jailKVMDecodeJailRecord(raw, id)
	if err != nil {
		return err.Error()
	}
	n1, t1, err := jailKVMVCPUTicks(rec.PID)
	if err != nil {
		return fmt.Sprintf("pid %d: %v", rec.PID, err)
	}
	time.Sleep(time.Second)
	n2, t2, err := jailKVMVCPUTicks(rec.PID)
	if err != nil {
		return fmt.Sprintf("pid %d: %v", rec.PID, err)
	}
	if n1 == 0 || n2 == 0 {
		return fmt.Sprintf("pid %d has no vCPU thread", rec.PID)
	}
	return fmt.Sprintf("pid %d, %d vCPU threads, utime+stime %d then %d clock ticks one second later", rec.PID, n2, t1, t2)
}

// jailKVMVCPUTicks sums utime and stime (guest time is in utime) of the
// threads of pid named "CPU <n>/KVM".
func jailKVMVCPUTicks(pid int) (threads int, ticks uint64, err error) {
	task := fmt.Sprintf("/proc/%d/task", pid)
	entries, err := os.ReadDir(task)
	if err != nil {
		return 0, 0, err
	}
	for _, e := range entries {
		comm, err := os.ReadFile(filepath.Join(task, e.Name(), "comm"))
		if err != nil || !strings.HasPrefix(string(comm), "CPU ") {
			continue
		}
		stat, err := os.ReadFile(filepath.Join(task, e.Name(), "stat"))
		if err != nil {
			continue
		}
		// The fields after "(comm)": state is the first, utime the 12th and
		// stime the 13th (fields 14 and 15 of proc_pid_stat(5)).
		s := string(stat)
		f := strings.Fields(s[strings.LastIndexByte(s, ')')+1:])
		if len(f) < 13 {
			continue
		}
		u, uerr := strconv.ParseUint(f[11], 10, 64)
		k, kerr := strconv.ParseUint(f[12], 10, 64)
		if uerr != nil || kerr != nil {
			continue
		}
		threads++
		ticks += u + k
	}
	return threads, ticks, nil
}

// nodeLinesOf is the last limit lines of the unit's journal, over every run of
// it, that name sandbox id.
func (a *jailKVMAttempt) nodeLinesOf(id string, limit int) string {
	return a.nodeLines(fmt.Sprintf("node lines naming %s", id), limit, func(line string) bool {
		return strings.Contains(line, id)
	})
}

// nodeProblemLines is the last limit WARN and ERROR lines of the unit's
// journal, over every run of it.
func (a *jailKVMAttempt) nodeProblemLines(limit int) string {
	return a.nodeLines("node WARN and ERROR lines", limit, func(line string) bool {
		return strings.Contains(line, "level=WARN") || strings.Contains(line, "level=ERROR")
	})
}

// nodeLines is the last limit lines of the unit's journal, over every run of
// it, that keep accepts, under a heading; the object store secret redacted.
func (a *jailKVMAttempt) nodeLines(what string, limit int, keep func(string) bool) string {
	out, err := jailKVMOutput(30*time.Second, "journalctl", "--no-pager", "-o", "cat", "-u", a.rendered.Service+".service")
	if err != nil {
		return fmt.Sprintf("== %s: journal: %v\n", what, err)
	}
	var lines []string
	for line := range strings.Lines(out) {
		if keep(line) {
			lines = append(lines, line)
		}
	}
	a.mu.Lock()
	secret := a.s3secret
	a.mu.Unlock()
	kept := lines[max(0, len(lines)-limit):]
	text := fmt.Sprintf("== %s, every run of %s (%d of %d)\n%s", what, a.rendered.Service, len(kept), len(lines), strings.Join(kept, ""))
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	return jailKVMRedact(text, secret)
}
