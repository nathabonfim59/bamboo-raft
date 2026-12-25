package node

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdlayher/vsock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The in-guest half of the freeze report is testdata/freezereport. The KVM
// harness wraps its NodeClient with kvmFreezeReportClient, so that every
// snapshot of a READY VM is watched; see freeze_report_test.go for when it
// speaks. These tests need KVM like the others: BBRAFT_TEST_KVM=1 and
// BBRAFT_TEST_IMAGE_DIR. BBRAFT_TEST_FREEZEREPORT may name a prebuilt helper
// (phase4-kvm-round.sh builds one); without it the tests run go build.

// freezeReportPort is the helper's own vsock port, next to GuestPort.
const freezeReportPort = 10791

// freezeReportBuild compiles the helper, a static binary, to out.
func freezeReportBuild(out string) error {
	cmd := exec.Command("go", "build", "-o", out, "github.com/nathabonfim59/bamboo-raft/internal/node/testdata/freezereport")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if b, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build freezereport: %w\n%s", err, b)
	}
	return nil
}

// kvmFreezeReporter is the real [freezeReporter]: the helper over vsock.
type kvmFreezeReporter struct {
	t      *testing.T
	m      *Manager
	client nodev1.NodeClient
	// cidOf, when set, finds a VM's CID instead of m: the jailed acceptance
	// has no Manager in its process (jail_kvm_freeze_test.go).
	cidOf func(id string) (uint32, error)
	// trace, when set, is what the node says of its snapshots.
	trace *kvmSnapshotTrace

	binOnce sync.Once
	bin     string
	binErr  error
}

// binary is the helper's path: BBRAFT_TEST_FREEZEREPORT, or a build in the
// owning test's temporary directory, which goes with the test.
func (r *kvmFreezeReporter) binary() (string, error) {
	r.binOnce.Do(func() {
		if r.bin = os.Getenv("BBRAFT_TEST_FREEZEREPORT"); r.bin != "" {
			return
		}
		r.bin = filepath.Join(r.t.TempDir(), "freezereport")
		r.binErr = freezeReportBuild(r.bin)
	})
	return r.bin, r.binErr
}

// kvmFreezeReportClient wraps the harness's NodeClient: snapshots of a READY
// VM are watched by the in-guest helper, installed once per boot.
func kvmFreezeReportClient(t *testing.T, m *Manager, client nodev1.NodeClient) *freezeReportClient {
	t.Helper()
	return newFreezeReportClient(client, &kvmFreezeReporter{t: t, m: m, client: client}, t.Logf)
}

// cid returns the vsock CID of VM id.
func (r *kvmFreezeReporter) cid(id string) (uint32, error) {
	if r.cidOf != nil {
		return r.cidOf(id)
	}
	v, err := r.m.lookup(id)
	if err != nil {
		return 0, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.meta.VsockCID, nil
}

// Ask sends one command to the helper and returns its whole answer.
func (r *kvmFreezeReporter) Ask(ctx context.Context, id, command string) (string, error) {
	cid, err := r.cid(id)
	if err != nil {
		return "", err
	}
	c, err := vsock.DialContext(ctx, cid, freezeReportPort, nil)
	if err != nil {
		return "", err
	}
	defer c.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(dl)
	}
	if _, err := io.WriteString(c, command+"\n"); err != nil {
		return "", err
	}
	b, err := io.ReadAll(io.LimitReader(c, 1<<20))
	return string(b), err
}

// Ensure starts the helper in the guest when it does not answer: copied to
// freezeReportGuestDir and run as a transient unit with memory locked. It
// happens before the snapshot, while the disk still works. It is bounded, for a
// guest that is silent already.
func (r *kvmFreezeReporter) Ensure(ctx context.Context, id string) error {
	ctx, done := context.WithTimeout(ctx, 2*time.Minute)
	defer done()
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	out, err := r.Ask(pctx, id, "ping")
	cancel()
	if err == nil && strings.HasPrefix(out, "ok ") {
		return nil
	}
	bin, err := r.binary()
	if err != nil {
		return err
	}
	data, err := os.ReadFile(bin)
	if err != nil {
		return err
	}
	if _, err := nodetest.PutFile(ctx, r.client, id, "freezereport.bin", 0o755, data, 256<<10); err != nil {
		return fmt.Errorf("put helper: %w", err)
	}
	res, err := nodetest.Exec(ctx, r.client, &nodev1.ExecRequest{SandboxId: id, Command: freezeReportStartScript(), TimeoutSeconds: 30})
	if err != nil {
		return fmt.Errorf("start helper: %w", err)
	}
	if res.Exit.GetExitCode() != 0 {
		return fmt.Errorf("start helper: exit %d: %s%s", res.Exit.GetExitCode(), strings.TrimSpace(res.Stderr), r.startDiagnosis(ctx, id))
	}
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		out, err := r.Ask(pctx, id, "ping")
		cancel()
		if err == nil && strings.HasPrefix(out, "ok ") {
			return nil
		}
	}
	return fmt.Errorf("the helper does not answer on vsock port %d%s", freezeReportPort, r.startDiagnosis(ctx, id))
}

// startDiagnosis is what a failed start needs to be understood: the mount
// options of the directory the helper runs from (noexec refuses the start)
// and the state of its unit.
func (r *kvmFreezeReporter) startDiagnosis(ctx context.Context, id string) string {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
	defer cancel()
	res, err := nodetest.Exec(ctx, r.client, &nodev1.ExecRequest{SandboxId: id, TimeoutSeconds: 15,
		Command: "echo \"mount options of " + freezeReportGuestDir + ": $(findmnt -no OPTIONS -T /dev/shm)\"; " +
			"sudo -n systemctl status --no-pager -n 5 bbraft-freezereport 2>&1 | head -n 15"})
	if err != nil {
		return fmt.Sprintf(" (diagnosis failed: %v)", err)
	}
	return "\n" + strings.TrimSpace(res.Stdout)
}

// freezeReportGuestDir is where the helper runs from in the guest: a root-owned
// 0700 directory on /dev/shm, a tmpfs, so it works with a frozen root. The
// guest refuses to start it from /run ("Permission denied").
const freezeReportGuestDir = "/dev/shm/freezereport"

// freezeReportStartScript is the guest command that installs and starts the
// helper. The binary arrives in the working directory (PutFile) and is moved
// by root into freezeReportGuestDir; its unit has memory locking unlimited. The
// guest's kernel then takes every SysRq from the keyboard, for SysRq below.
func freezeReportStartScript() string {
	return `src="$PWD/freezereport.bin"; sudo -n sh -c 'umask 077 && { echo 1 > /proc/sys/kernel/sysrq || :; } && mkdir -p ` + freezeReportGuestDir + ` && ` +
		`install -m 0700 "$1" ` + freezeReportGuestDir + `/freezereport && ` +
		`systemd-run --quiet --unit=bbraft-freezereport -p LimitMEMLOCK=infinity ` +
		fmt.Sprintf(`%s/freezereport -port %d' sh "$src"; rc=$?; rm -f "$src"; exit $rc`, freezeReportGuestDir, freezeReportPort)
}

// Context is the end of the guest's console, QEMU's run state and the node's
// WARN lines, which name the step the snapshot failed at. A guest whose vCPUs
// never ran again shows "paused" or "prelaunch", a hung kernel or agent shows
// "running".
func (r *kvmFreezeReporter) Context(ctx context.Context, id string) string {
	return freezeReportConsoleEnd(filepath.Join(r.m.store.VMDir(id), qemu.SerialFilename)) +
		"== qemu run state: " + r.qemuStatus(ctx, id) + "\n" +
		"== node warnings\n" + silenceFilter(r.trace.Warns())
}

// process returns the QEMU of VM id and the QMP connection the node uses.
func (r *kvmFreezeReporter) process(id string) (VMProcess, *qmp.Client, error) {
	if r.m == nil {
		return nil, nil, errors.New("the node is not in this process")
	}
	v, err := r.m.lookup(id)
	if err != nil {
		return nil, nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.process == nil {
		return nil, nil, fmt.Errorf("sandbox %s has no QEMU", id)
	}
	q := cmp.Or(v.snapshotClient, qmpOf(v.process))
	if q == nil {
		return nil, nil, fmt.Errorf("sandbox %s has no QMP connection", id)
	}
	return v.process, q, nil
}

// Silent says whether the guest of VM id leaves pings unanswered while its
// QEMU runs. It needs the node in this process: the jailed acceptance, which
// cannot tell a paused VM from a silent one, never reports a silence.
func (r *kvmFreezeReporter) Silent(ctx context.Context, id string) bool {
	_, q, err := r.process(id)
	if err != nil {
		return false
	}
	return silentGuest(ctx, silenceTries, func(ctx context.Context) bool {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var st struct {
			Running bool `json:"running"`
		}
		// A QEMU that does not answer either is no paused VM.
		return q.Execute(ctx, "query-status", nil, &st) == nil && !st.Running
	}, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, err := r.Ask(ctx, id, "ping")
		return err
	})
}

// Host is the record of VM id, taken without its guest: whether FIFREEZE had
// returned, QEMU's view of the vCPUs and of vhost-vsock, QEMU's threads and
// their kernel stacks, its stderr, the host's load, pressure, memory and kernel
// log, and the end of the console.
func (r *kvmFreezeReporter) Host(ctx context.Context, id string, began time.Time) string {
	proc, q, err := r.process(id)
	if err != nil {
		return fmt.Sprintf("no record: %v\n", err)
	}
	var b strings.Builder
	part := func(name, text string) {
		fmt.Fprintf(&b, "== %s\n%s", name, text)
		if !strings.HasSuffix(text, "\n") {
			b.WriteByte('\n')
		}
	}
	part("the first Freeze", r.trace.Freeze(began))
	mem := fmt.Sprintf("/proc/%d/mem", proc.PID())
	text, vcpus := silenceQMP(ctx, q, func(ctx context.Context, addr uint64) (uint16, error) {
		return silencePeekMem(ctx, true, mem, addr)
	})
	part("QMP", text)
	part("QEMU's threads (CPU time in clock ticks, and what one second added)",
		silenceThreads("/proc", proc.PID(), vcpus, func() { time.Sleep(time.Second) }))
	part("kernel stacks of QEMU's threads", silenceStacks(ctx, proc.PID()))
	if text, err = silenceQEMUStderr(proc); err != nil {
		text = err.Error()
	}
	part("QEMU's stderr", text)
	part("host", silenceHost("/proc"))
	part("host kernel log", silenceKernelLog(ctx))
	if text, err = freezeReportTail(filepath.Join(r.m.store.VMDir(id), qemu.SerialFilename), silenceConsoleMax); err != nil {
		text += err.Error()
	}
	part("end of the console ("+qemu.SerialFilename+")", text)
	return silenceFilter(b.String())
}

// SysRq presses Alt+SysRq and 8 (log everything), l (every CPU's stack) and w
// (the blocked tasks) on the guest's PS/2 keyboard. The answers go to the
// console. The log level stays: lowering it could cut answers that are still
// being written.
func (r *kvmFreezeReporter) SysRq(ctx context.Context, id string) error {
	return r.pressSysRq(ctx, id, "8", "l", "w")
}

// Tasks presses Alt+SysRq and t (every task with its stack, then the busy
// workqueues) and returns the answer from the console. It waits until the
// console was quiet for a second after the last part began, at most
// silenceTasksWait. The first line says how much came and how long it took.
func (r *kvmFreezeReporter) Tasks(ctx context.Context, id string) (string, error) {
	began := time.Now()
	if err := r.pressSysRq(ctx, id, "8", "t"); err != nil {
		return "", err
	}
	wait := silenceTasksWait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(deadline))
	}
	size, grew := 0, began
	console, err := freezeReportWaitConsole(filepath.Join(r.m.store.VMDir(id), qemu.SerialFilename), silenceTasksMax, wait, func(s string) bool {
		if len(s) != size {
			size, grew = len(s), time.Now()
		}
		_, done := silenceTasksCut(s)
		return done && time.Since(grew) >= time.Second
	})
	text, done := silenceTasksCut(console)
	if err == nil && !done {
		err = fmt.Errorf("its end did not come within %v", wait.Round(time.Second))
	}
	return silenceFilter(fmt.Sprintf("SysRq t: %d lines, %d bytes, %.1fs from the keys to the last of them\n%s\n",
		strings.Count(text, "\n"), len(text), grew.Sub(began).Seconds(), strings.TrimSuffix(text, "\n"))), err
}

// Uptime is how long the QEMU of VM id has run.
func (r *kvmFreezeReporter) Uptime(id string) (time.Duration, error) {
	proc, _, err := r.process(id)
	if err != nil {
		return 0, err
	}
	return silenceUptime("/proc", proc.PID())
}

// pressSysRq presses Alt+SysRq with each key in turn. QEMU sends the SysRq key
// for "print" while Alt is down.
func (r *kvmFreezeReporter) pressSysRq(ctx context.Context, id string, sysrqs ...string) error {
	_, q, err := r.process(id)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, key := range sysrqs {
		var keys []map[string]string
		for _, code := range []string{"alt", "print", key} {
			keys = append(keys, map[string]string{"type": "qcode", "data": code})
		}
		if err := q.Execute(ctx, "send-key", map[string]any{"keys": keys}, nil); err != nil {
			return fmt.Errorf("send-key %s: %w", key, err)
		}
		// The keys go up 100 ms later; the next ones must not mix with them.
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// freezeReportConsoleEnd is the console part of a report: the last
// freezeReportConsoleMax bytes of the console file at serial, from a line
// start. A part may still be on its way into the file: it waits up to 3 s for
// its end, so that the report holds the end of the console, not the middle.
func freezeReportConsoleEnd(serial string) string {
	tail, err := freezeReportWaitConsole(serial, 256<<10, 3*time.Second, func(s string) bool { return !freezeReportConsoleOpen(s) })
	if len(tail) > freezeReportConsoleMax {
		tail = tail[len(tail)-freezeReportConsoleMax:]
		if _, rest, ok := strings.Cut(tail, "\n"); ok {
			tail = rest
		}
	}
	text := fmt.Sprintf("== end of the console (%s, error: %v)\n%s", filepath.Base(serial), err, tail)
	if !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	return text
}

func (r *kvmFreezeReporter) qemuStatus(ctx context.Context, id string) string {
	v, err := r.m.lookup(id)
	if err != nil {
		return err.Error()
	}
	v.mu.Lock()
	proc := v.process
	v.mu.Unlock()
	q := qmpOf(proc)
	if q == nil {
		return "no QMP connection"
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var st struct {
		Status  string `json:"status"`
		Running bool   `json:"running"`
	}
	if err := q.Execute(ctx, "query-status", nil, &st); err != nil {
		return "query-status: " + err.Error()
	}
	return fmt.Sprintf("%s (running=%v)", st.Status, st.Running)
}

// kvmFreezeReportVM creates a small VM of its own and returns what the tests
// below share.
func kvmFreezeReportVM(t *testing.T, id string) (*Manager, nodev1.NodeClient, *freezeReportClient, *kvmFreezeReporter) {
	t.Helper()
	m := newKVMManager(t, requireKVM(t))
	client := startNodeClient(t, &harness{mg: m})
	if _, err := m.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
	})
	wrapped := kvmFreezeReportClient(t, m, client)
	return m, client, wrapped, wrapped.rep.(*kvmFreezeReporter)
}

// TestKVMFreezeReport provokes the hang on purpose in a VM of its own: a real
// Freeze through the guest agent, then the agent is stopped, so it cannot
// answer Thaw, and one writer blocks on the frozen root. The report must have
// the agent's goroutines, the blocked tasks and the agent's kernel stacks, the
// end of the console and QEMU's run state, and it must end in bounded time. A
// snapshot that works leaves no report.
func TestKVMFreezeReport(t *testing.T) {
	id := ids.Sandbox()
	m, _, wrapped, rep := kvmFreezeReportVM(t, id)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	serial := filepath.Join(m.store.VMDir(id), qemu.SerialFilename)

	t.Run("WorkingSnapshotGivesNoReport", func(t *testing.T) {
		if _, err := wrapped.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: id, SnapshotId: "frs-ok"}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = m.DeleteSnapshot(context.Background(), &nodev1.DeleteSnapshotRequest{SnapshotId: "frs-ok"})
		})
		if r := wrapped.Reports(); len(r) != 0 {
			t.Fatalf("a snapshot that works logged a report: %q", r)
		}
		console, err := os.ReadFile(serial)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(console), "FR-BEGIN") {
			t.Fatal("the helper wrote to the console without being asked")
		}
		if out, err := rep.Ask(ctx, id, "ping"); err != nil || !strings.HasPrefix(out, "ok ") {
			t.Fatalf("the helper is not running after the snapshot: %q, %v", out, err)
		}
	})

	t.Run("HungThawExplainsItself", func(t *testing.T) {
		if err := rep.Ensure(ctx, id); err != nil {
			t.Fatal(err)
		}
		cid, err := rep.cid(id)
		if err != nil {
			t.Fatal(err)
		}
		conn, err := vsockDialer{}.Dial(ctx, cid)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		gc := guestv1.NewGuestClient(conn)

		// The guest is thawed again whatever happens below. Its own agent
		// would after the lease, the helper does it at once.
		t.Cleanup(func() {
			rctx, rcancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer rcancel()
			out, err := rep.Ask(rctx, id, "release")
			t.Logf("release: %q, %v", strings.TrimSpace(out), err)
		})

		fctx, fcancel := context.WithTimeout(ctx, 30*time.Second)
		defer fcancel()
		if _, err := gc.Freeze(fctx, &guestv1.FreezeRequest{LeaseMs: 120_000}); err != nil {
			t.Fatalf("real Freeze: %v", err)
		}
		out, err := rep.Ask(ctx, id, "provoke")
		if err != nil || !strings.HasPrefix(out, "ok stopped") {
			t.Fatalf("provoke: %q, %v", out, err)
		}
		tctx, tcancel := context.WithTimeout(ctx, 5*time.Second)
		defer tcancel()
		start := time.Now()
		_, thawErr := gc.Thaw(tctx, &guestv1.ThawRequest{})
		if status.Code(thawErr) != codes.DeadlineExceeded {
			t.Fatalf("Thaw of a stopped agent = %v, want DeadlineExceeded", thawErr)
		}
		t.Logf("Thaw gave up after %v", time.Since(start).Round(time.Millisecond))

		// The record of a silent guest, on this one: its agent is stopped and
		// its root frozen, but its kernel and the helper answer. The virtio
		// queries, root for the stacks and the SysRq keys depend on the machine
		// and the guest's kernel: one that does not work is logged and does not
		// fail, because a record without it is still worth having.
		if rep.Silent(ctx, id) {
			t.Error("a guest whose helper answers counts as silent")
		}
		host := rep.Host(ctx, id, time.Now())
		t.Logf("host record (%d bytes):\n%s", len(host), host)
		for _, want := range []string{"query-status: running (running=true)", "query-cpus-fast: cpu 0 thread ", " vCPU 0 (", " vCPU 1 (",
			"/proc/loadavg: ", "/proc/pressure/cpu: ", "/proc/pressure/io: ", "/proc/pressure/memory: ", "/proc/meminfo: MemAvailable: ",
			"== kernel stacks of QEMU's threads\n", "== host kernel log\n", "== end of the console (serial.log)\n"} {
			if !strings.Contains(host, want) {
				t.Errorf("the host record lacks %q", want)
			}
		}
		part := func(name string) string {
			_, text, _ := strings.Cut(host, "== "+name+"\n")
			text, _, _ = strings.Cut(text, "\n== ")
			return text
		}
		virtio := part("QMP")
		for _, want := range []string{"vhost-vsock: vhost-started=true", "vhost-vsock queue 0 (rx): ", "vhost-vsock queue 1 (tx): ",
			"vhost-vsock: event-idx=true", "\nring 0 (rx): avail.idx=", "\nring 1 (tx): avail.idx=",
			"\nring 0 (rx): used_event=", "\nring 1 (tx): used_event="} {
			if !strings.Contains(virtio, want) {
				t.Logf("KVM-SILENCE unproven x-query-virtio: no %q in %q", want, virtio)
			}
		}
		if strings.Contains(virtio, "=absent") {
			t.Logf("KVM-SILENCE unproven x-query-virtio: a field QEMU does not have in %q", virtio)
		}
		// A frame of /proc/<pid>/stack begins with [<0>].
		if stacks := part("kernel stacks of QEMU's threads"); !strings.Contains(stacks, "[<") {
			t.Logf("KVM-SILENCE unproven sudo: no kernel stack in %.300q", stacks)
		}
		if log := part("host kernel log"); strings.HasPrefix(log, "refused: ") {
			t.Logf("KVM-SILENCE unproven sudo: no host kernel log: %.300q", log)
		}
		kvmFreezeReportSysRq(t, ctx, rep, id, serial)

		// What the wrapper does when a snapshot fails: the kernel part is
		// asked at once here, the goroutines after it.
		closed := make(chan string)
		close(closed)
		begin := time.Now()
		wrapped.report(id, fmt.Errorf("verify freeze lease: %w", thawErr), closed)
		t.Logf("the report took %v", time.Since(begin).Round(time.Millisecond))

		reports := wrapped.Reports()
		if len(reports) != 1 {
			t.Fatalf("%d reports, want 1", len(reports))
		}
		report := reports[0]
		t.Logf("report (%d bytes):\n%s", len(report), report)
		if missing := freezeReportCheck(report).Missing(); len(missing) > 0 {
			t.Errorf("the report lacks: %s", strings.Join(missing, "; "))
		}
		if !strings.Contains(report, "== qemu run state: running") {
			t.Errorf("the report does not say QEMU is running")
		}
		if !strings.Contains(report, "== end of the console") {
			t.Errorf("the report has no end of the console")
		}

		// The same parts reached the console, which survives a dead vsock.
		// QEMU writes the file a moment after the guest wrote the console.
		console, err := freezeReportWaitConsole(serial, 64<<20, 10*time.Second,
			func(s string) bool { return len(freezeReportCheck(s).Missing()) == 0 })
		if err != nil {
			t.Fatal(err)
		}
		if missing := freezeReportCheck(console).Missing(); len(missing) > 0 {
			t.Errorf("the console lacks: %s", strings.Join(missing, "; "))
		}

		// The record's last part, here at the end: it floods the console the
		// checks above read. The log gets its start and its end only.
		tasks, err := rep.Tasks(ctx, id)
		if err != nil {
			t.Logf("KVM-SILENCE unproven SysRq t: %v", err)
		}
		t.Logf("the tasks of a healthy guest:\n%s", freezeReportCut(tasks, 16<<10))
		up, err := rep.Uptime(id)
		if err != nil || up <= 0 || up > 10*time.Minute {
			t.Errorf("the VM's uptime = %v, %v", up, err)
		}
	})
}

// kvmFreezeReportSysRq presses the SysRqs and looks for their answers in the
// console file at serial, after what it held before. Without the keyboard, its
// driver or kernel.sysrq in the guest nothing comes, which it logs.
func kvmFreezeReportSysRq(t *testing.T, ctx context.Context, rep *kvmFreezeReporter, id, serial string) {
	t.Helper()
	const whole = 64 << 20
	before, err := freezeReportTail(serial, whole)
	if err != nil {
		t.Fatal(err)
	}
	if err := rep.SysRq(ctx, id); err != nil {
		t.Logf("KVM-SILENCE unproven SysRq: %v", err)
	}
	// The writer blocked on the frozen root is a blocked task with a stack.
	missing := func(console string) string {
		rest := strings.TrimPrefix(console, before)
		for _, want := range []string{"Changing Loglevel", "Show backtrace of all active CPUs", "Show Blocked State", "Call Trace"} {
			var ok bool
			if _, rest, ok = strings.Cut(rest, want); !ok {
				return want
			}
		}
		return ""
	}
	console, err := freezeReportWaitConsole(serial, whole, 15*time.Second, func(s string) bool { return missing(s) == "" })
	if err != nil {
		t.Fatal(err)
	}
	if want := missing(console); want != "" {
		added := strings.TrimPrefix(console, before)
		t.Logf("KVM-SILENCE unproven SysRq: no %q on the console within 15s; %d new bytes, the last: %q", want, len(added), added[max(0, len(added)-300):])
	}
	// Quiet again: a kernel line inside a framed part would break it.
	if err := rep.pressSysRq(ctx, id, "4"); err != nil {
		t.Logf("KVM-SILENCE unproven SysRq: 4: %v", err)
	}
}

// TestKVMFreezeReportTiming prints the time of SaveSnapshot without and with
// the wrapper, 5 runs each. The helper is installed before the timed wrapped
// runs, as the harness does at a VM's first snapshot, and that is timed apart.
func TestKVMFreezeReportTiming(t *testing.T) {
	id := ids.Sandbox()
	m, client, wrapped, rep := kvmFreezeReportVM(t, id)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	timeRuns := func(c nodev1.NodeClient, prefix string) []time.Duration {
		var d []time.Duration
		for i := range 5 {
			sid := fmt.Sprintf("%s-%d", prefix, i)
			start := time.Now()
			_, err := c.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: id, SnapshotId: sid})
			d = append(d, time.Since(start))
			if err != nil {
				t.Fatalf("SaveSnapshot %s: %v", sid, err)
			}
			if _, err := m.DeleteSnapshot(ctx, &nodev1.DeleteSnapshotRequest{SnapshotId: sid}); err != nil {
				t.Fatal(err)
			}
		}
		return d
	}
	plain := timeRuns(client, "frt-plain")
	start := time.Now()
	if err := rep.Ensure(ctx, id); err != nil {
		t.Fatal(err)
	}
	install := time.Since(start)
	watched := timeRuns(wrapped, "frt-wrapped")
	median := func(d []time.Duration) time.Duration {
		s := slices.Sorted(slices.Values(d))
		return s[len(s)/2]
	}
	t.Logf("freeze report timing: install once %v", install.Round(time.Millisecond))
	t.Logf("freeze report timing: SaveSnapshot without wrapper %v, median %v", plain, median(plain))
	t.Logf("freeze report timing: SaveSnapshot with wrapper    %v, median %v", watched, median(watched))
	if len(wrapped.Reports()) != 0 {
		t.Fatalf("working snapshots logged reports: %q", wrapped.Reports())
	}
}
