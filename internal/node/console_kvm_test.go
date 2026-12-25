package node

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM tests of the bounded console log, same gate as kvm_test.go:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run '^TestKVMConsole$' -v -timeout 18m
//
// They need sudo in the guest without a password, and the memory snapshot one
// what phase5_memory_kvm_test.go needs. The jailed form is ConsoleFlood of
// TestKVMJailAcceptance.

const (
	// consoleKVMMax is the bound of the console logs in these tests, and
	// consoleKVMFlood how much a guest writes at once.
	consoleKVMMax   = MinConsoleLogMax
	consoleKVMFlood = 8 * consoleKVMMax
	// consoleKVMDown is how long the node is away in NodeDown, and
	// consoleKVMStall the longest wait of one write to the console that is
	// still no wait for the node.
	consoleKVMDown  = 10 * time.Second
	consoleKVMStall = 5 * time.Second
	// consoleKVMLockupWait is the longest wait for a report of a soft lockup
	// while the guest stalls: the kernel reports after 20 s and then every 28 s
	// or so. consoleKVMStallFor is how long the writer of NodeDownStall runs:
	// over both waits, the node's restart, and the bound of a freeze (30 s).
	consoleKVMLockupWait = 45 * time.Second
	consoleKVMStallFor   = 150 * time.Second
)

// consoleKVMRun runs command in the guest and returns its stdout.
type consoleKVMRun func(t *testing.T, client nodev1.NodeClient, id, command string) string

// consoleKVMRead is the whole console log at path, both of its files.
func consoleKVMRead(t *testing.T, path string) string {
	t.Helper()
	old, err := os.ReadFile(path + storage.ConsoleOldSuffix)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	cur, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(old) + string(cur)
}

func consoleKVMSize(t *testing.T, path string) uint64 {
	t.Helper()
	return uint64(len(consoleKVMRead(t, path)))
}

// consoleKVMIRQ requires that the serial port's interrupt runs on the guest's
// CPU 0. The kernel sends the bytes in that interrupt, as long as there are
// more: a writer on another CPU that never pauses keeps CPU 0 in it, and a
// writer on CPU 0 can't. The writers of these tests are pinned for that.
//
// It waits for the login prompt first. systemd starts one on the console up to
// some seconds after the sandbox is ready, and hangs the port up for it: a write
// that is under way then fails with an I/O error.
func consoleKVMIRQ(t *testing.T, run consoleKVMRun, client nodev1.NodeClient, id string) {
	t.Helper()
	start := time.Now()
	run(t, client, id, `for _ in $(seq 600); do pgrep -t ttyS0 -x agetty >/dev/null && exit; sleep 0.1; done
echo "no login prompt on ttyS0 after 60 s" >&2; exit 1`)
	t.Logf("waited %v for the login prompt on ttyS0", time.Since(start).Round(time.Millisecond))
	// The kernel has the interrupt only while somebody has the port open.
	out := run(t, client, id, `sudo -n sh -c 'exec 3>/dev/ttyS0
irq=$(sed -n "s/^ *\([0-9]*\):.*ttyS0.*/\1/p" /proc/interrupts)
grep ttyS0 /proc/interrupts
cat "/proc/irq/$irq/effective_affinity_list"'`)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 2 || strings.TrimSpace(lines[1]) != "0" {
		t.Fatalf("the interrupt of the guest's serial port is not on CPU 0 alone; these tests pin their writers for that:\n%s", out)
	}
}

// consoleKVMWrite makes root in the guest write n bytes to the serial console,
// on CPU 0 (consoleKVMIRQ).
func consoleKVMWrite(t *testing.T, run consoleKVMRun, client nodev1.NodeClient, id string, n uint64) {
	t.Helper()
	consoleKVMIRQ(t, run, client, id)
	start := time.Now()
	run(t, client, id, fmt.Sprintf(`sudo -n taskset -c 0 sh -c 'yes 0123456789abcdef0123456789abcdef0123456789abcdef | head -c %d > /dev/ttyS0'`, n))
	t.Logf("the guest wrote %d KiB to its console in %v", n>>10, time.Since(start).Round(time.Millisecond))
}

// consoleKVMWantBounded writes a marker to the console, waits until it is in
// the log at path and requires the log within bound.
func consoleKVMWantBounded(t *testing.T, run consoleKVMRun, client nodev1.NodeClient, id, path string, bound uint64) {
	t.Helper()
	marker := ids.New("console-kvm-", 12)
	run(t, client, id, "echo "+marker+" | sudo -n tee /dev/ttyS0 >/dev/null")
	deadline := time.Now().Add(30 * time.Second)
	for {
		log := consoleKVMRead(t, path)
		landed := strings.Contains(log, marker)
		if landed && uint64(len(log)) <= bound {
			t.Logf("the console log has %d KiB, its bound is %d KiB", len(log)>>10, bound>>10)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the console log has %d bytes, its bound is %d; the last line landed: %t", len(log), bound, landed)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// consoleKVMTicker writes lines to the console without a pause, from $1 seconds
// after its start on and for $2 seconds, and keeps, in /run/console-ticker, how
// many it wrote and the longest time one took, in microseconds.
const consoleKVMTicker = `sudo -n tee /run/console-ticker.sh >/dev/null <<'EOS'
sleep "$1"
exec 3>/dev/ttyS0
SECONDS=0
n=0 longest=0 last=${EPOCHREALTIME/[.,]/}
while ((SECONDS < $2)); do
	printf '%0200d\n' "$n" >&3
	now=${EPOCHREALTIME/[.,]/}
	((now - last > longest)) && longest=$((now - last))
	last=$now n=$((n + 1))
	echo "$n $longest" >/run/console-ticker
done
EOS`

// consoleKVMStartTicker starts the ticker on a CPU of the guest. It does
// everything else first: with a delay it returns before the first line.
func consoleKVMStartTicker(t *testing.T, client nodev1.NodeClient, id string, cpu int, delay, lasts time.Duration) {
	t.Helper()
	consoleKVMIRQ(t, resumekvmExec, client, id)
	resumekvmExec(t, client, id, consoleKVMTicker)
	resumekvmExec(t, client, id, fmt.Sprintf(
		"sudo -n systemd-run --quiet --unit=console-ticker --property=CPUAffinity=%d bash /run/console-ticker.sh %d %d",
		cpu, int(delay/time.Second), int(lasts/time.Second)))
}

// consoleKVMTicks reads the ticker's state.
func consoleKVMTicks(t *testing.T, client nodev1.NodeClient, id string) (n int, longest time.Duration) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		// The ticker truncates the file before it writes: it may be empty.
		out := strings.Fields(resumekvmExec(t, client, id, "cat /run/console-ticker 2>/dev/null || true"))
		if len(out) == 2 {
			n, err := strconv.Atoi(out[0])
			us, uerr := strconv.ParseInt(out[1], 10, 64)
			if err != nil || uerr != nil {
				t.Fatalf("console ticker state %q", out)
			}
			return n, time.Duration(us) * time.Microsecond
		}
		if time.Now().After(deadline) {
			t.Fatalf("no console ticker state: %q", out)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// consoleKVMWaitTicks waits until the ticker wrote more than n lines.
func consoleKVMWaitTicks(t *testing.T, client nodev1.NodeClient, id string, n int) int {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		got, _ := consoleKVMTicks(t, client, id)
		if got > n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("the guest's writer of the console is stuck at line %d", got)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func consoleKVMStopTicker(t *testing.T, client nodev1.NodeClient, id string) {
	t.Helper()
	resumekvmExec(t, client, id, "sudo -n systemctl stop console-ticker")
}

// consoleKVMShimOldChardev puts a qemu-system-x86_64 first on PATH that execs
// the real one with the console chardev of an older node: a file QEMU appends
// to. exec keeps QEMU's pid the launcher's child.
func consoleKVMShimOldChardev(t *testing.T) {
	t.Helper()
	real, err := exec.LookPath(qemu.DefaultBinary)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
for a in "$@"; do
	shift
	case "$a" in
	socket,id=serial0,path=*/tty.sock,server=on,wait=off)
		a=${a#socket,id=serial0,path=}
		set -- "$@" "file,id=serial0,path=${a%%/tty.sock,*}/serial.log,append=on" ;;
	*) set -- "$@" "$a" ;;
	esac
done
exec '%s' "$@"
`, real)
	if err := os.WriteFile(filepath.Join(dir, qemu.DefaultBinary), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// consoleKVMHold attaches to consoles as production does, and stops reading
// them while held is set.
type consoleKVMHold struct{ held atomic.Bool }

func (h *consoleKVMHold) connect(ctx context.Context, target consoleTarget) (io.ReadCloser, error) {
	src, err := connectConsole(ctx, target)
	if err != nil {
		return nil, err
	}
	return &consoleKVMHeldStream{ReadCloser: src, hold: h, gone: target.gone, closed: make(chan struct{})}, nil
}

type consoleKVMHeldStream struct {
	io.ReadCloser
	hold   *consoleKVMHold
	gone   <-chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (s *consoleKVMHeldStream) Read(p []byte) (int, error) {
	if s.hold.held.Load() {
		select {
		case <-s.gone:
			return 0, io.EOF
		case <-s.closed:
			return 0, net.ErrClosed
		}
	}
	return s.ReadCloser.Read(p)
}

func (s *consoleKVMHeldStream) Close() error {
	s.once.Do(func() { close(s.closed) })
	return s.ReadCloser.Close()
}

// TestKVMConsole: root in a guest writes to its serial console without end.
// The console log stays in its bound (Flood); the guest never waits for a node
// that is down, and the next node process goes on with the log (NodeDown); a
// guest whose writer keeps one of its CPUs in the serial port's interrupt, so
// that a freeze would take longer than the node waits, is taken over all the
// same (NodeDownStall); a QEMU that an older node launched, which writes the log
// itself, is bounded too, from the node's start on (OldFile); and a guest that
// was suspended to memory while its UART waited for the socket has a working
// console after the resume (SuspendWhileWaiting).
func TestKVMConsole(t *testing.T) {
	imageDir := requireKVM(t)
	bounded := func(cfg *Config) { cfg.ConsoleLogMax = consoleKVMMax }
	logOf := func(m *Manager, id string) string { return filepath.Join(m.store.VMDir(id), storage.SerialLogName) }
	shutdown := func(t *testing.T, m *Manager) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if err := m.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	// reopen starts the next node process on dataDir; it owns the VM's end.
	reopen := func(t *testing.T, dataDir, id string) (*Manager, nodev1.NodeClient, *consoleKVMDiag) {
		t.Helper()
		diag := newConsoleKVMDiag(t, "second")
		diag.kernelLines.Store(true)
		m := newKVMManagerWith(t, imageDir, func(cfg *Config) {
			bounded(cfg)
			cfg.DataDir = dataDir
			diag.configure(cfg)
		})
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
				t.Errorf("cleanup: DeleteVM: %v", err)
			}
		})
		vm, err := m.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
		if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("the VM after the restart = %v, %v; want READY", vm, err)
		}
		return m, startNodeClient(t, &harness{mg: m}), diag
	}
	const ticking = 15 * time.Minute // longer than any test: they stop the ticker

	t.Run("Flood", func(t *testing.T) {
		m := newKVMManagerWith(t, imageDir, bounded)
		client := startNodeClient(t, &harness{mg: m})
		id := resumekvmCreate(t, client)
		consoleKVMWrite(t, resumekvmExec, client, id, consoleKVMFlood)
		consoleKVMWantBounded(t, resumekvmExec, client, id, logOf(m, id), consoleKVMMax)
	})

	// first is a VM of a node process that another one follows on dataDir.
	first := func(t *testing.T) (dataDir string, m *Manager, client nodev1.NodeClient, id string, diag *consoleKVMDiag) {
		t.Helper()
		dataDir = t.TempDir()
		kvmReapAtEnd(t, dataDir) // the managers share dataDir: newKVMManagerWith leaves it to us
		diag = newConsoleKVMDiag(t, "first")
		m = newKVMManagerWith(t, imageDir, func(cfg *Config) {
			bounded(cfg)
			cfg.DataDir = dataDir
			diag.configure(cfg)
		})
		id = bitmapKVMCreate(t, m)
		client = startNodeClient(t, &harness{mg: m})
		diag.kernelLines.Store(true)
		return dataDir, m, client, id, diag
	}

	t.Run("NodeDown", func(t *testing.T) {
		dataDir, m, client, id, _ := first(t)
		consoleKVMStartTicker(t, client, id, 0, 0, ticking)
		before := consoleKVMWaitTicks(t, client, id, 100)
		shutdown(t, m)
		time.Sleep(consoleKVMDown)
		m, client, _ = reopen(t, dataDir, id)
		after := consoleKVMWaitTicks(t, client, id, before)
		consoleKVMWaitTicks(t, client, id, after)
		n, longest := consoleKVMTicks(t, client, id)
		t.Logf("the guest wrote %d lines before the restart and %d in all; the longest write took %v", before, n, longest)
		if longest > consoleKVMStall {
			t.Fatalf("a write to the console took %v while the node was down for %v", longest, consoleKVMDown)
		}
		consoleKVMStopTicker(t, client, id)
		consoleKVMWantBounded(t, resumekvmExec, client, id, logOf(m, id), consoleKVMMax)
	})

	t.Run("NodeDownStall", func(t *testing.T) {
		dataDir, m, client, id, diag := first(t)
		// While the guest stalls, no command in it can be relied on: the ticker
		// starts last, after a delay, and ends by itself.
		const delay = 5 * time.Second
		consoleKVMStartTicker(t, client, id, 1, delay, consoleKVMStallFor)
		over := time.Now().Add(delay + consoleKVMStallFor)
		seen := diag.waitLockup(t, delay+consoleKVMLockupWait)
		t.Logf("the guest's CPU 0 was stuck for %v before the restart", seen.stuck)
		shutdown(t, m)
		time.Sleep(consoleKVMDown)
		m, client, diag = reopen(t, dataDir, id)
		t.Logf("the VM is READY %v after the next node's start", time.Since(diag.start).Round(time.Millisecond))
		// It proves nothing unless the guest stalled all that time.
		seen = diag.waitLockup(t, consoleKVMLockupWait)
		if began := seen.at.Add(-seen.stuck); began.After(diag.start) {
			t.Fatalf("no stall while the node took the VM over: CPU 0 was stuck from %v after its start on", began.Sub(diag.start).Round(time.Millisecond))
		}
		time.Sleep(time.Until(over.Add(5 * time.Second)))
		consoleKVMWantBounded(t, resumekvmExec, client, id, logOf(m, id), consoleKVMMax)
	})

	t.Run("OldFile", func(t *testing.T) {
		dataDir, path := t.TempDir(), os.Getenv("PATH")
		kvmReapAtEnd(t, dataDir) // the managers share dataDir: newKVMManagerWith leaves it to us
		consoleKVMShimOldChardev(t)
		m := newKVMManagerWith(t, imageDir, func(cfg *Config) {
			cfg.DataDir = dataDir
			cfg.consoleConnect = consoleIdle // an older node does not attach
		})
		id := bitmapKVMCreate(t, m)
		client := startNodeClient(t, &harness{mg: m})
		log := logOf(m, id)
		consoleKVMWrite(t, resumekvmExec, client, id, consoleKVMFlood)
		if n := consoleKVMSize(t, log); n < consoleKVMFlood {
			t.Fatalf("the older node's log has %d bytes after %d were written: this is not the old console", n, consoleKVMFlood)
		}
		shutdown(t, m)
		t.Setenv("PATH", path) // the next node looks for the real binary
		m, client, _ = reopen(t, dataDir, id)
		deadline := time.Now().Add(oldConsoleEvery)
		for consoleKVMSize(t, log) > consoleKVMMax {
			if time.Now().After(deadline) {
				t.Fatalf("the older log has %d bytes after the node's start, its bound is %d", consoleKVMSize(t, log), consoleKVMMax)
			}
			time.Sleep(50 * time.Millisecond)
		}
		consoleKVMWrite(t, resumekvmExec, client, id, consoleKVMFlood)
		consoleKVMWantBounded(t, resumekvmExec, client, id, logOf(m, id), consoleKVMMax)
	})

	t.Run("SuspendWhileWaiting", func(t *testing.T) {
		var hold consoleKVMHold
		diag := newConsoleKVMDiag(t, "only")
		m, client := resumekvmManager(t, imageDir, func(cfg *Config) {
			bounded(cfg)
			cfg.consoleConnect = hold.connect
			diag.configure(cfg)
		})
		id := resumekvmCreate(t, client)
		diag.kernelLines.Store(true)
		consoleKVMStartTicker(t, client, id, 0, 0, ticking)
		consoleKVMWaitTicks(t, client, id, 100)
		// Nobody reads: the socket fills up, and the guest's UART waits.
		hold.held.Store(true)
		deadline := time.Now().Add(time.Minute)
		stuck, _ := consoleKVMTicks(t, client, id)
		for {
			time.Sleep(2 * time.Second)
			n, _ := consoleKVMTicks(t, client, id)
			if n == stuck {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the guest still writes to a console that nobody reads (line %d): its UART does not wait", n)
			}
			stuck = n
		}
		mk := resumekvmKey(t, client, id)
		resumekvmSuspend(t, client, id, mk)
		hold.held.Store(false)
		resumekvmStart(t, client, id, mk, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
		consoleKVMWaitTicks(t, client, id, stuck+100)
		consoleKVMStopTicker(t, client, id)
		consoleKVMWantBounded(t, resumekvmExec, client, id, logOf(m, id), consoleKVMMax)
	})
}

// consoleFlood is ConsoleFlood of the jailed acceptance: the console log of a
// jailed VM stays in the bound the role rendered, and only the node can write
// it.
func (a *jailKVMAttempt) consoleFlood(t *testing.T, client nodev1.NodeClient) {
	flag := jailKVMExecFlags(a.unit.ExecStart)["-node.console-log-max"]
	bound, err := strconv.ParseUint(flag, 10, 64)
	if err != nil {
		t.Fatalf("rendered -node.console-log-max %q", flag)
	}
	id := ids.Sandbox()
	jailKVMCreate(t, client, id, 10)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Errorf("DeleteVM %s: %v", id, err)
		}
	})
	log := filepath.Join(a.rendered.DataDir, "vms", id, storage.ConsoleLogName)
	consoleKVMWrite(t, jailKVMExec, client, id, 4*bound)
	consoleKVMWantBounded(t, jailKVMExec, client, id, log, bound)
	vmUID := a.qemu(t, id).UID
	for _, p := range []string{log, log + storage.ConsoleOldSuffix} {
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok || st.Uid == vmUID || info.Mode() != 0o600 {
			t.Errorf("%s: mode %v, owner %+v; want a private file that is not of the VM's uid %d", p, info.Mode(), st, vmUID)
		}
	}
}
