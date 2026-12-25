package node

// A pause must not cost the guest its voice. When the guest puts a packet in
// the vsock tx ring it kicks the host, whose vhost worker then empties the
// ring. A QMP stop that comes before the worker's turn makes the worker drop
// that kick, and a kernel without Linux commit bb52825eddec ("vhost/vsock:
// re-scan TX virtqueue on device start", in 7.4) does not look at the ring when
// the VM continues. The guest, which kicked already, says nothing more: every
// answer it gives stays in the ring. The node then fills that ring, which makes
// the guest kick again (ring_fill.go).
//
// By chance this took about a hundred snapshots. These tests arrange it. They
// hold the vhost worker back on a CPU that a real-time busy loop keeps, let the
// guest send a burst and wait for the host, and pause the VM. Each checks on
// the ring that the pause did interrupt the worker; an attempt where it did not
// is not counted, and a test without one that did says UNPROVEN, not RED or
// GREEN. GREEN: the host took the packets soon after the cont, and SaveSnapshot
// succeeded. Its line says how many fills that took: 1 on a kernel with the bug,
// 0 on one without.
//
// They need KVM like the others, and sudo -n for taskset and chrt.

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdlayher/vsock"
	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// txKickDelay is the time from the helper's answer to its packets. The
	// ring must fall silent and the worker be held within it. The worker must
	// not wait much longer than that: from 0.95 s on, the kernel gives a
	// thread a real-time loop starves a little time.
	txKickDelay = 700 * time.Millisecond
	// txKickHoldMax ends the busy loop by itself, in seconds, for a test that
	// died.
	txKickHoldMax = "5"
	// txKickPauseMax is how long the pause may wait for a worker that is held
	// with the ring's lock taken, before that is let go.
	txKickPauseMax = 100 * time.Millisecond
	// txKickCatchUp is what the host has after the cont to take what was in
	// the ring at the cont. It needs milliseconds, and about a second when the
	// node has to fill the ring.
	txKickCatchUp = 3 * time.Second
	txKickTries   = 12
	// txKickFull is the most packets the ring may hold at the pause: with a
	// full ring (128) the guest's driver kicks whatever the host asked for,
	// which would hide the lost kick.
	txKickFull = 100
)

// txKickCase is what the guest sends and what the pause must interrupt.
type txKickCase struct {
	name         string
	conns, bytes int // connections of the guest, bytes sent on each
	// burst is how many packets that makes, of at most 64 KiB each. Each
	// sender writes once and then only reads, and the host never answers: once
	// the whole burst is in the ring the guest has nothing more to send.
	burst uint16
	// partly: the worker runs for a moment before the pause, takes some packets
	// and not all. It works in turns of at most 512 KiB. Between two turns it
	// does not want kicks, and a pause there leaves the guest told not to kick.
	// Otherwise the worker is held until the VM is paused and takes nothing.
	partly bool
}

func TestKVMPauseKeepsKick(t *testing.T) {
	for _, c := range []txKickCase{
		{name: "OnePacket", conns: 1, bytes: 1, burst: 1},
		// 256 KiB is what the host lets a connection send unread.
		{name: "Bulk", conns: 24, bytes: 256 << 10, burst: 96, partly: true},
	} {
		t.Run(c.name, func(t *testing.T) { txKickRun(t, c) })
	}
}

// txKickRun boots a VM and takes one snapshot of it, with the lost kick
// arranged between the guest's Freeze answer and the pause.
func txKickRun(t *testing.T, c txKickCase) {
	imageDir := requireKVM(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	k := &txKick{t: t, c: c, id: ids.Sandbox(), result: make(chan txKickResult, 1)}
	m := newKVMManagerWith(t, imageDir, func(cfg *Config) {
		// With the kick lost the second Freeze gets no answer: give up early.
		cfg.SnapshotCleanupTimeout = 10 * time.Second
		cfg.afterSnapshotFreeze = k.arrange
	})
	client := startNodeClient(t, &harness{mg: m})
	_, err := m.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: k.id,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: k.id})
	})
	k.rep = &kvmFreezeReporter{t: t, m: m, client: client}
	if err := k.rep.Ensure(ctx, k.id); err != nil {
		t.Fatal(err)
	}
	k.listen()

	_, err = m.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: k.id, SnapshotId: "txkick"})
	if !k.arranged {
		t.Fatalf("KVM-TXKICK case=%s UNPROVEN: %s (SaveSnapshot: %v)", c.name, cmp.Or(k.unproven, "the snapshot did not reach the pause"), err)
	}
	var r txKickResult
	select {
	case r = <-k.result:
	case <-ctx.Done():
		t.Fatalf("KVM-TXKICK case=%s UNPROVEN: nothing was read after the cont (SaveSnapshot: %v)", c.name, err)
	}
	fills := m.ringFillTotal.Load()
	switch {
	case r.err != nil:
		t.Fatalf("KVM-TXKICK case=%s UNPROVEN: after the cont: %v (SaveSnapshot: %v)", c.name, r.err, err)
	case !r.caughtUp:
		t.Errorf("KVM-TXKICK case=%s RED fills=%d: the host left the guest's packets in the ring for %v after the cont: %s (SaveSnapshot: %v)", c.name, fills, txKickCatchUp, r.text, err)
	case err != nil:
		t.Errorf("KVM-TXKICK case=%s RED fills=%d: the host took the packets, but SaveSnapshot failed: %v (%s)", c.name, fills, err, r.text)
	default:
		t.Logf("KVM-TXKICK case=%s GREEN fills=%d: the host took the packets %v after the cont, and SaveSnapshot succeeded: %s", c.name, fills, r.took.Round(time.Millisecond), r.text)
	}
}

// txKick is one run of a case.
type txKick struct {
	t   *testing.T
	c   txKickCase
	id  string
	rep *kvmFreezeReporter

	port  uint32 // of the host's listener
	mu    sync.Mutex
	conns []net.Conn

	// Set by arrange, read after SaveSnapshot returned.
	arranged bool
	unproven string
	result   chan txKickResult
}

type txKickResult struct {
	caughtUp bool
	took     time.Duration
	text     string
	err      error
}

// listen takes the guest's connections and does not read from them: reading
// would let the guest send more.
func (k *txKick) listen() {
	k.t.Helper()
	lis, err := vsock.ListenContextID(unix.VMADDR_CID_ANY, 0, nil)
	if err != nil {
		k.t.Fatal(err)
	}
	k.port = lis.Addr().(*vsock.Addr).Port
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			k.mu.Lock()
			k.conns = append(k.conns, c)
			k.mu.Unlock()
		}
	})
	k.t.Cleanup(func() {
		_ = lis.Close()
		wg.Wait()
		k.hangUp()
	})
}

// hangUp closes the guest's connections, which ends their senders.
func (k *txKick) hangUp() {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, c := range k.conns {
		_ = c.Close()
	}
	k.conns = nil
}

// errTxKickMissed is an attempt that did not interrupt the worker as the case
// wants: another one may.
var errTxKickMissed = errors.New("missed")

// arrange is the node's afterSnapshotFreeze. When it returns with arranged set
// the VM is paused with a lost kick; the node's own stop then finds a paused VM
// and its cont is the one under test. Otherwise unproven says why.
func (k *txKick) arrange(ctx context.Context) error {
	proc, q, err := k.rep.process(k.id)
	if err != nil {
		k.unproven = err.Error()
		return nil
	}
	controller, ok := proc.(VMController)
	if !ok {
		k.unproven = "the VM's process cannot be paused"
		return nil
	}
	peek, done := txKickPeek(proc.PID())
	defer func() {
		if !k.arranged {
			done()
		}
	}()
	ring, err := txKickFind(ctx, q, peek)
	if err != nil {
		k.unproven = err.Error()
		return nil
	}
	if !ring.eventIdx {
		k.unproven = "the vsock device runs without event-idx, where a guest decides otherwise whether to kick"
		return nil
	}
	for try := 1; try <= txKickTries; try++ {
		text, err := k.attempt(ctx, proc.PID(), controller, ring, try)
		if err == nil {
			k.t.Logf("KVM-TXKICK case=%s try=%d precondition met: %s", k.c.name, try, text)
			k.arranged = true
			go func() {
				defer done()
				k.result <- txKickWatch(q, ring)
			}()
			return nil
		}
		k.t.Logf("KVM-TXKICK case=%s try=%d precondition not met: %v", k.c.name, try, err)
		k.unproven = fmt.Sprintf("no pause interrupted the vhost worker in %d tries, the last: %v", try, err)
		if !errors.Is(err, errTxKickMissed) {
			return nil
		}
	}
	return nil
}

// attempt lets the guest send and pauses the VM. It returns nil only with the
// VM paused and the guest's packets left behind in the ring; after a missed
// attempt the VM runs. Each try lets the worker of a partly case run longer.
func (k *txKick) attempt(ctx context.Context, pid int, controller VMController, ring *txKickRing, try int) (string, error) {
	k.hangUp()
	actx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := k.rep.Ask(actx, k.id, fmt.Sprintf("send %d %d %d %d", k.port, k.c.conns, k.c.bytes, txKickDelay.Milliseconds()))
	if err != nil {
		return "", fmt.Errorf("ask the guest to send: %w", err)
	}
	if !strings.HasPrefix(out, "ok ") {
		return "", fmt.Errorf("the guest's helper: %q", strings.TrimSpace(out))
	}
	// What the answer itself left in the ring is taken before the worker is
	// held: the packets counted below are those of the burst.
	if err := ring.quiet(ctx, txKickDelay/2); err != nil {
		return "", err
	}
	workers, err := txKickWorkers("/proc", pid)
	if err != nil {
		return "", err
	}
	hold, err := txKickHoldBack(ctx, k.t, workers, time.Duration(try)*100*time.Microsecond)
	if err != nil {
		return "", err
	}
	defer hold.release()
	avail, before, err := ring.read(ctx)
	if err != nil {
		return "", err
	}
	if avail != before {
		return "", fmt.Errorf("%w: %d packets came before the worker was held", errTxKickMissed, avail-before)
	}
	for deadline := time.Now().Add(txKickDelay + time.Second); avail-before < k.c.burst; {
		if time.Now().After(deadline) {
			return "", fmt.Errorf("%w: the guest sent %d packets, the burst has %d", errTxKickMissed, avail-before, k.c.burst)
		}
		time.Sleep(time.Millisecond)
		if avail, _, err = ring.read(ctx); err != nil {
			return "", err
		}
	}
	if k.c.partly {
		if err := hold.step(); err != nil {
			return "", err
		}
	}
	letGo := time.AfterFunc(txKickPauseMax, func() { _ = hold.release() })
	err = controller.Pause(ctx)
	letGo.Stop()
	if err != nil {
		return "", fmt.Errorf("pause: %w", err)
	}
	s, err := txKickPaused(ctx, ring, before, hold)
	if err == nil {
		why := k.c.missed(s)
		if why == "" {
			return s.String(), nil
		}
		err = fmt.Errorf("%w: %s (%v)", errTxKickMissed, why, s)
	}
	if rerr := controller.Resume(ctx); rerr != nil {
		return "", fmt.Errorf("resume: %v, after: %v", rerr, err)
	}
	return "", err
}

// txKickState is the tx ring around a pause. The numbers are its indexes.
type txKickState struct {
	before      uint16 // both, before the burst
	atPause     uint16 // used, when the pause returned
	avail, used uint16 // once the worker was let go, the VM still paused
	noNotify    bool   // the host told the guest not to kick
	eventIdx    bool
}

func (s txKickState) String() string {
	return fmt.Sprintf("the guest sent %d packets, %d taken before the pause, %d left in the ring, event-idx=%v no-notify=%v",
		s.avail-s.before, s.atPause-s.before, s.avail-s.used, s.eventIdx, s.noNotify)
}

// txKickPaused reads the state of a paused VM. It lets the worker go first:
// what that takes now it would have taken anyway.
func txKickPaused(ctx context.Context, ring *txKickRing, before uint16, hold *txKickHold) (txKickState, error) {
	s := txKickState{before: before, eventIdx: ring.eventIdx}
	var err error
	if _, s.atPause, err = ring.read(ctx); err != nil {
		return s, err
	}
	if err := hold.release(); err != nil {
		return s, err
	}
	time.Sleep(50 * time.Millisecond)
	if s.avail, s.used, err = ring.read(ctx); err != nil {
		return s, err
	}
	s.noNotify, err = ring.noNotify(ctx)
	return s, err
}

// missed says why s is not the interruption the case wants, or "".
func (c txKickCase) missed(s txKickState) string {
	left := s.avail - s.used
	switch {
	case s.avail-s.before != c.burst:
		return fmt.Sprintf("not a burst of %d packets", c.burst)
	case s.used != s.atPause:
		return "the worker went on after the pause"
	case left == 0:
		return "the worker emptied the ring before the pause"
	case !c.partly && s.atPause != s.before:
		return "the held worker took packets"
	case c.partly && s.atPause == s.before:
		return "the worker took nothing before the pause"
	case left > txKickFull:
		return "a ring nearly full makes the guest kick"
	}
	return ""
}

// txKickWatch waits for the VM to run again and then for the host to take what
// was in the ring at that moment.
func txKickWatch(q silenceQMPClient, ring *txKickRing) txKickResult {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for {
		var st struct {
			Running bool `json:"running"`
		}
		if err := q.Execute(ctx, "query-status", nil, &st); err != nil {
			return txKickResult{err: err}
		}
		if st.Running {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	start := time.Now()
	want, _, err := ring.read(ctx)
	if err != nil {
		return txKickResult{err: err}
	}
	var most uint16 // packets in the ring at once
	for {
		avail, used, err := ring.read(ctx)
		if err != nil {
			return txKickResult{err: err}
		}
		most = max(most, avail-used)
		took := time.Since(start)
		caughtUp := txKickCaughtUp(want, used)
		if caughtUp || took > txKickCatchUp {
			noNotify, err := ring.noNotify(ctx)
			return txKickResult{caughtUp: caughtUp, took: took, err: err,
				text: fmt.Sprintf("avail=%d at the cont, now avail=%d used=%d, at most %d in the ring, event-idx=%v no-notify=%v",
					want, avail, used, most, ring.eventIdx, noNotify)}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// txKickCaughtUp says whether the host has given back every buffer up to avail.
// The indexes wrap at 65536 and are never more than a ring apart.
func txKickCaughtUp(avail, used uint16) bool { return int16(used-avail) >= 0 }

// txKickRing is the vsock tx ring of a VM in the memory of its QEMU. The
// addresses stay the same over a pause.
type txKickRing struct {
	avail, used uint64 // of the two indexes; the flags are 2 bytes before each
	eventIdx    bool   // VIRTIO_RING_F_EVENT_IDX was negotiated
	peek        silencePeek
}

// txKickFind asks QEMU where the ring is. vhost must be running.
func txKickFind(ctx context.Context, q silenceQMPClient, peek silencePeek) (*txKickRing, error) {
	var devs []struct {
		Path string `json:"path"`
		Name string `json:"name"`
	}
	if err := q.Execute(ctx, "x-query-virtio", nil, &devs); err != nil {
		return nil, fmt.Errorf("x-query-virtio: %w", err)
	}
	for _, d := range devs {
		if !strings.Contains(d.Name, "vsock") {
			continue
		}
		var dev map[string]jsontext.Value
		if err := q.Execute(ctx, "x-query-virtio-status", map[string]any{"path": d.Path}, &dev); err != nil {
			return nil, fmt.Errorf("x-query-virtio-status: %w", err)
		}
		on, err := silenceEventIdx(dev["guest-features"])
		if err != nil {
			return nil, err
		}
		r := silenceRing{name: "tx"}
		r.ask(ctx, q, d.Path, 1)
		if r.atErr != nil {
			return nil, fmt.Errorf("the address of the tx ring: %w", r.atErr)
		}
		return &txKickRing{avail: r.at.Avail + 2, used: r.at.Used + 2, eventIdx: on, peek: peek}, nil
	}
	return nil, errors.New("QEMU has no vsock device")
}

// read returns how many buffers the guest has given and the host has returned.
// used comes first, so that avail-used is never too small.
func (r *txKickRing) read(ctx context.Context) (avail, used uint16, err error) {
	if used, err = r.peek(ctx, r.used); err != nil {
		return 0, 0, err
	}
	avail, err = r.peek(ctx, r.avail)
	return avail, used, err
}

// noNotify is VRING_USED_F_NO_NOTIFY, with which the host asks not to be
// kicked. With event-idx neither side uses it.
func (r *txKickRing) noNotify(ctx context.Context) (bool, error) {
	flags, err := r.peek(ctx, r.used-2)
	return flags&1 != 0, err
}

// quiet waits until the ring was empty and still for 50 ms.
func (r *txKickRing) quiet(ctx context.Context, limit time.Duration) error {
	var last uint16
	since := time.Now()
	for deadline := time.Now().Add(limit); ; time.Sleep(5 * time.Millisecond) {
		avail, used, err := r.read(ctx)
		if err != nil {
			return err
		}
		if avail != used || avail != last {
			last, since = avail, time.Now()
		}
		if time.Since(since) >= 50*time.Millisecond {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: the ring was not quiet within %v (avail=%d used=%d)", errTxKickMissed, limit, avail, used)
		}
	}
}

// txKickPeek reads the memory of QEMU pid: through a file kept open or, where
// that is refused, as root with a process for each read.
func txKickPeek(pid int) (silencePeek, func()) {
	mem := fmt.Sprintf("/proc/%d/mem", pid)
	f, err := os.Open(mem)
	if err != nil {
		return func(ctx context.Context, addr uint64) (uint16, error) {
			return silencePeekMem(ctx, true, mem, addr)
		}, func() {}
	}
	return func(_ context.Context, addr uint64) (uint16, error) {
		var b [2]byte
		if _, err := f.ReadAt(b[:], int64(addr)); err != nil {
			return 0, err
		}
		return binary.LittleEndian.Uint16(b[:]), nil
	}, func() { _ = f.Close() }
}

// txKickWorkers returns the vhost workers of QEMU pid under proc (/proc). They
// are threads of QEMU named after it. These VMs have user-mode networking, so
// vsock is the only vhost device; were there others, all would be held.
func txKickWorkers(proc string, pid int) ([]int, error) {
	task := filepath.Join(proc, strconv.Itoa(pid), "task")
	entries, err := os.ReadDir(task)
	if err != nil {
		return nil, err
	}
	var tids []int
	for _, e := range entries {
		tid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		comm, err := os.ReadFile(filepath.Join(task, e.Name(), "comm"))
		if err == nil && strings.HasPrefix(string(comm), "vhost-") {
			tids = append(tids, tid)
		}
	}
	if len(tids) == 0 {
		return nil, fmt.Errorf("QEMU %d has no vhost worker thread", pid)
	}
	return tids, nil
}

// txKickHold is a real-time busy loop on the CPU the vhost workers are pinned
// to, which keeps them from running.
type txKickHold struct {
	file string // the loop runs while it exists
	out  *bufio.Reader
	// release ends the loop, and may be called again. It returns an error when
	// the loop had ended before.
	release func() error
}

// txKickHoldBack pins the threads tids to the last CPU and keeps it busy. The
// loop pauses once, for the time moment, when step is called.
func txKickHoldBack(ctx context.Context, t *testing.T, tids []int, moment time.Duration) (*txKickHold, error) {
	cpu := strconv.Itoa(runtime.NumCPU() - 1)
	for _, tid := range tids {
		if _, err := silenceRun(ctx, true, "taskset", "-p", "-c", cpu, strconv.Itoa(tid)); err != nil {
			return nil, fmt.Errorf("pin the vhost worker %d to CPU %s: %w", tid, cpu, err)
		}
	}
	h := &txKickHold{file: filepath.Join(t.TempDir(), "hold")}
	if err := os.WriteFile(h.file, nil, 0o600); err != nil {
		return nil, err
	}
	// timeout ends the loop if this process dies. The loop watches files,
	// because a test that is not root cannot signal what sudo started. sleep
	// runs once before, so that the disk does not lengthen the moment.
	argv := []string{"timeout", "--kill-after=1", txKickHoldMax, "taskset", "-c", cpu, "chrt", "-f", "1", "sh", "-c",
		`sleep 0; s=; echo held
		while [ -e "$1" ]; do
			if [ -z "$s" ] && [ -e "$1.step" ]; then s=1; sleep "$2"; echo stepped; fi
		done`, "sh", h.file, strconv.FormatFloat(moment.Seconds(), 'f', 6, 64)}
	if os.Geteuid() != 0 {
		argv = append([]string{"sudo", "-n"}, argv...)
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	h.out = bufio.NewReader(stdout)
	h.release = sync.OnceValue(func() error {
		_ = os.Remove(h.file)
		if err := cmd.Wait(); err != nil {
			return fmt.Errorf("the busy loop on CPU %s: %w: %s", cpu, err, strings.TrimSpace(stderr.String()))
		}
		return nil
	})
	if err := h.expect("held"); err != nil {
		return nil, errors.Join(err, h.release())
	}
	return h, nil
}

// step lets the workers run for the moment and returns once they are held again.
func (h *txKickHold) step() error {
	if err := os.WriteFile(h.file+".step", nil, 0o600); err != nil {
		return err
	}
	return h.expect("stepped")
}

func (h *txKickHold) expect(word string) error {
	line, err := h.out.ReadString('\n')
	if got := strings.TrimSpace(line); got != word {
		return fmt.Errorf("the busy loop said %q, want %q (%v)", got, word, err)
	}
	return nil
}

// --- without a VM ------------------------------------------------------------

func TestTxKickCaughtUp(t *testing.T) {
	for _, tc := range []struct {
		avail, used uint16
		want        bool
	}{
		{743, 743, true},
		{744, 743, false},
		{754, 743, false},
		{744, 750, true}, // more came and was taken since avail was read
		{3, 65530, false},
		{65530, 3, true},
	} {
		if got := txKickCaughtUp(tc.avail, tc.used); got != tc.want {
			t.Errorf("txKickCaughtUp(avail %d, used %d) = %v, want %v", tc.avail, tc.used, got, tc.want)
		}
	}
}

// TestTxKickMissed has the numbers of a ring that wraps during the burst.
func TestTxKickMissed(t *testing.T) {
	one := txKickCase{burst: 1}
	bulk := txKickCase{burst: 96, partly: true}
	state := func(sent, atPause, after uint16) txKickState {
		before := uint16(65535)
		return txKickState{before: before, atPause: before + atPause, avail: before + sent, used: before + after, eventIdx: true}
	}
	for _, tc := range []struct {
		name string
		c    txKickCase
		s    txKickState
		want string // a part of the reason, "" for an interruption that counts
	}{
		{"one packet left", one, state(1, 0, 0), ""},
		{"one packet taken", one, state(1, 1, 1), "emptied"},
		{"the worker went on", one, state(1, 0, 1), "went on"},
		{"another packet came", one, state(2, 0, 0), "not a burst"},
		{"one of two taken while held", txKickCase{burst: 2}, state(2, 1, 1), "held worker"},
		{"one turn of the bulk", bulk, state(96, 8, 8), ""},
		{"no turn", bulk, state(96, 0, 0), "took nothing"},
		{"all turns", bulk, state(96, 96, 96), "emptied"},
		{"part of the burst", bulk, state(90, 8, 8), "not a burst"},
		{"nearly full", txKickCase{burst: 120, partly: true}, state(120, 8, 8), "nearly full"},
	} {
		got := tc.c.missed(tc.s)
		if (got == "") != (tc.want == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: missed = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestTxKickWorkers(t *testing.T) {
	proc := t.TempDir()
	for tid, comm := range map[string]string{"70": "bx_a\n", "71": "vhost-70\n", "72": "kvm-nx-lpage-re\n"} {
		dir := filepath.Join(proc, "70", "task", tid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(comm), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := txKickWorkers(proc, 70); err != nil || len(got) != 1 || got[0] != 71 {
		t.Errorf("txKickWorkers = %v, %v; want [71]", got, err)
	}
	if err := os.RemoveAll(filepath.Join(proc, "70", "task", "71")); err != nil {
		t.Fatal(err)
	}
	if got, err := txKickWorkers(proc, 70); err == nil {
		t.Errorf("txKickWorkers without a worker = %v, want an error", got)
	}
}

func TestTxKickFind(t *testing.T) {
	answers := func(features string) silenceFakeQMP {
		return silenceFakeQMP{
			"x-query-virtio":                 `[{"path":"/net","name":"virtio-net"},{"path":"/vsock","name":"vhost-vsock"}]`,
			"x-query-virtio-status":          `{"guest-features":{"transports":[` + features + `]}}`,
			"x-query-virtio-queue-element 1": `{"avail":{"idx":754},"used":{"idx":743}}`,

			"x-query-virtio-vhost-queue-status 0": `{"avail":2,"used":2,"num":128}`,
			"x-query-virtio-vhost-queue-status 1": `{"avail":4096,"used":8192,"num":128}`,
		}
	}
	memory := map[uint64]uint16{4098: 754, 8192: 1, 8194: 743}
	peek := func(_ context.Context, addr uint64) (uint16, error) {
		v, ok := memory[addr]
		if !ok {
			return 0, fmt.Errorf("read at %d", addr)
		}
		return v, nil
	}
	for _, tc := range []struct {
		features string
		eventIdx bool
	}{
		{`"VIRTIO_RING_F_EVENT_IDX: Used & avail. event fields enabled"`, true},
		{`"VIRTIO_RING_F_INDIRECT_DESC: Indirect descriptors supported"`, false},
	} {
		ring, err := txKickFind(t.Context(), answers(tc.features), peek)
		if err != nil {
			t.Fatal(err)
		}
		if ring.eventIdx != tc.eventIdx {
			t.Errorf("event-idx = %v with %s", ring.eventIdx, tc.features)
		}
		if avail, used, err := ring.read(t.Context()); err != nil || avail != 754 || used != 743 {
			t.Errorf("the ring reads avail=%d used=%d, %v; want 754 and 743", avail, used, err)
		}
		if noNotify, err := ring.noNotify(t.Context()); err != nil || !noNotify {
			t.Errorf("no-notify = %v, %v; want true", noNotify, err)
		}
	}
	if _, err := txKickFind(t.Context(), silenceFakeQMP{"x-query-virtio": `[]`}, peek); err == nil {
		t.Error("a QEMU without a vsock device gave a ring")
	}
}
