package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Real-KVM test of a memory resume into a guest that floods its serial
// console, same gate and needs as TestKVMConsole's SuspendWhileWaiting:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run '^TestKVMConsoleResume$' -v -timeout 24m
//
// Its result lines start with "KVM-RESUME ". All their times are of the node's
// monotonic clock, from the moment QEMU answered the resume's cont. Lines of
// "diag: resume call" have the node's calls to the guest in the same times.

const (
	// consoleResumeFill is how long the guest gets to fill the console's
	// socket, which nobody reads, before it is asked whether it still writes.
	consoleResumeFill = 10 * time.Second
	// consoleResumeWatchdog is the guest's kernel.watchdog_thresh in seconds.
	// The kernel reports a soft lockup after twice that: with its default of
	// 10 the report could come after the node's bound.
	consoleResumeWatchdog = 5
	// consoleResumeStuck is how long the CPU was stuck at least when the kernel
	// reports it: more than 10 of its units of 2^30 ns.
	consoleResumeStuck = 10700 * time.Millisecond
	// consoleResumeLockup is how long after the cont a report is waited for.
	consoleResumeLockup = 30 * time.Second
)

// TestKVMConsoleResume: a guest is suspended to memory while its writer of the
// console, on another CPU than the serial port's interrupt, waits for the
// socket. The resume thaws the writer as its last step, and the flood that
// starts there keeps CPU 0 in the interrupt. The guest's RAM must be kept all
// the same: the node reads the console only once Resumed answered. Each
// attempt logs how long it did not read, since the cont (the guest waits only
// then) and since it attached, as the node's first read shows.
//
//   - Refused is the production case, with the node's own bounds. Whether the
//     flood catches the guest's agent on CPU 0 is luck, so it makes many
//     attempts.
//   - AgentOnCPU0 is ARTIFICIAL: it pins the agent to CPU 0 before each
//     suspend, which production never does. It shows what a caught agent leads
//     to, and nothing about how a production resume ends.
//
// An attempt counts only if the stall began after the cont: a line that the
// writer can only have written after its thaw arrived after the cont, and the
// kernel's report of a lockup of CPU 0 at least consoleResumeStuck after that
// line. A case ends at its first miss, counted or not.
func TestKVMConsoleResume(t *testing.T) {
	imageDir := requireKVM(t)
	for _, c := range []consoleResumeCase{
		{name: "Refused", label: "Refused", attempts: 30, needed: 20, limit: 16*time.Minute + 30*time.Second},
		{name: "AgentOnCPU0", label: "ARTIFICIAL, agent pinned to CPU 0", attempts: 3, needed: 2, limit: 3 * time.Minute, pinAgent: true},
	} {
		t.Run(c.name, func(t *testing.T) { newConsoleResume(t, imageDir, c).run(t) })
	}
}

// consoleResumeCase is one case of TestKVMConsoleResume. label is in each of
// its lines. It must make attempts attempts, none of which starts later than
// limit after the first, and proves nothing with fewer than needed that count.
type consoleResumeCase struct {
	name, label      string
	attempts, needed int
	limit            time.Duration
	pinAgent         bool
}

// consoleResume is a node with one VM whose writer floods the console while
// the node reads it.
type consoleResume struct {
	consoleResumeCase
	m      *Manager
	client nodev1.NodeClient
	id     string
	diag   *consoleKVMDiag
	hold   consoleKVMHold

	mu sync.Mutex
	// starting is set during a StartVM.
	starting bool
	// line is the last line the writer may have written before the suspend.
	line int
	// cont is when QEMU answered the resume's cont, zero before it.
	cont time.Time
	// attached is when the resume's console was attached, and read when the
	// node first read it, zero before.
	attached, read time.Time
	// flood is when the first line after line arrived, and sent and answered
	// are the start and the end of Resumed, all since cont and zero before.
	flood, sent, answered time.Duration
}

func newConsoleResume(t *testing.T, imageDir string, c consoleResumeCase) *consoleResume {
	t.Helper()
	r := &consoleResume{consoleResumeCase: c, diag: newConsoleKVMDiag(t, c.label)}
	r.diag.around = r.call
	r.m, r.client = resumekvmManager(t, imageDir, func(cfg *Config) {
		cfg.ConsoleLogMax = consoleKVMMax
		cfg.consoleConnect = r.connect
		r.diag.configure(cfg)
		probe := cfg.memoryProbe
		cfg.memoryProbe = func(id string, p memoryPoint) {
			if p == pointResumeRunning {
				r.mu.Lock()
				r.cont = time.Now()
				r.mu.Unlock()
			}
			probe(id, p)
		}
	})
	r.id = resumekvmCreate(t, r.client)
	r.diag.kernelLines.Store(true)
	resumekvmExec(t, r.client, r.id, fmt.Sprintf("echo %d | sudo -n tee /proc/sys/kernel/watchdog_thresh >/dev/null", consoleResumeWatchdog))
	return r
}

// run makes the attempts. A miss is what this test is for; without one it
// passes and says so.
func (r *consoleResume) run(t *testing.T) {
	// Nobody reads: the guest stalls only until the socket is full.
	r.hold.held.Store(true)
	defer r.hold.held.Store(true) // the VM's deletion meets a guest that runs
	consoleKVMStartTicker(t, r.client, r.id, 1, 2*time.Second, 30*time.Minute)
	var made, counted int
	var longest, longestHeld, longestAttached time.Duration
	defer func() {
		t.Logf("KVM-RESUME [%s] %d attempts, %d counted; the longest Resumed took %v; the longest hold of the console: %v since the cont, %v since the attach",
			r.label, made, counted, longest, longestHeld, longestAttached)
	}()
	began := time.Now()
	for made < r.attempts && time.Since(began) <= r.limit {
		r.quiet(t)
		if r.pinAgent {
			resumekvmExec(t, r.client, r.id,
				`sudo -n taskset -acp 0 "$(systemctl show -p MainPID --value bbraft-guest.service)" >/dev/null`)
		}
		vm := r.resume(t)
		made++
		lockup, why := r.stalled()
		verdict := "not counted: " + why
		if why == "" {
			counted++
			verdict = "counted: the stall began after the cont"
		}
		r.mu.Lock()
		cont, flood, sent, answered := r.cont, r.flood, r.sent, r.answered
		attached, read := r.attached, r.read
		r.mu.Unlock()
		longest = max(longest, answered-sent)
		if read.IsZero() {
			t.Fatalf("KVM-RESUME [%s] attempt %d: the node never read the console", r.label, made)
		}
		held, heldAttached := max(0, read.Sub(cont)), read.Sub(attached)
		longestHeld, longestAttached = max(longestHeld, held), max(longestAttached, heldAttached)
		t.Logf("KVM-RESUME [%s] attempt %d: the console was held for %v since the cont, %v since the attach",
			r.label, made, held, heldAttached)
		t.Logf("KVM-RESUME [%s] attempt %d: cont at %s; stall start %s; lockup line %s; Resumed %s to %s; %s from %s (refused %q); %s",
			r.label, made, cont.Format("15:04:05.000"), consoleResumeAt(flood), consoleResumeAt(lockup),
			consoleResumeAt(sent), consoleResumeAt(answered), vm.State, vm.RestoredFrom, vm.MemoryRefused, verdict)
		if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
			t.Fatalf("KVM-RESUME [%s] MISS: StartVM: %s from %s (refused %q, error %q), want READY from RESTORED_FROM_MEMORY; %s",
				r.label, vm.State, vm.RestoredFrom, vm.MemoryRefused, vm.Error, verdict)
		}
	}
	if made < r.attempts {
		t.Fatalf("KVM-RESUME [%s] only %d of %d attempts in %v, without a miss", r.label, made, r.attempts, r.limit)
	}
	if counted < r.needed {
		t.Fatalf("KVM-RESUME [%s] only %d attempts counted, %d are needed: this proves nothing", r.label, counted, r.needed)
	}
	t.Logf("KVM-RESUME [%s] no red record: each resume kept the guest's RAM", r.label)
}

// consoleResumeAt is a time since the cont for a line of the result.
func consoleResumeAt(d time.Duration) string {
	if d == 0 {
		return "none"
	}
	return "+" + d.Round(100*time.Microsecond).String()
}

// quiet stops reading the console, waits until its writer waits too, which
// ends a stall, and notes the writer's last line.
func (r *consoleResume) quiet(t *testing.T) {
	t.Helper()
	r.hold.held.Store(true)
	time.Sleep(consoleResumeFill)
	deadline := time.Now().Add(time.Minute)
	last, _ := consoleKVMTicks(t, r.client, r.id)
	for {
		time.Sleep(2 * time.Second)
		n, _ := consoleKVMTicks(t, r.client, r.id)
		if n == last {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("KVM-RESUME [%s] the guest still writes to a console that nobody reads (line %d)", r.label, n)
		}
		last = n
	}
	// It wrote the lines before last, which it counts from 0, and waits in
	// last.
	r.mu.Lock()
	r.line = last
	r.mu.Unlock()
}

// resume suspends the quiet VM to memory and starts it from there with a node
// that reads the console again.
func (r *consoleResume) resume(t *testing.T) *nodev1.VM {
	t.Helper()
	mk := resumekvmKey(t, r.client, r.id)
	resumekvmSuspend(t, r.client, r.id, mk)
	for len(r.diag.lockups) > 0 {
		<-r.diag.lockups // of an earlier attempt
	}
	r.hold.held.Store(false)
	r.mu.Lock()
	r.starting, r.cont, r.flood, r.sent, r.answered = true, time.Time{}, 0, 0, 0
	r.attached, r.read = time.Time{}, time.Time{}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	vm, err := r.client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: r.id, Memory: mk})
	r.mu.Lock()
	r.starting = false
	loaded := !r.cont.IsZero()
	r.mu.Unlock()
	if err != nil {
		t.Fatalf("KVM-RESUME [%s] StartVM: %v", r.label, err)
	}
	if !loaded {
		t.Fatalf("KVM-RESUME [%s] the guest never ran from its memory: %s from %s (refused %q)", r.label, vm.State, vm.RestoredFrom, vm.MemoryRefused)
	}
	return vm
}

// call logs each call of the node to the guest between the cont and the end of
// StartVM, with its start and end. It adds no call of its own: a question to
// the guest could end the stall.
func (r *consoleResume) call(name string, next func() error) error {
	r.mu.Lock()
	on, cont := r.starting && !r.cont.IsZero(), r.cont
	r.mu.Unlock()
	if !on {
		return next()
	}
	start := time.Since(cont)
	err := next()
	end := time.Since(cont)
	if name == "Resumed" {
		r.mu.Lock()
		r.sent, r.answered = start, end
		r.mu.Unlock()
	}
	r.diag.event("resume call", "call", name, "code", status.Code(err),
		"after_cont_from", consoleResumeAt(start), "after_cont_to", consoleResumeAt(end), "error", err)
	return err
}

// stalled waits for the kernel's report of a lockup of CPU 0 that shows a stall
// which began after the last resume's cont. It returns when the last report
// arrived, since the cont, and why the attempt does not count, "" if it does.
// It uses when the lines arrived, not what they say of time.
func (r *consoleResume) stalled() (lockup time.Duration, why string) {
	r.mu.Lock()
	cont := r.cont
	r.mu.Unlock()
	timeout := time.After(time.Until(cont.Add(consoleResumeLockup)))
	why = "no lockup line of CPU 0 arrived after the cont"
	for {
		var l consoleKVMLockup
		select {
		case l = <-r.diag.lockups: // also those that arrived before StartVM returned
		default:
			select {
			case l = <-r.diag.lockups:
			case <-timeout:
				return lockup, why
			}
		}
		lockup = l.at.Sub(cont)
		r.mu.Lock()
		flood := r.flood
		r.mu.Unlock()
		switch {
		case flood == 0:
			why = "no new line of the writer arrived after the cont"
		case lockup-flood < consoleResumeStuck:
			why = fmt.Sprintf("the lockup line arrived less than %v after the stall's start", consoleResumeStuck)
		default:
			return lockup, ""
		}
	}
}

// connect attaches to the console as consoleKVMHold does and looks for the
// flood in what arrives.
func (r *consoleResume) connect(ctx context.Context, target consoleTarget) (io.ReadCloser, error) {
	src, err := r.hold.connect(ctx, target)
	if err != nil {
		return nil, err
	}
	s := &consoleResumeStream{ReadCloser: src, r: r}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.starting && r.attached.IsZero() { // not the disk boot after a miss
		r.attached, s.first = time.Now(), true
	}
	return s, nil
}

// consoleResumeStream notes when the first line arrives that the writer wrote
// after a resume. Only the console's reader calls Read.
type consoleResumeStream struct {
	io.ReadCloser
	r       *consoleResume
	partial []byte
	// first is set on a resume's console until its first Read.
	first bool
}

// consoleResumeLine is a line of consoleKVMTicker: its number, 200 digits long.
var consoleResumeLine = regexp.MustCompile(`[0-9]{200}`)

func (s *consoleResumeStream) Read(p []byte) (int, error) {
	if s.first {
		s.first = false
		s.r.mu.Lock()
		s.r.read = time.Now()
		s.r.mu.Unlock()
	}
	n, err := s.ReadCloser.Read(p)
	if n > 0 {
		s.scan(p[:n], time.Now())
	}
	return n, err
}

func (s *consoleResumeStream) scan(p []byte, arrived time.Time) {
	r := s.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cont.IsZero() || r.flood != 0 {
		s.partial = nil
		return
	}
	s.partial = append(s.partial, p...)
	for {
		line, rest, ok := bytes.Cut(s.partial, []byte("\n"))
		if !ok {
			break
		}
		s.partial = rest
		// The expression leaves only digits; a number too big is no line of
		// the writer.
		if n, err := strconv.Atoi(string(consoleResumeLine.Find(line))); err == nil && n > r.line {
			r.flood = arrived.Sub(r.cont)
			return
		}
	}
	if len(s.partial) > consoleReadSize {
		s.partial = nil // no line of the writer is that long
	}
}
