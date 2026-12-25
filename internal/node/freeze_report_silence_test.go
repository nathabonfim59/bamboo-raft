package node

// The part of the freeze report about a guest that goes silent: it answered
// before its QEMU was paused for a snapshot and nothing after that. The helper
// in the guest cannot explain it, because it is not reached either, so this
// part looks from the host: twice, 30 s apart, while the snapshot call still
// hangs. The record must tell apart
//
//   - vCPUs that do not run (their threads use no CPU time);
//   - a guest kernel that runs but hangs (SysRq on the console names the
//     blocked tasks);
//   - a healthy guest behind a vhost-vsock device of the host that did not
//     start again: QEMU stops and starts it with the VM;
//   - a healthy guest and a started device, but a notification that one of
//     them never got: the vsock rings in the guest's memory say which side
//     stopped looking.
//
// This file holds what needs no VM. Each record starts with a KVM-SILENCE
// line, which phase5-kvm-round.sh looks for.

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// silenceAfter is how long a snapshot call runs before the wrapper asks
	// whether the guest still answers, and how often it asks again. A snapshot
	// that works takes a few seconds.
	silenceAfter = 10 * time.Second
	// silenceAgain is the time from the first record to the second.
	silenceAgain = 30 * time.Second
	// silenceTries is how many pings in a row must go unanswered.
	silenceTries = 3
	// silenceConsoleMax is how much of the console's end a record holds: after
	// the SysRqs it has a stack for every CPU and every blocked task.
	silenceConsoleMax = 64 << 10
	// silenceKernelLines is how much of the host's kernel log a record holds,
	// once for its last lines and once for the earlier ones about KVM.
	silenceKernelLines = 50
	// silenceTasksWait bounds the wait for the end of SysRq t on the console.
	// The guest writes about one line a millisecond, some thousand lines.
	silenceTasksWait = 45 * time.Second
	// silenceTasksMax is more than a console log holds (DefaultConsoleLogMax).
	silenceTasksMax = 4 << 20
)

// kvmSilencePass counts the runs of TestKVMConformanceDirect in this process:
// -test.count, which the silence stage repeats it with, does not tell a test
// which run it is.
var kvmSilencePass atomic.Int64

// watchSilence asks, every c.silent, whether the guest of VM id still answers,
// until stop is closed. It returns the records of a silent guest, or nothing.
func (c *freezeReportClient) watchSilence(id string, began time.Time, stop <-chan struct{}) string {
	for {
		select {
		case <-stop:
			return ""
		case <-time.After(c.silent):
		}
		if text := c.silence(id, began, "the call still runs"); text != "" {
			return text
		}
	}
}

// silence returns the two records of VM id, or nothing when its guest answers.
// The SysRqs between them touch the guest, so the first record is complete
// before they are sent. began is when the snapshot call began.
func (c *freezeReportClient) silence(id string, began time.Time, when string) string {
	ctx, cancel := context.WithTimeout(context.Background(), c.again+2*time.Minute)
	defer cancel()
	if !c.rep.Silent(ctx, id) {
		return ""
	}
	at := func() string { return fmt.Sprintf("sandbox=%s t=+%.1fs", id, time.Since(began).Seconds()) }
	first := time.Now()
	var b strings.Builder
	fmt.Fprintf(&b, "KVM-SILENCE record=1 %s (%s)\n%s", at(), when, c.rep.Host(ctx, id, began))
	sent := at()
	if err := c.rep.SysRq(ctx, id); err != nil {
		fmt.Fprintf(&b, "KVM-SILENCE sysrq %s not sent: %v\n", sent, err)
	} else {
		fmt.Fprintf(&b, "KVM-SILENCE sysrq %s sent: 8 (log level), l (every CPU), w (blocked tasks)\n", sent)
	}
	select {
	case <-time.After(time.Until(first.Add(c.again))):
	case <-ctx.Done():
	}
	fmt.Fprintf(&b, "KVM-SILENCE record=2 %s\n%s", at(), c.rep.Host(ctx, id, began))
	silent := c.rep.Silent(ctx, id)
	// SysRq t keeps a CPU of the guest busy for seconds: after the last ping.
	sent = at()
	tasks, err := c.rep.Tasks(ctx, id)
	if err != nil {
		fmt.Fprintf(&b, "KVM-SILENCE unproven SysRq t %s: %v\n", sent, err)
	}
	fmt.Fprintf(&b, "KVM-SILENCE tasks %s\n%s", sent, tasks)
	fmt.Fprintf(&b, "KVM-SILENCE end %s still_silent=%v\n", at(), silent)
	return b.String()
}

// passLine says how old VM id is when a snapshot call of it begins, so that a
// round's log tells whether only young VMs go silent. The age is its QEMU's,
// read on the host: asking the guest would add vsock traffic right before the
// freeze. The guest's own clock starts a moment later.
func (c *freezeReportClient) passLine(id string) string {
	age := "unknown"
	if up, err := c.rep.Uptime(id); err != nil {
		age += fmt.Sprintf(" (%v)", err)
	} else {
		age = fmt.Sprintf("%.1fs", up.Seconds())
	}
	return fmt.Sprintf("KVM-SILENCE pass=%d sandbox=%s uptime=%s", c.pass, id, age)
}

// silenceTasksCut returns the answer to the last SysRq t in a console's text,
// and whether its last part, the kernel's busy workqueues, has begun.
func silenceTasksCut(console string) (text string, done bool) {
	i := strings.LastIndex(console, "sysrq: Show State\n")
	if i < 0 {
		return "", false
	}
	text = console[i:]
	return text, strings.Contains(text, "Showing busy workqueues and worker pools:")
}

// silentGuest says whether a guest is silent: tries pings in a row had no
// answer, each while QEMU did not say that the VM is paused. A snapshot pauses
// the VM while it copies the disk, which is no silence.
func silentGuest(ctx context.Context, tries int, paused func(context.Context) bool, ping func(context.Context) error) bool {
	for range tries {
		if paused(ctx) || !silenceNoAnswer(ping(ctx)) {
			return false
		}
	}
	return ctx.Err() == nil
}

// silenceNoAnswer says whether err means that nothing came back in time. A
// reset is an answer: the guest's kernel refused the port.
func silenceNoAnswer(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, syscall.ETIMEDOUT)
}

// silenceQMPClient is the part of qmp.Client a record needs.
type silenceQMPClient interface {
	Execute(ctx context.Context, command string, args, result any) error
}

// silenceQMP is what QEMU says of the VM: its run state, its vCPUs with their
// host threads (also returned, thread to index), and the state of its
// vhost-vsock device with its rings. A query QEMU does not know is one line.
// peek reads one index of a ring, for what QEMU does not tell.
func silenceQMP(ctx context.Context, q silenceQMPClient, peek silencePeek) (string, map[int]int) {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var b strings.Builder
	ask := func(command string, args, into any) bool {
		err := q.Execute(qctx, command, args, into)
		if err != nil {
			fmt.Fprintf(&b, "%s: %v\n", command, err)
		}
		return err == nil
	}
	var st struct {
		Status  string `json:"status"`
		Running bool   `json:"running"`
	}
	if ask("query-status", nil, &st) {
		fmt.Fprintf(&b, "query-status: %s (running=%v)\n", st.Status, st.Running)
	}
	vcpus := map[int]int{}
	var cpus []struct {
		Index  int `json:"cpu-index"`
		Thread int `json:"thread-id"`
	}
	if ask("query-cpus-fast", nil, &cpus) {
		for _, c := range cpus {
			vcpus[c.Thread] = c.Index
			fmt.Fprintf(&b, "query-cpus-fast: cpu %d thread %d\n", c.Index, c.Thread)
		}
	}
	var devs []struct {
		Path string `json:"path"`
		Name string `json:"name"`
	}
	if !ask("x-query-virtio", nil, &devs) {
		return b.String(), vcpus
	}
	var rings []silenceRing
	found := false
	for _, d := range devs {
		if !strings.Contains(d.Name, "vsock") {
			continue
		}
		found = true
		var dev map[string]jsontext.Value
		if ask("x-query-virtio-status", map[string]any{"path": d.Path}, &dev) {
			fmt.Fprintf(&b, "%s:%s\n", d.Name, silenceFields(dev,
				"vhost-started", "started", "vm-running", "broken", "disabled", "isr", "num-vqs", "status"))
		}
		if on, err := silenceEventIdx(dev["guest-features"]); err != nil {
			fmt.Fprintf(&b, "KVM-SILENCE unproven event-idx: %v\n", err)
		} else {
			fmt.Fprintf(&b, "%s: event-idx=%v (without it used_event and avail_event mean nothing)\n", d.Name, on)
		}
		// The host's kernel serves these two. used-idx is QEMU's own copy, from
		// when it last stopped vhost, which is the VM's last pause.
		// last-avail-idx is left out: while vhost runs QEMU 8.2 gives the
		// return code of an ioctl there, always 0.
		for queue, name := range []string{"rx", "tx"} {
			var vq map[string]jsontext.Value
			if ask("x-query-virtio-queue-status", map[string]any{"path": d.Path, "queue": queue}, &vq) {
				fmt.Fprintf(&b, "%s queue %d (%s):%s\n", d.Name, queue, name, silenceFields(vq,
					"vring-num", "used-idx", "inuse"))
			}
			r := silenceRing{name: fmt.Sprintf("ring %d (%s)", queue, name)}
			r.ask(qctx, q, d.Path, queue)
			rings = append(rings, r)
			fmt.Fprintf(&b, "%s\n", r.indexes(vq["used-idx"]))
		}
	}
	if !found {
		b.WriteString("x-query-virtio: no vsock device\n")
	}
	for _, r := range rings { // after QEMU's answers, which share one deadline
		fmt.Fprintf(&b, "%s\n", r.events(ctx, peek))
	}
	return b.String(), vcpus
}

// silenceEventIdx says whether the guest negotiated VIRTIO_RING_F_EVENT_IDX,
// from the guest-features of x-query-virtio-status.
func silenceEventIdx(features jsontext.Value) (bool, error) {
	if len(features) == 0 {
		return false, errors.New("QEMU gave no guest-features")
	}
	var f struct {
		Transports []string `json:"transports"`
	}
	if err := json.Unmarshal(features, &f); err != nil {
		return false, err
	}
	if len(f.Transports) == 0 {
		return false, errors.New("the guest-features name no transport feature")
	}
	return slices.ContainsFunc(f.Transports, func(s string) bool { return strings.HasPrefix(s, "VIRTIO_RING_F_EVENT_IDX:") }), nil
}

// silencePeek reads the 16-bit index at an address of QEMU's memory.
type silencePeek func(ctx context.Context, addr uint64) (uint16, error)

// silencePeekMem is silencePeek on mem, the /proc/<pid>/mem of a QEMU. That
// file is the guest's whole memory, so it reads 2 bytes and never more.
func silencePeekMem(ctx context.Context, asRoot bool, mem string, addr uint64) (uint16, error) {
	if addr%2 != 0 {
		return 0, fmt.Errorf("no index at the odd address %#x", addr)
	}
	out, err := silenceRun(ctx, asRoot, "dd", "if="+mem, "bs=2", "count=1", "skip="+strconv.FormatUint(addr/2, 10), "status=none")
	if err != nil {
		return 0, err
	}
	if len(out) != 2 {
		return 0, fmt.Errorf("read %d bytes at %#x, want 2", len(out), addr)
	}
	return binary.LittleEndian.Uint16([]byte(out)), nil
}

// silenceRing is one split ring between the guest and the host's vhost, as the
// guest's memory holds it now. Its indexes count up and wrap at 65536.
type silenceRing struct {
	name string

	// Of x-query-virtio-queue-element. nil: QEMU did not say.
	live struct {
		Avail struct {
			Idx *uint16 `json:"idx"` // how many buffers the guest has given
		} `json:"avail"`
		Used struct {
			Idx *uint16 `json:"idx"` // how many the host has given back
		} `json:"used"`
	}
	liveErr error

	// Of x-query-virtio-vhost-queue-status: where QEMU's memory has the ring.
	at struct {
		Avail uint64 `json:"avail"`
		Used  uint64 `json:"used"`
		Num   uint64 `json:"num"`
	}
	atErr error
}

// ask fills r from QEMU. Neither query touches a vCPU. The index is given
// because QEMU would else take one from its stale copy of the ring.
func (r *silenceRing) ask(ctx context.Context, q silenceQMPClient, path string, queue int) {
	r.liveErr = q.Execute(ctx, "x-query-virtio-queue-element", map[string]any{"path": path, "queue": queue, "index": 0}, &r.live)
	if r.liveErr == nil && (r.live.Avail.Idx == nil || r.live.Used.Idx == nil) {
		r.liveErr = errors.New("QEMU's answer lacks an index")
	}
	r.atErr = q.Execute(ctx, "x-query-virtio-vhost-queue-status", map[string]any{"path": path, "queue": queue}, &r.at)
	if r.atErr == nil && (r.at.Avail == 0 || r.at.Used == 0 || r.at.Num == 0) {
		r.atErr = errors.New("QEMU's answer lacks an address")
	}
}

// indexes is the line about what each side has done. paused is QEMU's used-idx,
// from the VM's last pause: a used.idx past it is what the host did since.
func (r *silenceRing) indexes(paused jsontext.Value) string {
	if r.liveErr != nil {
		return fmt.Sprintf("KVM-SILENCE unproven %s indexes: %v", r.name, r.liveErr)
	}
	avail, used := *r.live.Avail.Idx, *r.live.Used.Idx
	since := "unknown"
	var before uint16
	if len(paused) > 0 && json.Unmarshal(paused, &before) == nil {
		since = strconv.Itoa(int(used - before))
	}
	return fmt.Sprintf("%s: avail.idx=%d used.idx=%d used-since-pause=%s with-the-host=%d", r.name, avail, used, since, avail-used)
}

// events is the line about how far each side had looked when it last asked to
// be notified: the guest in used_event, behind the avail ring, the host in
// avail_event, behind the used ring. The distance is what came after that.
func (r *silenceRing) events(ctx context.Context, peek silencePeek) string {
	if err := cmp.Or(r.liveErr, r.atErr); err != nil {
		return fmt.Sprintf("KVM-SILENCE unproven %s events: %v", r.name, err)
	}
	usedEvent, err := peek(ctx, r.at.Avail+4+2*r.at.Num)
	if err != nil {
		return fmt.Sprintf("KVM-SILENCE unproven %s used_event: %v", r.name, err)
	}
	availEvent, err := peek(ctx, r.at.Used+4+8*r.at.Num)
	if err != nil {
		return fmt.Sprintf("KVM-SILENCE unproven %s avail_event: %v", r.name, err)
	}
	return fmt.Sprintf("%s: used_event=%d used-past-it=%d avail_event=%d avail-past-it=%d", r.name,
		usedEvent, *r.live.Used.Idx-usedEvent, availEvent, *r.live.Avail.Idx-availEvent)
}

// silenceFields renders the named fields of a QMP answer. One QEMU did not
// give says so: it must not read as false or 0.
func silenceFields(m map[string]jsontext.Value, names ...string) string {
	var b strings.Builder
	for _, name := range names {
		value := "absent"
		if v, ok := m[name]; ok {
			value = string(v)
		}
		fmt.Fprintf(&b, " %s=%s", name, value)
	}
	return b.String()
}

// silenceStat is what a record needs of a /proc stat line.
type silenceStat struct {
	comm, state  string
	utime, stime uint64 // clock ticks; a vCPU's guest time is in utime
	start        uint64 // clock ticks after the host's boot
}

func silenceParseStat(raw string) (silenceStat, bool) {
	// The comm may hold spaces and parentheses: the last ")" ends it.
	head, rest, ok := strings.CutLast(raw, ")")
	if !ok {
		return silenceStat{}, false
	}
	_, comm, _ := strings.Cut(head, "(")
	f := strings.Fields(rest)
	if len(f) < 20 {
		return silenceStat{}, false
	}
	// After the comm: state is field 3, utime 14, stime 15 and starttime 22 of
	// proc(5).
	u, uerr := strconv.ParseUint(f[11], 10, 64)
	s, serr := strconv.ParseUint(f[12], 10, 64)
	start, berr := strconv.ParseUint(f[19], 10, 64)
	return silenceStat{comm: comm, state: f[0], utime: u, stime: s, start: start}, uerr == nil && serr == nil && berr == nil
}

// silenceUptime is how long process pid has run, read under proc (/proc).
func silenceUptime(proc string, pid int) (time.Duration, error) {
	raw, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	st, ok := silenceParseStat(string(raw))
	if !ok {
		return 0, fmt.Errorf("the stat of process %d is not understood", pid)
	}
	if raw, err = os.ReadFile(filepath.Join(proc, "uptime")); err != nil {
		return 0, err
	}
	host, _, _ := strings.Cut(string(raw), " ")
	seconds, err := strconv.ParseFloat(host, 64)
	if err != nil {
		return 0, err
	}
	// A clock tick of /proc is 1/100 s, whatever the kernel's own rate.
	return time.Duration(seconds*float64(time.Second)) - time.Duration(st.start)*(time.Second/100), nil
}

// silenceThreads lists the threads of process pid under proc (/proc): state,
// CPU time and how much of it was used during wait, and what each waits for in
// the kernel. vcpus names the vCPU threads.
func silenceThreads(proc string, pid int, vcpus map[int]int, wait func()) string {
	task := filepath.Join(proc, strconv.Itoa(pid), "task")
	sample := func() (map[int]silenceStat, error) {
		entries, err := os.ReadDir(task)
		if err != nil {
			return nil, err
		}
		m := map[int]silenceStat{}
		for _, e := range entries {
			tid, err := strconv.Atoi(e.Name())
			if err != nil {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(task, e.Name(), "stat"))
			if err != nil {
				continue // the thread ended
			}
			if st, ok := silenceParseStat(string(raw)); ok {
				m[tid] = st
			}
		}
		return m, nil
	}
	before, err := sample()
	if err != nil {
		return fmt.Sprintf("threads: %v\n", err)
	}
	wait()
	after, err := sample()
	if err != nil {
		return fmt.Sprintf("threads: %v\n", err)
	}
	tids := make([]int, 0, len(after))
	for tid := range after {
		tids = append(tids, tid)
	}
	slices.Sort(tids)
	var b strings.Builder
	for _, tid := range tids {
		a := after[tid]
		old, ok := before[tid]
		if !ok {
			old = a // it began in between
		}
		name := ""
		if i, ok := vcpus[tid]; ok {
			name = fmt.Sprintf(" vCPU %d", i)
		}
		wchan, err := os.ReadFile(filepath.Join(task, strconv.Itoa(tid), "wchan"))
		if err != nil {
			wchan = []byte("unreadable")
		}
		fmt.Fprintf(&b, "tid %d%s (%s) state=%s utime=%d+%d stime=%d+%d wchan=%s\n", tid, name, a.comm, a.state,
			old.utime, a.utime-old.utime, old.stime, a.stime-old.stime, strings.TrimSpace(string(wchan)))
	}
	return b.String()
}

// silenceHost is the load, the pressure and the free memory of the host, read
// under proc (/proc).
func silenceHost(proc string) string {
	var b strings.Builder
	for _, name := range []string{"loadavg", "pressure/cpu", "pressure/io", "pressure/memory", "meminfo"} {
		raw, err := os.ReadFile(filepath.Join(proc, name))
		if err != nil {
			fmt.Fprintf(&b, "/proc/%s: %v\n", name, err)
			continue
		}
		for line := range strings.Lines(string(raw)) {
			if name == "meminfo" && !strings.HasPrefix(line, "Mem") {
				continue
			}
			fmt.Fprintf(&b, "/proc/%s: %s\n", name, strings.TrimSpace(line))
		}
	}
	return b.String()
}

// silenceRun runs a command that only reads, for at most 5 s, and returns its
// output. asRoot goes through sudo -n, which never asks: a machine that
// refuses it costs a record that part and nothing else. timeout runs inside
// sudo, because a test that is not root cannot kill what sudo started.
func silenceRun(ctx context.Context, asRoot bool, argv ...string) (string, error) {
	argv = append([]string{"timeout", "--kill-after=1", "5"}, argv...)
	if asRoot && os.Geteuid() != 0 {
		argv = append([]string{"sudo", "-n"}, argv...)
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		line, _, _ := strings.Cut(strings.TrimSpace(string(out)), "\n")
		return "", fmt.Errorf("%w: %s", err, line)
	}
	return string(out), nil
}

// silenceStacks is the kernel stack of every thread of process pid. Only root
// reads them. A thread that ends meanwhile must not cost the others' stacks.
func silenceStacks(ctx context.Context, pid int) string {
	out, err := silenceRun(ctx, true, "sh", "-c",
		fmt.Sprintf(`for t in /proc/%d/task/*; do echo "stack of tid ${t##*/}"; cat "$t/stack"; done; exit 0`, pid))
	if err != nil {
		return fmt.Sprintf("refused: %v\n", err)
	}
	return out
}

// silenceKernelLog is what the host's kernel said, cut by silenceKernelCut.
func silenceKernelLog(ctx context.Context) string {
	out, err := silenceRun(ctx, false, "dmesg")
	if err != nil {
		if out, err = silenceRun(ctx, true, "dmesg"); err != nil {
			return fmt.Sprintf("refused: %v\n", err)
		}
	}
	return silenceKernelCut(out, silenceKernelLines)
}

var silenceKernelWords = regexp.MustCompile(`(?i)kvm|vhost|vsock`)

// silenceKernelCut keeps the last n lines of a kernel log and, before them, the
// last n of the earlier lines about KVM, vhost and vsock.
func silenceKernelCut(log string, n int) string {
	lines := slices.Collect(strings.Lines(log))
	tail := lines[max(0, len(lines)-n):]
	var about []string
	for _, line := range lines[:len(lines)-len(tail)] {
		if silenceKernelWords.MatchString(line) {
			about = append(about, line)
		}
	}
	about = about[max(0, len(about)-n):]
	return fmt.Sprintf("earlier lines about kvm, vhost and vsock: %d\n", len(about)) + strings.Join(about, "") +
		fmt.Sprintf("last lines: %d\n", len(tail)) + strings.Join(tail, "")
}

var silenceSecretWords = regexp.MustCompile(`(?i)secret|passw|token=`)

// silenceFilter drops the text of every line that may name a secret.
func silenceFilter(text string) string {
	var b strings.Builder
	for line := range strings.Lines(text) {
		if silenceSecretWords.MatchString(line) {
			line = "[a line that may hold a secret]\n"
		}
		b.WriteString(line)
	}
	return b.String()
}

// silenceQEMUStderr is the end of what QEMU wrote on its stderr, where it says
// that vhost-vsock did not start. The node keeps it and reports it only when
// QEMU ends. Package qemu has no accessor because production has no use for one
// while QEMU runs, and the search for a silence must not change production code
// before its cause is known, so this reads the unexported field.
// TestSilenceQEMUStderr fails when the field moves. If the cause is in QEMU, an
// accessor comes with the fix and replaces this.
func silenceQEMUStderr(proc VMProcess) (string, error) {
	p, ok := proc.(*qemu.Process)
	if !ok || p == nil {
		return "", errors.New("not a QEMU this node started")
	}
	f := reflect.ValueOf(p).Elem().FieldByName("stderr")
	if !f.IsValid() || f.Kind() != reflect.Pointer {
		return "", errors.New("qemu.Process has no stderr buffer")
	}
	if f.IsNil() {
		return "", nil
	}
	s, ok := reflect.NewAt(f.Type(), f.Addr().UnsafePointer()).Elem().Interface().(fmt.Stringer)
	if !ok {
		return "", errors.New("the stderr buffer of qemu.Process is no fmt.Stringer")
	}
	return s.String(), nil
}

// kvmSnapshotTrace keeps what the node of a test knows of its snapshots: when
// the guest answered the first Freeze, and the node's WARN lines, which name
// the step a failed snapshot was at. A nil trace says that there is none.
type kvmSnapshotTrace struct {
	mu     sync.Mutex
	frozen time.Time
	warns  []byte
	bad    []string
}

// configure makes the node of cfg report to tr.
func (tr *kvmSnapshotTrace) configure(cfg *Config) {
	cfg.Log = slog.New(slog.NewTextHandler(tr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	cfg.afterSnapshotFreeze = func(context.Context) error {
		tr.mu.Lock()
		defer tr.mu.Unlock()
		tr.frozen = time.Now()
		return nil
	}
}

// Write takes one record of the node's log. It keeps the last 16 KiB, and every
// record that Bad returns.
func (tr *kvmSnapshotTrace) Write(p []byte) (int, error) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.warns = append(tr.warns, p...)
	tr.warns = tr.warns[max(0, len(tr.warns)-16<<10):]
	s := string(p)
	if strings.Contains(s, ringCappedLog) || strings.Contains(s, "node: snapshot failed") && strings.Contains(s, " rpc=SaveSnapshot ") {
		tr.bad = append(tr.bad, strings.TrimSpace(s))
	}
	return len(p), nil
}

// Bad returns the node's WARN lines that no working run has: a guest that had
// its ring fills and is silent again, and a SaveSnapshot that failed.
func (tr *kvmSnapshotTrace) Bad() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.bad)
}

// Warns returns the node's WARN lines.
func (tr *kvmSnapshotTrace) Warns() string {
	if tr == nil {
		return "not kept\n"
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return string(tr.warns)
}

// Freeze says whether the guest answered the first Freeze of the snapshot call
// that began at began. The guest answers after its FIFREEZE returned.
func (tr *kvmSnapshotTrace) Freeze(began time.Time) string {
	if tr == nil {
		return "not traced"
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if tr.frozen.Before(began) {
		return "no answer since the call began (only a SaveSnapshot tells)"
	}
	return fmt.Sprintf("answered %.1fs after the call began: FIFREEZE had returned", tr.frozen.Sub(began).Seconds())
}

// --- an Exec without a deadline ----------------------------------------------

// kvmExecGrace is what an Exec without a deadline gets on top of its
// timeout_seconds, which only the guest enforces.
const kvmExecGrace = 2 * time.Minute

// kvmBoundExec gives an Exec whose caller set no deadline one: its
// timeout_seconds and grace. A silent guest would else hold the test until the
// binary's limit.
func kvmBoundExec(ctx context.Context, in *nodev1.ExecRequest, grace time.Duration,
	call func(context.Context) (grpc.ServerStreamingClient[nodev1.ExecEvent], error)) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	if _, ok := ctx.Deadline(); ok {
		return call(ctx)
	}
	limit := time.Duration(in.GetTimeoutSeconds())*time.Second + grace
	ctx, cancel := context.WithTimeout(ctx, limit)
	s := &kvmBoundStream{ctx: ctx, cancel: cancel, id: in.GetSandboxId(), limit: limit}
	st, err := call(ctx)
	if err != nil {
		return nil, s.end(err)
	}
	s.ServerStreamingClient = st
	return s, nil
}

// kvmBoundStream is the stream of an Exec with a deadline from kvmBoundExec.
type kvmBoundStream struct {
	grpc.ServerStreamingClient[nodev1.ExecEvent]
	ctx    context.Context
	cancel context.CancelFunc
	id     string
	limit  time.Duration
}

// Recv returns the next event; the end of the stream frees the deadline.
func (s *kvmBoundStream) Recv() (*nodev1.ExecEvent, error) {
	ev, err := s.ServerStreamingClient.Recv()
	if err != nil {
		return nil, s.end(err)
	}
	return ev, nil
}

// end frees the deadline and names the call when it was the deadline that
// ended it. The node has the same deadline and may say so a moment before the
// context here ends.
func (s *kvmBoundStream) end(err error) error {
	deadline, _ := s.ctx.Deadline()
	late := status.Code(err) == codes.DeadlineExceeded && time.Until(deadline) < time.Second
	s.cancel()
	if !late {
		return err
	}
	return status.Errorf(codes.DeadlineExceeded,
		"kvm test: Exec in %s did not end within %v (timeout_seconds and a grace): the guest or the node is silent: %v", s.id, s.limit, err)
}

// Exec calls through, with a deadline when the caller set none.
func (c *freezeReportClient) Exec(ctx context.Context, in *nodev1.ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
	return kvmBoundExec(ctx, in, c.execGrace, func(ctx context.Context) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
		return c.NodeClient.Exec(ctx, in, opts...)
	})
}

// --- unit cases ----------------------------------------------------------------

// TestOutkFollowLinkWait: a call to a node without a link ends, by name, also
// when its caller set no deadline; an earlier deadline of the caller stays the
// caller's. The outer deadlines only keep a broken bound from hanging the test.
func TestOutkFollowLinkWait(t *testing.T) {
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		name           string
		linkWait, call time.Duration
		want           string
	}{
		{"the bound names the call", 50 * time.Millisecond, 10 * time.Second, "outk: GetVM: node gone had no link for 50ms"},
		{"the caller's deadline is earlier", 10 * time.Second, 50 * time.Millisecond, context.DeadlineExceeded.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), tc.call)
			defer cancel()
			f := &outkFollow{hub: hub, nodeID: "gone", linkWait: tc.linkWait}
			_, err := f.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: "bx_aaaaaaaa"})
			if err == nil || err.Error() != tc.want {
				t.Fatalf("GetVM without a link = %v, want %q", err, tc.want)
			}
		})
	}
}

// silenceExecNode is a node whose Exec never ends, except the command "true".
type silenceExecNode struct {
	nodev1.UnimplementedNodeServer
}

func (silenceExecNode) Exec(req *nodev1.ExecRequest, st grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	if err := st.Send(&nodev1.ExecEvent{Event: &nodev1.ExecEvent_Started_{Started: &nodev1.ExecEvent_Started{Pid: 1}}}); err != nil {
		return err
	}
	if req.GetCommand() == "true" {
		return st.Send(&nodev1.ExecEvent{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: new(int32(0))}}})
	}
	<-st.Context().Done()
	return status.FromContextError(st.Context().Err()).Err()
}

// TestKVMBoundExec: over a real link to a node that never ends a command, an
// Exec without a deadline ends after its timeout_seconds and the grace, by
// name, through both test clients; a caller's own deadline and a command that
// ends are left alone.
func TestKVMBoundExec(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, log)
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	nodev1.RegisterNodeServer(srv, silenceExecNode{})
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	t.Cleanup(cancel)
	wg.Go(func() { _ = hub.Serve(ctx, ln) })
	wg.Go(func() {
		_ = nodelink.Serve(ctx, nodelink.DialConfig{Addr: ln.Addr().String(), NodeID: "silent", Token: "test-token", Log: log,
			MinBackoff: 50 * time.Millisecond, MaxBackoff: 200 * time.Millisecond}, srv)
	})
	link := waitSilentLink(t, hub)

	const grace = 200 * time.Millisecond
	follow := &outkFollow{hub: hub, nodeID: "silent", execGrace: grace}
	wrapped := newFreezeReportClient(link.Client, &freezeReportFakeGuest{}, t.Logf)
	wrapped.execGrace = grace
	for _, client := range []struct {
		name string
		c    nodev1.NodeClient
	}{{"outkFollow", follow}, {"freezeReportClient", wrapped}} {
		for _, tc := range []struct {
			name     string
			command  string
			seconds  uint32
			deadline time.Duration // the caller's, 0: none
			want     string        // of the error, "": none
			not      string
		}{
			{"no deadline", "sleep", 0, 0, "Exec in bx_aaaaaaaa did not end within 200ms", ""},
			{"no deadline and timeout_seconds", "sleep", 1, 0, "Exec in bx_aaaaaaaa did not end within 1.2s", ""},
			{"the caller's deadline", "sleep", 0, 100 * time.Millisecond, "DeadlineExceeded", "did not end within"},
			{"a command that ends", "true", 0, 0, "", ""},
		} {
			t.Run(client.name+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				if tc.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				done := make(chan error, 1)
				go func() {
					_, err := nodetest.Exec(ctx, client.c, &nodev1.ExecRequest{SandboxId: "bx_aaaaaaaa", Command: tc.command, TimeoutSeconds: tc.seconds})
					done <- err
				}()
				select {
				case err := <-done:
					if tc.want == "" && err != nil {
						t.Fatalf("Exec = %v, want no error", err)
					}
					if tc.want != "" && (status.Code(err) != codes.DeadlineExceeded || !strings.Contains(err.Error(), tc.want)) {
						t.Fatalf("Exec = %v, want DeadlineExceeded with %q", err, tc.want)
					}
					if tc.not != "" && strings.Contains(err.Error(), tc.not) {
						t.Fatalf("Exec = %v: the caller's own deadline was renamed", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("an Exec without a deadline still runs after 10s")
				}
			})
		}
	}
}

func waitSilentLink(t *testing.T, hub *nodelink.Hub) *nodelink.Link {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	link, err := hub.Wait(ctx, "silent")
	if err != nil {
		t.Fatalf("the node never connected: %v", err)
	}
	return link
}

// TestFreezeReportSilence: a guest that stops answering during a snapshot gives
// two records with the SysRqs between them, whatever the call returns; one that
// answers, however slowly, gives none.
func TestFreezeReportSilence(t *testing.T) {
	freezeErr := errors.New("verify freeze lease: DeadlineExceeded")
	const id = "bx_aaaaaaaa"
	for _, tc := range []struct {
		name   string
		silent bool
		takes  time.Duration
		err    error
		want   string // what was done to the guest, in order
		when   string
	}{
		{"silent while the call hangs", true, 400 * time.Millisecond, freezeErr, "host,sysrq,host,tasks", "the call still runs"},
		{"silent, and the call failed before the first look", true, 0, freezeErr, "host,sysrq,host,tasks", "the call has failed"},
		{"silent for a while in a call that works", true, 400 * time.Millisecond, nil, "host,sysrq,host,tasks", "the call still runs"},
		{"slow but answering", false, 400 * time.Millisecond, freezeErr, "", ""},
		{"a snapshot that works", true, 0, nil, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			guest := &freezeReportFakeGuest{silent: tc.silent}
			node := &freezeReportFakeNode{state: nodev1.VMState_VM_STATE_READY, run: func() error {
				time.Sleep(tc.takes)
				return tc.err
			}}
			var logs []string
			c := newFreezeReportClient(node, guest, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
			c.silent, c.again = 50*time.Millisecond, 150*time.Millisecond
			if _, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: id}); !errors.Is(err, tc.err) {
				t.Fatalf("the call's error changed: %v", err)
			}
			if got := strings.Join(guest.did(), ","); got != tc.want {
				t.Fatalf("a guest with silent=%v: did %q, want %q", tc.silent, got, tc.want)
			}
			text := strings.Join(logs, "\n")
			if tc.want == "" {
				if strings.Contains(text, "KVM-SILENCE") {
					t.Fatalf("a record without a silence: %s", text)
				}
				return
			}
			rest := text
			for _, want := range []string{"KVM-SILENCE record=1 sandbox=" + id + " t=+", tc.when, "host record 1",
				"KVM-SILENCE sysrq sandbox=" + id, "sent: 8", "KVM-SILENCE record=2 sandbox=" + id, "host record 2",
				"KVM-SILENCE tasks sandbox=" + id, "tasks of the guest", "KVM-SILENCE end sandbox=" + id, "still_silent=true"} {
				var ok bool
				if _, rest, ok = strings.Cut(rest, want); !ok {
					t.Fatalf("the log lacks %q, or not in this order:\n%s", want, text)
				}
			}
			if gap := guest.hostGap(); gap < c.again {
				t.Fatalf("the second record came %v after the first, want at least %v", gap, c.again)
			}
		})
	}
}

// TestFreezeReportSilenceWithoutTasks: a SysRq t without an end is named, what
// came of it is kept, and the record still ends.
func TestFreezeReportSilenceWithoutTasks(t *testing.T) {
	c := newFreezeReportClient(nil, &freezeReportFakeGuest{silent: true, tasksErr: errors.New("no end")}, t.Logf)
	c.again = time.Millisecond
	rest := c.silence("bx_aaaaaaaa", time.Now(), "x")
	for _, want := range []string{"KVM-SILENCE unproven SysRq t sandbox=bx_aaaaaaaa t=+", ": no end\n", "tasks of the guest\n", "KVM-SILENCE end "} {
		var ok bool
		if _, rest, ok = strings.Cut(rest, want); !ok {
			t.Fatalf("the record lacks %q, or not in this order", want)
		}
	}
}

// TestFreezeReportPassLine: in a counted pass every snapshot call logs the
// VM's age once, whatever becomes of it; elsewhere none does.
func TestFreezeReportPassLine(t *testing.T) {
	for _, tc := range []struct {
		name string
		pass int64
		err  error
		want string // of each call
	}{
		{"counted", 7, nil, "KVM-SILENCE pass=7 sandbox=bx_aaaaaaaa uptime=12.3s"},
		{"the age cannot be read", 7, errors.New("gone"), "KVM-SILENCE pass=7 sandbox=bx_aaaaaaaa uptime=unknown (gone)"},
		{"not counted", 0, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &freezeReportFakeNode{state: nodev1.VMState_VM_STATE_READY, run: func() error { return errors.New("disk full") }}
			var logs, want []string
			c := newFreezeReportClient(node, &freezeReportFakeGuest{uptimeErr: tc.err}, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
			c.pass = tc.pass
			for range 2 {
				if _, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"}); err == nil {
					t.Fatal("the call's error was lost")
				}
				if tc.want != "" {
					want = append(want, tc.want)
				}
			}
			if !slices.Equal(logs, want) {
				t.Fatalf("logged %q, want %q", logs, want)
			}
		})
	}
}

func TestSilenceTasksCut(t *testing.T) {
	const older = "[ 1.0] sysrq: Show State\n[ 1.1] task:old state:S\n[ 1.2] Showing busy workqueues and worker pools:\n"
	const blocked = "[ 2.0] sysrq: Show Blocked State\n[ 2.1] task:x state:D\n"
	const newer = "sysrq: Show State\n[ 3.1] task:new state:S\n"
	const end = "[ 3.2] Showing busy workqueues and worker pools:\n[ 3.3] workqueue virtio_vsock: flags=0x0\n"
	for _, tc := range []struct {
		name, console, want string
		done                bool
	}{
		{"nothing", "noise\n" + blocked, "", false},
		{"still being written", "noise\n" + blocked + "[ 3.0] " + newer, newer, false},
		{"complete", blocked + "[ 3.0] " + newer + end, newer + end, true},
		{"the end of an older answer does not count", older + "[ 3.0] " + newer, newer, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, done := silenceTasksCut(tc.console); got != tc.want || done != tc.done {
				t.Fatalf("cut = %q, done %v; want %q, %v", got, done, tc.want, tc.done)
			}
		})
	}
}

// TestSilentGuest: only unanswered pings on a VM that is not paused count, and
// all of them must be.
func TestSilentGuest(t *testing.T) {
	late := &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ETIMEDOUT)}
	reset := &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNRESET)}
	for _, tc := range []struct {
		name     string
		pings    []error
		pausedAt int // the look that finds the VM paused, -1: none
		want     bool
	}{
		{"no answer at all", []error{late, context.DeadlineExceeded, os.ErrDeadlineExceeded}, -1, true},
		{"the last ping is answered", []error{late, late, nil}, -1, false},
		{"answers at once", []error{nil}, -1, false},
		{"a reset is an answer", []error{late, late, reset}, -1, false},
		{"paused for the copy", []error{late, late, late}, 0, false},
		{"paused at the last look", []error{late, late, late}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			looks, pings := 0, 0
			got := silentGuest(t.Context(), 3, func(context.Context) bool {
				looks++
				return looks-1 == tc.pausedAt
			}, func(context.Context) error {
				pings++
				return tc.pings[pings-1]
			})
			if got != tc.want {
				t.Fatalf("silentGuest = %v after %d pings, want %v", got, pings, tc.want)
			}
		})
	}
}

// silenceFakeQMP answers commands with canned JSON; one it lacks is unknown.
// "command 1" is the answer for queue 1 alone.
type silenceFakeQMP map[string]string

func (q silenceFakeQMP) Execute(_ context.Context, command string, args, result any) error {
	a, _ := args.(map[string]any)
	if _, ok := a["index"]; !ok && command == "x-query-virtio-queue-element" {
		return errors.New("asked without an index")
	}
	answer, ok := q[fmt.Sprintf("%s %v", command, a["queue"])]
	if !ok {
		answer, ok = q[command]
	}
	if !ok {
		return fmt.Errorf("CommandNotFound: The command %s has not been found", command)
	}
	return json.Unmarshal([]byte(answer), result)
}

func TestSilenceQMP(t *testing.T) {
	full := silenceFakeQMP{
		"query-status":    `{"status":"running","running":true,"singlestep":false}`,
		"query-cpus-fast": `[{"cpu-index":0,"thread-id":71,"qom-path":"/a","target":"x86_64"},{"cpu-index":1,"thread-id":72,"qom-path":"/b","target":"x86_64"}]`,
		"x-query-virtio":  `[{"path":"/machine/net","name":"virtio-net"},{"path":"/machine/vsock","name":"vhost-vsock"}]`,
		// vm-running is left out: it must not read as false.
		"x-query-virtio-status":       `{"name":"vhost-vsock","vhost-started":false,"started":true,"broken":false,"disabled":false,"isr":1,"num-vqs":3,"status":{"statuses":["DRIVER_OK"]}}`,
		"x-query-virtio-queue-status": `{"name":"vhost-vsock","queue-index":0,"vring-num":128,"last-avail-idx":0,"used-idx":9,"inuse":0}`,
	}
	noPeek := func(context.Context, uint64) (uint16, error) { return 0, errors.New("not to be asked") }
	text, vcpus := silenceQMP(t.Context(), full, noPeek)
	for _, want := range []string{
		"query-status: running (running=true)\n",
		"query-cpus-fast: cpu 0 thread 71\n", "query-cpus-fast: cpu 1 thread 72\n",
		"vhost-vsock: vhost-started=false started=true vm-running=absent broken=false",
		"vhost-vsock queue 0 (rx): vring-num=128 used-idx=9 inuse=0\n",
		"vhost-vsock queue 1 (tx): ",
		// This QEMU has none of the ring queries: each part says so.
		"KVM-SILENCE unproven event-idx: QEMU gave no guest-features\n",
		"KVM-SILENCE unproven ring 0 (rx) indexes: CommandNotFound", "KVM-SILENCE unproven ring 1 (tx) events: CommandNotFound",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("the record lacks %q:\n%s", want, text)
		}
	}
	if len(vcpus) != 2 || vcpus[71] != 0 || vcpus[72] != 1 {
		t.Errorf("vCPU threads = %v, want 71 for 0 and 72 for 1", vcpus)
	}

	// An older QEMU without the virtio queries still gives the rest.
	text, _ = silenceQMP(t.Context(), silenceFakeQMP{"query-status": full["query-status"], "query-cpus-fast": full["query-cpus-fast"]}, noPeek)
	if !strings.Contains(text, "query-status: running") || !strings.Contains(text, "x-query-virtio: CommandNotFound") {
		t.Errorf("without the virtio queries:\n%s", text)
	}
}

// TestSilenceRings: the live indexes of both rings with their distances, which
// wrap at 65536, and the two event indexes from behind the rings. A part that
// is missing is named, never 0, and costs only itself.
func TestSilenceRings(t *testing.T) {
	const eventIdx = "VIRTIO_RING_F_EVENT_IDX: Used & avail. event fields enabled"
	rings := func(change map[string]string) silenceFakeQMP {
		q := silenceFakeQMP{
			"query-status":          `{"status":"running","running":true}`,
			"query-cpus-fast":       `[]`,
			"x-query-virtio":        `[{"path":"/machine/vsock","name":"vhost-vsock"}]`,
			"x-query-virtio-status": `{"guest-features":{"transports":["VIRTIO_F_VERSION_1: v1","` + eventIdx + `"],"dev-features":[]}}`,
			// The host has used 3 more rx buffers since the pause, past the wrap.
			"x-query-virtio-queue-status 0":  `{"vring-num":128,"used-idx":65534,"inuse":0}`,
			"x-query-virtio-queue-element 0": `{"name":"vhost-vsock","index":5,"descs":[],"avail":{"flags":0,"idx":120,"ring":5},"used":{"flags":0,"idx":1}}`,
			// The guest has sent 2 packets the host did not take.
			"x-query-virtio-queue-status 1":       `{"vring-num":128,"used-idx":787,"inuse":0}`,
			"x-query-virtio-queue-element 1":      `{"name":"vhost-vsock","index":6,"descs":[],"avail":{"flags":0,"idx":789,"ring":6},"used":{"flags":0,"idx":787}}`,
			"x-query-virtio-vhost-queue-status 0": `{"name":"vhost-vsock","kick":0,"call":0,"desc":4096,"avail":8192,"used":12288,"num":128}`,
			"x-query-virtio-vhost-queue-status 1": `{"name":"vhost-vsock","kick":0,"call":0,"desc":20480,"avail":24576,"used":28672,"num":128}`,
		}
		for command, answer := range change {
			if q[command] = answer; answer == "" {
				delete(q, command)
			}
		}
		return q
	}
	// used_event is at avail+4+2*128, avail_event at used+4+8*128.
	memory := map[uint64]uint16{8452: 65534, 13316: 120, 24836: 787, 29700: 787}
	const (
		rx       = "ring 0 (rx): avail.idx=120 used.idx=1 used-since-pause=3 with-the-host=119\n"
		tx       = "ring 1 (tx): avail.idx=789 used.idx=787 used-since-pause=0 with-the-host=2\n"
		rxEvents = "ring 0 (rx): used_event=65534 used-past-it=3 avail_event=120 avail-past-it=0\n"
		txEvents = "ring 1 (tx): used_event=787 used-past-it=0 avail_event=787 avail-past-it=2\n"
	)
	for _, tc := range []struct {
		name   string
		change map[string]string
		lost   uint64 // the address that cannot be read
		want   []string
	}{
		{"all of it", nil, 0, []string{"vhost-vsock: event-idx=true ", rx, tx, rxEvents, txEvents}},
		{"EVENT_IDX not negotiated", map[string]string{"x-query-virtio-status": `{"guest-features":{"transports":["VIRTIO_F_VERSION_1: v1"]}}`}, 0,
			[]string{"vhost-vsock: event-idx=false ", rx, tx, rxEvents, txEvents}},
		{"features without a list", map[string]string{"x-query-virtio-status": `{"guest-features":{}}`}, 0,
			[]string{"KVM-SILENCE unproven event-idx: the guest-features name no transport feature\n", rx, tx, rxEvents, txEvents}},
		{"an answer without used", map[string]string{"x-query-virtio-queue-element 0": `{"avail":{"idx":120}}`}, 0,
			[]string{"KVM-SILENCE unproven ring 0 (rx) indexes: QEMU's answer lacks an index\n", tx,
				"KVM-SILENCE unproven ring 0 (rx) events: QEMU's answer lacks an index\n", txEvents}},
		{"no index from the pause", map[string]string{"x-query-virtio-queue-status 1": ""}, 0,
			[]string{rx, "ring 1 (tx): avail.idx=789 used.idx=787 used-since-pause=unknown with-the-host=2\n", rxEvents, txEvents}},
		{"no address", map[string]string{"x-query-virtio-vhost-queue-status 1": `{"avail":24576,"num":128}`}, 0,
			[]string{rx, tx, rxEvents, "KVM-SILENCE unproven ring 1 (tx) events: QEMU's answer lacks an address\n"}},
		{"used_event cannot be read", nil, 8452,
			[]string{rx, tx, "KVM-SILENCE unproven ring 0 (rx) used_event: refused\n", txEvents}},
		{"avail_event cannot be read", nil, 29700,
			[]string{rx, tx, rxEvents, "KVM-SILENCE unproven ring 1 (tx) avail_event: refused\n"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			text, _ := silenceQMP(t.Context(), rings(tc.change), func(_ context.Context, addr uint64) (uint16, error) {
				reads++
				v, ok := memory[addr]
				if !ok {
					t.Errorf("read at %d, where no index is", addr)
				}
				if addr == tc.lost {
					return 0, errors.New("refused")
				}
				return v, nil
			})
			rest := text
			for _, want := range tc.want {
				var ok bool
				if _, rest, ok = strings.Cut(rest, want); !ok {
					t.Fatalf("the record lacks %q, or not in this order:\n%s", want, text)
				}
			}
			if reads > 4 {
				t.Errorf("%d reads of QEMU's memory, want at most 4", reads)
			}
		})
	}
}

// TestSilencePeekMem reads one index of a planted memory file, and exactly it.
func TestSilencePeekMem(t *testing.T) {
	mem := filepath.Join(t.TempDir(), "mem")
	if err := os.WriteFile(mem, []byte{1, 2, 3, 4, 0x34, 0x12, 7, 8, 9}, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := silencePeekMem(t.Context(), false, mem, 4); err != nil || got != 0x1234 {
		t.Errorf("the index at 4 = %#x, %v; want 0x1234", got, err)
	}
	for name, addr := range map[string]uint64{"odd": 5, "half behind the end": 8, "behind the end": 64} {
		if got, err := silencePeekMem(t.Context(), false, mem, addr); err == nil {
			t.Errorf("%s: the index at %d = %#x, want an error", name, addr, got)
		}
	}
	if _, err := silencePeekMem(t.Context(), false, mem+"-gone", 4); err == nil {
		t.Error("a memory that is gone gave an index")
	}
}

// TestSilenceProc reads a planted /proc.
func TestSilenceProc(t *testing.T) {
	proc := t.TempDir()
	plant := func(name, text string) {
		t.Helper()
		p := filepath.Join(proc, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	stat := func(tid int, comm, state string, utime, stime int) string {
		return fmt.Sprintf("%d (%s) %s 1 70 70 0 -1 0 0 0 0 0 %d %d 0 0 20 0 3 0 100 0 0\n", tid, comm, state, utime, stime)
	}
	plant("70/task/70/stat", stat(70, "qemu (x)", "S", 5, 6))
	plant("70/task/70/wchan", "do_sys_poll")
	plant("70/task/71/stat", stat(71, "CPU 0/KVM", "S", 100, 20))
	plant("70/task/71/wchan", "kvm_vcpu_block")
	plant("70/task/72/stat", stat(72, "CPU 1/KVM", "R", 200, 30)) // no wchan
	got := silenceThreads(proc, 70, map[int]int{71: 0, 72: 1}, func() {
		plant("70/task/72/stat", stat(72, "CPU 1/KVM", "R", 290, 33))
	})
	want := "tid 70 (qemu (x)) state=S utime=5+0 stime=6+0 wchan=do_sys_poll\n" +
		"tid 71 vCPU 0 (CPU 0/KVM) state=S utime=100+0 stime=20+0 wchan=kvm_vcpu_block\n" +
		"tid 72 vCPU 1 (CPU 1/KVM) state=R utime=200+90 stime=30+3 wchan=unreadable\n"
	if got != want {
		t.Errorf("threads:\n%swant:\n%s", got, want)
	}
	if got := silenceThreads(proc, 99, nil, func() {}); !strings.HasPrefix(got, "threads: ") {
		t.Errorf("a process that is gone = %q", got)
	}

	// The process began 100 ticks, 1 s, after the host.
	plant("70/stat", stat(70, "qemu (x)", "S", 5, 6))
	if up, err := silenceUptime(proc, 70); err == nil {
		t.Errorf("an uptime without the host's: %v", up)
	}
	plant("uptime", "13.40 99.00\n")
	if up, err := silenceUptime(proc, 70); err != nil || up.Round(time.Millisecond) != 12400*time.Millisecond {
		t.Errorf("uptime = %v, %v; want 12.4s", up, err)
	}
	if up, err := silenceUptime(proc, 99); err == nil {
		t.Errorf("the uptime of a process that is gone = %v", up)
	}

	plant("loadavg", "1.00 2.00 3.00 1/200 99\n")
	plant("pressure/cpu", "some avg10=1.50 avg60=0.00 avg300=0.00 total=1\n")
	plant("pressure/io", "some avg10=2.50 avg60=0.00 avg300=0.00 total=1\nfull avg10=0.50 avg60=0.00 avg300=0.00 total=1\n")
	plant("meminfo", "MemTotal: 100 kB\nMemFree: 10 kB\nMemAvailable: 50 kB\nBuffers: 1 kB\n")
	got = silenceHost(proc) // without pressure/memory
	for _, want := range []string{"/proc/loadavg: 1.00 2.00 3.00", "/proc/pressure/cpu: some avg10=1.50", "/proc/pressure/io: full avg10=0.50",
		"/proc/pressure/memory: open ", "/proc/meminfo: MemFree: 10 kB", "/proc/meminfo: MemAvailable: 50 kB"} {
		if !strings.Contains(got, want) {
			t.Errorf("the host's state lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "Buffers") {
		t.Errorf("the host's state has the whole meminfo:\n%s", got)
	}
}

func TestSilenceKernelCut(t *testing.T) {
	log := "[1] kvm: one\n[2] usb: two\n[3] vhost: three\n[4] KVM: four\n[5] eth: five\n[6] kvm: six\n"
	want := "earlier lines about kvm, vhost and vsock: 2\n[3] vhost: three\n[4] KVM: four\nlast lines: 2\n[5] eth: five\n[6] kvm: six\n"
	if got := silenceKernelCut(log, 2); got != want {
		t.Errorf("cut = %q, want %q", got, want)
	}
	if got := silenceKernelCut("", 2); got != "earlier lines about kvm, vhost and vsock: 0\nlast lines: 0\n" {
		t.Errorf("an empty log = %q", got)
	}
}

func TestSilenceFilter(t *testing.T) {
	in := "a line\nPassword: hunter2\nurl?token=abc\nMY_SECRET x\nlast"
	want := "a line\n" + strings.Repeat("[a line that may hold a secret]\n", 3) + "last"
	if got := silenceFilter(in); got != want {
		t.Errorf("filtered = %q, want %q", got, want)
	}
}

// TestSilenceQEMUStderr keeps the field that silenceQEMUStderr reads in place.
func TestSilenceQEMUStderr(t *testing.T) {
	if got, err := silenceQEMUStderr(&qemu.Process{}); err != nil || got != "" {
		t.Errorf("a QEMU that wrote nothing = %q, %v", got, err)
	}
	if _, err := silenceQEMUStderr(&fakeProcess{}); err == nil {
		t.Error("another process gave a stderr")
	}
}

func TestKVMSnapshotTrace(t *testing.T) {
	var none *kvmSnapshotTrace
	if none.Freeze(time.Now()) != "not traced" || none.Warns() != "not kept\n" {
		t.Error("a nil trace speaks")
	}
	tr := &kvmSnapshotTrace{}
	var cfg Config
	tr.configure(&cfg)
	began := time.Now()
	if got := tr.Freeze(began); !strings.HasPrefix(got, "no answer since the call began") {
		t.Errorf("before the Freeze: %q", got)
	}
	if err := cfg.afterSnapshotFreeze(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := tr.Freeze(began); !strings.HasSuffix(got, "FIFREEZE had returned") {
		t.Errorf("after the Freeze: %q", got)
	}
	cfg.Log.Info("quiet")
	cfg.Log.Warn("node: snapshot failed", "step", "verify-lease")
	if got := tr.Warns(); !strings.Contains(got, "step=verify-lease") || strings.Contains(got, "quiet") {
		t.Errorf("kept lines = %q, want the WARN only", got)
	}
	cfg.Log.Warn("node: snapshot failed", "rpc", "SnapshotVM", "sandbox", "a")
	cfg.Log.Warn(ringFilledLog, "sandbox", "b")
	if got := tr.Bad(); len(got) != 0 {
		t.Errorf("bad lines = %q, want none", got)
	}
	cfg.Log.Warn("node: snapshot failed", "rpc", "SaveSnapshot", "sandbox", "c")
	cfg.Log.Warn(ringCappedLog, "sandbox", "d")
	if got := tr.Bad(); len(got) != 2 || !strings.HasSuffix(got[0], "sandbox=c") || !strings.HasSuffix(got[1], "sandbox=d") {
		t.Errorf("bad lines = %q, want those of c and d", got)
	}
	if _, err := io.WriteString(tr, strings.Repeat("x", 40<<10)); err != nil {
		t.Fatal(err)
	}
	if got := len(tr.Warns()); got != 16<<10 {
		t.Errorf("%d bytes kept, want %d", got, 16<<10)
	}
}
