package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// A snapshot that hangs on a real guest used to end as one timeout. The KVM
// tests now install a small helper in the guest (testdata/freezereport) before
// a snapshot and, when the snapshot fails with a freeze, thaw or lease error,
// log what it says. This file holds the parts that need no VM: reading the
// console, recognising a complete report, cutting it to a bounded size, and
// the NodeClient wrapper that decides when to ask. A guest that does not answer
// at all is recorded from the host (freeze_report_silence_test.go). The VM parts
// are in freeze_report_kvm_test.go.

const (
	// freezeReportSlow is how long a snapshot call may run before the
	// harmless kernel part is asked for and kept.
	freezeReportSlow = 25 * time.Second
	// freezeReportMax bounds what one failure puts in the test log.
	freezeReportMax = 128 << 10
	// freezeReportConsoleMax is how much of the console's end is read.
	freezeReportConsoleMax = 16 << 10
)

// freezeReportTail returns the last max bytes of the console log at path (its
// older half and then the log itself), starting at a line boundary when it had
// to cut. A file that does not exist is empty.
func freezeReportTail(path string, max int64) (string, error) {
	var b []byte
	cut := false
	for _, p := range []string{path + storage.ConsoleOldSuffix, path} {
		end, endCut, err := freezeReportFileEnd(p, max)
		if err != nil {
			return "", err
		}
		b, cut = append(b, end...), cut || endCut
	}
	if int64(len(b)) > max {
		b, cut = b[int64(len(b))-max:], true
	}
	s := freezeReportNormalize(string(b))
	if cut {
		if _, rest, ok := strings.Cut(s, "\n"); ok {
			s = rest
		}
	}
	return s, nil
}

// freezeReportFileEnd returns the last max bytes of the file at path and
// whether there was more. A file that does not exist is empty.
func freezeReportFileEnd(path string, max int64) (end []byte, cut bool, err error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, false, err
	}
	if st.Size() > max {
		cut = true
		if _, err := f.Seek(-max, io.SeekEnd); err != nil {
			return nil, false, err
		}
	}
	end, err = io.ReadAll(io.LimitReader(f, max))
	return end, cut, err
}

// freezeReportConsoleOpen says whether the console's last frame marker is a
// FR-BEGIN: the end of a part is still on its way to the file.
func freezeReportConsoleOpen(text string) bool {
	return strings.LastIndex(text, "FR-BEGIN ") > strings.LastIndex(text, "FR-END ")
}

// freezeReportWaitConsole polls the console file until ready accepts its text
// or timeout passes, and returns the last text read (the last max bytes of
// the log). The node writes the log a moment after the guest wrote to it.
func freezeReportWaitConsole(path string, max int64, timeout time.Duration, ready func(string) bool) (string, error) {
	deadline := time.Now().Add(timeout)
	for {
		text, err := freezeReportTail(path, max)
		if err != nil || ready(text) || time.Now().After(deadline) {
			return text, err
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// freezeReportNormalize turns the console's CR LF into LF.
func freezeReportNormalize(s string) string { return strings.ReplaceAll(s, "\r\n", "\n") }

// freezeReportFrame returns the body of the part framed by FR-BEGIN and
// FR-END lines, and whether the end line was there. The last frame of that
// name wins: a second ask replaces the first.
func freezeReportFrame(text, part string) (body string, complete, found bool) {
	begin := "FR-BEGIN " + part + "\n"
	i := strings.LastIndex(text, begin)
	if i < 0 {
		return "", false, false
	}
	rest := text[i+len(begin):]
	body, _, complete = strings.Cut(rest, "FR-END "+part+"\n")
	return body, complete, true
}

// freezeReportFound says which of the four wanted parts a text has.
type freezeReportFound struct {
	// Goroutines is the agent's goroutine dump.
	Goroutines bool
	// BlockedTasks is SysRq w with the stacks of the blocked tasks.
	BlockedTasks bool
	// AgentStacks is the kernel stack of each thread of the agent.
	AgentStacks bool
	// State is the clock, load, memory and thread times.
	State bool
}

// Missing names what is absent, empty when the report is complete.
func (f freezeReportFound) Missing() []string {
	var m []string
	for _, p := range []struct {
		have bool
		name string
	}{
		{f.Goroutines, "agent goroutines"},
		{f.BlockedTasks, "blocked tasks with stacks"},
		{f.AgentStacks, "kernel stacks of the agent's threads"},
		{f.State, "clock, load, memory and thread times"},
	} {
		if !p.have {
			m = append(m, p.name)
		}
	}
	return m
}

// freezeReportCheck recognises the parts of the helper's framed output in
// text, which may be the answers joined or the console.
func freezeReportCheck(text string) freezeReportFound {
	text = freezeReportNormalize(text)
	var f freezeReportFound
	if body, complete, ok := freezeReportFrame(text, "goroutines"); ok && complete {
		f.Goroutines = strings.Contains(body, "SIGQUIT: quit") && strings.Contains(body, "\ngoroutine ")
	}
	if body, complete, ok := freezeReportFrame(text, "kernel"); ok && complete {
		_, blocked, _ := strings.Cut(body, "== SysRq w")
		if _, after, ok := strings.Cut(blocked, "Blocked State"); ok {
			f.BlockedTasks = strings.Contains(after, "Call Trace")
		}
		_, stacks, _ := strings.Cut(body, "== agent kernel stacks\n")
		stacks, _, _ = strings.Cut(stacks, "== SysRq w")
		f.AgentStacks = strings.HasPrefix(stacks, "tid ")
		f.State = strings.Contains(body, "== sample 2") && strings.Contains(body, "== /proc/loadavg") &&
			strings.Contains(body, "== /proc/pressure/memory") && strings.Contains(body, " utime=")
	}
	return f
}

// freezeReportCut shortens s to about max bytes, keeping the first quarter and
// the last three quarters, each cut at a line boundary.
func freezeReportCut(s string, max int) string {
	if len(s) <= max || max < 64 {
		return s
	}
	head, tail := s[:max/4], s[len(s)-max*3/4:]
	if i := strings.LastIndexByte(head, '\n'); i >= 0 {
		head = head[:i+1]
	}
	if i := strings.IndexByte(tail, '\n'); i >= 0 {
		tail = tail[i+1:]
	}
	return head + fmt.Sprintf("[... %d bytes cut ...]\n", len(s)-len(head)-len(tail)) + tail
}

// freezeReportIsFreezeError says whether a snapshot call failed with a freeze,
// thaw or lease error, the failures this report explains.
func freezeReportIsFreezeError(err error) bool {
	if err == nil {
		return false
	}
	return freezeReportWords.MatchString(err.Error())
}

// freezeReportWords are whole words: "lease" inside "release network: ..." is
// not a lease. The node's own texts are "verify freeze lease", "freeze guest",
// "guest Freeze returned ...", "discover freeze lease for cleanup" and
// "thaw cleanup".
var freezeReportWords = regexp.MustCompile(`(?i)\b(freeze|thaw|lease)\b`)

// freezeReporter is what the wrapper needs from a guest: the VM tests
// implement it with the helper over vsock, the unit tests with a fake.
type freezeReporter interface {
	// Ensure makes the helper run in the guest of id, installing it when it
	// does not answer (once per boot).
	Ensure(ctx context.Context, id string) error
	// Ask sends one command ("kernel", "goroutines") and returns the answer.
	Ask(ctx context.Context, id, command string) (string, error)
	// Context describes the outside: the console's end and QEMU's run state.
	Context(ctx context.Context, id string) string
	// Silent says whether the guest of a running VM answers nothing at all.
	Silent(ctx context.Context, id string) bool
	// Host is the record of a silent guest, taken without its help. began is
	// when the snapshot call began.
	Host(ctx context.Context, id string, began time.Time) string
	// SysRq makes the guest's kernel say on the console what its CPUs and
	// blocked tasks do, over the keyboard: no vsock, disk or agent.
	SysRq(ctx context.Context, id string) error
	// Tasks is the kernel's list of every task with its stack, and of the busy
	// workqueues, asked the same way. What came is returned also with an error.
	Tasks(ctx context.Context, id string) (string, error)
	// Uptime is how long the QEMU of VM id has run.
	Uptime(id string) (time.Duration, error)
}

// freezeReportClient wraps a NodeClient: before SaveSnapshot and SnapshotVM of
// a READY VM it makes sure the helper runs, then calls through. It stays
// silent unless the call fails with a freeze, thaw or lease error, or the guest
// stops answering while it runs.
type freezeReportClient struct {
	nodev1.NodeClient
	rep           freezeReporter
	logf          func(format string, args ...any)
	slow          time.Duration
	silent, again time.Duration // silenceAfter and silenceAgain
	execGrace     time.Duration // kvmExecGrace
	pass          int64         // kvmSilencePass, 0: no line for each snapshot call

	mu      sync.Mutex
	failed  map[string]bool // VMs the helper could not be installed in
	reports []string        // what was logged
}

// newFreezeReportClient wraps c.
func newFreezeReportClient(c nodev1.NodeClient, rep freezeReporter, logf func(string, ...any)) *freezeReportClient {
	return &freezeReportClient{NodeClient: c, rep: rep, logf: logf, slow: freezeReportSlow,
		silent: silenceAfter, again: silenceAgain, execGrace: kvmExecGrace, failed: map[string]bool{}}
}

// SaveSnapshot installs the helper if needed and calls through.
func (c *freezeReportClient) SaveSnapshot(ctx context.Context, in *nodev1.SaveSnapshotRequest, opts ...grpc.CallOption) (*nodev1.Snapshot, error) {
	done := c.before(ctx, in.GetSandboxId())
	out, err := c.NodeClient.SaveSnapshot(ctx, in, opts...)
	done(err)
	return out, err
}

// SnapshotVM installs the helper if needed and calls through.
func (c *freezeReportClient) SnapshotVM(ctx context.Context, in *nodev1.SnapshotVMRequest, opts ...grpc.CallOption) (*nodev1.Generation, error) {
	done := c.before(ctx, in.GetSandboxId())
	out, err := c.NodeClient.SnapshotVM(ctx, in, opts...)
	done(err)
	return out, err
}

// Reports returns the failure reports logged so far.
func (c *freezeReportClient) Reports() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.reports...)
}

// before prepares one snapshot call of VM id and returns what to run with its
// result. A VM that is not READY, or where the helper cannot be installed, is
// not watched: the call goes through unchanged.
func (c *freezeReportClient) before(ctx context.Context, id string) (done func(error)) {
	none := func(error) {}
	vm, err := c.NodeClient.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_READY {
		return none
	}
	c.mu.Lock()
	skip := c.failed[id]
	c.mu.Unlock()
	if skip {
		return none
	}
	if err := c.rep.Ensure(ctx, id); err != nil {
		if ctx.Err() != nil {
			return none // the caller gave up, not the guest: try again next time
		}
		c.mu.Lock()
		c.failed[id] = true
		c.mu.Unlock()
		c.logf("freeze report: not installed in %s, snapshot runs unwatched: %v", id, err)
		return none
	}

	// After c.slow the kernel part is asked for and kept; it only reads.
	stop := make(chan struct{})
	kernel := make(chan string, 1)
	go func() {
		select {
		case <-stop:
			close(kernel)
		case <-time.After(c.slow):
			kctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			text, _ := c.rep.Ask(kctx, id, "kernel")
			kernel <- text
		}
	}()
	if c.pass > 0 {
		c.logf("%s", c.passLine(id))
	}
	began := time.Now()
	silence := make(chan string, 1)
	go func() { silence <- c.watchSilence(id, began, stop) }()
	return func(err error) {
		close(stop)
		// A call its caller cancelled can say "thaw cleanup: context
		// canceled" on a healthy guest; a deadline that passed is a hang.
		hung := freezeReportIsFreezeError(err) && !errors.Is(ctx.Err(), context.Canceled)
		// A silence that was seen is logged also when the call worked after
		// all: the SysRqs may be what woke the guest.
		found := <-silence
		if found == "" && hung {
			found = c.silence(id, began, "the call has failed")
		}
		if found != "" {
			c.logf("%s", found)
		}
		if !hung {
			return // the kernel goroutine ends within its own bound
		}
		c.report(id, err, kernel)
	}
}

// report logs what the guest says about a failed snapshot of VM id. The
// goroutines part ends the agent, so it is asked last, after the call has
// returned and failed.
func (c *freezeReportClient) report(id string, callErr error, kernel <-chan string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var b strings.Builder
	fmt.Fprintf(&b, "freeze report for %s after: %v\n", id, callErr)
	kept := ""
	select {
	case kept = <-kernel:
	case <-time.After(45 * time.Second):
	}
	if kept == "" {
		kept, _ = c.rep.Ask(ctx, id, "kernel")
	}
	b.WriteString(c.askOrNote(kept, "kernel"))
	gor, err := c.rep.Ask(ctx, id, "goroutines")
	if err != nil {
		gor = fmt.Sprintf("goroutines: %v\n", err)
	}
	b.WriteString(gor)
	b.WriteString(c.rep.Context(ctx, id))
	text := freezeReportCut(b.String(), freezeReportMax)
	if missing := freezeReportCheck(b.String()).Missing(); len(missing) > 0 {
		text += fmt.Sprintf("freeze report: missing %s\n", strings.Join(missing, "; "))
	}
	c.mu.Lock()
	c.reports = append(c.reports, text)
	c.mu.Unlock()
	c.logf("%s", text)
}

func (c *freezeReportClient) askOrNote(text, part string) string {
	if text == "" {
		return fmt.Sprintf("%s: the guest did not answer\n", part)
	}
	return text
}

func TestFreezeReportTail(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		p := dir + "/" + name
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	cases := []struct {
		name string
		path string
		max  int64
		want string
	}{
		{"missing file is empty", dir + "/none", 100, ""},
		{"short file whole", write("short", "a\r\nb\r\n"), 100, "a\nb\n"},
		{"long file from a line start", write("long", "line1\nline2\nline3\nline4\n"), 14, "line3\nline4\n"},
		{"exact size is whole", write("exact", "abc\ndef\n"), 8, "abc\ndef\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := freezeReportTail(tc.path, tc.max)
			if err != nil || got != tc.want {
				t.Fatalf("freezeReportTail = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

const freezeReportSampleKernel = "FR-BEGIN kernel\n== sample 1: wall=x uptime=1 2\ntid 7 (bbraft-guest) state=S utime=1 stime=2\n" +
	"== sample 2: wall=y uptime=2 3\ntid 7 (bbraft-guest) state=S utime=1 stime=2\n" +
	"== /proc/loadavg\n0.00 0.00 0.00 1/100 5\n== /proc/meminfo\nMemTotal: 1 kB\n" +
	"== /proc/pressure/memory\nsome avg10=0.00\n== agent kernel stacks\ntid 7\n[<0>] futex_wait\n" +
	"== SysRq w (blocked tasks, from /dev/kmsg)\nsysrq: Show Blocked State\ntask:fr state:D\nCall Trace:\n sb_start_write\n" +
	"FR-END kernel\n"

const freezeReportSampleGoroutines = "FR-BEGIN goroutines\nSIGQUIT: quit\nPC=0x1 m=0\n\ngoroutine 1 [running]:\nmain.main()\nFR-END goroutines\n"

func TestFreezeReportCheck(t *testing.T) {
	cases := []struct {
		name    string
		text    string
		missing []string
	}{
		{"complete", freezeReportSampleKernel + freezeReportSampleGoroutines, nil},
		{"complete from a console with CR LF", strings.ReplaceAll(
			"[ 1.0] noise\n"+freezeReportSampleKernel+freezeReportSampleGoroutines, "\n", "\r\n"), nil},
		{"empty", "", []string{"agent goroutines", "blocked tasks with stacks", "kernel stacks of the agent's threads", "clock, load, memory and thread times"}},
		{"no goroutines", freezeReportSampleKernel, []string{"agent goroutines"}},
		{"goroutines frame cut off", freezeReportSampleKernel + strings.TrimSuffix(freezeReportSampleGoroutines, "FR-END goroutines\n"),
			[]string{"agent goroutines"}},
		{"dump without a goroutine", freezeReportSampleKernel + "FR-BEGIN goroutines\nno journald socket\nFR-END goroutines\n",
			[]string{"agent goroutines"}},
		{"blocked tasks without stacks", strings.Replace(freezeReportSampleKernel, "Call Trace:", "none", 1) + freezeReportSampleGoroutines,
			[]string{"blocked tasks with stacks"}},
		{"no agent stack", strings.Replace(freezeReportSampleKernel, "tid 7\n[<0>] futex_wait\n", "agent: not found\n", 1) + freezeReportSampleGoroutines,
			[]string{"kernel stacks of the agent's threads"}},
		{"one sample only", strings.Replace(freezeReportSampleKernel, "== sample 2", "== other", 1) + freezeReportSampleGoroutines,
			[]string{"clock, load, memory and thread times"}},
		{"the later frame wins", "FR-BEGIN goroutines\nFR-END goroutines\n" + freezeReportSampleKernel + freezeReportSampleGoroutines, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := freezeReportCheck(tc.text).Missing()
			if strings.Join(got, "|") != strings.Join(tc.missing, "|") {
				t.Fatalf("missing = %q, want %q", got, tc.missing)
			}
		})
	}
}

func TestFreezeReportCut(t *testing.T) {
	line := strings.Repeat("x", 99) + "\n"
	long := strings.Repeat(line, 1000) // 100000 bytes
	for _, max := range []int{4000, 20000, 99999} {
		got := freezeReportCut(long, max)
		if len(got) > max+100 {
			t.Fatalf("max %d: %d bytes", max, len(got))
		}
		if !strings.Contains(got, "bytes cut ...]\n") {
			t.Fatalf("max %d: no cut marker", max)
		}
		for l := range strings.SplitSeq(strings.TrimSuffix(got, "\n"), "\n") {
			if l != strings.Repeat("x", 99) && !strings.HasPrefix(l, "[... ") {
				t.Fatalf("max %d: a line was cut in the middle: %q", max, l)
			}
		}
	}
	if got := freezeReportCut("short\n", 4000); got != "short\n" {
		t.Fatalf("short text changed: %q", got)
	}
	// The end of the text, where a hang's last words are, survives.
	if got := freezeReportCut(long+"THE END\n", 4000); !strings.HasSuffix(got, "THE END\n") {
		t.Fatal("tail lost")
	}
}

func TestFreezeReportIsFreezeError(t *testing.T) {
	for msg, want := range map[string]bool{
		"verify freeze lease: DeadlineExceeded": true,
		"thaw guest: deadline":                  true,
		"lease expired":                         true,
		"no space left on device":               false,
		"sandbox not found":                     false,
		// "lease" inside "release" is not a lease.
		"release network: x":                                 false,
		"release jail bx_aaaaaaaa: y":                        false,
		"verify freeze lease: x":                             true,
		"freeze guest: x":                                    true,
		"guest Freeze returned invalid remaining lease 0 ms": true,
		"discover freeze lease for cleanup: x":               true,
		"thaw cleanup: context deadline exceeded":            true,
		"Freeze lease expired":                               true,
	} {
		if got := freezeReportIsFreezeError(errors.New(msg)); got != want {
			t.Errorf("%q: %v, want %v", msg, got, want)
		}
	}
	if freezeReportIsFreezeError(nil) {
		t.Error("nil is not a freeze error")
	}
}

// freezeReportFakeNode answers the calls the wrapper makes.
type freezeReportFakeNode struct {
	nodev1.NodeClient
	state nodev1.VMState
	run   func() error
}

func (f *freezeReportFakeNode) GetVM(context.Context, *nodev1.GetVMRequest, ...grpc.CallOption) (*nodev1.VM, error) {
	return &nodev1.VM{State: f.state}, nil
}

func (f *freezeReportFakeNode) SaveSnapshot(context.Context, *nodev1.SaveSnapshotRequest, ...grpc.CallOption) (*nodev1.Snapshot, error) {
	return &nodev1.Snapshot{}, f.run()
}

func (f *freezeReportFakeNode) SnapshotVM(context.Context, *nodev1.SnapshotVMRequest, ...grpc.CallOption) (*nodev1.Generation, error) {
	return &nodev1.Generation{}, f.run()
}

// freezeReportFakeGuest records what the wrapper asks.
type freezeReportFakeGuest struct {
	mu         sync.Mutex
	ensure     error
	asked      []string
	ensureRuns int
	silent     bool        // it answers nothing
	done       []string    // what a silence had done to it, in order
	tasksErr   error       // of Tasks
	uptimeErr  error       // of Uptime
	hosts      []time.Time // when each Host record was taken
}

func (g *freezeReportFakeGuest) Silent(context.Context, string) bool { return g.silent }

func (g *freezeReportFakeGuest) Host(context.Context, string, time.Time) string {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done, g.hosts = append(g.done, "host"), append(g.hosts, time.Now())
	return fmt.Sprintf("host record %d\n", len(g.hosts))
}

func (g *freezeReportFakeGuest) SysRq(context.Context, string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done = append(g.done, "sysrq")
	return nil
}

func (g *freezeReportFakeGuest) Tasks(context.Context, string) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.done = append(g.done, "tasks")
	return "tasks of the guest\n", g.tasksErr
}

func (g *freezeReportFakeGuest) Uptime(string) (time.Duration, error) {
	return 12340 * time.Millisecond, g.uptimeErr
}

func (g *freezeReportFakeGuest) did() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.done)
}

// hostGap is the time from the first Host record to the last.
func (g *freezeReportFakeGuest) hostGap() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.hosts[len(g.hosts)-1].Sub(g.hosts[0])
}

func (g *freezeReportFakeGuest) Ensure(ctx context.Context, _ string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ensureRuns++
	if err := ctx.Err(); err != nil {
		return err
	}
	return g.ensure
}

func (g *freezeReportFakeGuest) Ask(_ context.Context, _, command string) (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.asked = append(g.asked, command)
	if command == "kernel" {
		return freezeReportSampleKernel, nil
	}
	return freezeReportSampleGoroutines, nil
}

func (g *freezeReportFakeGuest) Context(context.Context, string) string {
	return "console: tail\nqemu: running\n"
}

func (g *freezeReportFakeGuest) askedList() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.asked...)
}

func TestFreezeReportClient(t *testing.T) {
	freezeErr := errors.New("verify freeze lease: DeadlineExceeded")
	cases := []struct {
		name       string
		state      nodev1.VMState
		ensure     error
		takes      time.Duration
		err        error
		wantAsked  string
		wantReport bool
		wantEnsure int
	}{
		{"healthy snapshot is silent", nodev1.VMState_VM_STATE_READY, nil, 0, nil, "", false, 1},
		{"other failure is silent", nodev1.VMState_VM_STATE_READY, nil, 0, errors.New("disk full"), "", false, 1},
		{"freeze failure reports, kernel first, goroutines last", nodev1.VMState_VM_STATE_READY, nil, 0, freezeErr,
			"kernel,goroutines", true, 1},
		{"slow healthy call asks the kernel part only", nodev1.VMState_VM_STATE_READY, nil, 300 * time.Millisecond, nil, "kernel", false, 1},
		{"slow failed call keeps the kernel part", nodev1.VMState_VM_STATE_READY, nil, 300 * time.Millisecond, freezeErr,
			"kernel,goroutines", true, 1},
		{"VM not READY is not watched", nodev1.VMState_VM_STATE_STOPPED, nil, 0, freezeErr, "", false, 0},
		{"failed install is unwatched", nodev1.VMState_VM_STATE_READY, errors.New("old image"), 0, freezeErr, "", false, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			guest := &freezeReportFakeGuest{ensure: tc.ensure}
			node := &freezeReportFakeNode{state: tc.state, run: func() error {
				time.Sleep(tc.takes)
				return tc.err
			}}
			var logs []string
			c := newFreezeReportClient(node, guest, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
			c.slow = 100 * time.Millisecond
			_, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"})
			if !errors.Is(err, tc.err) && err != tc.err {
				t.Fatalf("the call's error changed: %v", err)
			}
			// A slow healthy call's kernel ask runs on its own goroutine.
			deadline := time.Now().Add(2 * time.Second)
			for tc.wantAsked == "kernel" && len(guest.askedList()) == 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if got := strings.Join(guest.askedList(), ","); got != tc.wantAsked {
				t.Fatalf("asked %q, want %q", got, tc.wantAsked)
			}
			if got := len(c.Reports()) == 1; got != tc.wantReport {
				t.Fatalf("report logged = %v, want %v (logs %q)", got, tc.wantReport, logs)
			}
			if guest.ensureRuns != tc.wantEnsure {
				t.Fatalf("Ensure ran %d times, want %d", guest.ensureRuns, tc.wantEnsure)
			}
			if tc.wantReport {
				r := c.Reports()[0]
				for _, w := range []string{"verify freeze lease", "FR-BEGIN kernel", "FR-BEGIN goroutines", "qemu: running"} {
					if !strings.Contains(r, w) {
						t.Errorf("report lacks %q", w)
					}
				}
				if strings.Contains(r, "missing") {
					t.Errorf("a complete report says something is missing: %s", r)
				}
			}
			if !tc.wantReport && tc.ensure == nil && len(logs) != 0 {
				t.Fatalf("a snapshot that works logged %q", logs)
			}
		})
	}
}

// TestFreezeReportClientInstallsOnceFailure shows that a VM the helper cannot
// be installed in is tried once, with one log line.
func TestFreezeReportClientInstallsOnceFailure(t *testing.T) {
	guest := &freezeReportFakeGuest{ensure: errors.New("no sudo")}
	node := &freezeReportFakeNode{state: nodev1.VMState_VM_STATE_READY, run: func() error { return nil }}
	var logs []string
	c := newFreezeReportClient(node, guest, func(f string, a ...any) { logs = append(logs, fmt.Sprintf(f, a...)) })
	for range 3 {
		if _, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"}); err != nil {
			t.Fatal(err)
		}
	}
	if guest.ensureRuns != 1 || len(logs) != 1 {
		t.Fatalf("Ensure ran %d times, %d log lines: %q", guest.ensureRuns, len(logs), logs)
	}
}

// TestFreezeReportHelperBuilds keeps the in-guest helper compiling and its own
// tests running: it lives in testdata, which go vet, go build ./... and
// go test ./... do not visit.
func TestFreezeReportHelperBuilds(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go toolchain on PATH")
	}
	if err := freezeReportBuild(filepath.Join(t.TempDir(), "freezereport")); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-count=1", "github.com/nathabonfim59/bamboo-raft/internal/node/testdata/freezereport")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the helper's tests: %v\n%s", err, b)
	}
}

// TestFreezeReportClientCallerEnded: a call its caller ended can say "thaw
// cleanup: context canceled" on a healthy guest, which must not end the agent.
// A deadline that passed is a hang and still reports.
func TestFreezeReportClientCallerEnded(t *testing.T) {
	cleanup := errors.New("thaw cleanup: context canceled")
	cases := []struct {
		name       string
		mkctx      func() (context.Context, context.CancelFunc)
		wantReport bool
	}{
		{"cancelled by the caller", func() (context.Context, context.CancelFunc) { return context.WithCancel(t.Context()) }, false},
		{"deadline passed", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(t.Context(), 30*time.Millisecond)
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			guest := &freezeReportFakeGuest{}
			ctx, cancel := tc.mkctx()
			defer cancel()
			node := &freezeReportFakeNode{state: nodev1.VMState_VM_STATE_READY, run: func() error {
				if tc.wantReport {
					<-ctx.Done()
				} else {
					cancel()
				}
				return cleanup
			}}
			c := newFreezeReportClient(node, guest, func(string, ...any) {})
			if _, err := c.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"}); err == nil {
				t.Fatal("the call's error was lost")
			}
			if got := len(c.Reports()) == 1; got != tc.wantReport {
				t.Fatalf("report logged = %v, want %v; asked %v", got, tc.wantReport, guest.askedList())
			}
			if !tc.wantReport && slices.Contains(guest.askedList(), "goroutines") {
				t.Fatal("the agent of a healthy VM was asked to quit")
			}
		})
	}
}

// TestFreezeReportClientEnsureCancelled: a caller that gives up during the
// install did not show that the helper cannot be installed; the next call tries again.
func TestFreezeReportClientEnsureCancelled(t *testing.T) {
	guest := &freezeReportFakeGuest{}
	node := &freezeReportFakeNode{state: nodev1.VMState_VM_STATE_READY, run: func() error { return nil }}
	c := newFreezeReportClient(node, guest, func(string, ...any) {})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: "bx_aaaaaaaa"}); err != nil {
		t.Fatal(err)
	}
	if guest.ensureRuns != 2 {
		t.Fatalf("Ensure ran %d times, want 2: a cancelled install marked the VM failed", guest.ensureRuns)
	}
}

// TestFreezeReportStartScript checks the guest start command without a guest:
// it parses as shell and runs the helper from /dev/shm, not from the disk and
// not from /run, where the guest refused to start it.
func TestFreezeReportStartScript(t *testing.T) {
	script := freezeReportStartScript()
	if out, err := exec.CommandContext(t.Context(), "sh", "-n", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("sh -n: %v\n%s", err, out)
	}
	for _, want := range []string{"sudo -n ", "umask 077", "install -m 0700", "systemd-run", "LimitMEMLOCK=infinity", "echo 1 > /proc/sys/kernel/sysrq", freezeReportGuestDir + "/freezereport -port"} {
		if !strings.Contains(script, want) {
			t.Errorf("start script lacks %q:\n%s", want, script)
		}
	}
	if strings.Contains(script, "/run/") {
		t.Errorf("start script uses /run:\n%s", script)
	}
	if !strings.HasPrefix(freezeReportGuestDir, "/dev/shm/") {
		t.Errorf("freezeReportGuestDir = %q, want a directory on /dev/shm", freezeReportGuestDir)
	}
}

func TestFreezeReportConsoleOpen(t *testing.T) {
	for text, want := range map[string]bool{
		"":                                       false,
		"noise\n":                                false,
		"FR-BEGIN kernel\nx\n":                   true,
		"FR-BEGIN kernel\nFR-END kernel\n":       false,
		"FR-END a\nFR-BEGIN goroutines\ngorou":   true,
		"tail of a dump FR-END goroutines\nok\n": false,
	} {
		if got := freezeReportConsoleOpen(text); got != want {
			t.Errorf("%q: %v, want %v", text, got, want)
		}
	}
}

// TestFreezeReportTailAcrossRotation: the end of the console goes on across the
// log's two files.
func TestFreezeReportTailAcrossRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "serial.log")
	for name, text := range map[string]string{path + storage.ConsoleOldSuffix: "one\ntwo\nthr", path: "ee\nfour\n"} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for max, want := range map[int64]string{100: "one\ntwo\nthree\nfour\n", 13: "three\nfour\n", 7: "four\n"} {
		if got, err := freezeReportTail(path, max); err != nil || got != want {
			t.Errorf("the last %d bytes = %q, %v; want %q", max, got, err, want)
		}
	}
}

// TestFreezeReportWaitConsole: the file grows while it is polled, as
// serial.log does when the node writes it later than the guest.
func TestFreezeReportWaitConsole(t *testing.T) {
	path := filepath.Join(t.TempDir(), "serial.log")
	if err := os.WriteFile(path, []byte("FR-BEGIN goroutines\nhalf of a wo"), 0o600); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
		if err == nil {
			_, _ = f.WriteString("rd\nFR-END goroutines\n")
			f.Close()
		}
	}()
	start := time.Now()
	text, err := freezeReportWaitConsole(path, 1<<20, 10*time.Second, func(s string) bool { return !freezeReportConsoleOpen(s) })
	if err != nil || !strings.HasSuffix(text, "FR-END goroutines\n") {
		t.Fatalf("waited %v for %q, %v", time.Since(start), text, err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	// A frame that never ends is given up at the timeout, with what there is.
	if err := os.WriteFile(path, []byte("FR-BEGIN goroutines\nhalf"), 0o600); err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	text, err = freezeReportWaitConsole(path, 1<<20, 300*time.Millisecond, func(s string) bool { return !freezeReportConsoleOpen(s) })
	if err != nil || text != "FR-BEGIN goroutines\nhalf" || time.Since(start) > 3*time.Second {
		t.Fatalf("no end: %q, %v after %v", text, err, time.Since(start))
	}
}
