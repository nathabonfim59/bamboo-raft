package procstat

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
)

// procFixture is a proc file system in a temp directory and a clock.
type procFixture struct {
	t   *testing.T
	dir string
	now time.Time

	mu       sync.Mutex
	lookups  []uint32
	known    map[uint32]string
	statfsRs [2]uint64
}

// fxProc describes one fixture process.
type fxProc struct {
	pid, ppid, pgrp int
	comm            string // name in stat; default "p<pid>"
	flags           uint64
	state           string // default "S"
	utime, stime    uint64
	start           uint64 // ticks since boot
	rssPages        int64
	cmdline         []byte
	uid             uint32
	noStat          bool // directory without a stat file: ended during the scan
}

const fxBoot = 1_700_000_000 // btime of the fixture

func newProcFixture(t *testing.T) *procFixture {
	f := &procFixture{t: t, dir: t.TempDir(), now: time.Unix(fxBoot+1000, 0), known: map[uint32]string{1000: "user", 0: "root"}}
	f.stat(1000, 4000, 2, 0, 0)
	f.uptime(1000)
	return f
}

// stat writes /proc/stat: busy user ticks, idle ticks, number of cpus, and
// iowait ticks.
func (f *procFixture) stat(user, idle uint64, cpus int, iowait, steal uint64) {
	var b strings.Builder
	fmt.Fprintf(&b, "cpu  %d 0 0 %d %d 0 0 %d 0 0\n", user, idle, iowait, steal)
	for i := range cpus {
		fmt.Fprintf(&b, "cpu%d %d 0 0 %d %d 0 0 %d 0 0\n", i, user/uint64(cpus), idle/uint64(cpus), iowait/uint64(cpus), steal/uint64(cpus))
	}
	fmt.Fprintf(&b, "intr 1\nbtime %d\nprocesses 5\n", fxBoot)
	f.write("stat", b.String())
}

func (f *procFixture) uptime(sec int) { f.write("uptime", fmt.Sprintf("%d.00 100.00\n", sec)) }

func (f *procFixture) write(rel string, data string) {
	f.t.Helper()
	p := filepath.Join(f.dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *procFixture) remove(pid int) {
	if err := os.RemoveAll(filepath.Join(f.dir, strconv.Itoa(pid))); err != nil {
		f.t.Fatal(err)
	}
}

// add writes (or rewrites) a process.
func (f *procFixture) add(p fxProc) {
	f.t.Helper()
	if p.comm == "" {
		p.comm = "p" + strconv.Itoa(p.pid)
	}
	if p.state == "" {
		p.state = "S"
	}
	if p.ppid == 0 {
		p.ppid = 1
	}
	if p.pgrp == 0 {
		p.pgrp = p.pid
	}
	if p.rssPages == 0 {
		p.rssPages = 10
	}
	d := strconv.Itoa(p.pid)
	if !p.noStat {
		// pid (comm) state ppid pgrp session tty tpgid flags minflt cminflt
		// majflt cmajflt utime stime cutime cstime prio nice threads itreal
		// starttime vsize rss
		line := fmt.Sprintf("%d (%s) %s %d %d %d 0 -1 %d 0 0 0 0 %d %d 0 0 20 0 1 0 %d 4096 %d 0\n",
			p.pid, p.comm, p.state, p.ppid, p.pgrp, p.pgrp, p.flags, p.utime, p.stime, p.start, p.rssPages)
		f.write(d+"/stat", line)
	} else {
		f.write(d+"/placeholder", "")
	}
	f.write(d+"/cmdline", string(p.cmdline))
	f.write(d+"/status", fmt.Sprintf("Name:\t%s\nUid:\t%d\t%d\t%d\t%d\nGid:\t1\t1\t1\t1\n", "x", p.uid, p.uid, p.uid, p.uid))
}

func (f *procFixture) sampler() *Sampler {
	s := New(Config{
		Dir: f.dir, Root: "/fixture-root", ClockTicks: 100, PageSize: 4096,
		Now: func() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now },
		LookupUser: func(uid uint32) (string, bool) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.lookups = append(f.lookups, uid)
			n, ok := f.known[uid]
			return n, ok
		},
		Statfs: func(path string) (uint64, uint64, error) {
			if path != "/fixture-root" {
				return 0, 0, fmt.Errorf("unexpected path %q", path)
			}
			return f.statfsRs[0], f.statfsRs[1], nil
		},
		Log: slog.New(slog.DiscardHandler),
	})
	return s
}

func (f *procFixture) advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
	f.uptime(int(f.now.Unix() - fxBoot))
}

func TestParseStatNames(t *testing.T) {
	for _, tc := range []struct {
		name, comm string
	}{
		{"plain", "bash"},
		{"spaces", "my prog"},
		{"parens", "a) (b"},
		{"closing paren last", "x)"},
		{"newline", "line1\nline2"},
		{"state lookalike", ") S 1 2 3 ("},
	} {
		t.Run(tc.name, func(t *testing.T) {
			line := fmt.Sprintf("42 (%s) S 7 42 42 0 -1 0 0 0 0 0 5 6 0 0 20 0 1 0 900 4096 3 0\n", tc.comm)
			p, ok := parseStat([]byte(line), 42, 4096)
			if !ok {
				t.Fatal("not parsed")
			}
			if p.comm != tc.comm || p.ppid != 7 || p.pgrp != 42 || p.ticks != 11 || p.key.start != 900 || p.rss != 3*4096 {
				t.Errorf("parsed %+v", p)
			}
		})
	}
	for _, bad := range []string{"", "1 bash S 1", "1 (bash) S 1 2", "1 (bash) S x 1 1 0 -1 0 0 0 0 0 5 6 0 0 20 0 1 0 900 4096 3 0"} {
		if _, ok := parseStat([]byte(bad), 1, 4096); ok {
			t.Errorf("parsed %q", bad)
		}
	}
}

func TestListProcessesFixture(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 1, comm: "init", cmdline: []byte("/sbin/init\x00--flag\x00"), uid: 0, start: 10})
	f.add(fxProc{pid: 2, comm: "kthreadd", flags: pfKthread, start: 11})
	f.add(fxProc{pid: 30, comm: "a) (b\nc", state: "S", cmdline: nil, uid: 1000, start: 500})
	f.add(fxProc{pid: 31, comm: "defunct", state: "Z", rssPages: 1, uid: 1000, start: 600})
	f.add(fxProc{pid: 32, comm: "gone", noStat: true})
	f.add(fxProc{pid: 33, comm: "ghost", uid: 4242, cmdline: []byte("ghost\x00run\x00"), start: 700})
	s := f.sampler()
	list, err := s.ListProcesses(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if list.Total != 4 || len(list.Processes) != 4 {
		t.Fatalf("total %d, listed %d; want 4 (no kernel thread, none that ended)", list.Total, len(list.Processes))
	}
	if list.SampledAtUnixMs != f.now.UnixMilli() {
		t.Errorf("sampled at %d, want %d", list.SampledAtUnixMs, f.now.UnixMilli())
	}
	got := map[int32]string{}
	users := map[int32]string{}
	for _, p := range list.Processes {
		got[p.Pid], users[p.Pid] = p.Command, p.User
	}
	want := map[int32]string{1: "/sbin/init --flag", 30: "a) (b\nc", 31: "defunct", 33: "ghost run"}
	for pid, cmd := range want {
		if got[pid] != cmd {
			t.Errorf("pid %d command %q, want %q", pid, got[pid], cmd)
		}
	}
	if users[1] != "root" || users[30] != "user" || users[33] != "4242" {
		t.Errorf("users %v: want root, user, and the number of an unknown uid", users)
	}
	for _, p := range list.Processes {
		if p.Pid == 30 && p.StartedAtUnixMs != fxBoot*1000+5000 {
			t.Errorf("started at %d, want boot + 5 s", p.StartedAtUnixMs)
		}
		if p.Pid == 1 && p.MemoryBytes != 10*4096 {
			t.Errorf("memory %d", p.MemoryBytes)
		}
	}
}

func TestCommandBounds(t *testing.T) {
	huge := bytes.Repeat([]byte("abcdefghij\x00"), 400_000) // 4.4 MB
	bad := append([]byte("ok\xff\xfe\x80"), []byte("tail")...)
	multi := []byte(strings.Repeat("é", 1500)) // 2 bytes per character
	for _, tc := range []struct {
		name  string
		cmd   []byte
		chars int
		want  func(string) bool
	}{
		{"huge cut to 1000", huge, 1000, func(s string) bool {
			return utf8.RuneCountInString(s) == 1000 && strings.HasPrefix(s, "abcdefghij abcdefghij ")
		}},
		{"huge cut to 120", huge, 120, func(s string) bool { return utf8.RuneCountInString(s) == 120 }},
		{"invalid UTF-8", bad, 1000, func(s string) bool {
			return utf8.ValidString(s) && strings.Contains(s, "�") && strings.HasPrefix(s, "ok") && strings.HasSuffix(s, "tail")
		}},
		{"characters, not bytes", multi, 120, func(s string) bool { return utf8.RuneCountInString(s) == 120 && utf8.ValidString(s) }},
		{"trailing NULs go", []byte("a\x00b\x00\x00\x00"), 1000, func(s string) bool { return s == "a b" }},
		{"empty", nil, 1000, func(s string) bool { return s == "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "cmdline")
			if err := os.WriteFile(path, tc.cmd, 0o644); err != nil {
				t.Fatal(err)
			}
			if got := readCommand(path, tc.chars); !tc.want(got) {
				t.Errorf("command %.60q (%d bytes)", got, len(got))
			}
		})
	}

	f := newProcFixture(t)
	f.add(fxProc{pid: 5, comm: "name-only", start: 1})
	s := f.sampler()
	list, err := s.ListProcesses(t.Context(), 0)
	if err != nil || list.Processes[0].Command != "name-only" {
		t.Errorf("a process without a command line: %v, %v; want its name", list, err)
	}
}

func TestSampleCommandLength(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 5, cmdline: bytes.Repeat([]byte("x"), 5000), start: 1})
	s := f.sampler()
	st, err := s.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if n := len(st.Processes[0].Command); n != SampleCommandChars {
		t.Errorf("sample command has %d characters, want %d", n, SampleCommandChars)
	}
	list, err := s.ListProcesses(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(list.Processes[0].Command); n != ListCommandChars {
		t.Errorf("listed command has %d characters, want %d", n, ListCommandChars)
	}
}

func TestOrderAndLimit(t *testing.T) {
	f := newProcFixture(t)
	// All started at tick 0 of an uptime of 1000 s: cpu = ticks / 1000 s.
	f.add(fxProc{pid: 10, utime: 100, rssPages: 5})
	f.add(fxProc{pid: 11, utime: 100, rssPages: 9})
	f.add(fxProc{pid: 12, utime: 100, rssPages: 9})
	f.add(fxProc{pid: 13, utime: 500, rssPages: 1})
	f.add(fxProc{pid: 14, utime: 0, rssPages: 100})
	s := f.sampler()
	list, err := s.ListProcesses(t.Context(), 3)
	if err != nil {
		t.Fatal(err)
	}
	var order []int32
	for _, p := range list.Processes {
		order = append(order, p.Pid)
	}
	if fmt.Sprint(order) != "[13 11 12]" || list.Total != 5 {
		t.Errorf("order %v total %d; want [13 11 12] (cpu, then memory, then pid) of 5", order, list.Total)
	}
	if got := len(f.lookups); got != 1 {
		t.Errorf("%d user lookups for 3 returned processes of one user, want 1", got)
	}
	if _, err := s.ListProcesses(t.Context(), MaxListed+1); err == nil {
		t.Error("a limit above 500 is accepted")
	}
}

func TestOwnersOfReturnedProcessesOnly(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10, utime: 900, uid: 1000})
	for i := range 20 {
		f.add(fxProc{pid: 100 + i, uid: uint32(2000 + i)})
	}
	s := f.sampler()
	if _, err := s.ListProcesses(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if len(f.lookups) != 1 || f.lookups[0] != 1000 {
		t.Errorf("looked up %v; want only the owner of the one returned process", f.lookups)
	}
}

func TestCPUPercent(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10, utime: 0, start: 100_000}) // started at uptime 1000: now
	f.add(fxProc{pid: 11, utime: 500, start: 0})     // 5 s of cpu in 1000 s
	s := f.sampler()
	cpu := func(pid int32) float64 {
		t.Helper()
		l, err := s.ListProcesses(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range l.Processes {
			if p.Pid == pid {
				return p.CpuPercent
			}
		}
		t.Fatalf("pid %d not listed", pid)
		return 0
	}
	if got := cpu(11); math.Abs(got-0.5) > 0.01 {
		t.Errorf("first sample %.3f, want 0.5 (since the process started)", got)
	}
	// 2 s later the process used 2 more seconds: 100 %.
	f.advance(2 * time.Second)
	f.add(fxProc{pid: 11, utime: 700, start: 0})
	if got := cpu(11); math.Abs(got-100) > 0.01 {
		t.Errorf("second sample %.3f, want 100 over the last 2 s", got)
	}
}

// TestBaselineAge: a baseline younger than a second is not used, the one
// before it is, so two calls a few milliseconds apart give no noise.
func TestBaselineAge(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10, utime: 0, start: 0})
	s := f.sampler()
	call := func() float64 {
		t.Helper()
		l, err := s.ListProcesses(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		return l.Processes[0].CpuPercent
	}
	call()
	f.advance(2 * time.Second)
	f.add(fxProc{pid: 10, utime: 200, start: 0}) // 100 % over the 2 s
	if got := call(); math.Abs(got-100) > 0.01 {
		t.Fatalf("got %.2f, want 100", got)
	}
	// 10 ms later: one tick more. Over 10 ms that would read 100 % or, with
	// no tick, 0 %; over the baseline 2.01 s old it is a steady 100.
	f.advance(10 * time.Millisecond)
	f.add(fxProc{pid: 10, utime: 201, start: 0})
	if got := call(); math.Abs(got-100*201.0/200.0*2/2.01) > 0.5 {
		t.Errorf("a call 10 ms after another reads %.2f; want the figure over the older baseline", got)
	}
	f.advance(10 * time.Millisecond)
	if got := call(); got < 90 || got > 101 {
		t.Errorf("a second call 10 ms later reads %.2f, want about 100 (no noise)", got)
	}
}

// TestReusedPidStartsOver: a pid reused by a new process never inherits the
// ticks of the old one. The key is the pid and the start time.
func TestReusedPidStartsOver(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10, utime: 100_000, start: 0}) // a busy old process
	s := f.sampler()
	if _, err := s.ListProcesses(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	f.advance(2 * time.Second)
	// The same pid, a new process that started 1 s ago with 50 ticks.
	f.add(fxProc{pid: 10, utime: 50, start: 100_100})
	l, err := s.ListProcesses(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	got := l.Processes[0].CpuPercent
	// Since its start: 0.5 s of cpu over 1 s = 50 %. Inheriting the old
	// baseline would give 0 (ticks below the old count).
	if math.Abs(got-50) > 1 {
		t.Errorf("a reused pid reads %.2f, want 50", got)
	}
}

func TestHistoryHoldsLiveProcessesOnly(t *testing.T) {
	f := newProcFixture(t)
	for i := range 50 {
		f.add(fxProc{pid: 100 + i})
	}
	s := f.sampler()
	for round := range 10 {
		if _, err := s.ListProcesses(t.Context(), 1); err != nil {
			t.Fatal(err)
		}
		f.advance(2 * time.Second)
		for i := range 50 {
			prev := 100 + i
			if round > 0 {
				prev = 1000 + (round-1)*50 + i
			}
			f.remove(prev)
			f.add(fxProc{pid: 1000 + round*50 + i})
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.hist) > maxHistory {
		t.Errorf("%d snapshots kept, want at most %d", len(s.hist), maxHistory)
	}
	for _, h := range s.hist {
		if len(h.ticks) > 50 {
			t.Errorf("a snapshot holds %d processes, want the 50 that lived", len(h.ticks))
		}
	}
}

func TestStats(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10, utime: 100, cmdline: []byte("worker")})
	f.write("meminfo", "MemTotal:        2048000 kB\nMemFree:  100 kB\nMemAvailable:    1024000 kB\n")
	f.write("pressure/io", "some avg10=1.00 avg60=12.50 avg300=2.00 total=123\nfull avg10=0.00 avg60=3.00 avg300=0.00 total=1\n")
	f.statfsRs = [2]uint64{10 << 30, 4 << 30}
	f.stat(1000, 3000, 2, 500, 400) // 2 cpus
	s := f.sampler()
	st, err := s.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if st.Vcpus != 2 || st.MemoryTotalBytes != 2048000<<10 || st.MemoryUsedBytes != 1024000<<10 {
		t.Errorf("vcpus %d, memory %d of %d", st.Vcpus, st.MemoryUsedBytes, st.MemoryTotalBytes)
	}
	if st.DiskTotalBytes != 10<<30 || st.DiskUsedBytes != 6<<30 {
		t.Errorf("disk %d of %d, want total - free", st.DiskUsedBytes, st.DiskTotalBytes)
	}
	if st.IoPressurePercent != 12.5 {
		t.Errorf("io pressure %v, want avg60 of some", st.IoPressurePercent)
	}
	// Since boot: busy 1000 of 1000+3000+500+400 ticks, two cpus.
	if want := 1000.0 / 4900 * 100 * 2; math.Abs(st.CpuPercent-want) > 0.01 {
		t.Errorf("cpu %.3f, want %.3f (idle, iowait and steal are not busy)", st.CpuPercent, want)
	}
	if st.ProcessesTotal != 1 || len(st.Processes) != 1 || st.SandboxId != "" {
		t.Errorf("sample %v", st)
	}
	// Two seconds later the machine used 4 cpu-seconds of 2x2: both busy.
	f.advance(2 * time.Second)
	f.stat(1400, 3000, 2, 500, 400)
	st, err = s.Stats(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(st.CpuPercent-200) > 0.01 {
		t.Errorf("cpu %.3f, want 200 of 2 vcpus", st.CpuPercent)
	}
}

func TestStatsWithoutPressure(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10})
	var buf bytes.Buffer
	var mu sync.Mutex
	s := New(Config{Dir: f.dir, Statfs: func(string) (uint64, uint64, error) { return 100, 40, nil },
		Log: slog.New(slog.NewTextHandler(lockedWriter{&mu, &buf}, nil))})
	for range 3 {
		st, err := s.Stats(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if st.IoPressurePercent != 0 {
			t.Errorf("pressure %v without PSI", st.IoPressurePercent)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(buf.String(), "\n"); n != 1 {
		t.Errorf("%d log lines for 3 calls without PSI, want 1: %q", n, buf.String())
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestUnreadableProc(t *testing.T) {
	s := New(Config{Dir: filepath.Join(t.TempDir(), "missing")})
	if _, err := s.ListProcesses(t.Context(), 0); err == nil {
		t.Fatal("no error for a missing proc directory")
	}
}

// TestWaitingCallerLeaves: a call that waits for the running scan ends with
// its context, and the scan is not disturbed.
func TestWaitingCallerLeaves(t *testing.T) {
	f := newProcFixture(t)
	f.add(fxProc{pid: 10})
	s := f.sampler()
	s.sem <- struct{}{} // a scan is running
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.ListProcesses(ctx, 0); err == nil {
		t.Fatal("no error")
	}
	<-s.sem
	if _, err := s.ListProcesses(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
}

// TestRealBusyLoop: on this machine's /proc a busy loop reads near 100 in
// the second sample, and two calls at once do not disturb each other.
func TestRealBusyLoop(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc")
	}
	if _, err := os.Stat("/proc/self/stat"); err != nil {
		t.Skip("no /proc")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, "sh", "-c", "while :; do :; done")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); cmd.Wait() }()
	pid := int32(cmd.Process.Pid)

	s := New(Config{})
	read := func() float64 {
		t.Helper()
		l, err := s.ListProcesses(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range l.Processes {
			if p.Pid == pid {
				return p.CpuPercent
			}
		}
		t.Fatalf("busy loop %d is not listed", pid)
		return 0
	}
	read()
	time.Sleep(1200 * time.Millisecond)
	var wg sync.WaitGroup
	res := make([]float64, 2)
	for i := range res {
		wg.Go(func() { res[i] = read() })
	}
	wg.Wait()
	for i, v := range res {
		if v < 60 || v > 105 {
			t.Errorf("concurrent call %d reads %.1f for a busy loop, want near 100", i, v)
		}
	}
}
