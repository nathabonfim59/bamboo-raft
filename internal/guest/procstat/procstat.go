// Package procstat samples the processes and the load of the machine it runs
// on, from a proc file system, for the guest's ListProcesses and Stats.
//
// One sample reads each /proc/<pid>/stat once. Everything else of a process
// (command line, owner) is read only for the processes a call returns, so the
// cost follows the limit. CPU use is the ticks since a baseline sample over
// the time since it; the baseline is at least [MinBaseline] old, so two calls
// a few milliseconds apart do not give noise (a tick is 10 ms). The sampler
// holds only processes that live, identified by pid and start time.
//
// The proc directory is a field of the sampler, so tests run on fixtures. No
// command line reaches a log or an error.
package procstat

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// MaxListed is the largest limit of a process list.
	MaxListed = 500
	// SampleProcesses is how many processes a stats sample lists.
	SampleProcesses = 12
	// ListCommandChars is the longest command of a listed process, in
	// characters.
	ListCommandChars = 1000
	// SampleCommandChars is the longest command of a process in a stats
	// sample.
	SampleCommandChars = 120
	// MinBaseline is the least age of the sample a CPU figure is measured
	// from.
	MinBaseline = time.Second

	// pfKthread is the PF_KTHREAD flag of /proc/<pid>/stat.
	pfKthread = 0x00200000
	// minElapsed bounds the time a CPU figure of a very young process is
	// divided by.
	minElapsed = 100 * time.Millisecond
	// maxHistory bounds the samples kept as baselines.
	maxHistory = 3
)

// ErrNoProc is returned when the proc directory cannot be read at all.
var ErrNoProc = errors.New("procstat: cannot read the process list")

// Config configures a Sampler. The zero value reads the machine's /proc.
type Config struct {
	// Dir is the proc file system. Default /proc.
	Dir string
	// Root is the file system whose use Stats reports. Default /.
	Root string
	// ClockTicks is the kernel's USER_HZ. Default 100.
	ClockTicks int
	// PageSize is the size of the page /proc/<pid>/stat counts resident
	// memory in. Default the system's.
	PageSize int
	// Now is the clock. Default time.Now.
	Now func() time.Time
	// LookupUser names a uid; ok is false for an unknown one. Default the
	// system's user database.
	LookupUser func(uid uint32) (name string, ok bool)
	// Statfs measures the root file system. Default statfs(2).
	Statfs func(path string) (total, free uint64, err error)
	// Log receives one line when the kernel has no pressure information.
	// nil discards.
	Log *slog.Logger
}

// Sampler samples processes and load. Construct it with [New]; it is safe for
// concurrent use. ListProcesses and Stats share one state.
type Sampler struct {
	dir, root  string
	ticks      float64
	pageSize   uint64
	now        func() time.Time
	lookupUser func(uint32) (string, bool)
	statfs     func(string) (uint64, uint64, error)
	log        *slog.Logger

	// sem lets one scan run at a time. A waiting caller leaves with its
	// context. mu guards hist only and is never held during I/O.
	sem  chan struct{}
	mu   sync.Mutex
	hist []*snapshot

	psiWarned atomic.Bool
}

// New returns a Sampler.
func New(cfg Config) *Sampler {
	s := &Sampler{
		dir:        cmp.Or(cfg.Dir, "/proc"),
		root:       cmp.Or(cfg.Root, "/"),
		ticks:      float64(cmp.Or(cfg.ClockTicks, 100)),
		pageSize:   uint64(cmp.Or(cfg.PageSize, os.Getpagesize())),
		now:        cfg.Now,
		lookupUser: cfg.LookupUser,
		statfs:     cfg.Statfs,
		log:        cfg.Log,
		sem:        make(chan struct{}, 1),
	}
	if s.now == nil {
		s.now = time.Now
	}
	if s.lookupUser == nil {
		s.lookupUser = systemUser
	}
	if s.statfs == nil {
		s.statfs = unixStatfs
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	return s
}

func systemUser(uid uint32) (string, bool) {
	u, err := user.LookupId(strconv.FormatUint(uint64(uid), 10))
	if err != nil || u.Username == "" {
		return "", false
	}
	return u.Username, true
}

func unixStatfs(path string) (total, free uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := uint64(st.Bsize)
	return st.Blocks * bs, st.Bfree * bs, nil
}

// procKey identifies a process: a pid alone could be reused.
type procKey struct {
	pid   int32
	start uint64 // ticks since boot
}

// proc is what the first pass reads of one process.
type proc struct {
	key       procKey
	ppid      int32
	pgrp      int32
	comm      string
	ticks     uint64 // utime + stime
	rss       uint64 // bytes
	cpu       float64
	startedMs int64
}

// snapshot is one sample, kept as a baseline.
type snapshot struct {
	at    time.Time
	ticks map[procKey]uint64
	busy  uint64 // busy ticks of the machine
	total uint64 // all ticks of the machine
}

// scan is the result of the first pass.
type scan struct {
	at     time.Time
	procs  []*proc
	vcpus  uint32
	cpuPct float64
}

// ListProcesses returns the processes of the machine, busiest first: at most
// limit of them (0: [MaxListed]) with commands cut to ListCommandChars. total
// counts all of them. sampledAt is the time of the sample.
func (s *Sampler) ListProcesses(ctx context.Context, limit int) (*nodev1.ProcessList, error) {
	if limit <= 0 {
		limit = MaxListed
	}
	if limit > MaxListed {
		return nil, fmt.Errorf("procstat: limit %d is above %d", limit, MaxListed)
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	sc, err := s.sample(ctx)
	if err != nil {
		return nil, err
	}
	infos, err := s.describe(ctx, sc, limit, ListCommandChars)
	if err != nil {
		return nil, err
	}
	return &nodev1.ProcessList{
		SampledAtUnixMs: sc.at.UnixMilli(),
		Total:           uint32(len(sc.procs)),
		Processes:       infos,
	}, nil
}

// Stats samples the machine: CPU, memory, the root file system, I/O pressure
// and the 12 busiest processes. sandbox_id and command_id stay empty.
func (s *Sampler) Stats(ctx context.Context) (*nodev1.SandboxSample, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	sc, err := s.sample(ctx)
	if err != nil {
		return nil, err
	}
	infos, err := s.describe(ctx, sc, SampleProcesses, SampleCommandChars)
	if err != nil {
		return nil, err
	}
	out := &nodev1.SandboxSample{
		SampledAtUnixMs: sc.at.UnixMilli(),
		CpuPercent:      sc.cpuPct,
		Vcpus:           sc.vcpus,
		ProcessesTotal:  uint32(len(sc.procs)),
		Processes:       infos,
	}
	if total, avail, ok := s.memory(); ok {
		out.MemoryTotalBytes, out.MemoryUsedBytes = total, total-min(avail, total)
	}
	if total, free, err := s.statfs(s.root); err == nil {
		out.DiskTotalBytes, out.DiskUsedBytes = total, total-min(free, total)
	}
	out.IoPressurePercent = s.ioPressure()
	return out, nil
}

func (s *Sampler) acquire(ctx context.Context) error {
	select {
	case s.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (s *Sampler) release() { <-s.sem }

// sample is the first pass: numbers for every process, and the machine's CPU.
// The caller holds the semaphore.
func (s *Sampler) sample(ctx context.Context) (*scan, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNoProc, err)
	}
	busy, total, vcpus, err := s.cpuTimes()
	if err != nil {
		return nil, err
	}
	btime, uptime := s.bootTime()
	sc := &scan{vcpus: vcpus}
	for i, e := range entries {
		if i%64 == 0 && ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		pid, err := strconv.ParseInt(e.Name(), 10, 32)
		if err != nil || pid <= 0 {
			continue
		}
		p, ok := s.readStat(int32(pid))
		if !ok {
			continue // ended during the scan, or a kernel thread
		}
		sc.procs = append(sc.procs, p)
	}
	at := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()
	base := s.baseline(at)
	for _, p := range sc.procs {
		p.startedMs = btime*1000 + int64(float64(p.key.start)/s.ticks*1000)
		var elapsed time.Duration
		var prev uint64
		if old, ok := base.procTicks(p.key); ok {
			elapsed, prev = at.Sub(base.at), old
		} else {
			// Since the process started.
			age := uptime - float64(p.key.start)/s.ticks
			elapsed = time.Duration(age * float64(time.Second))
		}
		elapsed = max(elapsed, minElapsed)
		p.cpu = float64(p.ticks-min(prev, p.ticks)) / s.ticks / elapsed.Seconds() * 100
	}
	// The machine's CPU: busy over all ticks since the baseline (since boot
	// without one).
	var pBusy, pTotal uint64
	if base != nil {
		pBusy, pTotal = base.busy, base.total
	}
	if total > pTotal {
		sc.cpuPct = float64(busy-min(pBusy, busy)) / float64(total-pTotal) * 100 * float64(vcpus)
	}
	sc.at = at
	s.remember(base, at, sc, busy, total)
	return sc, nil
}

// procTicks looks p up in a possibly nil baseline.
func (b *snapshot) procTicks(k procKey) (uint64, bool) {
	if b == nil {
		return 0, false
	}
	t, ok := b.ticks[k]
	return t, ok
}

// baseline returns the newest snapshot that is at least MinBaseline old, or
// nil. s.mu is held.
func (s *Sampler) baseline(at time.Time) *snapshot {
	for i := len(s.hist) - 1; i >= 0; i-- {
		if at.Sub(s.hist[i].at) >= MinBaseline {
			return s.hist[i]
		}
	}
	return nil
}

// remember keeps sc as a later baseline and drops what no baseline will use
// again. s.mu is held.
func (s *Sampler) remember(base *snapshot, at time.Time, sc *scan, busy, total uint64) {
	if base != nil {
		// Older ones can never be chosen again: the clock only moves on.
		i := slices.Index(s.hist, base)
		s.hist = slices.Delete(s.hist, 0, i)
	}
	if n := len(s.hist); n == 0 || at.Sub(s.hist[n-1].at) >= MinBaseline {
		snap := &snapshot{at: at, ticks: make(map[procKey]uint64, len(sc.procs)), busy: busy, total: total}
		for _, p := range sc.procs {
			snap.ticks[p.key] = p.ticks
		}
		s.hist = append(s.hist, snap)
	}
	if len(s.hist) > maxHistory {
		s.hist = slices.Delete(s.hist, 0, len(s.hist)-maxHistory)
	}
}

// readStat reads /proc/<pid>/stat. ok is false for a process that is gone and
// for a kernel thread.
func (s *Sampler) readStat(pid int32) (*proc, bool) {
	data, err := os.ReadFile(filepath.Join(s.dir, strconv.Itoa(int(pid)), "stat"))
	if err != nil {
		return nil, false
	}
	return parseStat(data, pid, s.pageSize)
}

// parseStat parses one stat line. The name can hold spaces, parentheses and
// newlines: it is what lies between the first "(" and the last ")".
func parseStat(data []byte, pid int32, pageSize uint64) (*proc, bool) {
	open := bytes.IndexByte(data, '(')
	closeAt := bytes.LastIndexByte(data, ')')
	if open < 0 || closeAt < open {
		return nil, false
	}
	f := strings.Fields(string(data[closeAt+1:]))
	// state ppid pgrp session tty tpgid flags minflt cminflt majflt cmajflt
	// utime stime cutime cstime priority nice threads itrealvalue starttime
	// vsize rss
	if len(f) < 22 {
		return nil, false
	}
	num := func(i int) (uint64, bool) {
		v, err := strconv.ParseUint(f[i], 10, 64)
		return v, err == nil
	}
	flags, ok1 := num(6)
	utime, ok2 := num(11)
	stime, ok3 := num(12)
	start, ok4 := num(19)
	ppid, err1 := strconv.ParseInt(f[1], 10, 32)
	pgrp, err2 := strconv.ParseInt(f[2], 10, 32)
	if !ok1 || !ok2 || !ok3 || !ok4 || err1 != nil || err2 != nil {
		return nil, false
	}
	if flags&pfKthread != 0 {
		return nil, false
	}
	rss, _ := strconv.ParseInt(f[21], 10, 64) // can be -1 in a dying process
	return &proc{
		key:   procKey{pid: pid, start: start},
		ppid:  int32(ppid),
		pgrp:  int32(pgrp),
		comm:  string(data[open+1 : closeAt]),
		ticks: utime + stime,
		rss:   uint64(max(rss, 0)) * pageSize,
	}, true
}

// describe is the second pass: sorts, cuts at limit and reads the command
// line and the owner of the processes it returns.
func (s *Sampler) describe(ctx context.Context, sc *scan, limit, maxChars int) ([]*nodev1.ProcessInfo, error) {
	procs := slices.Clone(sc.procs)
	slices.SortFunc(procs, func(a, b *proc) int {
		return cmp.Or(cmp.Compare(b.cpu, a.cpu), cmp.Compare(b.rss, a.rss), cmp.Compare(a.key.pid, b.key.pid))
	})
	procs = procs[:min(len(procs), limit)]
	users := map[uint32]string{}
	out := make([]*nodev1.ProcessInfo, 0, len(procs))
	for _, p := range procs {
		if err := ctx.Err(); err != nil {
			return nil, context.Cause(ctx)
		}
		dir := filepath.Join(s.dir, strconv.Itoa(int(p.key.pid)))
		cmd := readCommand(filepath.Join(dir, "cmdline"), maxChars)
		if cmd == "" {
			cmd = cutChars(strings.ToValidUTF8(p.comm, "�"), maxChars)
		}
		out = append(out, &nodev1.ProcessInfo{
			Pid:             p.key.pid,
			ParentPid:       p.ppid,
			User:            s.owner(dir, users),
			CpuPercent:      p.cpu,
			MemoryBytes:     p.rss,
			StartedAtUnixMs: p.startedMs,
			Command:         cmd,
			GroupPid:        p.pgrp,
		})
	}
	return out, nil
}

// owner names the real uid of the process in dir, looked up once per uid and
// sample. An unknown uid is its number; a process that is gone has no owner.
func (s *Sampler) owner(dir string, cache map[uint32]string) string {
	uid, ok := readUID(filepath.Join(dir, "status"))
	if !ok {
		return ""
	}
	if name, ok := cache[uid]; ok {
		return name
	}
	name, ok := s.lookupUser(uid)
	if !ok {
		name = strconv.FormatUint(uint64(uid), 10)
	}
	cache[uid] = name
	return name
}

// readUID reads the real uid from a status file.
func readUID(path string) (uint32, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if rest, ok := strings.CutPrefix(line, "Uid:"); ok {
			f := strings.Fields(rest)
			if len(f) == 0 {
				return 0, false
			}
			v, err := strconv.ParseUint(f[0], 10, 32)
			return uint32(v), err == nil
		}
	}
	return 0, false
}

// readCommand reads at most 4 bytes per wanted character of a cmdline file
// (a process can have megabytes of it) and returns it as one line of at most
// maxChars valid characters, "" when the file is empty or unreadable.
func readCommand(path string, maxChars int) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	buf := make([]byte, 4*maxChars+utf8.UTFMax)
	n, _ := f.Read(buf)
	buf = bytes.TrimRight(buf[:n], "\x00")
	buf = bytes.ReplaceAll(buf, []byte{0}, []byte{' '})
	return cutChars(strings.ToValidUTF8(string(buf), "�"), maxChars)
}

// cutChars returns the first n characters of valid UTF-8 s.
func cutChars(s string, n int) string {
	if len(s) <= n {
		return s
	}
	i := 0
	for ; n > 0 && i < len(s); n-- {
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	return s[:i]
}

// cpuTimes reads the first lines of /proc/stat: busy and total ticks of all
// CPUs, and the number of CPUs.
func (s *Sampler) cpuTimes() (busy, total uint64, vcpus uint32, err error) {
	data, err := os.ReadFile(filepath.Join(s.dir, "stat"))
	if err != nil {
		return 0, 0, 0, fmt.Errorf("procstat: %w", err)
	}
	seen := false
	for line := range strings.SplitSeq(string(data), "\n") {
		name, rest, _ := strings.Cut(line, " ")
		switch {
		case name == "cpu":
			f := strings.Fields(rest)
			// user nice system idle iowait irq softirq steal
			if len(f) < 8 {
				return 0, 0, 0, errors.New("procstat: short cpu line in stat")
			}
			var v [8]uint64
			for i := range v {
				if v[i], err = strconv.ParseUint(f[i], 10, 64); err != nil {
					return 0, 0, 0, errors.New("procstat: bad cpu line in stat")
				}
			}
			// Guest time is already in user. Idle, iowait and steal are not
			// busy.
			busy = v[0] + v[1] + v[2] + v[5] + v[6]
			total = busy + v[3] + v[4] + v[7]
			seen = true
		case strings.HasPrefix(name, "cpu"):
			if _, err := strconv.Atoi(name[3:]); err == nil {
				vcpus++
			}
		}
	}
	if !seen {
		return 0, 0, 0, errors.New("procstat: no cpu line in stat")
	}
	return busy, total, max(vcpus, 1), nil
}

// bootTime reads the boot time (seconds) from stat and the uptime from
// uptime. Missing values are 0: start times are then relative.
func (s *Sampler) bootTime() (btime int64, uptime float64) {
	if data, err := os.ReadFile(filepath.Join(s.dir, "stat")); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			if rest, ok := strings.CutPrefix(line, "btime "); ok {
				btime, _ = strconv.ParseInt(strings.TrimSpace(rest), 10, 64)
			}
		}
	}
	if data, err := os.ReadFile(filepath.Join(s.dir, "uptime")); err == nil {
		first, _, _ := strings.Cut(strings.TrimSpace(string(data)), " ")
		uptime, _ = strconv.ParseFloat(first, 64)
	}
	if math.IsNaN(uptime) || uptime < 0 {
		uptime = 0
	}
	return btime, uptime
}

// memory reads MemTotal and MemAvailable, in bytes.
func (s *Sampler) memory() (total, avail uint64, ok bool) {
	data, err := os.ReadFile(filepath.Join(s.dir, "meminfo"))
	if err != nil {
		return 0, 0, false
	}
	var haveT, haveA bool
	for line := range strings.SplitSeq(string(data), "\n") {
		name, rest, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		f := strings.Fields(rest)
		if len(f) == 0 {
			continue
		}
		kb, err := strconv.ParseUint(f[0], 10, 64)
		if err != nil || kb > math.MaxUint64>>10 {
			continue
		}
		switch name {
		case "MemTotal":
			total, haveT = kb<<10, true
		case "MemAvailable":
			avail, haveA = kb<<10, true
		}
	}
	return total, avail, haveT && haveA
}

// ioPressure reads avg60 of "some" in pressure/io: 0 without PSI, with one
// log line per sampler.
func (s *Sampler) ioPressure() float64 {
	data, err := os.ReadFile(filepath.Join(s.dir, "pressure", "io"))
	if err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			rest, ok := strings.CutPrefix(line, "some ")
			if !ok {
				continue
			}
			for field := range strings.FieldsSeq(rest) {
				if v, ok := strings.CutPrefix(field, "avg60="); ok {
					if p, err := strconv.ParseFloat(v, 64); err == nil && p >= 0 && p <= 100 {
						return p
					}
				}
			}
		}
	}
	if s.psiWarned.CompareAndSwap(false, true) {
		s.log.Info("no I/O pressure information from the kernel; reporting 0")
	}
	return 0
}
