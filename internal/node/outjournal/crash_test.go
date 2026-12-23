package outjournal

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// TestRecoverEveryCut damages the end of a segment at every byte of its last
// records, in every way a crash can, and opens it in the same and in another
// boot. What comes out is always a correct prefix.
func TestRecoverEveryCut(t *testing.T) {
	// The journal: some synced output, then records that are not synced.
	dir := t.TempDir()
	var syncedSize, full int64
	var wrote [2]string
	type point struct {
		pos int64
		end [2]int64
	}
	var points []point // record boundaries
	synctest.Test(t, func(t *testing.T) {
		src := t.TempDir()
		s := mustOpen(t, testOptions(src))
		j := mustCreate(t, s, Spec{})
		add := func(stream Stream, p string) {
			j.Append(stream, []byte(p))
			wrote[stream] += p
		}
		add(Stdout, "synced out")
		add(Stderr, "synced err")
		settle()
		syncedSize = j.segs[0].size
		points = append(points, point{syncedSize, j.end})
		for _, step := range []func(){
			func() { add(Stdout, "first") },
			func() { add(Stderr, "second\n") },
			func() { add(Stdout, "3") },
			func() { add(Stdout, "the fourth one") },
		} {
			step()
			points = append(points, point{j.segs[0].size, j.end})
		}
		full = j.segs[0].size
		if err := os.CopyFS(filepath.Join(dir, "src"), os.DirFS(src)); err != nil {
			t.Fatal(err)
		}
		mustClose(t, s)
	})
	src := filepath.Join(dir, "src")
	seg := segFiles(t, src, sbA, "c1")[0]
	good, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(good)) != full {
		t.Fatalf("segment has %d bytes, want %d", len(good), full)
	}

	for _, how := range []string{"cut", "zeros", "garbage", "bit"} {
		for _, boot := range []string{"boot-1", "boot-2"} {
			t.Run(how+"/"+boot, func(t *testing.T) {
				for cut := syncedSize; cut < full; cut++ {
					b := bytes.Clone(good)
					switch how {
					case "cut":
						b = b[:cut]
					case "zeros":
						clear(b[cut:])
						if b[cut] == good[cut] {
							b[cut] = 0xff // a cut has to change something
						}
					case "garbage":
						copy(b[cut:], pattern(uint64(cut), len(b)))
						b[cut] = ^good[cut]
					case "bit":
						b[cut] ^= 1 << (cut % 8)
					}
					if err := os.WriteFile(seg, b, 0o600); err != nil {
						t.Fatal(err)
					}
					// The last boundary at or below the first changed byte.
					want := points[0]
					for _, p := range points {
						if p.pos <= cut {
							want = p
						}
					}
					synctest.Test(t, func(t *testing.T) {
						opts := testOptions(copyDir(t, src))
						opts.BootID = boot
						for round := range 2 { // the second one finds what the first left
							s := mustOpen(t, opts)
							j := mustGet(t, s, sbA, "c1")
							if round == 0 && boot == "boot-1" {
								if j.Ended() {
									t.Fatal("ended by a restart")
								}
								// The follower goes on.
								for stream := range Stream(2) {
									j.Append(stream, []byte(wrote[stream][j.End(stream):]))
								}
							}
							settle()
							for stream := range Stream(2) {
								exp := wrote[stream]
								if boot == "boot-2" {
									exp = exp[:want.end[stream]]
								}
								wantSpans := []span{{0, int64(len(exp)), exp}}
								if got := readAll(t, s, sbA, "c1", stream, 0, 100); !slices.Equal(got, wantSpans) {
									t.Fatalf("cut at %d: read %v, want %q", cut, got, exp)
								}
								if got := collect(t, j, stream, 0, 100); !slices.Equal(got, wantSpans) {
									t.Fatalf("cut at %d: collected %v, want %q", cut, got, exp)
								}
							}
							st := j.Status()
							if boot == "boot-2" && (st.End == nil || st.End.Status != nodev1.CommandStatus_COMMAND_STATUS_LOST || !st.End.Truncated) {
								t.Fatalf("cut at %d: end %v", cut, st.End)
							}
							if j.OtherBoot() != (boot == "boot-2") {
								t.Fatalf("OtherBoot = %v", j.OtherBoot())
							}
							mustClose(t, s)
						}
					})
				}
			})
		}
	}
}

// crashModel is what a scenario knows at the moment of a crash.
type crashModel struct {
	wrote   [2][]byte // by Append, returned or not
	kept    [2]int64  // ends after the last Append that returned
	offered [2][]span // what Next gave
	end     *nodev1.OutputFinished
	acked   [2]int64
	dropped bool
	started bool
	done    bool // the scenario ran to its end
}

// crashScenario uses every file operation of the store: segments roll, gaps,
// acks, releases, a roll of the active file, the end and the final ack.
func crashScenario(s *Store, dead func() bool, m *crashModel) {
	j, err := s.Create(Spec{Sandbox: sbA, Command: "c1", ProcessID: 9})
	if err != nil || dead() {
		return
	}
	j.Start(time.Now())
	if dead() {
		return
	}
	m.started = true
	look := func() {
		settle()
		if dead() {
			return
		}
		st := j.Status()
		for stream := range Stream(2) {
			off := m.acked[stream]
			if k := len(m.offered[stream]); k > 0 {
				off = m.offered[stream][k-1].to
			}
			for {
				p, ok, err := j.Next(stream, off, 1<<20)
				if err != nil || !ok {
					break
				}
				m.offered[stream] = append(m.offered[stream], span{p.From, p.To, string(p.Data)})
				off = p.To
			}
		}
		m.end = st.End
	}
	add := func(stream Stream, n int) {
		if dead() {
			return
		}
		p := pattern(uint64(len(m.wrote[0])+len(m.wrote[1])), n)
		m.wrote[stream] = append(m.wrote[stream], p...)
		j.Append(stream, p)
		if !dead() {
			m.kept[stream] = int64(len(m.wrote[stream]))
		}
	}
	ack := func(out, err int64, finished bool) {
		if dead() {
			return
		}
		m.acked = [2]int64{max(m.acked[0], out), max(m.acked[1], err)}
		m.dropped = finished
		j.Ack(out, err, finished)
	}
	for range 5 {
		add(Stdout, 5000)
		add(Stderr, 300)
	}
	look()
	for range 4 {
		add(Stdout, 9000)
	}
	ack(20000, 100, false)
	look()
	if !dead() {
		m.wrote[0] = append(m.wrote[0], make([]byte, 77)...)
		j.Gap(Stdout, int64(len(m.wrote[0])))
	}
	add(Stdout, 10)
	add(Stderr, 12000)
	look()
	ack(j.End(Stdout), j.End(Stderr), false) // the active file goes too
	look()
	add(Stdout, 1000)
	if dead() {
		return
	}
	j.Finish(exited)
	look()
	ack(j.End(Stdout), j.End(Stderr), true)
	settle()
	m.done = !dead()
}

// TestCrashEveryStep stops the disk at every single operation of a scenario,
// cleanly and in the middle of a write, then opens what is there: after a
// death of the process, and after a host crash that took all that was not
// synced.
func TestCrashEveryStep(t *testing.T) {
	for _, torn := range []int{0, 47, 2000} {
		for _, crash := range []string{"process", "cut", "zeros", "garbage", "kept"} {
			t.Run(fmt.Sprintf("%s/%d", crash, torn), func(t *testing.T) {
				for step := 1; ; step++ {
					var m crashModel
					synctest.Test(t, func(t *testing.T) { crashOnce(t, step, torn, crash, &m) })
					if t.Failed() {
						t.Fatalf("at step %d", step)
					}
					if m.done {
						if step < 60 {
							t.Errorf("only %d steps", step)
						}
						return
					}
				}
			})
		}
	}
}

func crashOnce(t *testing.T, step, torn int, crash string, m *crashModel) {
	dir := t.TempDir()
	fsys := newFaultFS(t, dir)
	n := 0
	isDead := false
	last := ""
	fsys.setFault(func(op, name string) (int, error) {
		if isDead {
			return 0, errInjected
		}
		if op == "read" || op == "open" {
			return 0, nil
		}
		if n++; n == step {
			isDead = true
			last = op + " " + name
			return torn, errInjected
		}
		return 0, nil
	})
	dead := func() bool {
		fsys.mu.Lock()
		defer fsys.mu.Unlock()
		return isDead
	}
	opts := testOptions(dir)
	opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, MinSandboxBytes // 16 KiB segments
	s, err := open(opts, fsys)
	if err != nil {
		t.Fatal(err)
	}
	crashScenario(s, dead, m)
	if m.done {
		mustClose(t, s)
		return
	}
	left := ""
	if crash == "process" {
		left = copyDir(t, dir)
	} else {
		left = fsys.hostCrash(t, dir, crash)
		opts.BootID = "boot-2"
	}
	s.Close() // can't succeed: its disk is gone
	opts.Dir = left
	var log syncBuffer
	opts.Log = slog.New(slog.NewTextHandler(&log, nil))
	for round := range 2 {
		s := mustOpen(t, opts)
		settle()
		bad := func(format string, args ...any) {
			t.Helper()
			t.Errorf("died at %s, round %d: %s\nlog: %s", last, round, fmt.Sprintf(format, args...), log.String())
		}
		if aside, _ := filepath.Glob(filepath.Join(left, sbA, damagedPrefix+"*")); len(aside) != 0 {
			bad("moved aside: %v", aside)
		}
		j, ok := s.Get(sbA, "c1")
		if !ok {
			if !m.dropped && (crash == "process" && m.started || m.offered[0] != nil) {
				bad("the journal is gone")
			}
			if got := s.Bytes(); got != 0 {
				bad("no journal, but %d bytes", got)
			}
			mustClose(t, s)
			continue
		}
		if _, started := j.Started(); !started {
			if crash == "process" && m.started || m.offered[0] != nil {
				bad("the start is gone")
			}
			mustClose(t, s)
			continue
		}
		st := j.Status()
		for stream := range Stream(2) {
			if st.Acked[stream] > m.acked[stream] {
				bad("stream %d: acked %d, the server said %d", stream, st.Acked[stream], m.acked[stream])
			}
			got := readAll(t, s, sbA, "c1", stream, st.Acked[stream], 1<<20)
			checkSpans(t, got, m.wrote[stream])
			if crash == "process" && j.End(stream) < m.kept[stream] {
				bad("stream %d ends at %d of %d", stream, j.End(stream), m.kept[stream])
			}
			if st.Acked[stream] < st.Synced[stream] || len(got) > 0 {
				if c := collect(t, j, stream, st.Acked[stream], 1<<20); describe(c) != describe(got) {
					bad("stream %d: collected %s, read %s", stream, describe(c), describe(got))
				}
			}
			// Whatever was offered before comes again, unless acknowledged.
			for _, sp := range m.offered[stream] {
				from := max(sp.from, st.Acked[stream])
				if sp.to <= from {
					continue
				}
				if j.End(stream) < sp.to {
					bad("stream %d: [%d,%d) was offered, it ends at %d", stream, sp.from, sp.to, j.End(stream))
					continue
				}
				if sp.data == "" {
					continue
				}
				r, err := s.Read(sbA, "c1", stream, from, int(sp.to-from))
				if err != nil || r.Offset != from || string(r.Data) != sp.data[from-sp.from:] {
					bad("stream %d: [%d,%d) was offered, now %d bytes at %d, %v", stream, from, sp.to, len(r.Data), r.Offset, err)
				}
			}
		}
		switch {
		case m.end != nil && (st.End == nil || st.End.Status != m.end.Status || st.End.StdoutBytes != m.end.StdoutBytes):
			bad("end %v was offered, now %v", m.end, st.End)
		case crash != "process" && (st.End == nil || m.end == nil && st.End.Status != exited.Status && !st.End.Truncated):
			bad("end %v after a host crash", st.End)
		}
		if round == 0 {
			// Acknowledged completely, nothing stays.
			if st.End != nil && step%2 == 0 {
				j.Ack(st.End.StdoutBytes, st.End.StderrBytes, true)
				settle()
				if got := s.Bytes(); got != 0 {
					bad("%d bytes after the last ack", got)
				}
				mustClose(t, s)
				return
			}
		}
		mustClose(t, s)
	}
}

// TestDropNeverResurrects stops every step of a drop. The journal is there
// with all its bytes, or it is gone.
func TestDropNeverResurrects(t *testing.T) {
	for step := 1; step < 20; step++ {
		synctest.Test(t, func(t *testing.T) {
			dir := t.TempDir()
			fsys := newFaultFS(t, dir)
			opts := testOptions(dir)
			opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10
			s, err := open(opts, fsys)
			if err != nil {
				t.Fatal(err)
			}
			wrote := pattern(1, 100<<10)
			j := mustCreate(t, s, Spec{})
			j.Append(Stdout, wrote)
			j.Finish(exited)
			settle()
			n := 0
			fsys.setFault(func(string, string) (int, error) {
				if n++; n >= step {
					return 0, errInjected
				}
				return 0, nil
			})
			j.Discard()
			settle()
			opts.Dir = copyDir(t, dir)
			s.Close() // its disk may have failed
			s = mustOpen(t, opts)
			defer mustClose(t, s)
			if _, ok := s.Get(sbA, "c1"); ok {
				if step > 1 {
					t.Errorf("step %d: it is back", step)
				}
				if n := checkSpans(t, readAll(t, s, sbA, "c1", Stdout, 0, 1<<20), wrote); n != len(wrote) {
					t.Errorf("step %d: it is back with %d bytes", step, n)
				}
			} else if s.Bytes() != 0 {
				t.Errorf("step %d: %d bytes left", step, s.Bytes())
			}
		})
	}
}

// TestUnsyncedAgain: what was above the synced position when the process
// died is not offered by the next one before it synced it itself.
func TestUnsyncedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s := mustOpen(t, testOptions(dir))
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, []byte("synced"))
		settle()
		j.Append(Stdout, []byte(" not"))
		opts := testOptions(copyDir(t, dir))
		mustClose(t, s)
		fsys := newFaultFS(t, opts.Dir)
		hold := true
		fsys.setFault(func(op, _ string) (int, error) {
			if op == "sync" && hold {
				return 0, fmt.Errorf("%w: %w", errOpen, errInjected) // later
			}
			return 0, nil
		})
		s, err := open(opts, fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		j = mustGet(t, s, sbA, "c1")
		settle()
		if got := collect(t, j, Stdout, 0, 100); len(got) != 1 || got[0].data != "synced" {
			t.Errorf("before the sync: %v", got)
		}
		fsys.setFault(nil)
		settle()
		if got := collect(t, j, Stdout, 0, 100); len(got) != 1 || got[0].data != "synced not" {
			t.Errorf("after the sync: %v", got)
		}
	})
}

// TestUnstarted: a journal that never started is kept and reported so.
func TestUnstarted(t *testing.T) {
	dir := t.TempDir()
	opts := testOptions(dir)
	now := time.UnixMilli(1_700_000_000_123)
	opts.Now = func() time.Time { return now }
	s := mustOpen(t, opts)
	spec := Spec{Sandbox: sbA, Command: "c1", ProcessID: 4, TextSum: [32]byte{9, 8}, MaxStreamBytes: 77}
	mustCreate(t, s, spec)
	mustClose(t, s)
	opts.BootID = "boot-2"
	s = mustOpen(t, opts)
	defer mustClose(t, s)
	got := s.Unfinished(sbA)
	if len(got) != 1 || got[0].Spec() != spec || !got[0].OtherBoot() || !got[0].Created().Equal(now) {
		t.Fatalf("Unfinished = %v", got)
	}
	if _, ok := got[0].Started(); ok || got[0].Ended() {
		t.Error("it counts as started")
	}
	if !got[0].Finish(End{Status: nodev1.CommandStatus_COMMAND_STATUS_LOST}) || len(s.Unfinished("")) != 0 {
		t.Error("it can't be finished")
	}
}

// FuzzRecover opens a journal with arbitrary segment and state files.
// Nothing panics, and a byte that comes out was written: every one of the
// original output repeats its position.
func FuzzRecover(f *testing.F) {
	src := f.TempDir()
	opts := testOptions(src)
	opts.Now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	s := mustOpen(f, opts)
	j := mustCreate(f, s, Spec{})
	j.Append(Stdout, []byte("0123456789"))
	j.Gap(Stdout, 20)
	j.Append(Stdout, []byte("0123456789"))
	j.Append(Stderr, []byte("01234"))
	j.Ack(3, 1, false)
	j.Finish(exited)
	mustClose(f, s)
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(src, sbA, "c1", name))
		if err != nil {
			f.Fatal(err)
		}
		return b
	}
	seg, st, meta := read("00000001.seg"), read(stateName), read(metaName)
	f.Add(seg, st, meta, false, false)
	f.Add(seg, st, meta, true, false)
	f.Add(seg[:len(seg)-3], st, meta, true, false)
	f.Add(seg[:headLen+50], st[:stateLen], meta, true, false)
	f.Add([]byte{}, st, meta, false, false)
	f.Add(seg, []byte{}, []byte("{}"), false, false)
	huge := bytes.Clone(seg)
	copy(huge[headLen+4:], "\xff\xff\xff\xff")
	f.Add(huge, st, meta, false, false)
	// The journal of a command suspended into a snapshot: started, marked, no
	// end, cut at every length, in this boot and in another.
	susp := f.TempDir()
	sopts := testOptions(susp)
	sopts.Now = func() time.Time { return time.UnixMilli(1_700_000_000_000) }
	ss := mustOpen(f, sopts)
	sj := mustCreate(f, ss, Spec{ProcessID: 3})
	sj.Start(time.UnixMilli(1_700_000_000_000))
	sj.Append(Stdout, []byte("0123456789"))
	sj.Append(Stderr, []byte("01234"))
	sj.Append(Stdout, []byte("0123456789"))
	if err := sj.Suspend(); err != nil {
		f.Fatal(err)
	}
	mustClose(f, ss)
	sread := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(susp, sbA, "c1", name))
		if err != nil {
			f.Fatal(err)
		}
		return b
	}
	sseg, sst, smeta := sread("00000001.seg"), sread(stateName), sread(metaName)
	for n := range len(sseg) + 1 {
		f.Add(sseg[:n], sst, smeta, false, true)
		f.Add(sseg[:n], sst, smeta, true, true)
	}
	f.Fuzz(func(t *testing.T, seg, st, meta []byte, reboot, suspended bool) {
		dir := t.TempDir()
		cmd := filepath.Join(dir, sbA, "c1")
		if err := os.MkdirAll(cmd, 0o700); err != nil {
			t.Fatal(err)
		}
		for name, b := range map[string][]byte{"00000001.seg": seg, stateName: st, metaName: meta} {
			if err := os.WriteFile(filepath.Join(cmd, name), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if suspended {
			if err := os.WriteFile(filepath.Join(cmd, suspendedName), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		opts := testOptions(dir)
		if reboot {
			opts.BootID = "boot-2"
		}
		s := mustOpen(t, opts)
		defer s.Close() // a full disk is no finding
		j, ok := s.Get(sbA, "c1")
		if !ok {
			return
		}
		// The mark is read back: a journal with it and no end is suspended.
		if suspended && !j.Ended() && !j.Suspended() {
			t.Fatal("a marked journal without an end recovers unsuspended")
		}
		check := func(from int64, data []byte) {
			for i, b := range data {
				if int64(b-'0') != (from+int64(i))%10 {
					t.Fatalf("byte %q at %d", b, from+int64(i))
				}
			}
		}
		for stream := range Stream(2) {
			for off := j.Status().Acked[stream]; ; {
				r, err := s.Read(sbA, "c1", stream, off, 7)
				if err != nil || len(r.Data) == 0 {
					break
				}
				check(r.Offset, r.Data)
				off = r.Offset + int64(len(r.Data))
			}
			for off := j.Status().Acked[stream]; ; {
				p, ok, err := j.Next(stream, off, 7)
				if err != nil || !ok {
					break
				}
				if p.From != off || p.To <= off {
					t.Fatalf("Next(%d) = [%d,%d)", off, p.From, p.To)
				}
				check(p.From, p.Data)
				off = p.To
			}
		}
		j.Append(Stdout, nil)
		j.Finish(exited)
	})
}

// --- kill -9 ---

const killEnv = "OUTJOURNAL_TEST_KILL_DIR"

// killReport is one line of the child: what is true after a call returned.
type killReport struct {
	Stream Stream `json:"stream"`
	End    int64  `json:"end"`
	Acked  int64  `json:"acked"`
}

func TestMain(m *testing.M) {
	if dir := os.Getenv(killEnv); dir != "" {
		killChild(dir)
		return
	}
	os.Exit(m.Run())
}

// killByte is the output of the child: a function of stream and offset.
func killByte(stream Stream, off int64) byte {
	x := uint64(off)*0x9e3779b97f4a7c15 + uint64(stream)*77
	return byte(x >> 56)
}

// killChild writes, syncs and acknowledges until it is killed, and reports
// on stdout. It goes on where the journal ends, as a follower does.
func killChild(dir string) {
	opts := killOptions(dir)
	s, err := Open(opts)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	j, ok := s.Get(sbA, "c1")
	if !ok {
		if j, err = s.Create(Spec{Sandbox: sbA, Command: "c1", ProcessID: 1}); err != nil {
			fmt.Fprintln(os.Stderr, "create:", err)
			os.Exit(1)
		}
		j.Start(time.Now())
	}
	report := func(r killReport) {
		b, err := json.Marshal(r)
		if err == nil {
			_, err = os.Stdout.Write(append(b, '\n'))
		}
		if err != nil {
			os.Exit(1) // the parent is gone
		}
	}
	deadline := time.Now().Add(20 * time.Second) // never outlives the test for long
	for i := 0; time.Now().Before(deadline); i++ {
		stream := Stream(rand.IntN(2))
		p := make([]byte, 1+rand.IntN(3000))
		if rand.IntN(20) == 0 {
			p = make([]byte, 100<<10)
		}
		off := j.End(stream)
		for k := range p {
			p[k] = killByte(stream, off+int64(k))
		}
		n, _ := j.Offer(stream, p)
		report(killReport{Stream: stream, End: off + int64(n), Acked: j.Status().Acked[stream]})
		if rand.IntN(10) == 0 {
			j.mu.Lock()
			j.touchLocked(true) // a sync now, not in a second
			j.mu.Unlock()
		}
		if rand.IntN(15) == 0 || n < len(p) {
			st := j.Status()
			out := st.Acked[0] + rand.Int64N(st.Synced[0]-st.Acked[0]+1)
			errs := st.Acked[1] + rand.Int64N(st.Synced[1]-st.Acked[1]+1)
			if rand.IntN(3) == 0 {
				out, errs = st.Synced[0], st.Synced[1]
			}
			// Reported before: the parent must allow both.
			report(killReport{Stream: Stdout, End: -1, Acked: out})
			report(killReport{Stream: Stderr, End: -1, Acked: errs})
			j.Ack(out, errs, false)
		}
	}
}

func killOptions(dir string) Options {
	opts := testOptions(dir)
	opts.MaxBytes, opts.MaxSandboxBytes = 8<<20, 1<<20 // 128 KiB segments
	return opts
}

// TestKillDuringWrites kills a process with SIGKILL at a random moment
// between writes, syncs, acks and deletes, 200 times on the same journal, and
// opens it after each: nothing the child reported is missing, changed or
// repeated.
func TestKillDuringWrites(t *testing.T) {
	rounds := 200
	if testing.Short() {
		rounds = 20
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "output")
	var end, acked [2]int64
	var total int64
	for round := range rounds {
		cmd := exec.CommandContext(t.Context(), exe)
		cmd.Env = append(os.Environ(), killEnv+"="+dir)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		// Every other round counts from the child's first report, not from its
		// start: on a busy machine it may need longer than that to open the
		// journal, and would never write.
		delay := time.Duration(5+rand.IntN(40)) * time.Millisecond
		first := delay
		if round%2 == 1 {
			first = 10 * time.Second
		}
		kill := time.AfterFunc(first, func() { cmd.Process.Kill() })
		sc := bufio.NewScanner(out)
		for lines := 0; sc.Scan(); lines++ {
			if lines == 0 && round%2 == 1 {
				kill.Reset(delay)
			}
			var r killReport
			if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
				break // the line it died in
			}
			end[r.Stream] = max(end[r.Stream], r.End)
			acked[r.Stream] = max(acked[r.Stream], r.Acked)
		}
		_, _ = io.Copy(io.Discard, out)
		werr := cmd.Wait()
		kill.Stop()
		if ee, ok := errors.AsType[*exec.ExitError](werr); !ok || ee.Exited() {
			t.Fatalf("round %d: child ended with %v: %s", round, werr, stderr.String())
		}

		var log syncBuffer
		opts := killOptions(dir)
		opts.Log = slog.New(slog.NewTextHandler(&log, nil))
		s := mustOpen(t, opts)
		j, ok := s.Get(sbA, "c1")
		if !ok {
			if end != [2]int64{} {
				t.Fatalf("round %d: the journal is gone: %s", round, log.String())
			}
			mustClose(t, s)
			continue
		}
		st := j.Status()
		for stream := range Stream(2) {
			if j.End(stream) < end[stream] {
				t.Fatalf("round %d: stream %d ends at %d, reported %d", round, stream, j.End(stream), end[stream])
			}
			if st.Acked[stream] > acked[stream] {
				t.Fatalf("round %d: stream %d acked to %d, at most %d was", round, stream, st.Acked[stream], acked[stream])
			}
			for off := st.Acked[stream]; off < j.End(stream); {
				r, err := s.Read(sbA, "c1", stream, off, 1<<20)
				if err != nil || r.Offset != off || len(r.Data) == 0 {
					t.Fatalf("round %d: stream %d at %d of %d: %d bytes at %d, %v", round, stream, off, j.End(stream), len(r.Data), r.Offset, err)
				}
				for i, b := range r.Data {
					if b != killByte(stream, off+int64(i)) {
						t.Fatalf("round %d: stream %d: wrong byte at %d", round, stream, off+int64(i))
					}
				}
				off += int64(len(r.Data))
				total += int64(len(r.Data))
			}
			end[stream] = j.End(stream)
		}
		if strings.Contains(log.String(), "level=ERROR") {
			t.Fatalf("round %d: %s", round, log.String())
		}
		mustClose(t, s)
	}
	t.Logf("%d rounds, streams at %v, acked %v, %d bytes compared", rounds, end, acked, total)
	if end[0] == 0 || acked[0] == 0 {
		t.Error("the child never got anywhere")
	}
}

// TestTinyWrites: ten million one-byte writes with a bounded heap.
func TestTinyWrites(t *testing.T) {
	n := 10_000_000
	if testing.Short() || raceEnabled {
		n = 200_000
	}
	opts := testOptions(t.TempDir())
	opts.MaxBytes, opts.MaxSandboxBytes = 1<<30, 1<<30
	s := mustOpen(t, opts)
	defer mustClose(t, s)
	j := mustCreate(t, s, Spec{})
	heap := func() uint64 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		return ms.HeapAlloc
	}
	before := heap()
	at := time.Now()
	p := []byte{0}
	for i := range n {
		p[0] = byte(i % 251)
		j.Append(Stdout, p)
	}
	took := time.Since(at)
	grown := int64(heap()) - int64(before)
	t.Logf("%d appends in %v, %v each; heap grew by %d KiB; %d MiB on the disk", n, took, took/time.Duration(n), grown>>10, s.Bytes()>>20)
	if grown > 4<<20 {
		t.Errorf("the heap grew by %d bytes", grown)
	}
	at = time.Now()
	for _, off := range []int{0, n / 2, n - 1} {
		r, err := s.Read(sbA, "c1", Stdout, int64(off), 1)
		if err != nil || len(r.Data) != 1 || r.Data[0] != byte(off%251) {
			t.Errorf("Read(%d) = %v, %v", off, r.Data, err)
		}
	}
	t.Logf("a read takes %v", time.Since(at)/3)
}

// TestHostCrashHole: the disk kept a later segment but not an earlier one,
// which a host crash may do to files that were not synced. What is known ends
// at the hole.
func TestHostCrashHole(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   func(size int) int // the first byte that is lost
	}{
		{"head", func(int) int { return 0 }},
		{"body", func(size int) int { return size / 2 }},
		{"everything", func(int) int { return -1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				opts := testOptions(dir)
				opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10 // 32 KiB segments
				s := mustOpen(t, opts)
				j := mustCreate(t, s, Spec{})
				wrote := pattern(1, 120<<10)
				j.Append(Stdout, wrote[:1000])
				settle()
				for i := 1000; i < len(wrote); i += 1000 {
					j.Append(Stdout, wrote[i:min(i+1000, len(wrote))])
				}
				opts.Dir = copyDir(t, dir)
				mustClose(t, s)
				files := segFiles(t, opts.Dir, sbA, "c1")
				if len(files) < 4 {
					t.Fatalf("%d segments", len(files))
				}
				b, err := os.ReadFile(files[1])
				if err != nil {
					t.Fatal(err)
				}
				if at := tc.at(len(b)); at < 0 {
					b = nil
				} else {
					clear(b[at:])
				}
				if err := os.WriteFile(files[1], b, 0o600); err != nil {
					t.Fatal(err)
				}
				opts.BootID = "boot-2"
				for range 2 {
					s := mustOpen(t, opts)
					settle()
					j := mustGet(t, s, sbA, "c1")
					got := collect(t, j, Stdout, 0, 1<<20)
					n := checkSpans(t, got, wrote)
					if len(got) != 1 || n < 30000 || n > 50000 || j.End(Stdout) != int64(n) {
						t.Errorf("collected %s, end %d; want one prefix up to the hole", describe(got), j.End(Stdout))
					}
					if st := j.Status(); st.End == nil || !st.End.Truncated || st.End.Status != nodev1.CommandStatus_COMMAND_STATUS_LOST {
						t.Errorf("end %v", st.End)
					}
					mustClose(t, s)
				}
			})
		})
	}
}

// TestReleaseNeedsSuccessor: an acknowledged segment stays until the next
// one is synced, else a host crash could take both.
func TestReleaseNeedsSuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		opts := testOptions(dir)
		opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, pattern(1, 20000))
		settle()
		j.Append(Stdout, pattern(2, 20000)) // starts the second one
		j.mu.Lock()
		j.acked = j.end
		again := j.releaseLocked()
		j.mu.Unlock()
		if n := len(segFiles(t, dir, sbA, "c1")); n != 2 || again {
			t.Errorf("%d segments before the sync, want 2", n)
		}
		settle()
		j.Ack(1<<40, 0, false)
		j.mu.Lock()
		j.touchLocked(true)
		j.mu.Unlock()
		settle()
		if n := len(segFiles(t, dir, sbA, "c1")); n != 1 {
			t.Errorf("%d segments after the sync, want 1", n)
		}
	})
}

// TestAckInOpenGap: the server acknowledged bytes that are only an open gap
// in memory. After a restart the stream still begins there, not before.
func TestAckInOpenGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		s := mustOpen(t, opts)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, []byte("abc"))
		settle()
		j.Gap(Stdout, 50)
		j.Ack(40, 0, false)
		mustClose(t, s)
		s = mustOpen(t, opts)
		defer mustClose(t, s)
		j = mustGet(t, s, sbA, "c1")
		if st := j.Status(); st.Acked[0] != 40 || j.End(Stdout) != 40 {
			t.Fatalf("acked %d, end %d; want 40", st.Acked[0], j.End(Stdout))
		}
		j.Append(Stdout, []byte("de"))
		settle()
		if got, want := collect(t, j, Stdout, 40, 10), []span{{40, 42, "de"}}; !slices.Equal(got, want) {
			t.Errorf("collected %v, want %v", got, want)
		}
	})
}

// TestOpenTrouble: an I/O error during Open is not damage. The journal stays
// where it is, and the next Open has all of it.
func TestOpenTrouble(t *testing.T) {
	for _, op := range []string{"open", "read"} {
		for _, name := range []string{metaName, stateName, "00000001.seg", "00000002.seg"} {
			t.Run(op+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					opts := testOptions(t.TempDir())
					opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10
					wrote := pattern(1, 50<<10)
					s := mustOpen(t, opts)
					j := mustCreate(t, s, Spec{})
					j.Append(Stdout, wrote)
					j.Finish(exited)
					mustClose(t, s)

					fsys := newFaultFS(t, opts.Dir)
					failed := false
					fsys.setFault(func(o, n string) (int, error) {
						if o == op && filepath.Base(n) == name && !failed {
							failed = true
							return 0, errInjected
						}
						return 0, nil
					})
					var log syncBuffer
					opts.Log = slog.New(slog.NewTextHandler(&log, nil))
					s, err := open(opts, fsys)
					if err != nil {
						t.Fatal(err)
					}
					if _, ok := s.Get(sbA, "c1"); ok || !failed {
						t.Fatalf("served %v, fault fired %v", ok, failed)
					}
					if _, err := s.Create(Spec{Sandbox: sbA, Command: "c1"}); !errors.Is(err, ErrExists) {
						t.Errorf("Create = %v, want ErrExists", err)
					}
					if s.Bytes() < 50<<10 || !strings.Contains(log.String(), "injected") {
						t.Errorf("%d bytes counted, log %q", s.Bytes(), log.String())
					}
					mustClose(t, s)
					s = mustOpen(t, opts)
					defer mustClose(t, s)
					settle()
					j = mustGet(t, s, sbA, "c1")
					if n := checkSpans(t, collect(t, j, Stdout, 0, 1<<20), wrote); n != len(wrote) {
						t.Errorf("%d of %d bytes", n, len(wrote))
					}
					if st := j.Status(); st.End == nil || st.End.Truncated {
						t.Errorf("end %v", st.End)
					}
				})
			})
		}
	}
}

// TestSyncLog: a disk whose sync keeps failing is logged once a minute, and
// at once when it fails again after a success.
func TestSyncLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fsys := newFaultFS(t, t.TempDir())
		var log syncBuffer
		opts := testOptions("unused")
		opts.Log = slog.New(slog.NewTextHandler(&log, nil))
		s, err := open(opts, fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		lines := func() int { return strings.Count(log.String(), "sync failed") }
		fail := func(op, _ string) (int, error) {
			if op == "sync" {
				return 0, errInjected
			}
			return 0, nil
		}
		fsys.setFault(fail)
		for range 150 {
			j.Append(Stdout, []byte("x"))
			time.Sleep(time.Second)
		}
		if n := lines(); n != 3 {
			t.Errorf("%d lines in 150 s, want 3", n)
		}
		fsys.setFault(nil)
		j.Append(Stdout, []byte("x"))
		settle()
		fsys.setFault(fail)
		j.Append(Stdout, []byte("x"))
		settle()
		if n := lines(); n != 4 {
			t.Errorf("%d lines after a success and a failure, want 4", n)
		}
		fsys.setFault(nil)
		settle()
	})
}
