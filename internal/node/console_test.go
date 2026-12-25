package node

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// consoleMarker stands for what a guest prints: it must never be in a log line
// of the node.
const consoleMarker = "planted-console-marker"

// consoleIdleStream is a console that prints nothing until its QEMU is gone.
type consoleIdleStream struct {
	gone   <-chan struct{}
	closed chan struct{}
	once   sync.Once
}

func (s *consoleIdleStream) Read([]byte) (int, error) {
	select {
	case <-s.gone:
		return 0, io.EOF
	case <-s.closed:
		return 0, net.ErrClosed
	}
}

func (s *consoleIdleStream) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

// consoleIdle is the harness's consoleConnect: its fake QEMUs serve no console
// socket.
func consoleIdle(_ context.Context, t consoleTarget) (io.ReadCloser, error) {
	return &consoleIdleStream{gone: t.gone, closed: make(chan struct{})}, nil
}

// consoleReads is consoleIdle for a test that asks when a console is first
// read.
type consoleReads struct {
	mu sync.Mutex
	// read is closed at the first read of the console attached last, nil
	// before one is.
	read chan struct{}
}

func (c *consoleReads) connect(ctx context.Context, t consoleTarget) (io.ReadCloser, error) {
	src, err := consoleIdle(ctx, t)
	if err != nil {
		return nil, err
	}
	read := make(chan struct{})
	c.mu.Lock()
	c.read = read
	c.mu.Unlock()
	return &consoleReadStream{ReadCloser: src, first: sync.OnceFunc(func() { close(read) })}, nil
}

func (c *consoleReads) last() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.read
}

type consoleReadStream struct {
	io.ReadCloser
	first func()
}

func (s *consoleReadStream) Read(p []byte) (int, error) {
	s.first()
	return s.ReadCloser.Read(p)
}

// soon reports whether the console attached last is read within
// 5 s.
func (c *consoleReads) soon() bool {
	select {
	case <-c.last():
		return true
	case <-time.After(5 * time.Second):
		return false
	}
}

// TestConsoleReadAtOnce: only a memory resume holds its console. A disk boot
// reads it while the guest boots, and an adoption as soon as it is attached.
func TestConsoleReadAtOnce(t *testing.T) {
	var boot, adopted consoleReads
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) { cfg.consoleConnect = boot.connect }})
	h.mg.beforeReady = func() {
		if !boot.soon() {
			t.Error("a disk boot's console is not read while the guest boots")
		}
	}
	id := ids.Sandbox()
	h.create(id, nil)

	h.mg.consoleConnect = adopted.connect // read by the next attach only
	v, proc := &vm{id: id}, newFakeProcess()
	t.Cleanup(func() { proc.exit(nil) })
	h.mg.adoptConsole(v, proc, []string{"qemu", "-chardev", "socket,id=serial0,path=/x/tty.sock,server=on,wait=off"})
	consoleTestUntil(t, "the attach of the adopted console", func() bool { return adopted.last() != nil })
	if !adopted.soon() {
		t.Error("an adopted VM's console is not read")
	}
}

// consoleTestFiles opens a console log's two files in a new directory.
func consoleTestFiles(t *testing.T) (cur, old *os.File) {
	t.Helper()
	dir := t.TempDir()
	open := func(name string) *os.File {
		f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	return open("console.log"), open("console.log.1")
}

func consoleTestRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// consoleTestBytes is n bytes in which no two places look alike.
func consoleTestBytes(n int) []byte {
	var b bytes.Buffer
	for i := 0; b.Len() < n; i++ {
		fmt.Fprintf(&b, "%09d\n", i)
	}
	return b.Bytes()[:n]
}

func consoleTestWait(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func consoleTestUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// consoleTestDrops adds up the drop reports in logs.
func consoleTestDrops(t *testing.T, logs *lazyKVMLog) (reports int, behind, unwritten uint64) {
	t.Helper()
	for line := range strings.Lines(logs.tail(1 << 22)) {
		var l struct {
			Msg       string `json:"msg"`
			Behind    uint64 `json:"behind_bytes"`
			Unwritten uint64 `json:"unwritten_bytes"`
		}
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if l.Msg == "node: console output dropped" {
			reports++
			behind += l.Behind
			unwritten += l.Unwritten
		}
	}
	return reports, behind, unwritten
}

// consoleTestNew is a console whose waits are short and whose log lines go to
// logs.
func consoleTestNew(gone <-chan struct{}, connect consoleConnect) (c *console, logs *lazyKVMLog) {
	logs = &lazyKVMLog{}
	c = newConsole(slog.New(slog.NewJSONHandler(logs, nil)).With("sandbox", "bx_console22"), consoleTarget{gone: gone}, connect)
	c.flushEvery, c.dropsEvery = time.Millisecond, 0
	c.redialMin, c.redialMax = time.Millisecond, 2*time.Millisecond
	return c, logs
}

func TestConsoleLogMaxBounds(t *testing.T) {
	for _, tt := range []struct {
		in, want uint64
		ok       bool
	}{
		{0, DefaultConsoleLogMax, true},
		{MinConsoleLogMax - 1, 0, false},
		{MinConsoleLogMax, MinConsoleLogMax, true},
		{MaxConsoleLogMax, MaxConsoleLogMax, true},
		{MaxConsoleLogMax + 1, 0, false},
	} {
		cfg := Config{ConsoleLogMax: tt.in}
		if err := normalizeConsole(&cfg); (err == nil) != tt.ok || tt.ok && cfg.ConsoleLogMax != tt.want {
			t.Errorf("ConsoleLogMax %d = %d, %v; want %d, ok %t", tt.in, cfg.ConsoleLogMax, err, tt.want, tt.ok)
		}
	}
}

// TestConsoleLogStaysInItsBound: however much is written, and in whatever
// pieces, the two files never pass the bound together, and they hold the end
// of the output without a gap, at least half of the bound of it.
func TestConsoleLogStaysInItsBound(t *testing.T) {
	const bound = 64 << 10
	for _, piece := range []int{1000, bound / 2, 3*bound + 17} {
		t.Run(fmt.Sprint(piece), func(t *testing.T) {
			cur, old := consoleTestFiles(t)
			log := newConsoleLog(cur, old, bound)
			if err := log.trim(); err != nil {
				t.Fatal(err)
			}
			sent := consoleTestBytes(10*bound + 321)
			for p := range slices.Chunk(sent, piece) {
				if n, err := log.Write(p); err != nil || n != len(p) {
					t.Fatalf("Write = %d, %v; want %d", n, err, len(p))
				}
				if size := len(consoleTestRead(t, cur.Name())) + len(consoleTestRead(t, old.Name())); size > bound {
					t.Fatalf("the log has %d bytes, its bound is %d", size, bound)
				}
			}
			kept := append(consoleTestRead(t, old.Name()), consoleTestRead(t, cur.Name())...)
			if len(kept) < bound/2 || !bytes.HasSuffix(sent, kept) {
				t.Fatalf("the log keeps %d bytes, the end of the output: %t; want at least %d of its end", len(kept), bytes.HasSuffix(sent, kept), bound/2)
			}
		})
	}
}

// TestConsoleLogTrim: a log of any size that an older node left is cut to its
// end in place, and an older half written under a larger bound goes.
func TestConsoleLogTrim(t *testing.T) {
	const bound = 64 << 10
	big, small := consoleTestBytes(5*bound), consoleTestBytes(100)
	for _, tt := range []struct {
		name                       string
		cur, old, wantCur, wantOld []byte
	}{
		{name: "in its bound", cur: small, old: small, wantCur: small, wantOld: small},
		{name: "too long", cur: big, old: small, wantOld: big[len(big)-bound/2:]},
		{name: "older half too long", cur: small, old: big, wantCur: small},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cur, old := consoleTestFiles(t)
			for f, b := range map[*os.File][]byte{cur: tt.cur, old: tt.old} {
				if _, err := f.Write(b); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.Stat(cur.Name())
			if err != nil {
				t.Fatal(err)
			}
			if err := newConsoleLog(cur, old, bound).trim(); err != nil {
				t.Fatal(err)
			}
			if got := consoleTestRead(t, cur.Name()); !bytes.Equal(got, tt.wantCur) {
				t.Errorf("the log has %d bytes, want %d", len(got), len(tt.wantCur))
			}
			if got := consoleTestRead(t, old.Name()); !bytes.Equal(got, tt.wantOld) {
				t.Errorf("the older half has %d bytes, want %d", len(got), len(tt.wantOld))
			}
			if after, err := os.Stat(cur.Name()); err != nil || !os.SameFile(before, after) {
				t.Errorf("the log is another file now (%v)", err)
			}
		})
	}
}

// consoleTestFile is a log file whose writes wait for gate and fail while fail
// is set.
type consoleTestFile struct {
	*os.File
	gate chan struct{}
	fail atomic.Bool
}

func (f *consoleTestFile) Write(p []byte) (int, error) {
	if f.gate != nil {
		<-f.gate
	}
	if f.fail.Load() {
		return 0, errors.New("no space left on device")
	}
	return f.File.Write(p)
}

// TestConsoleNeverWaitsForTheLog: with a log file that does not take a byte,
// the guest's side goes on at full speed. What was dropped is counted to the
// byte, and reported without a byte of the console.
func TestConsoleNeverWaitsForTheLog(t *testing.T) {
	cur, old := consoleTestFiles(t)
	blocked := &consoleTestFile{File: cur, gate: make(chan struct{})}
	guest, src := net.Pipe()
	gone := make(chan struct{})
	c, logs := consoleTestNew(gone, func(context.Context, consoleTarget) (io.ReadCloser, error) {
		return nil, errors.New("gone")
	})
	go c.drain(t.Context(), src)
	go c.write(newConsoleLog(blocked, old, 64<<20), nil)

	piece := []byte(strings.Repeat(consoleMarker+"\n", 1000))
	sent := 0
	if err := guest.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for sent < 16*consoleGeneration {
		n, err := guest.Write(piece)
		sent += n
		if err != nil {
			t.Fatalf("the guest waited for the node's disk after %d bytes: %v", sent, err)
		}
	}
	close(blocked.gate)
	guest.Close()
	close(gone)
	consoleTestWait(t, "the console's end", c.done)

	logged := len(consoleTestRead(t, cur.Name())) + len(consoleTestRead(t, old.Name()))
	reports, behind, unwritten := consoleTestDrops(t, logs)
	if reports == 0 || behind == 0 || unwritten != 0 || uint64(logged)+behind != uint64(sent) {
		t.Fatalf("%d bytes sent: %d logged, %d reported dropped and %d unwritten in %d reports", sent, logged, behind, unwritten, reports)
	}
	if strings.Contains(logs.tail(1<<22), consoleMarker) {
		t.Fatal("a log line of the node carries the guest's output")
	}
}

// TestConsoleKeepsItsFirstBytes: a console with a limit keeps the start of the
// output, also when the guest floods it faster than the log takes a byte. The
// guest never waits, the flood is reported before anything is written, and
// what did not fit is counted to the byte.
func TestConsoleKeepsItsFirstBytes(t *testing.T) {
	const bound = 2 * consoleGeneration
	b := consoleBuffer{first: bound, wake: make(chan struct{}, 1)}
	if !b.add(make([]byte, bound-1)) || !b.add([]byte("x")) {
		t.Error("output that fits is reported as too much")
	}
	if b.add([]byte("x")) {
		t.Error("a byte too much is not reported")
	}

	cur, _ := consoleTestFiles(t)
	blocked := &consoleTestFile{File: cur, gate: make(chan struct{})}
	guest, src := net.Pipe()
	gone := make(chan struct{})
	c, logs := consoleTestNew(gone, func(context.Context, consoleTarget) (io.ReadCloser, error) {
		return nil, errors.New("gone")
	})
	var full atomic.Int64
	c.keepFirst(bound, func() { full.Add(1) })
	go c.drain(t.Context(), src)
	go c.write(newConsoleLog(blocked, nil, bound), nil)

	sent := consoleTestBytes(16 * bound)
	if err := guest.SetWriteDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := guest.Write(sent); err != nil {
		t.Fatalf("the guest waited for the node after %d bytes: %v", n, err)
	}
	if full.Load() == 0 {
		t.Error("the flood is not reported while the log is blocked")
	}
	close(blocked.gate)
	guest.Close()
	close(gone)
	consoleTestWait(t, "the console's end", c.done)

	if got := consoleTestRead(t, cur.Name()); !bytes.Equal(got, sent[:bound]) {
		t.Errorf("the log has %d bytes, the start of the output: %t; want its first %d", len(got), bytes.HasPrefix(sent, got), bound)
	}
	if _, behind, unwritten := consoleTestDrops(t, logs); behind != uint64(len(sent)-bound) || unwritten != 0 {
		t.Errorf("%d bytes reported dropped and %d unwritten, want %d and 0", behind, unwritten, len(sent)-bound)
	}
}

// TestConsoleLogOfOneFile: a log without an older half refuses what does not
// fit and keeps what it has.
func TestConsoleLogOfOneFile(t *testing.T) {
	cur, _ := consoleTestFiles(t)
	log := newConsoleLog(cur, nil, 100)
	if err := log.trim(); err != nil {
		t.Fatal(err)
	}
	sent := consoleTestBytes(150)
	if n, err := log.Write(sent); n != 100 || !errors.Is(err, errConsoleLogFull) {
		t.Errorf("Write of 150 bytes = %d, %v; want 100 and a full log", n, err)
	}
	if got := consoleTestRead(t, cur.Name()); !bytes.Equal(got, sent[:100]) {
		t.Errorf("the log holds %q", got)
	}
	if err := log.close(); err != nil {
		t.Error(err)
	}
}

// TestConsoleGoesOnAfterAWriteError: a log that can't be written loses the
// output, which is counted, and nothing else; once it can, the log goes on.
func TestConsoleGoesOnAfterAWriteError(t *testing.T) {
	cur, old := consoleTestFiles(t)
	f := &consoleTestFile{File: cur}
	f.fail.Store(true)
	guest, src := net.Pipe()
	gone := make(chan struct{})
	c, logs := consoleTestNew(gone, func(context.Context, consoleTarget) (io.ReadCloser, error) {
		return nil, errors.New("gone")
	})
	go c.drain(t.Context(), src)
	go c.write(newConsoleLog(f, old, MinConsoleLogMax), nil)

	send := func(s string) {
		t.Helper()
		if _, err := io.WriteString(guest, s); err != nil {
			t.Fatal(err)
		}
	}
	send(consoleMarker)
	consoleTestUntil(t, "the report of the lost output", func() bool {
		_, _, unwritten := consoleTestDrops(t, logs)
		return unwritten == uint64(len(consoleMarker))
	})
	f.fail.Store(false)
	send("written again")
	guest.Close()
	close(gone)
	consoleTestWait(t, "the console's end", c.done)
	if got := string(consoleTestRead(t, cur.Name())); got != "written again" {
		t.Fatalf("the log holds %q", got)
	}
	text := logs.tail(1 << 22)
	if !strings.Contains(text, "no space left on device") || strings.Contains(text, consoleMarker) {
		t.Fatalf("log lines: %s", text)
	}
}

// TestConsoleReportsDropsOncePerPeriod: a guest that floods its console does
// not flood the node's log: one report at the first drop, then one a period,
// and one at the end with the rest.
func TestConsoleReportsDropsOncePerPeriod(t *testing.T) {
	c, logs := consoleTestNew(nil, nil)
	c.dropsEvery = time.Hour
	const rounds = 1000
	for range rounds {
		c.drops.behind += 3
		c.reportDrops(false)
	}
	if reports, behind, _ := consoleTestDrops(t, logs); reports != 1 || behind != 3 {
		t.Fatalf("%d reports of %d bytes within a period, want 1 of 3", reports, behind)
	}
	c.reportDrops(true)
	if reports, behind, _ := consoleTestDrops(t, logs); reports != 2 || behind != 3*rounds {
		t.Fatalf("%d reports of %d bytes at the end, want 2 of %d", reports, behind, 3*rounds)
	}
}

// TestConsoleAttachesAgain: a console whose connection ends while its QEMU
// lives is attached again, and a failed attempt is retried.
func TestConsoleAttachesAgain(t *testing.T) {
	cur, old := consoleTestFiles(t)
	gone := make(chan struct{})
	dials := 0
	c, _ := consoleTestNew(gone, func(_ context.Context, target consoleTarget) (io.ReadCloser, error) {
		dials++ // only drain dials
		switch dials {
		case 1, 3:
			return nil, errors.New("not yet")
		case 2:
			return io.NopCloser(strings.NewReader("second ")), nil
		case 4:
			close(gone)
			return io.NopCloser(strings.NewReader("third")), nil
		}
		t.Errorf("dial %d after QEMU was gone", dials)
		return nil, errors.New("gone")
	})
	go c.drain(t.Context(), io.NopCloser(strings.NewReader("first ")))
	go c.write(newConsoleLog(cur, old, MinConsoleLogMax), nil)
	consoleTestWait(t, "the console's end", c.done)
	if got := string(consoleTestRead(t, cur.Name())); got != "first second third" {
		t.Fatalf("the log holds %q", got)
	}
}

// consoleTestQMP answers query-chardev: the console is disconnected for the
// first waits queries.
type consoleTestQMP struct {
	label string
	waits int
	calls int
}

func (q *consoleTestQMP) Execute(_ context.Context, command string, _, result any) error {
	if command != "query-chardev" {
		return fmt.Errorf("unexpected command %q", command)
	}
	q.calls++
	filename := "unix:/control/tty.sock,server=on"
	if q.calls <= q.waits {
		filename = "disconnected:" + filename
	}
	raw, err := json.Marshal([]map[string]any{
		{"label": "compat_monitor0", "filename": "disconnected:x"},
		{"label": q.label, "filename": filename, "frontend-open": true},
	})
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, result)
}

// consoleTestSocket serves a console socket from this process: each connection
// gets text and is closed. accepted counts them.
func consoleTestSocket(t *testing.T, text string) (path string, accepted *atomic.Int64) {
	t.Helper()
	// A unix socket path has at most 107 bytes: not under a long TMPDIR.
	dir, err := os.MkdirTemp("/tmp", "bbraft-tty-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path = filepath.Join(dir, qemu.SerialSocketFilename)
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lis.Close() })
	accepted = &atomic.Int64{}
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			_, _ = io.WriteString(conn, text) // a refused peer is gone already
			conn.Close()
			accepted.Add(1)
		}
	}()
	return path, accepted
}

// TestConsoleRefusesAForeignPeer: only the VM's own QEMU may fill its console
// log. A socket at the console's path that another process listens on is
// refused, by its pid and by its uid, however often it is dialed, and nothing
// it sends reaches the log.
func TestConsoleRefusesAForeignPeer(t *testing.T) {
	self, uid := os.Getpid(), uint32(os.Geteuid())
	for _, tt := range []struct {
		name    string
		pid     int
		uid     uint32
		refused bool
	}{
		{name: "its own QEMU", pid: self, uid: uid},
		{name: "another process", pid: helperSleep(t).Process.Pid, uid: uid, refused: true},
		{name: "another user", pid: self, uid: uid + 1, refused: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path, accepted := consoleTestSocket(t, consoleMarker)
			cur, old := consoleTestFiles(t)
			c, logs := consoleTestNew(nil, connectConsole)
			c.target = consoleTarget{path: path, pid: tt.pid, uid: tt.uid, qmp: &consoleTestQMP{label: qemu.SerialID}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go c.drain(ctx, nil)
			go c.write(newConsoleLog(cur, old, MinConsoleLogMax), nil)
			consoleTestUntil(t, "three connections", func() bool { return accepted.Load() >= 3 })
			cancel()
			consoleTestWait(t, "the console's end", c.done)
			got := string(consoleTestRead(t, old.Name())) + string(consoleTestRead(t, cur.Name()))
			text := logs.tail(1 << 22)
			if tt.refused {
				if got != "" {
					t.Fatalf("a foreign peer wrote %q to the console log", got)
				}
				if !strings.Contains(text, "socket is owned by pid") {
					t.Fatalf("the refusal is not logged: %s", text)
				}
			} else if !strings.HasPrefix(got, consoleMarker) {
				t.Fatalf("the VM's own console did not reach the log: %q; log lines: %s", got, text)
			}
			if strings.Contains(text, consoleMarker) {
				t.Fatal("a log line of the node carries the peer's output")
			}
		})
	}
}

// TestConnectConsoleWaitsForQEMU: an attach returns only once QEMU reports the
// console connected, since a snapshot loaded before that leaves the guest's
// console stuck. A QEMU without the chardev, or without QMP, is an error.
func TestConnectConsoleWaitsForQEMU(t *testing.T) {
	path, _ := consoleTestSocket(t, "")
	target := consoleTarget{path: path, pid: os.Getpid(), uid: uint32(os.Geteuid())}

	q := &consoleTestQMP{label: qemu.SerialID, waits: 3}
	target.qmp = q
	src, err := connectConsole(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	src.Close()
	if q.calls != 4 {
		t.Fatalf("attached after %d queries, want 4", q.calls)
	}

	target.qmp = &consoleTestQMP{label: "other"}
	if _, err := connectConsole(t.Context(), target); err == nil || !strings.Contains(err.Error(), "no chardev") {
		t.Fatalf("without the chardev = %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	target.qmp = &consoleTestQMP{label: qemu.SerialID, waits: 1 << 30}
	if _, err := connectConsole(ctx, target); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a QEMU that never takes the connection = %v", err)
	}
	target.qmp = nil
	if _, err := connectConsole(t.Context(), target); err == nil {
		t.Fatal("attached without QMP")
	}
}

// TestWatchOldConsole: the log that the QEMU of an older node appends to by
// itself is cut at once, every period, and once more when that QEMU is gone.
func TestWatchOldConsole(t *testing.T) {
	const bound = MinConsoleLogMax
	cur, old := consoleTestFiles(t)
	// QEMU's own descriptor of the log.
	qemuLog, err := os.OpenFile(cur.Name(), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer qemuLog.Close()
	flood := func() {
		t.Helper()
		if _, err := qemuLog.Write(consoleTestBytes(4 * int(bound))); err != nil {
			t.Fatal(err)
		}
	}
	size := func() uint64 {
		return uint64(len(consoleTestRead(t, cur.Name())) + len(consoleTestRead(t, old.Name())))
	}
	flood()
	gone, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		watchOldConsole(t.Context(), quietLog(), "bx_console22", newConsoleLog(cur, old, bound), gone, 5*time.Millisecond)
	}()
	for range 3 {
		consoleTestUntil(t, "the cut", func() bool { return size() <= bound })
		flood()
	}
	consoleTestUntil(t, "the last periodic cut", func() bool { return size() <= bound })
	close(gone)
	consoleTestWait(t, "the watch's end", done)
	if got := size(); got > bound || got == 0 {
		t.Fatalf("the log has %d bytes, want up to %d", got, bound)
	}
	if _, err := cur.Write([]byte("x")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("the watch left the log open: %v", err)
	}
}

// TestWatchOldConsoleCutsAtTheEnd: what a QEMU wrote since the last period is
// cut when it is gone.
func TestWatchOldConsoleCutsAtTheEnd(t *testing.T) {
	cur, old := consoleTestFiles(t)
	path := cur.Name()
	gone, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		watchOldConsole(t.Context(), quietLog(), "bx_console22", newConsoleLog(cur, old, MinConsoleLogMax), gone, time.Hour)
	}()
	if err := os.WriteFile(path, consoleTestBytes(1<<20), 0o600); err != nil {
		t.Fatal(err)
	}
	close(gone)
	consoleTestWait(t, "the watch's end", done)
	if got := len(consoleTestRead(t, path)) + len(consoleTestRead(t, old.Name())); uint64(got) > MinConsoleLogMax {
		t.Fatalf("the log of a QEMU that is gone has %d bytes, its bound is %d", got, MinConsoleLogMax)
	}
}

// TestNodeStartCutsOldConsoleLogs: a log that an older node left at any size
// is cut when the node starts, for a VM that was stopped and for one whose
// QEMU went while the node was down.
func TestNodeStartCutsOldConsoleLogs(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		t.Run(map[bool]string{true: "stopped", false: "process gone"}[stopped], func(t *testing.T) {
			h := newHarness(t, harnessOptions{})
			id := ids.Sandbox()
			h.create(id, nil)
			if stopped {
				if _, err := h.mg.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 1}); err != nil {
					t.Fatal(err)
				}
			}
			log := filepath.Join(h.mg.store.VMDir(id), storage.SerialLogName)
			big := consoleTestBytes(1 << 20)
			if err := os.WriteFile(log, big, 0o600); err != nil {
				t.Fatal(err)
			}
			h2 := stopStartReopen(t, h, "", func(c *Config) {
				c.ConsoleLogMax = MinConsoleLogMax
				c.findProcess = func(storage.VMMeta) (*pinnedProc, error) { return nil, nil }
			}, nil)
			if cur := consoleTestRead(t, log); len(cur) != 0 {
				t.Errorf("the log still has %d bytes", len(cur))
			}
			if old := consoleTestRead(t, log+storage.ConsoleOldSuffix); !bytes.Equal(old, big[len(big)-int(MinConsoleLogMax/2):]) {
				t.Errorf("the older half has %d bytes, want the last %d of the log", len(old), MinConsoleLogMax/2)
			}
			h2.delete(id)
		})
	}
}

// TestAdoptConsole: an adopted QEMU's console is drained or its log watched,
// as its argv says, and a console that can't be attached fails nothing: the
// node logs it with the sandbox's id.
func TestAdoptConsole(t *testing.T) {
	refuse := func(context.Context, consoleTarget) (io.ReadCloser, error) { return nil, errors.New("refused") }
	logs := &lazyKVMLog{}
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.ConsoleLogMax = MinConsoleLogMax
		cfg.Log = slog.New(slog.NewJSONHandler(logs, nil))
	}})
	id := ids.Sandbox()
	h.create(id, nil)
	h.mg.consoleConnect = refuse // read by the next attach only
	log := filepath.Join(h.mg.store.VMDir(id), storage.SerialLogName)
	for _, tt := range []struct {
		name, chardev string
		attached      bool
	}{
		{name: "socket", chardev: "socket,id=serial0,path=/x/tty.sock,server=on,wait=off", attached: true},
		{name: "older node", chardev: "file,id=serial0,path=/x/serial.log,append=on", attached: true},
		{name: "neither", chardev: "null,id=serial0"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := os.WriteFile(log, consoleTestBytes(1<<20), 0o600); err != nil {
				t.Fatal(err)
			}
			v, proc := &vm{id: id}, newFakeProcess()
			h.mg.adoptConsole(v, proc, []string{"qemu", "-chardev", tt.chardev})
			if (v.consoleDone != nil) != tt.attached {
				t.Fatalf("console attached: %t, want %t", v.consoleDone != nil, tt.attached)
			}
			if tt.name == "socket" {
				line := `"msg":"node: console not attached; its output is lost until a retry succeeds","sandbox":"` + id + `","error":`
				consoleTestUntil(t, "the refused attach in the log", func() bool { return strings.Contains(logs.tail(1<<22), line) })
			}
			proc.exit(nil)
			if err := v.joinConsole(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := uint64(len(consoleTestRead(t, log))); tt.attached && got > MinConsoleLogMax {
				t.Fatalf("the adopted VM's log has %d bytes, its bound is %d", got, MinConsoleLogMax)
			}
		})
	}
}

// TestConsoleAttachedBeforeTheLoad: a resume attaches the console before QEMU
// gets the snapshot. A UART that was waiting when the snapshot was taken waits
// for ever otherwise.
func TestConsoleAttachedBeforeTheLoad(t *testing.T) {
	const attach = "attach the console"
	r := resumeSetup(t, func(cfg *Config) {
		q, ok := cfg.memoryQMP(nil).(*memTestQMP)
		if !ok {
			t.Fatal("not the scripted QMP")
		}
		cfg.consoleConnect = func(ctx context.Context, target consoleTarget) (io.ReadCloser, error) {
			q.mu.Lock()
			q.cmds = append(q.cmds, attach)
			q.mu.Unlock()
			return consoleIdle(ctx, target)
		}
	})
	mk, _ := r.key(r.id)
	r.suspend(r.id, mk)
	before := len(r.q.commands())
	r.start(&nodev1.StartVMRequest{SandboxId: r.id, Memory: mk}, nodev1.RestoredFrom_RESTORED_FROM_MEMORY)
	cmds := r.q.commands()[before:]
	attached, load := slices.Index(cmds, attach), slices.Index(cmds, "migrate-incoming")
	if attached < 0 || load < 0 || attached > load {
		t.Fatalf("the console is not attached before the load: %q", cmds)
	}
}

// TestConsoleAttachFailureFailsTheBoot: a VM whose console nobody reads would
// lose it silently, so its launch fails and its QEMU ends.
func TestConsoleAttachFailureFailsTheBoot(t *testing.T) {
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.consoleConnect = func(context.Context, consoleTarget) (io.ReadCloser, error) {
			return nil, errors.New("no socket")
		}
	}})
	id := ids.Sandbox()
	_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: id,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}})
	if err == nil || !strings.Contains(err.Error(), "attach the console: no socket") {
		t.Fatalf("CreateVM = %v, want the failed attach", err)
	}
	select {
	case <-h.launcher.lastProcess().Done():
	default:
		t.Fatal("QEMU survived the failed boot")
	}
	h.delete(id)
}

// TestConsoleConnectIsReal: a config without the test-only field, as
// cmd/bbraft-node builds it (it can't set an unexported field), attaches to
// QEMU's real console socket.
func TestConsoleConnectIsReal(t *testing.T) {
	server := startFakeQMP(t, "guest")
	launcher := &fakeLauncher{}
	launcher.wrapProcess = func(p VMProcess) VMProcess {
		client, err := qmp.Dial(t.Context(), server.path, quietLog())
		if err != nil {
			t.Errorf("qmp dial: %v", err)
			return p
		}
		return &qmpFakeProcess{fakeProcess: p.(*fakeProcess), client: client}
	}
	h := newHarness(t, harnessOptions{launcher: launcher, configure: func(cfg *Config) { cfg.consoleConnect = nil }})
	if h.mg.consoleConnect != nil {
		t.Fatal("a production config replaces the console's attach")
	}
	_, err := h.mg.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: ids.Sandbox(),
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: defaultTestBaseGiB}})
	if err == nil || !strings.Contains(err.Error(), qemu.SerialSocketFilename) {
		t.Fatalf("CreateVM of a QEMU without a console socket = %v, want the failed dial", err)
	}
}

// consoleHeldStream is a console whose reader does not come back before
// release is closed, whatever happens to QEMU.
type consoleHeldStream struct{ release <-chan struct{} }

func (s consoleHeldStream) Read([]byte) (int, error) {
	<-s.release
	return 0, io.EOF
}

func (consoleHeldStream) Close() error { return nil }

// TestDeleteWaitsForTheConsole: a delete removes the VM's directory only when
// nothing can write to its console log any more: an erase promises that no
// trace of the sandbox appears after it answered.
func TestDeleteWaitsForTheConsole(t *testing.T) {
	release := make(chan struct{})
	h := newHarness(t, harnessOptions{configure: func(cfg *Config) {
		cfg.consoleConnect = func(context.Context, consoleTarget) (io.ReadCloser, error) {
			return consoleHeldStream{release}, nil
		}
	}})
	id := ids.Sandbox()
	h.create(id, nil)
	dir := h.mg.store.VMDir(id)
	deleted := make(chan error, 1)
	go func() {
		_, err := h.mg.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id})
		deleted <- err
	}()
	consoleTestWait(t, "QEMU's end", h.launcher.lastProcess().Done())
	select {
	case err := <-deleted:
		t.Errorf("DeleteVM = %v before the console's writer ended", err)
	case <-time.After(100 * time.Millisecond):
		if _, err := os.Stat(dir); err != nil {
			t.Errorf("the VM's directory went before the console's writer: %v", err)
		}
	}
	close(release)
	if t.Failed() {
		return
	}
	select {
	case err := <-deleted:
		if err != nil {
			t.Fatalf("DeleteVM: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("DeleteVM did not go on after the console's end")
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the VM's directory after the delete: %v", err)
	}
}
