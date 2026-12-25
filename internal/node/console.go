package node

// The console log: what a guest writes to its serial console, kept by the node
// in a bounded log.
//
// Root in a guest writes to /dev/ttyS0 as much and as fast as it likes. QEMU
// therefore never writes the log itself: its serial chardev is a unix socket
// (qemu.SerialSocketFilename) that the node connects to and drains, and the
// node alone writes the log, bounded by Config.ConsoleLogMax.
//
// The guest must never wait for the node's disk. While the socket is full the
// guest's UART waits, so two goroutines share the work:
//
//   - the reader (drain, read) copies from the socket into a bounded buffer in
//     memory and does nothing else. It never touches the log's files, and
//     never logs while it is connected;
//   - the writer (write) moves the buffer to the files, at most every
//     consoleFlushEvery. When it is behind, the buffer drops its oldest bytes;
//     a file that can't be written loses the bytes too. Both are counted and
//     reported (consoleDrops), without a byte of the console.
//
// Without a connection QEMU drops the output and the guest goes on, so a node
// that is down or restarting stalls nobody. Two cases do stall writers of
// ttyS0 (docs/node.md): a node process that is alive and connected but does not
// run (SIGSTOP, a starved host), and a memory resume.
//
// During a memory resume, from the cont until Resumed answers, the reader does
// not read (console.held). The last thing Resumed does is to thaw the user's
// processes. One that floods the console can keep the guest's agent from
// answering: the kernel sends the bytes in the serial port's interrupt, on the
// CPU the agent may be on. With the socket full that interrupt ends.
//
// The console is attached before the guest runs, and before a memory snapshot
// is loaded: a snapshot can be taken while the UART waits, and QEMU restores
// that wait only on a connected socket. Otherwise the guest's console would be
// stuck until its UART is reset. connectConsole therefore asks QEMU itself
// whether the socket is connected.
//
// The node never writes to the socket and never closes only half of it: QEMU
// would drop its descriptor while the UART still waits on it.
//
// The log is two files, each at most half of the bound: <name>, and <name>.1
// with what came before. A rotation copies the first into the second and cuts
// the first in place, because its inode is recorded for a jailed VM
// (VMMeta.Console, jailer.Record).
//
// A VM an older node launched has QEMU append to the log itself (the "file"
// chardev). Its log is checked every oldConsoleEvery and cut the same way
// (capOldConsole), until the VM's next launch.
//
// A snapshot inspector's console (attachInspectorConsole) has the same reader
// and writer with another rule, console.keepFirst: its log is one file that
// keeps the first bytes, and a guest that writes more than fits is reported.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

const (
	// DefaultConsoleLogMax is Config.ConsoleLogMax's default.
	DefaultConsoleLogMax uint64 = 2 << 20
	// MinConsoleLogMax and MaxConsoleLogMax bound Config.ConsoleLogMax.
	MinConsoleLogMax uint64 = 64 << 10
	MaxConsoleLogMax uint64 = 1 << 30
)

const (
	// consoleGeneration is the size of each of the buffer's two generations.
	consoleGeneration = 128 << 10
	// consoleReadSize is the reader's buffer.
	consoleReadSize = 16 << 10
	// consoleFlushEvery is the shortest time between two writes to the files.
	// With the buffer's size it bounds what a flooding guest costs the disk.
	consoleFlushEvery = 100 * time.Millisecond
	// consoleDropsEvery is the shortest time between two reports of dropped
	// output of one console.
	consoleDropsEvery = time.Minute
	// consoleRedialMin and consoleRedialMax bound the wait before the node
	// dials a console again whose connection ended or could not be made.
	consoleRedialMin = time.Second
	consoleRedialMax = 30 * time.Second
	// consoleAttachTimeout bounds one attempt to attach.
	consoleAttachTimeout = 10 * time.Second
	// consoleConnectedPoll is how often connectConsole asks QEMU whether it
	// took the connection.
	consoleConnectedPoll = 10 * time.Millisecond
	// consoleJoinTimeout bounds how long an aborted create waits for the
	// console of its dead QEMU.
	consoleJoinTimeout = 10 * time.Second
	// oldConsoleEvery is how often the log of a VM whose QEMU writes it
	// itself is checked.
	oldConsoleEvery = 5 * time.Second
)

// normalizeConsole applies the default of the console log's bound and checks
// it.
func normalizeConsole(cfg *Config) error {
	if cfg.ConsoleLogMax == 0 {
		cfg.ConsoleLogMax = DefaultConsoleLogMax
	}
	return ValidateConsoleLogMax(cfg.ConsoleLogMax)
}

// ValidateConsoleLogMax checks a bound of the console log.
func ValidateConsoleLogMax(n uint64) error {
	if n < MinConsoleLogMax || n > MaxConsoleLogMax {
		return fmt.Errorf("node: console log bound %d is outside %d..%d", n, MinConsoleLogMax, MaxConsoleLogMax)
	}
	return nil
}

// consoleQMP is the part of a VM's QMP connection an attach needs.
type consoleQMP interface {
	Execute(ctx context.Context, command string, args, result any) error
}

// consoleTarget is the QEMU whose console is attached.
type consoleTarget struct {
	// path is the console's socket.
	path string
	// pid and uid are the VM's QEMU: the only peer whose bytes are read.
	pid int
	uid uint32
	// qmp is that QEMU's control connection.
	qmp consoleQMP
	// gone is closed once that QEMU exited.
	gone <-chan struct{}
}

// consoleConnect attaches to a console and returns its output as a stream. It
// is all the rest of this file knows of the transport. The stream's Read must
// return what is there without waiting for anything but the guest, and must
// end when QEMU exits or the stream is closed.
type consoleConnect func(ctx context.Context, t consoleTarget) (io.ReadCloser, error)

// connectConsole is the production consoleConnect. It proves by SO_PEERCRED
// that the socket belongs to the VM's own QEMU before it reads anything, and
// returns once QEMU reports the console connected.
func connectConsole(ctx context.Context, t consoleTarget) (_ io.ReadCloser, err error) {
	if t.qmp == nil {
		return nil, errors.New("console: the VM has no QMP connection")
	}
	conn, err := new(net.Dialer).DialContext(ctx, "unix", t.path)
	if err != nil {
		return nil, fmt.Errorf("console: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, conn.Close())
		}
	}()
	sock, ok := conn.(*net.UnixConn)
	if !ok {
		return nil, fmt.Errorf("console: %T is not a unix socket", conn)
	}
	cred, err := unixPeerCred(sock)
	if err != nil {
		return nil, fmt.Errorf("console: %w", err)
	}
	if int(cred.Pid) != t.pid || cred.Uid != t.uid {
		return nil, fmt.Errorf("console: socket is owned by pid %d uid %d, not QEMU pid %d uid %d", cred.Pid, cred.Uid, t.pid, t.uid)
	}
	for {
		connected, err := consoleConnected(ctx, t.qmp)
		if err != nil {
			return nil, err
		}
		if connected {
			return conn, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("console: QEMU did not take the connection: %w", context.Cause(ctx))
		case <-time.After(consoleConnectedPoll):
		}
	}
}

// consoleConnected asks QEMU whether its console socket has a peer: the
// chardev's filename says "disconnected:" while it has none.
func consoleConnected(ctx context.Context, q consoleQMP) (bool, error) {
	var devs []struct {
		Label    string `json:"label"`
		Filename string `json:"filename"`
	}
	if err := q.Execute(ctx, "query-chardev", nil, &devs); err != nil {
		return false, fmt.Errorf("console: query-chardev: %w", err)
	}
	for _, d := range devs {
		if d.Label == qemu.SerialID {
			return !strings.HasPrefix(d.Filename, "disconnected:"), nil
		}
	}
	return false, fmt.Errorf("console: QEMU has no chardev %q", qemu.SerialID)
}

// consoleBuffer holds output between the reader and the writer: the newest
// bytes, between one and two generations of them when the writer is behind.
type consoleBuffer struct {
	mu       sync.Mutex
	old, cur []byte
	dropped  uint64
	// first, if not 0, turns that around: the buffer takes the first bytes, so
	// many in all, and drops everything after them. It is at most two
	// generations, so nothing it took is ever dropped. added is what it took.
	first, added int
	// wake has a token when there is something to take.
	wake chan struct{}
}

// add appends p, dropping the older generation when both are full. It never
// waits for the writer. It reports whether p fit in first.
func (b *consoleBuffer) add(p []byte) (fits bool) {
	b.mu.Lock()
	fits = true
	if b.first > 0 {
		n := min(b.first-b.added, len(p))
		fits = n == len(p)
		b.dropped += uint64(len(p) - n)
		b.added += n
		p = p[:n]
	}
	for len(p) > 0 {
		if len(b.cur) == consoleGeneration {
			b.dropped += uint64(len(b.old))
			b.old, b.cur = b.cur, b.old[:0]
		}
		n := min(consoleGeneration-len(b.cur), len(p))
		b.cur = append(b.cur, p[:n]...)
		p = p[n:]
	}
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
	return fits
}

// take returns what the buffer holds, oldest first, and how many bytes were
// dropped since the last take. The buffer goes on with the two spare slices,
// which the caller gives up.
func (b *consoleBuffer) take(spareOld, spareCur []byte) (old, cur []byte, dropped uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	old, cur, dropped = b.old, b.cur, b.dropped
	b.old, b.cur, b.dropped = spareOld[:0], spareCur[:0], 0
	return old, cur, dropped
}

// consoleFile is what the log needs of its files; tests block and fail it.
type consoleFile interface {
	io.Writer
	io.ReaderAt
	io.Closer
	Truncate(size int64) error
	Stat() (os.FileInfo, error)
}

// consoleLog is the bounded log. Both files are open for appending. One
// goroutine uses it at a time.
type consoleLog struct {
	// old is nil for a log of one file, which is never cut: it refuses what
	// does not fit.
	cur, old consoleFile
	// half bounds each file: half of the log's bound, or all of it without old.
	half int64
	// size is cur's, as of the last trim or Write.
	size int64
}

var errConsoleLogFull = errors.New("the console log is full")

func newConsoleLog(cur, old consoleFile, maxBytes uint64) *consoleLog {
	if old == nil {
		return &consoleLog{cur: cur, half: int64(maxBytes)}
	}
	return &consoleLog{cur: cur, old: old, half: int64(maxBytes / 2)}
}

// trim reads the files' sizes and brings them within the bound. It is needed
// before the first Write and whenever somebody else wrote to the log. An older
// half that is too long was written under a larger bound, and goes.
func (l *consoleLog) trim() error {
	if l.old != nil {
		old, err := l.old.Stat()
		if err != nil {
			return err
		}
		if old.Size() > l.half {
			if err := l.old.Truncate(0); err != nil {
				return err
			}
		}
	}
	cur, err := l.cur.Stat()
	if err != nil {
		return err
	}
	l.size = cur.Size()
	if l.size > l.half {
		return l.rotate()
	}
	return nil
}

// rotate makes the end of cur, at most half the bound, the older half and
// empties cur. The older half is emptied first, so the two never exceed the
// bound together, and a full disk has room for the copy. A crash in between
// loses at most the older half.
func (l *consoleLog) rotate() error {
	if l.old == nil {
		return errConsoleLogFull
	}
	if err := l.old.Truncate(0); err != nil {
		return err
	}
	from := max(0, l.size-l.half)
	if _, err := io.Copy(l.old, io.NewSectionReader(l.cur, from, l.size-from)); err != nil {
		return err
	}
	if err := l.cur.Truncate(0); err != nil {
		return err
	}
	l.size = 0
	return nil
}

// Write appends p, rotating as often as needed. It returns how much of p is in
// the log; after an error the next Write goes on from there.
func (l *consoleLog) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		if l.size >= l.half {
			if err := l.rotate(); err != nil {
				return written, err
			}
		}
		n, err := l.cur.Write(p[:min(l.half-l.size, int64(len(p)))])
		l.size += int64(n)
		written += n
		if err != nil {
			return written, err
		}
		p = p[n:]
	}
	return written, nil
}

func (l *consoleLog) close() error {
	err := l.cur.Close()
	if l.old != nil {
		err = errors.Join(err, l.old.Close())
	}
	return err
}

// consoleDrops counts output that did not reach the log since the last report.
type consoleDrops struct {
	// behind was dropped by the buffer, unwritten refused by the files.
	behind, unwritten uint64
	// err is the files' last error.
	err      error
	reported time.Time
}

// console drains one QEMU's console into the VM's log. The durations are the
// constants above; tests shorten them before run.
type console struct {
	log     *slog.Logger // names the VM or the inspector in every line
	target  consoleTarget
	connect consoleConnect
	buf     consoleBuffer
	drops   consoleDrops
	// full, if set, is called by the reader when the guest wrote more than
	// buf.first, maybe more than once. It must not block: the reader goes on
	// draining after it, so that the guest never waits.
	full func()
	// held, if not nil, keeps the reader from its first read until it is
	// closed, QEMU is gone or the node stops. It is set before drain runs.
	held <-chan struct{}

	flushEvery, dropsEvery time.Duration
	redialMin, redialMax   time.Duration

	// ended is closed when the reader read its last byte.
	ended chan struct{}
	// done is closed when the writer closed the files.
	done chan struct{}
}

func newConsole(log *slog.Logger, t consoleTarget, connect consoleConnect) *console {
	return &console{
		log: log, target: t, connect: connect,
		buf:        consoleBuffer{wake: make(chan struct{}, 1)},
		flushEvery: consoleFlushEvery, dropsEvery: consoleDropsEvery,
		redialMin: consoleRedialMin, redialMax: consoleRedialMax,
		ended: make(chan struct{}), done: make(chan struct{}),
	}
}

// keepFirst makes c keep only the first n bytes of the output, at most two
// generations of the buffer, and call full once the guest writes more. It is
// set before drain runs.
func (c *console) keepFirst(n int, full func()) {
	c.buf.first, c.full = n, full
}

// drain is the reader. It reads src, dialing first when src is nil, and dials
// again whenever the connection ends, until QEMU is gone or ctx ends.
func (c *console) drain(ctx context.Context, src io.ReadCloser) {
	defer close(c.ended)
	if c.held != nil {
		// Then what the guest wrote meanwhile is read, also from a QEMU that
		// is gone.
		select {
		case <-c.held:
		case <-c.target.gone:
		case <-ctx.Done():
		}
	}
	wait, warned := c.redialMin, false
	for {
		if src == nil {
			dialCtx, cancel := context.WithTimeout(ctx, consoleAttachTimeout)
			next, err := c.connect(dialCtx, c.target)
			cancel()
			if err != nil {
				if !warned && !c.over(ctx) {
					c.log.Warn("node: console not attached; its output is lost until a retry succeeds", "error", err)
					warned = true
				}
				if !c.pause(ctx, wait) {
					return
				}
				wait = min(2*wait, c.redialMax)
				continue
			}
			src, wait, warned = next, c.redialMin, false
		}
		c.read(ctx, src)
		src = nil
		if !c.pause(ctx, wait) {
			return
		}
		c.log.Warn("node: console connection ended; attaching again")
	}
}

// read copies src into the buffer until it ends, then closes it. ctx ends it
// too.
func (c *console) read(ctx context.Context, src io.ReadCloser) {
	stop := context.AfterFunc(ctx, func() { _ = src.Close() }) // ends the Read below
	buf := make([]byte, consoleReadSize)
	for {
		n, err := src.Read(buf)
		if n > 0 && !c.buf.add(buf[:n]) && c.full != nil {
			c.full()
		}
		if err != nil {
			break
		}
	}
	if stop() {
		_ = src.Close() // read to its end: nothing to flush
	}
}

// over reports whether QEMU is gone or ctx ended.
func (c *console) over(ctx context.Context) bool {
	select {
	case <-c.target.gone:
		return true
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

// pause waits d and reports whether there is a reason to go on.
func (c *console) pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return !c.over(ctx)
	case <-c.target.gone:
		return false
	case <-ctx.Done():
		return false
	}
}

// write is the writer: it moves the buffer to the log until the reader ended
// and everything it read is written, then closes the log. A nil log drops
// everything. before, if not nil, is the done of the VM's previous console,
// which may still write to the same files.
func (c *console) write(log *consoleLog, before <-chan struct{}) {
	defer close(c.done)
	if before != nil {
		<-before
	}
	if log != nil {
		if err := log.trim(); err != nil {
			c.log.Warn("node: bound the console log", "error", err)
		}
	}
	var old, cur []byte
	for last := false; !last; {
		select {
		case <-c.buf.wake:
		case <-c.ended:
			last = true
		}
		var dropped uint64
		old, cur, dropped = c.buf.take(old, cur)
		c.drops.behind += dropped
		c.flush(log, old)
		c.flush(log, cur)
		c.reportDrops(last)
		if !last {
			c.waitFlush()
		}
	}
	if log != nil {
		if err := log.close(); err != nil {
			c.log.Warn("node: close the console log", "error", err)
		}
	}
}

func (c *console) flush(log *consoleLog, p []byte) {
	if len(p) == 0 {
		return
	}
	n := 0
	if log != nil {
		var err error
		if n, err = log.Write(p); err != nil {
			c.drops.err = err
		}
	}
	c.drops.unwritten += uint64(len(p) - n)
}

// waitFlush spaces two flushes; the end of the reader cuts it short.
func (c *console) waitFlush() {
	timer := time.NewTimer(c.flushEvery)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-c.ended:
	}
}

// reportDrops logs the output dropped since the last report: at most once per
// dropsEvery, and once more when the console ends. It says how much and why,
// never what.
func (c *console) reportDrops(last bool) {
	d := &c.drops
	if d.behind+d.unwritten == 0 {
		return
	}
	if !last && !d.reported.IsZero() && time.Since(d.reported) < c.dropsEvery {
		return
	}
	c.log.Warn("node: console output dropped",
		"behind_bytes", d.behind, "unwritten_bytes", d.unwritten, "error", d.err)
	*d = consoleDrops{reported: time.Now()}
}

// consoleLogName is the name of this node's console logs in a VM's directory.
func (m *Manager) consoleLogName() string {
	if m.jail != nil {
		return storage.ConsoleLogName
	}
	return storage.SerialLogName
}

// consoleTargetOf names the QEMU proc of VM id as an attach needs it.
func (m *Manager) consoleTargetOf(id string, proc VMProcess) (consoleTarget, error) {
	t := consoleTarget{pid: proc.PID(), gone: proc.Done()}
	if q := qmpOf(proc); q != nil {
		t.qmp = q
	}
	if m.jail == nil {
		t.path = filepath.Join(m.store.VMDir(id), qemu.SerialSocketFilename)
		t.uid = uint32(os.Geteuid())
		return t, nil
	}
	rec, ok := m.jail.Record(id)
	if !ok {
		return t, errors.New("console: the VM has no jail record")
	}
	t.path = filepath.Join(m.store.VMDir(id), storage.ControlDirName, qemu.SerialSocketFilename)
	t.uid = rec.UID
	return t, nil
}

// attachConsole attaches the console of a QEMU this boot launched. It runs
// before the guest does and before a memory snapshot is loaded; an error is a
// failed boot. Only a log that can't be opened is no error: the console is
// drained all the same and its output dropped. held, if not nil, is
// console.held: the caller closes it.
func (m *Manager) attachConsole(ctx context.Context, v *vm, proc VMProcess, held <-chan struct{}) error {
	connect := m.consoleConnect
	if connect == nil {
		if qmpOf(proc) == nil {
			return nil // a test's process without QMP; a real launch always has it
		}
		connect = connectConsole
	}
	t, err := m.consoleTargetOf(v.id, proc)
	if err != nil {
		return err
	}
	dialCtx, cancel := context.WithTimeout(ctx, consoleAttachTimeout)
	defer cancel()
	src, err := connect(dialCtx, t)
	if err != nil {
		return err
	}
	c := newConsole(m.log.With("sandbox", v.id), t, connect)
	c.held = held
	m.runConsole(v, c, src)
	return nil
}

// adoptConsole takes over the console of a QEMU an earlier node process
// launched with argv. It never fails the adoption.
func (m *Manager) adoptConsole(v *vm, proc VMProcess, argv []string) {
	chardev := argAfter(argv, "-chardev")
	switch {
	case strings.HasPrefix(chardev, qemu.SerialSocketPrefix):
		t, err := m.consoleTargetOf(v.id, proc)
		if err != nil {
			m.log.Error("node: console of an adopted vm not attached", "sandbox", v.id, "error", err)
			return
		}
		connect := m.consoleConnect
		if connect == nil {
			connect = connectConsole
		}
		m.runConsole(v, newConsole(m.log.With("sandbox", v.id), t, connect), nil)
	case strings.HasPrefix(chardev, qemu.SerialFilePrefix):
		m.capOldConsole(v, proc)
	}
}

// runConsole starts c's goroutines. The log's files are opened here, once: a
// name in the VM's directory is never made later, when the directory may be
// being removed.
func (m *Manager) runConsole(v *vm, c *console, src io.ReadCloser) {
	var log *consoleLog
	cur, old, err := m.store.OpenConsoleLog(v.id, m.consoleLogName(), m.jail == nil)
	if err != nil {
		m.log.Error("node: open the console log; the console's output is dropped", "sandbox", v.id, "error", err)
	} else {
		log = newConsoleLog(cur, old, m.cfg.ConsoleLogMax)
	}
	before := v.setConsole(c.done)
	m.wg.Go(func() { c.drain(m.ctx, src) })
	m.wg.Go(func() { c.write(log, before) })
}

// setConsole records done as the end of the VM's console and returns the end
// of the one before, nil without one.
func (v *vm) setConsole(done <-chan struct{}) (before <-chan struct{}) {
	v.mu.Lock()
	defer v.mu.Unlock()
	before, v.consoleDone = v.consoleDone, done
	return before
}

// joinConsole waits until nothing writes to the VM's console log any more. The
// VM's QEMU must be gone. The VM's directory is removed only after it.
func (v *vm) joinConsole(ctx context.Context) error {
	v.mu.Lock()
	done := v.consoleDone
	v.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the console log: %w", context.Cause(ctx))
	}
}

// capOldConsole bounds the log of a running QEMU that writes it itself. QEMU
// opened it for appending, so it goes on at the start of a log that was cut.
// Between two checks the log can pass the bound by what the guest wrote, and
// what it writes during a cut is lost.
func (m *Manager) capOldConsole(v *vm, proc VMProcess) {
	cur, old, err := m.store.OpenConsoleLog(v.id, m.consoleLogName(), false)
	if err != nil {
		m.log.Error("node: the console log of an adopted vm is not bounded", "sandbox", v.id, "error", err)
		return
	}
	done := make(chan struct{})
	before := v.setConsole(done)
	m.wg.Go(func() {
		defer close(done)
		if before != nil {
			<-before
		}
		watchOldConsole(m.ctx, m.log, v.id, newConsoleLog(cur, old, m.cfg.ConsoleLogMax), proc.Done(), oldConsoleEvery)
	})
}

// watchOldConsole trims log now, every period and once more when QEMU is gone,
// then closes it. It ends with ctx too.
func watchOldConsole(ctx context.Context, logger *slog.Logger, id string, log *consoleLog, gone <-chan struct{}, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	failed := false
	for last := false; ; {
		err := log.trim()
		if err != nil && !failed {
			logger.Error("node: bound the console log of an adopted vm", "sandbox", id, "error", err)
		}
		failed = err != nil
		if last {
			break
		}
		select {
		case <-tick.C:
		case <-gone:
			last = true
		case <-ctx.Done():
			last = true
		}
	}
	if err := log.close(); err != nil {
		logger.Warn("node: close the console log", "sandbox", id, "error", err)
	}
}

// trimConsole cuts the log of a recovered VM without a running QEMU, which an
// older node may have left at any size. A log within its bound is not touched.
func (m *Manager) trimConsole(id string) {
	size, err := m.store.ConsoleLogSize(id, m.consoleLogName())
	if errors.Is(err, fs.ErrNotExist) || err == nil && size <= int64(m.cfg.ConsoleLogMax/2) {
		return // it never ran, or there is nothing to cut
	}
	if err == nil {
		err = m.cutConsole(id)
	}
	if err != nil {
		m.log.Warn("node: bound the console log of a recovered vm", "sandbox", id, "error", err)
	}
}

func (m *Manager) cutConsole(id string) error {
	cur, old, err := m.store.OpenConsoleLog(id, m.consoleLogName(), false)
	if err != nil {
		return err
	}
	log := newConsoleLog(cur, old, m.cfg.ConsoleLogMax)
	return errors.Join(log.trim(), log.close())
}
