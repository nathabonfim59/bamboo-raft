package lazy

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node/nbd"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qmp"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// The spikes S1–S3 (lead plan D1, D10): the lazy image served by the node's
// NBD server and opened by real QEMU tools and a real QEMU process
// (-machine none, no KVM, no guest), driven over QMP.

const (
	streamDiskBytes = 64 << 20
	streamExport    = "lazy"
	streamBitmap    = "bbraft-dirty"
	streamJobWait   = 60 * time.Second
)

// streamManifest is the fixture's manifest: a 64 MiB disk with data chunks
// 0, 3, 4, 9, zero chunks 5, 10, the rest unlisted.
func streamManifest() *snapformat.Manifest {
	return qcowManifest(streamDiskBytes, 0, 3, 4, 9, qcowZ(5), qcowZ(10))
}

// streamSkip skips the test unless qemu-img, qemu-io and qemu-system-x86_64
// are on PATH, after applying BBRAFT_TEST_QEMU_PREFIX like the node's KVM
// tests: an absolute prefix whose bin/ goes first on PATH.
func streamSkip(t *testing.T) {
	t.Helper()
	if prefix := os.Getenv("BBRAFT_TEST_QEMU_PREFIX"); prefix != "" {
		if !filepath.IsAbs(prefix) || filepath.Clean(prefix) != prefix {
			t.Fatalf("BBRAFT_TEST_QEMU_PREFIX %q is not an absolute clean path", prefix)
		}
		t.Setenv("PATH", filepath.Join(prefix, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	}
	for _, tool := range []string{"qemu-img", "qemu-io", "qemu-system-x86_64"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not on PATH", tool)
		}
	}
}

// streamLog is a logger writing to the test's output.
func streamLog(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// streamSockDir returns a short directory for unix sockets (t.TempDir paths
// can exceed the 108-byte sun_path limit).
func streamSockDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "bbstream")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// streamReader serves qcowQemuByte contents, optionally sleeping per call,
// and closes firstRead after its first successful read.
type streamReader struct {
	delay     time.Duration
	reads     atomic.Int64
	bytes     atomic.Int64
	once      sync.Once
	firstRead chan struct{}
}

func newStreamReader(delay time.Duration) *streamReader {
	return &streamReader{delay: delay, firstRead: make(chan struct{})}
}

func (r *streamReader) ReadChunk(ctx context.Context, e snapformat.Entry, within uint64, p []byte) error {
	if r.delay > 0 {
		select {
		case <-time.After(r.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for i := range p {
		p[i] = qcowQemuByte(e.Index, within+uint64(i))
	}
	r.reads.Add(1)
	r.bytes.Add(int64(len(p)))
	r.once.Do(func() { close(r.firstRead) })
	return nil
}

// streamServer runs nbd.Serve for an image on a fixed socket path and can be
// stopped and started again on the same path.
type streamServer struct {
	t    *testing.T
	path string
	exp  nbd.Export

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan error
}

func newStreamServer(t *testing.T, path string, exp nbd.Export) *streamServer {
	s := &streamServer{t: t, path: path, exp: exp}
	s.start()
	t.Cleanup(s.stop)
	return s
}

func (s *streamServer) start() {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.t.Fatal("streamServer: already serving")
	}
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: s.path, Net: "unix"})
	if err != nil {
		s.t.Fatalf("listen %s: %v", s.path, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	log := streamLog(s.t).With("nbd", s.path)
	go func() {
		done <- nbd.Serve(ctx, ln, s.exp, nbd.ServerOptions{Name: streamExport, Log: log})
	}()
	s.cancel, s.done = cancel, done
	s.t.Logf("nbd: serving %s", s.path)
}

// stop cancels Serve, waits for it and removes the socket.
func (s *streamServer) stop() {
	s.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel == nil {
		return
	}
	s.cancel()
	select {
	case err := <-s.done:
		if err != nil {
			s.t.Errorf("nbd.Serve: %v", err)
		}
	case <-time.After(30 * time.Second):
		s.t.Errorf("nbd.Serve did not return 30 s after cancel")
	}
	s.cancel, s.done = nil, nil
	if err := os.Remove(s.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		s.t.Errorf("remove %s: %v", s.path, err)
	}
	s.t.Logf("nbd: stopped %s", s.path)
}

// streamFixture is the base image, the reference disk and the served lazy
// image of one test.
type streamFixture struct {
	m      *snapformat.Manifest
	dir    string // files
	sock   string // the NBD socket
	qmp    string // the QMP socket
	base   string
	ref    string
	reader *streamReader
	server *streamServer
}

// newStreamFixture builds base and ref (ref with the extra qemu-io commands
// applied after the manifest's writes) and serves the lazy image.
func newStreamFixture(t *testing.T, delay time.Duration, refExtra ...string) *streamFixture {
	t.Helper()
	sockDir := streamSockDir(t)
	f := &streamFixture{
		m:      streamManifest(),
		dir:    t.TempDir(),
		sock:   filepath.Join(sockDir, "lazy.sock"),
		qmp:    filepath.Join(sockDir, "qmp.sock"),
		reader: newStreamReader(delay),
	}
	f.base = filepath.Join(f.dir, "base.qcow2")
	f.ref = filepath.Join(f.dir, "ref.qcow2")
	size := strconv.Itoa(streamDiskBytes)
	qcowQemuRun(t, "qemu-img", "create", "-f", "qcow2", f.base, size)
	qcowQemuRun(t, "qemu-io", "-f", "qcow2", "-c", fmt.Sprintf("write -P %#x 0 %d", qcowBaseByte, streamDiskBytes), f.base)
	qcowQemuRun(t, "qemu-img", "create", "-f", "qcow2", "-b", f.base, "-F", "qcow2", f.ref, size)
	cmds := []string{"-f", "qcow2"}
	for _, c := range append(streamRefCommands(f.m), refExtra...) {
		cmds = append(cmds, "-c", c)
	}
	qcowQemuRun(t, "qemu-io", append(cmds, f.ref)...)

	im, err := NewImage(f.m, f.reader)
	if err != nil {
		t.Fatalf("NewImage: %v", err)
	}
	f.server = newStreamServer(t, f.sock, im)
	return f
}

// streamRefCommands are the qemu-io commands writing the manifest's chunks
// over the base: qcowQemuByte data and write -z for zero entries.
func streamRefCommands(m *snapformat.Manifest) []string {
	var cmds []string
	for _, e := range m.Chunks {
		start, n := e.Index*qcowCS, m.ChunkLen(e.Index)
		if e.Zero {
			cmds = append(cmds, fmt.Sprintf("write -z %d %d", start, n))
			continue
		}
		for sub := uint64(0); sub < n; sub += qcowQemuSub {
			cmds = append(cmds, fmt.Sprintf("write -P %#x %d %d", qcowQemuByte(e.Index, sub), start+sub, min(qcowQemuSub, n-sub)))
		}
	}
	return cmds
}

// nbdImageOpts is the --image-opts form of the lazy image over NBD with an
// explicit base.
func (f *streamFixture) nbdImageOpts() string {
	return "driver=qcow2,file.driver=nbd,file.server.type=unix,file.server.path=" + qcowQemuOpt(f.sock) +
		",file.export=" + streamExport +
		",backing.driver=qcow2,backing.file.driver=file,backing.file.filename=" + qcowQemuOpt(f.base)
}

// newOverlay creates the VM's rootdisk overlay over base.
func (f *streamFixture) newOverlay(t *testing.T) string {
	t.Helper()
	overlay := filepath.Join(f.dir, "overlay.qcow2")
	qcowQemuRun(t, "qemu-img", "create", "-f", "qcow2", "-b", f.base, "-F", "qcow2", overlay, strconv.Itoa(streamDiskBytes))
	return overlay
}

// blockdevs is the node's graph: base (read-only) ← lazy (read-only, over
// NBD) ← rootdisk (the overlay).
func (f *streamFixture) blockdevs(overlay string, reconnectDelay int) []any {
	return []any{
		map[string]any{
			"driver": "qcow2", "node-name": "base", "read-only": true,
			"file": map[string]any{"driver": "file", "filename": f.base, "read-only": true},
		},
		map[string]any{
			"driver": "qcow2", "node-name": "lazy", "read-only": true, "backing": "base",
			"file": map[string]any{
				"driver": "nbd", "node-name": "lazyfile", "read-only": true,
				"server":          map[string]any{"type": "unix", "path": f.sock},
				"export":          streamExport,
				"reconnect-delay": reconnectDelay,
			},
		},
		map[string]any{
			"driver": "qcow2", "node-name": "rootdisk", "backing": "lazy",
			"file": map[string]any{"driver": "file", "filename": overlay},
		},
	}
}

// streamCheckMap checks qemu-img map --output=json output against the
// manifest: data entries are data at depth 0, zero entries zero at depth 0,
// unlisted chunks the base's data at depth 1.
func streamCheckMap(t *testing.T, m *snapformat.Manifest, out string) {
	t.Helper()
	var extents []struct {
		Start  uint64 `json:"start"`
		Length uint64 `json:"length"`
		Depth  int    `json:"depth"`
		Zero   bool   `json:"zero"`
		Data   bool   `json:"data"`
	}
	if err := json.Unmarshal([]byte(out), &extents); err != nil {
		t.Fatalf("parse qemu-img map output: %v\n%s", err, out)
	}
	var next uint64
	bad := false
	for _, x := range extents {
		if x.Start != next || x.Length == 0 {
			t.Fatalf("map extent at %d (length %d), want one at %d\n%s", x.Start, x.Length, next, out)
		}
		next = x.Start + x.Length
		for idx := x.Start / qcowCS; idx*qcowCS < next; idx++ {
			e, ok := m.Lookup(idx)
			wantDepth, wantZero, wantData := 1, false, true
			switch {
			case ok && e.Zero:
				wantDepth, wantZero, wantData = 0, true, false
			case ok:
				wantDepth = 0
			}
			if x.Depth != wantDepth || x.Zero != wantZero || x.Data != wantData {
				bad = true
				t.Errorf("map extent [%d, %d) over chunk %d: depth %d zero %v data %v, want depth %d zero %v data %v",
					x.Start, next, idx, x.Depth, x.Zero, x.Data, wantDepth, wantZero, wantData)
			}
		}
	}
	if next != m.DiskBytes {
		bad = true
		t.Errorf("map covers %d bytes, want %d", next, m.DiskBytes)
	}
	if bad {
		t.Logf("full map output:\n%s", out)
	}
}

// streamQemu is a qemu-system-x86_64 process with -machine none and a QMP
// client. Every event is logged as it is consumed.
type streamQemu struct {
	t      *testing.T
	cmd    *exec.Cmd
	stderr *streamBuffer
	exited chan struct{}
	waitEr error
	c      *qmp.Client
	events chan qmp.Event
}

// streamBuffer is a bytes.Buffer safe for the process's output writers and
// the test reading it.
type streamBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *streamBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *streamBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// startStreamQemu starts QEMU with the given -blockdev nodes (JSON) and
// connects QMP. Cleanup kills QEMU, waits for it and logs its output.
func startStreamQemu(t *testing.T, qmpSock string, blockdevs []any) *streamQemu {
	t.Helper()
	args := []string{"-machine", "none", "-nodefaults", "-display", "none", "-S",
		"-qmp", "unix:" + qmpSock + ",server=on,wait=off"}
	for _, b := range blockdevs {
		js, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		args = append(args, "-blockdev", string(js))
	}
	q := &streamQemu{
		t:      t,
		stderr: &streamBuffer{},
		exited: make(chan struct{}),
		events: make(chan qmp.Event, 4096),
	}
	q.cmd = exec.CommandContext(t.Context(), "qemu-system-x86_64", args...)
	q.cmd.Stdout, q.cmd.Stderr = q.stderr, q.stderr
	t.Logf("run: %s", qcowQemuCmdline("qemu-system-x86_64", args))
	if err := q.cmd.Start(); err != nil {
		t.Fatalf("start qemu: %v", err)
	}
	go func() {
		q.waitEr = q.cmd.Wait()
		close(q.exited)
	}()
	t.Cleanup(func() {
		if q.c != nil {
			q.c.Close()
		}
		select {
		case <-q.exited:
		default:
			_ = q.cmd.Process.Kill()
			<-q.exited
		}
		t.Logf("qemu exited (%v); output:\n%s", q.waitEr, q.stderr.String())
	})

	deadline := time.Now().Add(15 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		// The client logs into the QEMU output buffer: its reader may log a
		// lost connection after the test's last line, when t is gone.
		c, err := qmp.Dial(ctx, qmpSock, slog.New(slog.NewTextHandler(q.stderr, nil)).With("qmp", qmpSock))
		cancel()
		if err == nil {
			q.c = c
			break
		}
		select {
		case <-q.exited:
			t.Fatalf("qemu exited before QMP came up (%v); output:\n%s", q.waitEr, q.stderr.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("QMP on %s not up after 15 s: %v; qemu output:\n%s", qmpSock, err, q.stderr.String())
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("qmp: connected, QEMU %s", q.c.Greeting().Version)
	go func() {
		for ev := range q.c.Events() {
			q.events <- ev
		}
	}()
	return q
}

// exec runs a QMP command and ends the test on failure, with QEMU's output.
func (q *streamQemu) exec(command string, args, result any) {
	q.t.Helper()
	if err := q.try(command, args, result); err != nil {
		q.t.Fatalf("qmp %s: %v; qemu output:\n%s", command, err, q.stderr.String())
	}
}

// try runs a QMP command, logging it and its raw result.
func (q *streamQemu) try(command string, args, result any) error {
	q.t.Helper()
	js, _ := json.Marshal(args)
	q.t.Logf("qmp: %s %s", command, js)
	ctx, cancel := context.WithTimeout(q.t.Context(), 30*time.Second)
	defer cancel()
	var raw jsontext.Value
	if err := q.c.Execute(ctx, command, args, &raw); err != nil {
		q.t.Logf("qmp: %s failed: %v", command, err)
		return err
	}
	if len(raw) < 4096 {
		q.t.Logf("qmp: %s -> %s", command, raw)
	}
	if result != nil {
		if err := json.Unmarshal(raw, result); err != nil {
			return fmt.Errorf("decode %s result: %w\n%s", command, err, raw)
		}
	}
	return nil
}

// streamJobEnd is the data of BLOCK_JOB_COMPLETED.
type streamJobEnd struct {
	Device string `json:"device"`
	Len    int64  `json:"len"`
	Offset int64  `json:"offset"`
	Error  string `json:"error"`
}

// waitJob waits for BLOCK_JOB_COMPLETED of job id, logging every event on
// the way. On timeout it logs query-block-jobs and ends the test.
func (q *streamQemu) waitJob(id string, timeout time.Duration) streamJobEnd {
	q.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case ev := <-q.events:
			q.t.Logf("qmp event: %s %s", ev.Name, ev.Data)
			if ev.Name != "BLOCK_JOB_COMPLETED" {
				continue
			}
			var end streamJobEnd
			if err := ev.Decode(&end); err != nil {
				q.t.Fatal(err)
			}
			if end.Device == id {
				return end
			}
		case <-q.exited:
			q.t.Fatalf("qemu exited while waiting for job %s (%v); output:\n%s", id, q.waitEr, q.stderr.String())
		case <-timer.C:
			_ = q.try("query-block-jobs", nil, nil)
			q.t.Fatalf("job %s not completed after %s; qemu output:\n%s", id, timeout, q.stderr.String())
		}
	}
}

// stream starts block-stream of rootdisk down to base, as the node will.
func (q *streamQemu) stream(id, base string) error {
	return q.try("block-stream", map[string]any{
		"job-id": id, "device": "rootdisk", "base-node": "base", "backing-file": base,
	}, nil)
}

// quit asks QEMU to quit and waits for it to exit.
func (q *streamQemu) quit() {
	q.t.Helper()
	if err := q.try("quit", nil, nil); err != nil && !errors.Is(err, qmp.ErrClosed) {
		q.t.Fatalf("qmp quit: %v", err)
	}
	select {
	case <-q.exited:
		if q.waitEr != nil {
			q.t.Errorf("qemu exit after quit: %v; output:\n%s", q.waitEr, q.stderr.String())
		}
	case <-time.After(30 * time.Second):
		q.t.Fatalf("qemu still running 30 s after quit; output:\n%s", q.stderr.String())
	}
}

// streamNode is the part of query-named-block-nodes the spikes read.
type streamNode struct {
	NodeName     string `json:"node-name"`
	BackingFile  string `json:"backing_file"`
	DirtyBitmaps []struct {
		Name        string `json:"name"`
		Count       int64  `json:"count"`
		Granularity int64  `json:"granularity"`
	} `json:"dirty-bitmaps"`
	Image struct {
		BackingImage *struct {
			Filename string `json:"filename"`
		} `json:"backing-image"`
	} `json:"image"`
}

// rootdisk returns rootdisk's query-named-block-nodes entry.
func (q *streamQemu) rootdisk() streamNode {
	q.t.Helper()
	var nodes []streamNode
	q.exec("query-named-block-nodes", nil, &nodes)
	for _, n := range nodes {
		if n.NodeName == "rootdisk" {
			return n
		}
	}
	q.t.Fatalf("no rootdisk in query-named-block-nodes")
	return streamNode{}
}

// backingOf returns the node name of rootdisk's backing child from
// x-debug-query-block-graph, or "" (logged) if the command is unavailable.
func (q *streamQemu) backingOf(node string) string {
	q.t.Helper()
	var g struct {
		Nodes []struct {
			ID   int64  `json:"id"`
			Name string `json:"name"`
		} `json:"nodes"`
		Edges []struct {
			Parent int64  `json:"parent"`
			Child  int64  `json:"child"`
			Name   string `json:"name"`
		} `json:"edges"`
	}
	if err := q.try("x-debug-query-block-graph", nil, &g); err != nil {
		q.t.Logf("x-debug-query-block-graph unavailable (%v); relying on query-named-block-nodes", err)
		return ""
	}
	names := map[int64]string{}
	for _, n := range g.Nodes {
		names[n.ID] = n.Name
	}
	for _, e := range g.Edges {
		if names[e.Parent] == node && e.Name == "backing" {
			return names[e.Child]
		}
	}
	return "(none)"
}

// TestStreamQemuNBDImage (S1) opens the lazy image over the node's NBD
// server with QEMU's tools: qemu-img check is clean, qemu-img compare finds
// it identical to the reference, and qemu-img map shows data, zero and
// backing extents where the manifest says.
//
// It skips unless qemu-img, qemu-io and qemu-system-x86_64 are on PATH
// (BBRAFT_TEST_QEMU_PREFIX/bin goes first when set).
func TestStreamQemuNBDImage(t *testing.T) {
	streamSkip(t)
	f := newStreamFixture(t, 0)
	opts := f.nbdImageOpts()

	t.Run("check", func(t *testing.T) {
		out := qcowQemuRun(t, "qemu-img", "check", "--output=json", "--image-opts", opts)
		var res struct {
			CheckErrors int `json:"check-errors"`
			Corruptions int `json:"corruptions"`
			Leaks       int `json:"leaks"`
		}
		if err := json.Unmarshal([]byte(out), &res); err != nil {
			t.Fatalf("parse qemu-img check output: %v\n%s", err, out)
		}
		if res.CheckErrors != 0 || res.Corruptions != 0 || res.Leaks != 0 {
			t.Errorf("qemu-img check over NBD: %d check errors, %d corruptions, %d leaks\n%s", res.CheckErrors, res.Corruptions, res.Leaks, out)
		}
	})
	t.Run("compare", func(t *testing.T) {
		qcowQemuRun(t, "qemu-img", "compare", "--image-opts", opts, "driver=qcow2,file.driver=file,file.filename="+qcowQemuOpt(f.ref))
	})
	t.Run("map", func(t *testing.T) {
		streamCheckMap(t, f.m, qcowQemuRun(t, "qemu-img", "map", "--output=json", "--image-opts", opts))
	})
	t.Logf("S1: chunk reader served %d reads, %d bytes", f.reader.reads.Load(), f.reader.bytes.Load())
}

// TestStreamQemuBitmap (S2) runs the node's graph base ← lazy ← rootdisk in
// QEMU, adds the persistent dirty bitmap on rootdisk, streams rootdisk down
// to base and checks that rootdisk then backs onto base and holds exactly
// the manifest's chunks. It records whether block-stream's copy-on-read
// writes dirty the bitmap (they must not, or D10d's fallback is needed),
// and, in a second run with one simulated guest write, that the bitmap does
// record real writes in the same setup.
//
// It skips unless qemu-img, qemu-io and qemu-system-x86_64 are on PATH
// (BBRAFT_TEST_QEMU_PREFIX/bin goes first when set).
func TestStreamQemuBitmap(t *testing.T) {
	streamSkip(t)
	const guestWrite = "write -P 0x77 12M 4k" // inside data chunk 3
	tests := []struct {
		name      string
		guest     bool
		wantDirty int64
	}{
		{name: "stream only", wantDirty: 0},
		{name: "guest write then stream", guest: true, wantDirty: snapformat.ChunkSize},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var extra []string
			if tc.guest {
				extra = []string{guestWrite}
			}
			f := newStreamFixture(t, 0, extra...)
			overlay := f.newOverlay(t)
			q := startStreamQemu(t, f.qmp, f.blockdevs(overlay, 10))

			q.exec("block-dirty-bitmap-add", map[string]any{
				"node": "rootdisk", "name": streamBitmap, "granularity": snapformat.ChunkSize, "persistent": true,
			}, nil)
			if tc.guest {
				var out string
				q.exec("human-monitor-command", map[string]any{
					"command-line": "qemu-io rootdisk \"" + guestWrite + "\"",
				}, &out)
				// HMP qemu-io prints its result on QEMU's stdout, not in
				// the reply, so the bitmap is the proof the write landed.
				t.Logf("S2: guest write via HMP qemu-io: reply %q", out)
			}
			before := q.rootdisk()
			if tc.guest {
				for _, b := range before.DirtyBitmaps {
					if b.Name == streamBitmap && b.Count != tc.wantDirty {
						t.Fatalf("S2: dirty count %d right after the 4 KiB guest write, want %d: the write did not land or the bitmap did not record it", b.Count, tc.wantDirty)
					}
				}
			}
			t.Logf("S2: before stream: rootdisk backing_file %q, bitmaps %+v", before.BackingFile, before.DirtyBitmaps)

			if err := q.stream("bbraft-stream", f.base); err != nil {
				t.Fatalf("block-stream: %v; qemu output:\n%s", err, q.stderr.String())
			}
			end := q.waitJob("bbraft-stream", streamJobWait)
			if end.Error != "" {
				t.Fatalf("block-stream ended with error %q (%+v)", end.Error, end)
			}

			after := q.rootdisk()
			var count int64 = -1
			for _, b := range after.DirtyBitmaps {
				if b.Name == streamBitmap {
					count = b.Count
				}
			}
			t.Logf("S2: dirty bitmap count after stream = %d bytes of %d streamed (job len %d; chunk reader served %d bytes in %d reads)",
				count, end.Offset, end.Len, f.reader.bytes.Load(), f.reader.reads.Load())
			switch {
			case count < 0:
				t.Errorf("bitmap %s missing from rootdisk after stream: %+v", streamBitmap, after.DirtyBitmaps)
			case count != tc.wantDirty && !tc.guest:
				t.Errorf("S2: dirty count %d after a stream with no guest write, want 0: copy-on-read writes dirty the bitmap (D10d fallback needed)", count)
			case count != tc.wantDirty:
				t.Errorf("S2: dirty count %d after one 4 KiB guest write and a stream, want exactly %d (one chunk)", count, tc.wantDirty)
			}

			backingImage := ""
			if after.Image.BackingImage != nil {
				backingImage = after.Image.BackingImage.Filename
			}
			t.Logf("S2: after stream: rootdisk backing_file %q, backing image %q", after.BackingFile, backingImage)
			if after.BackingFile != f.base || backingImage != f.base {
				t.Errorf("rootdisk backs onto %q (image %q) after stream, want %q", after.BackingFile, backingImage, f.base)
			}
			if child := q.backingOf("rootdisk"); child != "" && child != "base" {
				t.Errorf("rootdisk's backing child is %q after stream, want base", child)
			}

			q.quit()
			qcowQemuRun(t, "qemu-img", "compare", "-f", "qcow2", "-F", "qcow2", overlay, f.ref)
			streamCheckMap(t, f.m, qcowQemuRun(t, "qemu-img", "map", "--output=json", "-f", "qcow2", overlay))
			t.Logf("S2: overlay info:\n%s", qcowQemuRun(t, "qemu-img", "info", "-U", overlay))
		})
	}
}

// TestStreamQemuReconnect (S3) stops the NBD server in the middle of a
// block-stream from a slow chunk reader. An outage shorter than
// reconnect-delay is invisible: the job completes and the overlay equals the
// reference. A longer one fails the job (its error text is logged) but
// leaves QEMU running, and a new block-stream after the server is back
// completes.
//
// It skips unless qemu-img, qemu-io and qemu-system-x86_64 are on PATH
// (BBRAFT_TEST_QEMU_PREFIX/bin goes first when set).
func TestStreamQemuReconnect(t *testing.T) {
	streamSkip(t)
	tests := []struct {
		name           string
		reconnectDelay int
		outage         time.Duration
		wantFail       bool
	}{
		{name: "outage within reconnect-delay", reconnectDelay: 10, outage: 3 * time.Second},
		{name: "outage past reconnect-delay", reconnectDelay: 2, outage: 6 * time.Second, wantFail: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newStreamFixture(t, 200*time.Millisecond)
			overlay := f.newOverlay(t)
			q := startStreamQemu(t, f.qmp, f.blockdevs(overlay, tc.reconnectDelay))

			if err := q.stream("bbraft-stream", f.base); err != nil {
				t.Fatalf("block-stream: %v; qemu output:\n%s", err, q.stderr.String())
			}
			select {
			case <-f.reader.firstRead:
			case <-time.After(30 * time.Second):
				t.Fatalf("no chunk read 30 s into the stream; qemu output:\n%s", q.stderr.String())
			}
			t.Logf("S3: first chunk read; stopping the NBD server for %s (reconnect-delay %d s)", tc.outage, tc.reconnectDelay)
			f.server.stop()
			time.Sleep(tc.outage)
			f.server.start()

			end := q.waitJob("bbraft-stream", streamJobWait)
			t.Logf("S3: first stream ended: error %q, offset %d of %d", end.Error, end.Offset, end.Len)
			if !tc.wantFail {
				if end.Error != "" {
					t.Fatalf("stream failed across a %s outage with reconnect-delay %d: %q", tc.outage, tc.reconnectDelay, end.Error)
				}
			} else {
				if end.Error == "" {
					t.Errorf("stream survived a %s outage with reconnect-delay %d; wanted a job error", tc.outage, tc.reconnectDelay)
				}
				t.Logf("S3: BLOCK_JOB_COMPLETED error text after the long outage: %q", end.Error)
				var status any
				q.exec("query-status", nil, &status) // QEMU is still alive
				// The NBD client reconnects in the background with backoff; a
				// stream started before it does fails at once, so retry.
				deadline := time.Now().Add(60 * time.Second)
				for attempt := 2; ; attempt++ {
					id := fmt.Sprintf("bbraft-stream-%d", attempt)
					if err := q.stream(id, f.base); err != nil {
						t.Fatalf("block-stream %s: %v; qemu output:\n%s", id, err, q.stderr.String())
					}
					end = q.waitJob(id, streamJobWait)
					t.Logf("S3: stream attempt %d ended: error %q, offset %d of %d", attempt, end.Error, end.Offset, end.Len)
					if end.Error == "" {
						break
					}
					if time.Now().After(deadline) {
						t.Fatalf("no stream completed within 60 s of the server's return; last error %q", end.Error)
					}
					time.Sleep(2 * time.Second)
				}
			}
			t.Logf("S3: chunk reader served %d reads, %d bytes", f.reader.reads.Load(), f.reader.bytes.Load())
			if child := q.backingOf("rootdisk"); child != "" && child != "base" {
				t.Errorf("rootdisk's backing child is %q after stream, want base", child)
			}
			q.quit()
			qcowQemuRun(t, "qemu-img", "compare", "-f", "qcow2", "-F", "qcow2", overlay, f.ref)
		})
	}
}
