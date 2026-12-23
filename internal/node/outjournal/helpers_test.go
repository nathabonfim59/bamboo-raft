package outjournal

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	sbA = "bx_aaaaaaaa"
	sbB = "bx_bbbbbbbb"
)

var exited = End{Status: nodev1.CommandStatus_COMMAND_STATUS_EXITED, Exit: &nodev1.ExecEvent_Exit{ExitCode: new(int32(3))}}

// syncBuffer is a log that tests can read while it is written.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func testOptions(dir string) Options {
	return Options{Dir: dir, MaxBytes: 64 << 20, BootID: "boot-1", Log: slog.New(slog.DiscardHandler)}
}

func mustOpen(t testing.TB, opts Options) *Store {
	t.Helper()
	s, err := Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func mustClose(t testing.TB, s *Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func mustCreate(t testing.TB, s *Store, spec Spec) *Journal {
	t.Helper()
	if spec.Sandbox == "" {
		spec.Sandbox = sbA
	}
	if spec.Command == "" {
		spec.Command = "c1"
	}
	j, err := s.Create(spec)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func mustGet(t testing.TB, s *Store, sandbox, command string) *Journal {
	t.Helper()
	j, ok := s.Get(sandbox, command)
	if !ok {
		t.Fatalf("no journal %s/%s", sandbox, command)
	}
	return j
}

// settle lets the syncer finish everything, in a synctest bubble.
func settle() {
	time.Sleep(3 * syncEvery)
	synctest.Wait()
}

// span is a piece of a stream as a test sees it. data is nil for a gap.
type span struct {
	from, to int64
	data     string
}

// readAll reads a stream with Read from offset on, in steps of limit.
func readAll(t testing.TB, s *Store, sandbox, command string, stream Stream, offset int64, limit int) []span {
	t.Helper()
	var out []span
	for {
		r, err := s.Read(sandbox, command, stream, offset, limit)
		if err != nil {
			t.Fatalf("Read(%s, %d, %d): %v", command, stream, offset, err)
		}
		if r.Offset > offset {
			out = append(out, span{from: offset, to: r.Offset})
		}
		if len(r.Data) == 0 {
			return out
		}
		offset = r.Offset + int64(len(r.Data))
		if k := len(out); k > 0 && out[k-1].data != "" {
			out[k-1].to, out[k-1].data = offset, out[k-1].data+string(r.Data)
		} else {
			out = append(out, span{r.Offset, offset, string(r.Data)})
		}
	}
}

// collect reads what Next offers of a stream from offset on.
func collect(t testing.TB, j *Journal, stream Stream, offset int64, limit int) []span {
	t.Helper()
	var out []span
	for {
		p, ok, err := j.Next(stream, offset, limit)
		if err != nil {
			t.Fatalf("Next(%d, %d): %v", stream, offset, err)
		}
		if !ok {
			return out
		}
		if p.From != offset || p.To <= p.From || len(p.Data) > 0 && p.To-p.From != int64(len(p.Data)) {
			t.Fatalf("Next(%d, %d) = [%d,%d) with %d bytes", stream, offset, p.From, p.To, len(p.Data))
		}
		k := len(out)
		switch {
		case k > 0 && (out[k-1].data != "") == (len(p.Data) > 0):
			out[k-1].to, out[k-1].data = p.To, out[k-1].data+string(p.Data)
		default:
			out = append(out, span{p.From, p.To, string(p.Data)})
		}
		offset = p.To
	}
}

func describe(spans []span) string {
	var b strings.Builder
	for _, s := range spans {
		if s.data == "" {
			fmt.Fprintf(&b, "gap[%d,%d) ", s.from, s.to)
		} else {
			fmt.Fprintf(&b, "data[%d,%d) ", s.from, s.to)
		}
	}
	return b.String()
}

// checkSpans compares spans with what the command wrote: every kept byte is
// right. It returns the number of kept bytes.
func checkSpans(t testing.TB, spans []span, wrote []byte) int {
	t.Helper()
	n := 0
	for _, s := range spans {
		if s.data == "" {
			continue
		}
		if s.to > int64(len(wrote)) || string(wrote[s.from:s.to]) != s.data {
			t.Fatalf("wrong bytes in [%d,%d) of %d written", s.from, s.to, len(wrote))
		}
		n += len(s.data)
	}
	return n
}

// pattern is n bytes that differ by position and by seed.
func pattern(seed uint64, n int) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewPCG(seed, 1))
	for i := range b {
		b[i] = byte(r.Uint32())
	}
	return b
}

func copyDir(t testing.TB, from string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "copy")
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	return to
}

// segFiles are the names of a journal's segment files.
func segFiles(t testing.TB, dir, sandbox, command string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, sandbox, command, "*.seg"))
	if err != nil {
		t.Fatal(err)
	}
	return names
}

var errInjected = errors.New("injected")

// faultFS is the real directory with faults, and with a memory of what a
// host crash would leave.
type faultFS struct {
	*rootFS
	mu sync.Mutex
	// fault is asked before each operation that changes or syncs something.
	// torn says how much of a write still gets through when it fails.
	fault func(op, name string) (torn int, err error)
	// listFault is asked before each listing of a directory by the store; it
	// is apart from fault so that tests of other faults see no new operation.
	listFault func(name string) error
	// flip is asked after each read whether to change a byte of it.
	flip func(name string) bool
	// size of each file at its last sync, and names that a directory sync
	// made permanent.
	synced map[string]int64
	linked map[string]bool
}

func newFaultFS(t testing.TB, dir string) *faultFS {
	t.Helper()
	r, err := openRootFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	return &faultFS{rootFS: r, synced: map[string]int64{}, linked: map[string]bool{}}
}

func (f *faultFS) setFault(fn func(op, name string) (int, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fault = fn
}

func (f *faultFS) setListFault(fn func(name string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listFault = fn
}

func (f *faultFS) readDir(name string) ([]fs.DirEntry, error) {
	f.mu.Lock()
	fn := f.listFault
	f.mu.Unlock()
	if fn != nil {
		if err := fn(name); err != nil {
			return nil, &fs.PathError{Op: "readDir", Path: name, Err: err}
		}
	}
	return f.rootFS.readDir(name)
}

func (f *faultFS) check(op, name string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fault == nil {
		return 0, nil
	}
	torn, err := f.fault(op, name)
	if err != nil {
		err = &fs.PathError{Op: op, Path: name, Err: err}
	}
	return torn, err
}

func (f *faultFS) wrap(name string, fl file, err error) (file, error) {
	if err != nil {
		return nil, err
	}
	return &faultFile{file: fl, fs: f, name: name}, nil
}

func (f *faultFS) create(name string) (file, error) {
	if _, err := f.check("create", name); err != nil {
		return nil, err
	}
	fl, err := f.rootFS.create(name)
	return f.wrap(name, fl, err)
}

func (f *faultFS) openState(name string) (file, error) {
	if _, err := f.check("openState", name); err != nil {
		return nil, err
	}
	fl, err := f.rootFS.openState(name)
	return f.wrap(name, fl, err)
}

func (f *faultFS) open(name string) (file, error) {
	if _, err := f.check("open", name); err != nil {
		return nil, err
	}
	fl, err := f.rootFS.open(name)
	return f.wrap(name, fl, err)
}

func (f *faultFS) mkdir(name string) error {
	if _, err := f.check("mkdir", name); err != nil {
		return err
	}
	return f.rootFS.mkdir(name)
}

func (f *faultFS) rename(from, to string) error {
	if _, err := f.check("rename", from); err != nil {
		return err
	}
	return f.rootFS.rename(from, to)
}

func (f *faultFS) truncate(name string, size int64) error {
	if _, err := f.check("truncate", name); err != nil {
		return err
	}
	return f.rootFS.truncate(name, size)
}

func (f *faultFS) remove(name string) error {
	if _, err := f.check("remove", name); err != nil {
		return err
	}
	return f.rootFS.remove(name)
}

func (f *faultFS) removeAll(name string) error {
	if _, err := f.check("removeAll", name); err != nil {
		return err
	}
	return f.rootFS.removeAll(name)
}

type faultFile struct {
	file
	fs   *faultFS
	name string
}

func (f *faultFile) Write(b []byte) (int, error) {
	torn, err := f.fs.check("write", f.name)
	if err != nil {
		n, werr := f.file.Write(b[:min(torn, len(b))])
		return n, errors.Join(err, werr)
	}
	return f.file.Write(b)
}

func (f *faultFile) WriteAt(b []byte, off int64) (int, error) {
	torn, err := f.fs.check("writeAt", f.name)
	if err != nil {
		n, werr := f.file.WriteAt(b[:min(torn, len(b))], off)
		return n, errors.Join(err, werr)
	}
	return f.file.WriteAt(b, off)
}

func (f *faultFile) ReadAt(b []byte, off int64) (int, error) {
	if _, err := f.fs.check("read", f.name); err != nil {
		return 0, err
	}
	n, err := f.file.ReadAt(b, off)
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if n > 0 && f.fs.flip != nil && f.fs.flip(f.name) {
		b[n-1] ^= 1
	}
	return n, err
}

func (f *faultFile) Sync() error {
	// Only what was there before the sync began is certain to be in it.
	size, serr := f.fs.rootFS.size(f.name)
	entries, derr := f.fs.rootFS.readDir(f.name)
	if _, err := f.fs.check("sync", f.name); err != nil {
		return err
	}
	if err := f.file.Sync(); err != nil {
		return err
	}
	f.fs.mu.Lock()
	defer f.fs.mu.Unlock()
	if serr == nil {
		f.fs.synced[f.name] = max(f.fs.synced[f.name], size)
	}
	if derr == nil {
		for _, e := range entries {
			f.fs.linked[filepath.Join(f.name, e.Name())] = true
		}
	}
	return nil
}

// hostCrash copies the directory as a host crash could leave it: files and
// directories without a synced entry are gone, and what was not synced of
// the others is cut off, zeros or garbage. State files keep their content,
// the worst case for a hint that must never claim too much.
func (f *faultFS) hostCrash(t testing.TB, dir, tail string) string {
	t.Helper()
	to := copyDir(t, dir)
	f.mu.Lock()
	defer f.mu.Unlock()
	err := filepath.WalkDir(to, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name, _ := filepath.Rel(to, path)
		if name == "." || d.Name() == stateName || strings.Contains(name, droppedPrefix) {
			return nil
		}
		if !f.linked[name] {
			if err := os.RemoveAll(path); err != nil {
				return err
			}
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		keep := min(f.synced[name], int64(len(b)))
		switch tail {
		case "cut":
			b = b[:keep]
		case "zeros":
			clear(b[keep:])
		case "garbage":
			copy(b[keep:], pattern(uint64(len(b)), len(b)))
		case "kept":
		}
		return os.WriteFile(path, b, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	return to
}
