package memhelper

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
)

// runtimeReserve is the memory allowed to the Go runtime itself on top of
// memsnap's buffers: the goroutine stacks, the heap's free and unscavenged
// spans the GC keeps between cycles (up to GOGC=100's doubling of a small
// live heap), the runtime's own metadata and the request, key file and
// status. 64 MiB is several times what a Go program of this size touches;
// the helper sets it as its soft memory limit too, so the GC works to stay
// under it.
const runtimeReserve = 64 << 20

// lockBytes is what the helper locks at most: the larger of a Writer and a
// Reader with the most workers, plus the runtime's reserve. The workers come
// in the request, read only after the helper hardened, so it sizes for the
// most.
func lockBytes() uint64 {
	return uint64(max(memsnap.WriterMemory(memsnap.MaxWorkers), memsnap.ReaderMemory(memsnap.MaxWorkers))) + runtimeReserve
}

// RunIfSelected runs the memory helper when os.Args selects HelperArg and
// never returns then; for every other invocation it returns at once. The
// node command calls it first thing in main, beside the jailer's helper,
// before flags, environment or credentials are read.
func RunIfSelected() {
	if !selected() {
		return
	}
	os.Exit(childMain(childOptions{}))
}

func selected() bool {
	return len(os.Args) >= 2 && os.Args[1] == HelperArg
}

// childOptions changes the child for tests only; production passes none.
type childOptions struct {
	// report, when set, fills status.Test.
	report func() *testReport
}

// childMain is the helper: harden, read one request, do it, write one status.
// It returns the exit code (0 ok, 1 otherwise).
func childMain(opts childOptions) int {
	// PR_SET_PDEATHSIG and the thread that runs the hardening: keep it on
	// the main thread, which lives as long as the process.
	runtime.LockOSThread()
	statusFile := os.NewFile(FDStatus, "memhelper-status")
	st := childRun()
	if opts.report != nil {
		st.Test = opts.report()
	}
	code := 0
	if !st.OK {
		code = 1
	}
	raw, err := json.Marshal(st)
	if err != nil {
		raw = []byte(`{"ok":false,"code":"internal","message":"encode the status"}`)
		code = 1
	}
	if statusFile != nil {
		if _, err := statusFile.Write(raw); err != nil {
			code = 1
		}
		_ = statusFile.Close()
	}
	return code
}

func childRun() status {
	if len(os.Args) != 3 {
		return fail(CodeHarden, "the helper expects the parent's pid")
	}
	ppid, err := strconv.Atoi(os.Args[2])
	if err != nil || ppid <= 1 {
		return fail(CodeHarden, "bad parent pid %q: the helper's parent must be a process other than PID 1", os.Args[2])
	}
	if err := harden(ppid); err != nil {
		return fail(CodeHarden, "%v", err)
	}
	req, err := readRequest()
	if err != nil {
		return fail(CodeInternal, "%v", err)
	}
	defer clear(req.SealedKey)
	switch req.Mode {
	case ModeKeygen:
		return doKeygen(req.DataDir)
	case ModeSave, ModeLoad:
		src := os.NewFile(FDSource, "memhelper-source")
		sink := os.NewFile(FDSink, "memhelper-sink")
		if src == nil || sink == nil {
			return fail(CodeInternal, "missing source or sink descriptor")
		}
		defer closeFiles(src, sink)
		if req.Mode == ModeSave {
			return doSave(req, src, sink)
		}
		return doLoad(req, src, sink)
	}
	return fail(CodeInternal, "unknown mode %q", req.Mode)
}

// harden makes the process safe to hold secrets, before it reads any. Every
// step is required: a failure aborts the helper, with no fallback and no
// flag to skip it.
//
// The order is the guarantee: bbraft-node's main calls RunIfSelected before
// it reads flags, environment or credentials, and childRun runs harden to its
// end (PR_SET_DUMPABLE 0, RLIMIT_CORE 0, PR_SET_PDEATHSIG and the parent
// check, the memlock limit, mlockall) before it reads anything secret: the
// request with the sealed key (readRequest), the node's private key file
// (openKey) and the stream (doSave, doLoad) all come after. Until then the
// request and a save's stream wait in pipes (Run's request pipe, QEMU's
// migration pipe), whose buffers are kernel memory and never reach swap.
//
// So the helper may have pages in swap, but only pages from before mlockall:
// the Go runtime's start and the package inits (and, in the scan test, the
// wrapper script that moves the helper into its cgroup before the exec).
// The final scan round saw 2 MiB of the locked helper's cgroup in swap after
// a save under constant reclaim, and the search of that swap file found no
// key copy and no marker. MCL_ONFAULT locks any such page again when it is
// next touched.
func harden(ppid int) error {
	// No core dump and no ptrace or /proc/<pid>/mem access by the same
	// user without CAP_SYS_PTRACE. It does not stop root with
	// CAP_SYS_PTRACE, who can still read the process (and the node's disk
	// and QEMU's memory): whoever has root on the node sees everything
	// (design 2.7, no. 1).
	if err := unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0); err != nil {
		return fmt.Errorf("prctl PR_SET_DUMPABLE: %w", err)
	}
	if err := unix.Setrlimit(unix.RLIMIT_CORE, &unix.Rlimit{}); err != nil {
		return fmt.Errorf("setrlimit RLIMIT_CORE: %w", err)
	}
	// Die with the parent. The parent sets it at fork as well; setting it
	// again here and then checking the parent closes the window in which
	// the parent died before this point (the child is then reparented).
	if err := unix.Prctl(unix.PR_SET_PDEATHSIG, uintptr(unix.SIGKILL), 0, 0, 0); err != nil {
		return fmt.Errorf("prctl PR_SET_PDEATHSIG: %w", err)
	}
	if unix.Getppid() != ppid {
		return errors.New("the parent is gone")
	}
	// Memory. RLIMIT_MEMLOCK is raised to what the helper needs, never
	// lowered (a lower soft limit could only make mlockall fail); the hard
	// limit is raised only where the process may. With CAP_IPC_LOCK the
	// kernel ignores the limit; without it, the limit binds every locked
	// mapping. The soft memory limit makes the GC keep the heap inside it.
	need := lockBytes()
	var lim unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_MEMLOCK, &lim); err != nil {
		return fmt.Errorf("getrlimit RLIMIT_MEMLOCK: %w", err)
	}
	if lim.Cur != unix.RLIM_INFINITY && lim.Cur < need {
		want := unix.Rlimit{Cur: need, Max: lim.Max}
		if lim.Max != unix.RLIM_INFINITY && lim.Max < need {
			want.Max = need
		}
		if err := unix.Setrlimit(unix.RLIMIT_MEMLOCK, &want); err != nil {
			// Without CAP_SYS_RESOURCE the hard limit can't go up: keep
			// the old limit and let mlockall decide (CAP_IPC_LOCK passes).
			if !errors.Is(err, unix.EPERM) {
				return fmt.Errorf("setrlimit RLIMIT_MEMLOCK: %w", err)
			}
		}
	}
	debug.SetMemoryLimit(int64(need))
	// Lock every page the helper has and will ever touch, so that neither
	// the key nor the guest's RAM can be written to swap. MCL_ONFAULT locks
	// pages as they are first touched instead of populating them all now:
	// the Go runtime reserves large address ranges (heap arenas, allocator
	// metadata) it never uses, and populating those would cost far more
	// than the helper needs, while every page that does hold data is still
	// locked from its first use. mutationNoMlock is false outside the scan
	// test's tagged mutation binary (mutation_off.go).
	if mutationNoMlock {
		return nil
	}
	if err := unix.Mlockall(unix.MCL_CURRENT | unix.MCL_FUTURE | unix.MCL_ONFAULT); err != nil {
		return fmt.Errorf("mlockall: %w", err)
	}
	return nil
}

// readRequest reads the bounded request from FDRequest, up to EOF.
func readRequest() (request, error) {
	f := os.NewFile(FDRequest, "memhelper-request")
	if f == nil {
		return request{}, errors.New("missing request descriptor")
	}
	defer closeFiles(f)
	return decodeRequest(f)
}

// decodeRequest reads one request from r up to EOF: at most maxRequest
// bytes, JSON v2 with unknown members rejected. Its errors never quote the
// input, which holds the sealed key.
func decodeRequest(r io.Reader) (request, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxRequest+1))
	defer clear(raw)
	if err != nil {
		return request{}, fmt.Errorf("read the request: %w", err)
	}
	if len(raw) > maxRequest {
		return request{}, errors.New("the request is too large")
	}
	var req request
	if err := json.Unmarshal(raw, &req, json.RejectUnknownMembers(true)); err != nil {
		// The message of a JSON error may quote input: say nothing more.
		return request{}, errors.New("the request does not parse")
	}
	return req, nil
}

// openKey reads the node's private key and opens the sealed key of req. A
// missing key pair or another key id is CodeNoKey; a sealed key that does
// not open is openFail.
func openKey(req request, openFail Code) ([]byte, status) {
	private, err := readKeyFile(req.DataDir)
	switch {
	case errors.Is(err, errNoKeyFile):
		return nil, fail(CodeNoKey, "the node has no memory key pair")
	case err != nil:
		return nil, fail(CodeInternal, "%v", err)
	}
	defer clear(private)
	public, err := memkey.PublicKey(private)
	if err != nil {
		return nil, fail(CodeInternal, "the key file holds no valid key")
	}
	if memkey.KeyID(public) != req.KeyID {
		return nil, fail(CodeNoKey, "key id %q is not the node's current key pair", req.KeyID)
	}
	key, err := memkey.Open(private, req.SandboxID, req.MemoryID, req.SealedKey)
	if err != nil {
		return nil, fail(openFail, "the sealed key does not open")
	}
	return key, status{OK: true}
}

func checkIDs(req request) status {
	if req.SandboxID == "" || !memkey.ValidMemoryID(req.MemoryID) {
		return fail(CodeInternal, "a sandbox id and a valid memory id are required")
	}
	if req.Workers < 1 || req.Workers > memsnap.MaxWorkers {
		return fail(CodeInternal, "%d workers, want 1 to %d", req.Workers, memsnap.MaxWorkers)
	}
	return status{OK: true}
}

// doSave seals the stream from src into sink and syncs sink.
func doSave(req request, src io.Reader, sink *os.File) status {
	if st := checkIDs(req); !st.OK {
		return st
	}
	if req.Header.SandboxID != req.SandboxID || req.Header.MemoryID != req.MemoryID {
		return fail(CodeInternal, "the header names another snapshot")
	}
	key, st := openKey(req, CodeNoKey)
	if !st.OK {
		return st
	}
	defer clear(key)
	w, err := memsnap.NewWriter(sink, key, req.Header, req.Workers)
	if err != nil {
		if errors.Is(err, memsnap.ErrFormat) {
			return fail(CodeInternal, "%v", err)
		}
		return fail(CodeIO, "%v", err)
	}
	_, cerr := io.Copy(w, src)
	if err := w.Close(); err != nil {
		return fail(CodeIO, "write the snapshot: %v", err)
	}
	if cerr != nil {
		return fail(CodeIO, "%v", cerr)
	}
	if err := sink.Sync(); err != nil {
		return fail(CodeIO, "sync the snapshot: %v", err)
	}
	return status{OK: true, Size: w.Size()}
}

// doLoad opens the snapshot in src and writes the plain stream to sink.
func doLoad(req request, src io.Reader, sink io.Writer) status {
	if st := checkIDs(req); !st.OK {
		return st
	}
	key, st := openKey(req, CodeCorrupt)
	if !st.OK {
		return st
	}
	defer clear(key)
	r, h, err := memsnap.NewReader(src, key, req.Workers)
	if err != nil {
		return loadErr(err)
	}
	defer func() { _ = r.Close() }()
	if h.SandboxID != req.SandboxID || h.MemoryID != req.MemoryID {
		return fail(CodeCorrupt, "the file holds another snapshot")
	}
	buf := make([]byte, 256<<10)
	defer clear(buf)
	for {
		n, rerr := r.Read(buf)
		if n > 0 {
			if _, err := sink.Write(buf[:n]); err != nil {
				return fail(CodeIO, "write the stream: %v", err)
			}
		}
		if rerr == io.EOF {
			return status{OK: true}
		}
		if rerr != nil {
			return loadErr(rerr)
		}
	}
}

// loadErr classifies an error reading a snapshot: damaged or unknown files
// are corrupt, the rest is I/O.
func loadErr(err error) status {
	if errors.Is(err, memsnap.ErrCorrupt) || errors.Is(err, memsnap.ErrFormat) {
		return fail(CodeCorrupt, "%v", err)
	}
	return fail(CodeIO, "%v", err)
}
