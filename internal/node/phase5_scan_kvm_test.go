package node

// TestKVMMemoryScan (Phase 5, milestone 4, package D3): design D6 by search.
// A guest holds markers in RAM only; the test plays the server, so it knows
// the per-snapshot key; after a memory save and after a memory load it
// searches every place the node could have leaked either to and requires
// none there.
//
// Root only, on a throwaway VM (it mounts a loop file, turns a swap file on,
// makes cgroups and reads another process's memory). It skips without
// BBRAFT_TEST_KVM=1 and without root; BBRAFT_TEST_IMAGE_DIR as for the other
// KVM tests. The node runs as the user sudo came from (SUDO_UID/SUDO_GID),
// as QEMU must not run as root.
//
// A run that cannot search fails with a SCAN-VOID line (scanVoid), which the
// round reports as VOID: a precondition missing (requirePreconditions: memory
// snapshots on, room by the node's own rule, the memory lock, the swap file),
// or a suspend that kept no memory, or a start not from memory. A void run
// proves nothing either way.
//
// The memory helper is the real bbraft-node, whose path is BBRAFT_TEST_NODE_BIN
// (scanNodeBinEnv; needed where the run has the swap part). A helper of this test
// binary starts with whatever the package's tests import: it was so large once
// that its save passed the node's deadline under the scan's pressure.
//
//	sudo env BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=<image collection> PATH="$PATH" \
//		BBRAFT_TEST_NODE_BIN=<bbraft-node> ./node.test -test.run '^TestKVMMemoryScan$' -test.v -test.timeout 30m
//
// Mutations, each a separate run with BBRAFT_TEST_MEMORY_SCAN_MUTATION
// (scanMutationEnv, read only by this test binary), assert that the search
// finds what it looks for when the guard is gone:
//
//	in-process  the stream is sealed and opened in the node process
//	            (Config.memoryRun = memTestHelper): key copies in the node's
//	            memory after the save and after the load.
//	no-mlock    the helper skips mlockall: needs both binaries built with
//	            -tags bbraft_mutation_nomlock; key copies or markers in the
//	            swap file, under lighter pressure than the scan's own (an
//	            unlocked helper under full pressure misses the node's save
//	            deadline: scanReclaimLightAmount).
//	plain-file  the snapshot is written unencrypted (Config.memoryRun copies
//	            the stream): markers on the raw data disk after the save.
//
// Config.memoryRun is unexported, so cmd/bbraft-node can't set it; the
// no-mlock helper exists only in a tagged build (memhelper's
// mutationNoMlock, TestMutationNoMlockOffInNormalBuild).

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// scanMutationEnv selects a mutation of TestKVMMemoryScan.
	scanMutationEnv = "BBRAFT_TEST_MEMORY_SCAN_MUTATION"
	// scanNodeEnv carries a scanNodeConfig to TestKVMMemoryScanNode.
	scanNodeEnv = "BBRAFT_TEST_MEMSCAN_NODE"

	scanMutInProcess = "in-process"
	scanMutNoMlock   = "no-mlock"
	scanMutPlainFile = "plain-file"

	// scanDiskSize is the loop file holding the node's data directory. The
	// node promises the VM's whole disk (10 GiB, resumekvmCreate) against the
	// free space and then needs the snapshot's RAM (2 GiB) plus
	// suspendSpaceMargin on top; ext4 keeps 5 % for root and its own
	// metadata. 12 GiB left less than that: the suspend was refused
	// "no_space" (run 9b).
	scanDiskSize = 16 << 30
	// scanSwapSize is the plain swap file: far more than the helper uses.
	scanSwapSize = 1 << 30
	// scanSwapPriority puts the swap file before any other (there must be
	// none: scanRequireNoSwap).
	scanSwapPriority = "32767"
	// scanChunk is what one read takes.
	scanChunk = 4 << 20
	// scanReclaimEvery is how often the pressure loop looks at the helper's
	// cgroup, and reclaims it while a helper lives.
	scanReclaimEvery = 10 * time.Millisecond
	// scanReclaimAmount is what one memory.reclaim write asks for: more than
	// a helper's own pages. The scan itself writes it back to back.
	scanReclaimAmount = "256M"
	// scanReclaimLightAmount and scanReclaimLightPause are the no-mlock
	// control's lighter pressure: under the scan's own, the unlocked helper
	// thrashed and its save passed the node's deadline (run 13: "migrate:
	// context deadline exceeded" at 72 s for 2 GiB; the locked one saves in
	// about 10 s). The control only has to show that the search finds what
	// reaches the swap once the lock is gone; the scan keeps full pressure.
	scanReclaimLightAmount = "64M"
	scanReclaimLightPause  = 500 * time.Millisecond
	// scanReclaimLightBurst writes come scanReclaimLightBurstPause apart after a
	// helper started, before the light pause: a load is over in about a second,
	// and one write at its start found nothing of it in memory yet. Writes that
	// close for the whole of a save make it pass the deadline.
	scanReclaimLightBurst      = 3
	scanReclaimLightBurstPause = 100 * time.Millisecond
	// scanReclaimTimeout bounds one memory.reclaim write, made by a child
	// process the loop kills at the bound (a fatal signal ends the kernel's
	// reclaim loop): one write of 1G blocked for minutes, on an empty cgroup
	// too, and blinded the loop for the whole save (runs 9b and 11).
	scanReclaimTimeout = 2 * time.Second
	// scanPressureStop bounds the cleanup's wait for the pressure loop.
	scanPressureStop = 30 * time.Second
	// scanEnvSleep is the detached command whose environment holds a marker.
	scanEnvSleep = "sleep 86401"
)

// scanNodeBinEnv is the path of the bbraft-node that is the memory helper.
const scanNodeBinEnv = "BBRAFT_TEST_NODE_BIN"

// scanNodeConfig is the JSON a re-executed scan node gets.
type scanNodeConfig struct {
	DataDir  string `json:"dataDir"`
	ImageDir string `json:"imageDir"`
	Socket   string `json:"socket"`
	Ready    string `json:"ready"`
	Mutation string `json:"mutation,omitempty"`
	// HelperExe, when set, is memhelper.Spec.Executable: the script that
	// moves the helper into its own cgroup before it execs bbraft-node.
	HelperExe string `json:"helperExe,omitempty"`
}

// scanMutation is the mutation scanMutationEnv asks for.
func scanMutation(t *testing.T) string {
	t.Helper()
	switch v := os.Getenv(scanMutationEnv); v {
	case "", scanMutInProcess, scanMutNoMlock, scanMutPlainFile:
		if v == scanMutNoMlock && !scanNoMlockBuild {
			t.Fatalf("%s=%s needs a test binary built with -tags bbraft_mutation_nomlock; this one locks the helper's memory, so the run would pass vacuously", scanMutationEnv, v)
		}
		if v != scanMutNoMlock && scanNoMlockBuild {
			t.Fatalf("this binary was built with -tags bbraft_mutation_nomlock: its helper does not lock memory; use it only with %s=%s", scanMutationEnv, scanMutNoMlock)
		}
		if v != "" {
			t.Logf("MUTATION: %s", v)
		}
		return v
	default:
		t.Fatalf("%s=%q: want %s, %s or %s", scanMutationEnv, v, scanMutInProcess, scanMutNoMlock, scanMutPlainFile)
		return ""
	}
}

// ---- searching ----

// scanClass groups needles: what the test asserts is per class.
type scanClass string

const (
	scanKey     scanClass = "key"     // the per-snapshot key
	scanMarker  scanClass = "marker"  // guest RAM markers
	scanPrivate scanClass = "private" // the node's private memory key
)

// scanNeedle is one byte string searched for. Its bytes are never logged.
type scanNeedle struct {
	name  string
	class scanClass
	b     []byte
}

// scanResult is what one search of one place found: counts per needle and
// how much it read, so a search that read nothing can't pass.
type scanResult struct {
	where          string
	read           int64
	skipped        int64 // bytes of regions or files that could not be read
	skippedRegions int
	files          int
	counts         map[string]int
	classes        map[scanClass]int
}

func newScanResult(where string) *scanResult {
	return &scanResult{where: where, counts: map[string]int{}, classes: map[scanClass]int{}}
}

func (r *scanResult) String() string {
	return fmt.Sprintf("%s: read %d MiB (%d bytes), %d files, skipped %d regions/files (%d bytes), found %v",
		r.where, r.read>>20, r.read, r.files, r.skippedRegions, r.skipped, r.counts)
}

// scanSearcher counts needles in a stream fed in pieces; a match across two
// pieces counts once.
type scanSearcher struct {
	needles []scanNeedle
	res     *scanResult
	maxLen  int
	carry   []byte
	window  []byte
	buf     []byte // the read buffer of files read through the page cache
}

func newScanSearcher(needles []scanNeedle, res *scanResult) *scanSearcher {
	s := &scanSearcher{needles: needles, res: res}
	for _, n := range needles {
		s.maxLen = max(s.maxLen, len(n.b))
	}
	return s
}

// feed searches p, continuing the stream of the last feed.
func (s *scanSearcher) feed(p []byte) {
	s.res.read += int64(len(p))
	s.window = append(append(s.window[:0], s.carry...), p...)
	for _, n := range s.needles {
		for off := 0; ; {
			i := bytes.Index(s.window[off:], n.b)
			if i < 0 {
				break
			}
			// A match that ends inside the carry was counted by the last
			// feed.
			if off+i+len(n.b) > len(s.carry) {
				s.res.counts[n.name]++
				s.res.classes[n.class]++
			}
			off += i + 1
		}
	}
	keep := min(len(s.window), s.maxLen-1)
	s.carry = append(s.carry[:0], s.window[len(s.window)-keep:]...)
}

// cut ends the stream: the next feed does not continue this one.
func (s *scanSearcher) cut() { s.carry = s.carry[:0] }

// scanFileInto searches one file. direct reads past the page cache
// (O_DIRECT), which a swap file needs: swap I/O bypasses the cache, so a
// cached read could return the zeros the file was made with.
func scanFileInto(s *scanSearcher, path string, direct bool) error {
	flags := unix.O_RDONLY | unix.O_CLOEXEC | unix.O_NOFOLLOW
	if direct {
		flags |= unix.O_DIRECT
	}
	fd, err := unix.Open(path, flags, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var buf []byte
	if direct {
		// O_DIRECT wants an aligned buffer: an anonymous mapping is.
		buf, err = unix.Mmap(-1, 0, scanChunk, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if err != nil {
			return err
		}
		defer unix.Munmap(buf)
	} else {
		if s.buf == nil {
			s.buf = make([]byte, scanChunk)
		}
		buf = s.buf
	}
	s.cut()
	defer s.cut()
	for off := int64(0); ; {
		n, err := unix.Pread(fd, buf, off)
		if n > 0 {
			s.feed(buf[:n])
			off += int64(n)
		}
		switch {
		case errors.Is(err, unix.EINTR):
			continue
		case err != nil:
			return err
		case n == 0:
			return nil
		}
	}
}

// scanFile searches one file as one place.
func scanFile(t *testing.T, where, path string, direct bool, needles []scanNeedle) *scanResult {
	t.Helper()
	res := newScanResult(where)
	if err := scanFileInto(newScanSearcher(needles, res), path, direct); err != nil {
		t.Fatalf("search %s: %v", where, err)
	}
	res.files = 1
	return res
}

// scanTree searches every regular file under root. dev, when not zero, keeps
// the walk on that filesystem; since, when not zero, skips files whose
// mtime and ctime are both before it; skip names paths left out.
func scanTree(res *scanResult, root string, dev uint64, since time.Time, skip map[string]bool, needles []scanNeedle) {
	s := newScanSearcher(needles, res)
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			// A directory or file gone or unreadable mid-walk.
			res.skippedRegions++
			if d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if skip[path] {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		var st unix.Stat_t
		if err := unix.Lstat(path, &st); err != nil {
			res.skippedRegions++
			return nil
		}
		if d.IsDir() {
			if dev != 0 && uint64(st.Dev) != dev {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		if !since.IsZero() {
			mtime := time.Unix(st.Mtim.Unix())
			ctime := time.Unix(st.Ctim.Unix())
			if mtime.Before(since) && ctime.Before(since) {
				return nil
			}
		}
		before := res.read
		if err := scanFileInto(s, path, false); err != nil {
			res.skippedRegions++
			res.skipped += st.Size - (res.read - before)
			return nil
		}
		res.files++
		return nil
	})
}

// scanProcessMemory searches every readable mapping of pid through
// /proc/<pid>/mem, a chunk at a time; a chunk that does not read (EIO on a
// guard or device mapping) is skipped and counted.
func scanProcessMemory(t *testing.T, where string, pid int, needles []scanNeedle) *scanResult {
	t.Helper()
	res := newScanResult(where)
	maps, err := os.ReadFile(fmt.Sprintf("/proc/%d/maps", pid))
	if err != nil {
		t.Fatalf("search %s: %v", where, err)
	}
	fd, err := unix.Open(fmt.Sprintf("/proc/%d/mem", pid), unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("search %s: %v", where, err)
	}
	defer unix.Close(fd)
	s := newScanSearcher(needles, res)
	buf := make([]byte, 1<<20)
	for line := range strings.Lines(string(maps)) {
		f := strings.Fields(line)
		if len(f) < 2 || !strings.HasPrefix(f[1], "r") {
			continue
		}
		lo, hi, ok := strings.Cut(f[0], "-")
		if !ok {
			continue
		}
		start, err1 := strconv.ParseUint(lo, 16, 64)
		end, err2 := strconv.ParseUint(hi, 16, 64)
		if err1 != nil || err2 != nil || end <= start {
			continue
		}
		if end > 1<<63 {
			// [vsyscall]: above any offset pread takes.
			res.skippedRegions++
			res.skipped += int64(end - start)
			continue
		}
		s.cut()
		failed := false
		for off := start; off < end; {
			want := min(uint64(len(buf)), end-off)
			n, err := unix.Pread(fd, buf[:want], int64(off))
			if n > 0 {
				s.feed(buf[:n])
				off += uint64(n)
				continue
			}
			if errors.Is(err, unix.EINTR) {
				continue
			}
			// EIO or a short read: skip the rest of this chunk.
			s.cut()
			res.skipped += int64(want)
			failed = true
			off += want
		}
		if failed {
			res.skippedRegions++
		}
	}
	return res
}

// ---- the root side ----

// scanEnv is everything TestKVMMemoryScan set up.
type scanEnv struct {
	mutation string
	uid, gid int
	work     string // root-owned, on the system disk
	since    time.Time

	disk, mnt, dataDir string // the loop file, its mount, the node's data dir
	swap               string // "" without the swap part
	cgroup             string // "" without the swap part
	pressure           *scanPressure

	nodePID int
	nodeLog string
}

// TestKVMMemoryScan: see the top of this file.
func TestKVMMemoryScan(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_KVM") != "1" {
		t.Skip("set BBRAFT_TEST_KVM=1 and BBRAFT_TEST_IMAGE_DIR, and run as root")
	}
	if os.Geteuid() != 0 {
		t.Skip("TestKVMMemoryScan runs as root (sudo): loop disk, swap, cgroups, /proc/<pid>/mem")
	}
	imageDir := os.Getenv("BBRAFT_TEST_IMAGE_DIR")
	if imageDir == "" {
		t.Fatal("BBRAFT_TEST_KVM=1 requires BBRAFT_TEST_IMAGE_DIR")
	}
	kvmUseQEMUPrefix(t)
	// qemu.CheckHost refuses root, which this process is: the node, which
	// runs QEMU as the user, checks the host itself (TestKVMMemoryScanNode).
	for _, tool := range []string{"mkfs.ext4", "mount", "umount", "mkswap", "swapon", "swapoff"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("TestKVMMemoryScan needs %s on PATH", tool)
		}
	}
	e := &scanEnv{mutation: scanMutation(t), since: time.Now().Add(-2 * time.Second)}
	e.uid, e.gid = kvmNetTestUser(t)
	swapPart := e.mutation == "" || e.mutation == scanMutNoMlock
	if swapPart && os.Getenv(scanNodeBinEnv) == "" {
		t.Fatalf("TestKVMMemoryScan needs %s, the bbraft-node whose memory helper it searches for", scanNodeBinEnv)
	}
	if swapPart {
		// Before anything is touched: a foreign swap fails the test and
		// stays as it is.
		scanRequireNoSwap(t)
	}
	work, err := os.MkdirTemp("/var/tmp", "bbscan-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(work, 0o755); err != nil {
		t.Fatal(err)
	}
	e.work = work
	t.Cleanup(func() {
		if err := os.RemoveAll(work); err != nil {
			t.Errorf("remove %s: %v", work, err)
		}
	})
	e.setupDisk(t)
	if swapPart {
		e.setupSwap(t)
		e.setupCgroup(t)
	}

	// The markers: the test sends only the seed; the guest derives each
	// marker from it, so a marker never passes through the node.
	seedBytes := make([]byte, 16)
	rand.Read(seedBytes)
	seed := hex.EncodeToString(seedBytes)
	markers := map[string]string{}
	for _, label := range []string{"tmpfs", "env", "shell"} {
		sum := sha256.Sum256([]byte(seed + ":" + label))
		markers[label] = hex.EncodeToString(sum[:])
		t.Logf("marker %s: sha256 %s…", label, scanHash([]byte(markers[label])))
	}

	client := e.startNode(t, imageDir)
	privNeedles := scanPrivateNeedles(t, e)

	id := resumekvmCreate(t, client)
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		scanVoid(t, "Info: %v", err)
	}
	e.requirePreconditions(t, info, swapPart)
	scanPlant(t, client, id, seed)
	scanVerify(t, client, id, seed, "before the suspend")

	key := make([]byte, memkey.KeySize)
	rand.Read(key)
	t.Logf("snapshot key: sha256 %s…", scanHash(key))
	mid := ids.New("mem_", 12)
	sealed, err := memkey.Seal(info.MemoryKeyPublic, id, mid, key)
	if err != nil {
		t.Fatal(err)
	}
	mk := &nodev1.MemoryKey{MemoryId: mid, SealedKey: sealed, KeyId: info.MemoryKeyId}

	needles := []scanNeedle{
		{"key", scanKey, key},
		{"key-hex", scanKey, []byte(hex.EncodeToString(key))},
		{"key-base64", scanKey, []byte(base64.StdEncoding.EncodeToString(key))},
		{"key-base64url", scanKey, []byte(base64.RawURLEncoding.EncodeToString(key))},
	}
	for label, m := range markers {
		needles = append(needles, scanNeedle{"marker-" + label, scanMarker, []byte(m)})
	}

	e.pressure.reset()
	e.suspend(t, client, id, mk)
	e.searchAll(t, "after the save", needles, privNeedles)
	if e.mutation == scanMutPlainFile {
		return // the plain file can't be loaded; the save is what it shows
	}

	e.pressure.reset()
	e.resume(t, client, id, mk)
	scanVerify(t, client, id, seed, "after the resume")
	e.searchAll(t, "after the load", needles, privNeedles)
}

// scanVMRAM is the scan VM's RAM (resumekvmCreate: 2048 MiB), what its
// suspend reserves on the data disk besides suspendSpaceMargin.
const scanVMRAM = 2048 << 20

// scanVoid ends a run that cannot search: a precondition is missing, or
// nothing was saved or loaded to search. It says SCAN-VOID, which the round
// reports as VOID and not as FAIL, unless the run already failed on its
// own: that failure (a hit) stands.
func scanVoid(t *testing.T, format string, args ...any) {
	t.Helper()
	if t.Failed() {
		t.Fatalf(format, args...)
	}
	t.Fatalf("SCAN-VOID: "+format, args...)
}

// requirePreconditions makes a run that could not search say so before it
// starts (runs M4a and 9b searched nothing): the node keeps memory
// snapshots; it has room for the VM's snapshot by its own rule (Info's
// disk_free_mib is its promise less what it reserved, what a suspend checks)
// and by the file system's free space; it holds the role unit's memory lock
// (CAP_IPC_LOCK effective, RLIMIT_MEMLOCK at the unit's 160 MiB); and with
// the swap part, the swap file is on, zswap is off and the helper's cgroup
// may swap.
func (e *scanEnv) requirePreconditions(t *testing.T, info *nodev1.InfoResponse, swapPart bool) {
	t.Helper()
	if !info.GetMemorySnapshots() {
		scanVoid(t, "the node keeps no memory snapshots (Info); its log:\n%s", scanTail(e.nodeLog))
	}
	need := uint64(scanVMRAM) + suspendSpaceMargin
	if got := info.GetDiskFreeMib() << 20; got < need {
		scanVoid(t, "the node's disk_free_mib is %d MiB after the VM's disk, a suspend needs %d MiB (no_space): grow scanDiskSize", got>>20, need>>20)
	}
	var sfs unix.Statfs_t
	if err := unix.Statfs(e.dataDir, &sfs); err != nil {
		scanVoid(t, "statfs %s: %v", e.dataDir, err)
	}
	if avail := sfs.Bavail * uint64(sfs.Bsize); avail < need {
		scanVoid(t, "%s has %d MiB free, a suspend needs %d MiB (no_space): grow scanDiskSize", e.dataDir, avail>>20, need>>20)
	}
	status, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", e.nodePID))
	if err != nil {
		scanVoid(t, "the node's status: %v", err)
	}
	var capEff uint64
	for line := range strings.Lines(string(status)) {
		if v, ok := strings.CutPrefix(line, "CapEff:"); ok {
			capEff, err = strconv.ParseUint(strings.TrimSpace(v), 16, 64)
			if err != nil {
				scanVoid(t, "the node's CapEff %q: %v", strings.TrimSpace(v), err)
			}
		}
	}
	if capEff&(1<<unix.CAP_IPC_LOCK) == 0 {
		scanVoid(t, "the node lacks CAP_IPC_LOCK (CapEff %016x): its helper can't lock its memory", capEff)
	}
	var lim unix.Rlimit
	if err := unix.Prlimit(e.nodePID, unix.RLIMIT_MEMLOCK, nil, &lim); err != nil {
		scanVoid(t, "the node's RLIMIT_MEMLOCK: %v", err)
	}
	if lim.Cur != scanNodeMemlock || lim.Max != scanNodeMemlock {
		scanVoid(t, "the node's RLIMIT_MEMLOCK is %d/%d, the role unit's is %d", lim.Cur, lim.Max, scanNodeMemlock)
	}
	if !swapPart {
		return
	}
	swaps, err := os.ReadFile("/proc/swaps")
	if err != nil || !slices.ContainsFunc(strings.Split(string(swaps), "\n"), func(l string) bool {
		f := strings.Fields(l)
		return len(f) > 0 && f[0] == e.swap
	}) {
		scanVoid(t, "the swap file %s is not on (/proc/swaps: %q, %v)", e.swap, swaps, err)
	}
	if raw, err := os.ReadFile("/sys/module/zswap/parameters/enabled"); err == nil && strings.TrimSpace(string(raw)) != "N" {
		scanVoid(t, "zswap is on (%q): pages would stay in RAM, not reach the swap file", strings.TrimSpace(string(raw)))
	}
	if raw, err := os.ReadFile(filepath.Join(e.cgroup, "helper", "memory.swap.max")); err != nil || strings.TrimSpace(string(raw)) == "0" {
		scanVoid(t, "the helper's cgroup may not swap (memory.swap.max %q, %v)", raw, err)
	}
}

// scanTail is the end of the file at path, for a message.
func scanTail(path string) string {
	b, _ := os.ReadFile(path)
	return string(b[max(0, len(b)-8<<10):])
}

// nodeTrouble is the node's level=WARN and level=ERROR log lines (the last
// 40), for a void message: the node's log goes with the work dir.
func (e *scanEnv) nodeTrouble() string {
	raw, err := os.ReadFile(e.nodeLog)
	if err != nil {
		return err.Error()
	}
	var lines []string
	for line := range strings.Lines(string(raw)) {
		if strings.Contains(line, "level=WARN") || strings.Contains(line, "level=ERROR") {
			lines = append(lines, strings.TrimRight(line, "\n"))
		}
	}
	if len(lines) == 0 {
		return "(no WARN or ERROR line in the node's log)"
	}
	return strings.Join(lines[max(0, len(lines)-40):], "\n")
}

// suspend suspends id with mk; a suspend that keeps no memory leaves
// nothing to search: the run is void, with the node's say.
func (e *scanEnv) suspend(t *testing.T, client nodev1.NodeClient, id string, mk *nodev1.MemoryKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	start := time.Now()
	vm, err := client.SuspendVM(ctx, &nodev1.SuspendVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		scanVoid(t, "SuspendVM: %v; the node's warnings:\n%s", err, e.nodeTrouble())
	}
	if vm.GetMemory() == nil || vm.State != nodev1.VMState_VM_STATE_STOPPED {
		scanVoid(t, "SuspendVM: %s, no memory kept: refused %q; the node's warnings:\n%s", vm.State, vm.GetMemoryRefused(), e.nodeTrouble())
	}
	t.Logf("SuspendVM: %d MiB in %v", vm.Memory.SizeBytes>>20, time.Since(start).Round(time.Millisecond))
}

// resume starts id from mk's memory; a start that did not load the memory
// leaves the load part nothing to search: the run is void (what the save
// part found already stands), with the node's say.
func (e *scanEnv) resume(t *testing.T, client nodev1.NodeClient, id string, mk *nodev1.MemoryKey) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	vm, err := client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, Memory: mk})
	if err != nil {
		scanVoid(t, "StartVM: %v; the node's warnings:\n%s", err, e.nodeTrouble())
	}
	if vm.State != nodev1.VMState_VM_STATE_READY || vm.RestoredFrom != nodev1.RestoredFrom_RESTORED_FROM_MEMORY {
		scanVoid(t, "StartVM: %s from %s (refused %q, error %q), not from memory; the node's warnings:\n%s", vm.State, vm.RestoredFrom, vm.MemoryRefused, vm.Error, e.nodeTrouble())
	}
}

// scanHash is the start of sha256(b) in hex: what the log may show of a
// secret.
func scanHash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:6])
}

// scanRequireNoSwap fails when any swap is active: the swap part needs its
// own file to be the only one, and never turns off a swap it did not make.
func scanRequireNoSwap(t *testing.T) {
	t.Helper()
	raw, err := os.ReadFile("/proc/swaps")
	if err != nil {
		t.Fatal(err)
	}
	var active []string
	header := true
	for line := range strings.Lines(string(raw)) {
		if header {
			header = false
			continue
		}
		if f := strings.Fields(line); len(f) > 0 {
			active = append(active, f[0])
		}
	}
	if len(active) > 0 {
		t.Fatalf("another swap is active (%s): the swap part needs its own plain swap file to be the only swap; nothing was changed, turn it off on this throwaway VM first", strings.Join(active, ", "))
	}
}

// scanRun runs a command and fails the test on an error.
func scanRun(t *testing.T, name string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, name, args...).CombinedOutput(); err != nil {
		t.Fatalf("%s %q: %v: %s", name, args, err, out)
	}
}

// setupDisk makes the loop file, an ext4 on it mounted as the node's data
// directory's filesystem; it is removed at the end, unmounted first.
func (e *scanEnv) setupDisk(t *testing.T) {
	t.Helper()
	e.disk = filepath.Join(e.work, "disk.img")
	e.mnt = filepath.Join(e.work, "mnt")
	f, err := os.OpenFile(e.disk, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	err = f.Truncate(scanDiskSize)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(e.mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	scanRun(t, "mkfs.ext4", "-q", "-F", e.disk)
	scanRun(t, "mount", "-o", "loop", e.disk, e.mnt)
	t.Cleanup(func() {
		// The node and its QEMU are gone by now (later cleanups run first).
		var err error
		for range 20 {
			out, uerr := exec.Command("umount", e.mnt).CombinedOutput()
			if uerr == nil {
				err = nil
				break
			}
			err = fmt.Errorf("%w: %s", uerr, out)
			time.Sleep(500 * time.Millisecond)
		}
		if err != nil {
			t.Errorf("umount %s (left mounted, with its loop device): %v", e.mnt, err)
		}
	})
	e.dataDir = filepath.Join(e.mnt, "data")
	if err := os.Mkdir(e.dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(e.dataDir, e.uid, e.gid); err != nil {
		t.Fatal(err)
	}
}

// setupSwap makes a plain swap file and turns it on before any other swap;
// zswap is turned off (pages must reach the file, not a compressed pool in
// RAM) and swappiness raised to at least 60; all of it is undone at the end.
// The test process locks its own memory, so its copy of the key never
// reaches the swap.
func (e *scanEnv) setupSwap(t *testing.T) {
	t.Helper()
	if err := unix.Mlockall(unix.MCL_CURRENT | unix.MCL_FUTURE | unix.MCL_ONFAULT); err != nil {
		t.Fatalf("mlockall the test process: %v", err)
	}
	t.Cleanup(func() { _ = unix.Munlockall() })
	scanSetSysctl(t, "/sys/module/zswap/parameters/enabled", func(v string) (string, bool) { return "N", v == "Y" })
	scanSetSysctl(t, "/proc/sys/vm/swappiness", func(v string) (string, bool) {
		n, err := strconv.Atoi(v)
		return "60", err == nil && n < 60
	})

	e.swap = filepath.Join(e.work, "swap")
	f, err := os.OpenFile(e.swap, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	zeros := make([]byte, scanChunk)
	for written := 0; written < scanSwapSize && err == nil; written += len(zeros) {
		_, err = f.Write(zeros)
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatalf("write the swap file: %v", err)
	}
	scanRun(t, "mkswap", e.swap)
	scanRun(t, "swapon", "-p", scanSwapPriority, e.swap)
	t.Cleanup(func() {
		if out, err := exec.Command("swapoff", e.swap).CombinedOutput(); err != nil {
			t.Errorf("swapoff %s: %v: %s", e.swap, err, out)
		}
	})
}

// scanSetSysctl sets the file at path to what change says when it says so,
// and puts the old value back at the end. A missing file is left alone.
func scanSetSysctl(t *testing.T, path string, change func(old string) (string, bool)) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	old := strings.TrimSpace(string(raw))
	v, ok := change(old)
	if !ok {
		return
	}
	if err := os.WriteFile(path, []byte(v), 0o644); err != nil {
		t.Fatalf("set %s: %v", path, err)
	}
	t.Logf("%s: %s, was %s (restored at the end)", path, v, old)
	t.Cleanup(func() {
		if err := os.WriteFile(path, []byte(old), 0o644); err != nil {
			t.Errorf("restore %s to %s: %v", path, old, err)
		}
	})
}

// setupCgroup makes <root>/bbscan-<pid>/{node,helper} with the memory
// controller; the node starts in node/ and its helpers move themselves into
// helper/ (the wrapper script), so the node's user may write the
// cgroup.procs files of both and of their parent. The pressure loop reclaims
// helper/ while a helper lives in it.
func (e *scanEnv) setupCgroup(t *testing.T) {
	t.Helper()
	const root = "/sys/fs/cgroup"
	var sfs unix.Statfs_t
	if err := unix.Statfs(root, &sfs); err != nil || sfs.Type != unix.CGROUP2_SUPER_MAGIC {
		t.Fatalf("%s is not a cgroup v2 hierarchy (%v)", root, err)
	}
	ctl, err := os.ReadFile(filepath.Join(root, "cgroup.subtree_control"))
	if err != nil || !slices.Contains(strings.Fields(string(ctl)), "memory") {
		t.Fatalf("the memory controller is not enabled below %s (%q, %v)", root, ctl, err)
	}
	e.cgroup = filepath.Join(root, fmt.Sprintf("bbscan-%d", os.Getpid()))
	if err := os.Mkdir(e.cgroup, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { scanRemoveCgroup(t, e.cgroup) })
	if err := os.WriteFile(filepath.Join(e.cgroup, "cgroup.subtree_control"), []byte("+memory"), 0o644); err != nil {
		t.Fatalf("enable the memory controller in %s: %v", e.cgroup, err)
	}
	for _, sub := range []string{"node", "helper"} {
		dir := filepath.Join(e.cgroup, sub)
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { scanRemoveCgroup(t, dir) })
		if err := os.Chown(filepath.Join(dir, "cgroup.procs"), e.uid, e.gid); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chown(filepath.Join(e.cgroup, "cgroup.procs"), e.uid, e.gid); err != nil {
		t.Fatal(err)
	}
	helper := filepath.Join(e.cgroup, "helper")
	if _, err := os.Stat(filepath.Join(helper, "memory.reclaim")); err != nil {
		t.Fatalf("no memory.reclaim (kernel 5.19 or later): %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e.pressure = &scanPressure{dir: helper, amount: scanReclaimAmount}
	if e.mutation == scanMutNoMlock {
		e.pressure.amount, e.pressure.pause, e.pressure.burst = scanReclaimLightAmount, scanReclaimLightPause, scanReclaimLightBurst
	}
	t.Logf("pressure: memory.reclaim %s, then a pause of %v", e.pressure.amount, e.pressure.pause)
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.pressure.run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		// A memory.reclaim write can block while the cgroup holds a process
		// whose pages it can't push out; the cleanups that empty the cgroup
		// run after this one, so waiting without a bound hung the test to its
		// timeout (run 9b). Say what the cgroup held instead.
		select {
		case <-done:
		case <-time.After(scanPressureStop):
			t.Errorf("the memory pressure is still in a write to %s after %v; the cgroup holds: %s",
				filepath.Join(helper, "memory.reclaim"), scanPressureStop, scanCgroupProcs(helper))
		}
	})
}

// scanCgroupProcs names the processes in the cgroup dir: pid and command
// line (the helper's holds its selector and the parent's pid, nothing else).
func scanCgroupProcs(dir string) string {
	raw, err := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
	if err != nil {
		return err.Error()
	}
	var out []string
	for _, pid := range strings.Fields(string(raw)) {
		cmd, _ := os.ReadFile(filepath.Join("/proc", pid, "cmdline"))
		out = append(out, pid+" "+strings.Join(strings.Split(strings.TrimRight(string(cmd), "\x00"), "\x00"), " "))
	}
	if len(out) == 0 {
		return "no process"
	}
	return strings.Join(out, "; ")
}

// scanRemoveCgroup kills what is left in dir and removes it.
func scanRemoveCgroup(t *testing.T, dir string) {
	procs := func() string {
		b, _ := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
		return strings.TrimSpace(string(b))
	}
	if p := procs(); p != "" {
		t.Errorf("cgroup %s still holds %q at the end; killing it", dir, strings.Fields(p))
		_ = os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("1"), 0o644)
	}
	var err error
	for range 50 {
		if err = os.Remove(dir); err == nil || errors.Is(err, fs.ErrNotExist) {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Errorf("remove cgroup %s: %v", dir, err)
}

// scanPressure is the memory pressure on the helper's cgroup: while a
// process lives in it, memory.reclaim asks the kernel to push its pages out
// (to the swap file), as a host short of memory would; locked pages stay.
// It records what it saw, per phase (reset).
type scanPressure struct {
	dir    string
	amount string        // per memory.reclaim write
	pause  time.Duration // after each write; 0: back to back
	burst  int           // the first writes of a helper's life, scanReclaimLightBurstPause apart

	mu       sync.Mutex
	helpers  map[int]bool
	rounds   int   // memory.reclaim writes made while a helper lived
	timeouts int   // of them, killed at scanReclaimTimeout
	maxLck   int64 // kB, VmLck of a helper
	maxSwap  int64 // bytes, memory.swap.current of the cgroup
	errs     []string
}

func (p *scanPressure) reset() {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.helpers, p.rounds, p.timeouts, p.maxLck, p.maxSwap, p.errs = map[int]bool{}, 0, 0, 0, 0, nil
}

func (p *scanPressure) run(ctx context.Context) {
	p.reset()
	var wg sync.WaitGroup
	wg.Go(func() { p.watch(ctx) })
	wg.Go(func() { p.reclaim(ctx) })
	wg.Wait()
}

// procs are the pids in the helper's cgroup.
func (p *scanPressure) procs() ([]int, error) {
	raw, err := os.ReadFile(filepath.Join(p.dir, "cgroup.procs"))
	if err != nil {
		return nil, err
	}
	var pids []int
	for _, f := range strings.Fields(string(raw)) {
		if pid, err := strconv.Atoi(f); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids, nil
}

// watch records, every scanReclaimEvery, the helpers in the cgroup, their
// VmLck and the cgroup's swap. It never writes, so a slow reclaim can't
// keep it from seeing a helper.
func (p *scanPressure) watch(ctx context.Context) {
	tick := time.NewTicker(scanReclaimEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		pids, err := p.procs()
		if err != nil {
			p.note("read cgroup.procs: " + err.Error())
			continue
		}
		swap := int64(0)
		if b, err := os.ReadFile(filepath.Join(p.dir, "memory.swap.current")); err == nil {
			swap, _ = strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
		}
		for _, pid := range pids {
			lck, ok := scanVmLck(pid)
			p.mu.Lock()
			p.helpers[pid] = true
			if ok {
				p.maxLck = max(p.maxLck, lck)
			}
			p.mu.Unlock()
		}
		p.mu.Lock()
		p.maxSwap = max(p.maxSwap, swap)
		p.mu.Unlock()
	}
}

// reclaim asks the kernel to push the cgroup's pages out while a helper
// lives in it, one bounded write at a time (scanReclaimTimeout).
func (p *scanPressure) reclaim(ctx context.Context) {
	writes := 0 // while the present helper lives
	for ctx.Err() == nil {
		pids, err := p.procs()
		if err != nil || len(pids) == 0 {
			writes = 0
			select {
			case <-ctx.Done():
			case <-time.After(scanReclaimEvery):
			}
			continue
		}
		rctx, cancel := context.WithTimeout(ctx, scanReclaimTimeout)
		cmd := exec.CommandContext(rctx, "/bin/bash", "-c", `printf %s "$1" > "$2"`, "scan-reclaim",
			p.amount, filepath.Join(p.dir, "memory.reclaim"))
		cmd.WaitDelay = time.Second
		out, err := cmd.CombinedOutput()
		timedOut := rctx.Err() != nil
		cancel()
		switch {
		case ctx.Err() != nil:
			return
		case timedOut:
			// Killed at the bound: it pushed out what it could meanwhile.
			p.mu.Lock()
			p.rounds++
			p.timeouts++
			p.mu.Unlock()
		case err == nil, strings.Contains(string(out), "Resource temporarily unavailable"):
			// EAGAIN: less than asked was reclaimable, as with a locked
			// helper.
			p.mu.Lock()
			p.rounds++
			p.mu.Unlock()
		default:
			p.note(fmt.Sprintf("memory.reclaim: %v: %s", err, strings.TrimSpace(string(out))))
		}
		writes++
		if pause := p.pause; pause > 0 {
			if writes <= p.burst {
				pause = scanReclaimLightBurstPause
			}
			select {
			case <-ctx.Done():
			case <-time.After(pause):
			}
		}
	}
}

func (p *scanPressure) note(s string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.errs) < 10 {
		p.errs = append(p.errs, s)
	}
}

// scanPressureSeen is one phase of scanPressure.
type scanPressureSeen struct {
	helpers, rounds, timeouts int
	maxLckKB                  int64
	maxSwap                   int64
	errs                      []string
}

func (p *scanPressure) seen() scanPressureSeen {
	p.mu.Lock()
	defer p.mu.Unlock()
	return scanPressureSeen{helpers: len(p.helpers), rounds: p.rounds, timeouts: p.timeouts, maxLckKB: p.maxLck, maxSwap: p.maxSwap, errs: slices.Clone(p.errs)}
}

// scanVmLck is VmLck of pid in kB.
func scanVmLck(pid int) (int64, bool) {
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "VmLck:"); ok {
			n, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			return n, err == nil
		}
	}
	return 0, false
}

// scanNodeMemlock is the role unit's LimitMEMLOCK (160 MiB,
// jailKVMMemoryLimit), which the scan node gets exactly.
const scanNodeMemlock = 160 << 20

// scanUserGroups returns the supplementary groups of the user uid (kvm among
// them, for /dev/kvm).
func scanUserGroups(t *testing.T, uid int) []uint32 {
	t.Helper()
	u, err := user.LookupId(strconv.Itoa(uid))
	if err != nil {
		t.Fatalf("look up user %d: %v", uid, err)
	}
	gids, err := u.GroupIds()
	if err != nil {
		t.Fatalf("groups of user %d: %v", uid, err)
	}
	groups := make([]uint32, 0, len(gids))
	for _, id := range gids {
		g, err := strconv.ParseUint(id, 10, 32)
		if err != nil {
			t.Fatalf("group id %q: %v", id, err)
		}
		groups = append(groups, uint32(g))
	}
	return groups
}

// startNode starts the node as the unprivileged user (in the node cgroup
// with the swap part), with the role unit's memory lock: CAP_IPC_LOCK
// (ambient) and RLIMIT_MEMLOCK of 160 MiB, and dials it.
func (e *scanEnv) startNode(t *testing.T, imageDir string) nodev1.NodeClient {
	t.Helper()
	userDir := filepath.Join(e.work, "node")
	if err := os.Mkdir(userDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(userDir, e.uid, e.gid); err != nil {
		t.Fatal(err)
	}
	// A copy of this binary the node's user can run (go test may keep it
	// below a directory only root reads).
	exe := filepath.Join(e.work, "node.test")
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	scanCopyFile(t, self, exe, 0o755)
	cfg := scanNodeConfig{
		DataDir: e.dataDir, ImageDir: imageDir, Mutation: e.mutation,
		Socket: filepath.Join(userDir, "node.sock"), Ready: filepath.Join(userDir, "ready"),
	}
	if e.cgroup != "" {
		helper := filepath.Join(e.work, "bbraft-node")
		scanCopyFile(t, os.Getenv(scanNodeBinEnv), helper, 0o755)
		cfg.HelperExe = filepath.Join(e.work, "helper.sh")
		script := fmt.Sprintf("#!/bin/sh\n# The memory helper, moved into its own cgroup first.\necho $$ > %s || exit 97\nexec %s \"$@\"\n",
			filepath.Join(e.cgroup, "helper", "cgroup.procs"), helper)
		if err := os.WriteFile(cfg.HelperExe, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.nodeLog = filepath.Join(e.work, "node.log")
	logFile, err := os.OpenFile(e.nodeLog, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.Command(exe, "-test.run=^TestKVMMemoryScanNode$", "-test.v", "-test.timeout=0")
	cmd.Dir = userDir
	cmd.Env = kvmNetEnvWith(os.Environ(), scanNodeEnv, string(raw))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	// The node's user with its groups (as setpriv --init-groups did), and
	// the role unit's lock and nothing looser: CAP_IPC_LOCK as an ambient
	// capability (Go keeps it across the change of user: PR_SET_KEEPCAPS,
	// then inheritable and ambient raised before exec), which the helper
	// the node starts inherits through its exec, and RLIMIT_MEMLOCK at the
	// unit's LimitMEMLOCK below.
	groups := scanUserGroups(t, e.uid)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential:  &syscall.Credential{Uid: uint32(e.uid), Gid: uint32(e.gid), Groups: groups},
		AmbientCaps: []uintptr{unix.CAP_IPC_LOCK},
	}
	if e.cgroup != "" {
		dir, err := os.Open(filepath.Join(e.cgroup, "node"))
		if err != nil {
			t.Fatal(err)
		}
		defer dir.Close()
		cmd.SysProcAttr.UseCgroupFD, cmd.SysProcAttr.CgroupFD = true, int(dir.Fd())
	}
	// The child inherits the limit; this process's own goes back at once.
	var old unix.Rlimit
	lock := &unix.Rlimit{Cur: scanNodeMemlock, Max: scanNodeMemlock}
	if err := unix.Prlimit(0, unix.RLIMIT_MEMLOCK, lock, &old); err != nil {
		t.Fatalf("set RLIMIT_MEMLOCK: %v", err)
	}
	startErr := cmd.Start()
	if err := unix.Prlimit(0, unix.RLIMIT_MEMLOCK, &old, nil); err != nil {
		t.Errorf("restore RLIMIT_MEMLOCK: %v", err)
	}
	if startErr != nil {
		t.Fatalf("start the node: %v", startErr)
	}
	e.nodePID = cmd.Process.Pid
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait() // its log says how it ended
		close(exited)
	}()
	tail := func() string {
		b, _ := os.ReadFile(e.nodeLog)
		return string(b[max(0, len(b)-8<<10):])
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		select {
		case <-exited:
		case <-time.After(2 * time.Minute):
			_ = cmd.Process.Kill()
			<-exited
			t.Errorf("the node did not stop on stdin EOF:\n%s", tail())
		}
	})
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if _, err := os.Stat(cfg.Ready); err == nil {
			break
		}
		select {
		case <-exited:
			t.Fatalf("the node exited before it was ready:\n%s", tail())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("the node is not ready after 2m:\n%s", tail())
		}
		time.Sleep(100 * time.Millisecond)
	}
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", cfg.Socket)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(nodelink.MaxResponseBytes)),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return nodev1.NewNodeClient(conn)
}

// scanCopyFile copies src to dst with mode.
func scanCopyFile(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(out, in)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatalf("copy %s: %v", src, err)
	}
}

// scanPrivateNeedles are the node's private memory key, read (as root) from
// the key file the helper's keygen wrote; none when the in-process mutation
// keeps its own pair and wrote no file.
func scanPrivateNeedles(t *testing.T, e *scanEnv) []scanNeedle {
	t.Helper()
	private, err := os.ReadFile(filepath.Join(e.dataDir, memhelper.KeyFile))
	switch {
	case errors.Is(err, fs.ErrNotExist) && e.mutation == scanMutInProcess:
		return nil
	case err != nil:
		t.Fatalf("read the node's key file: %v", err)
	case len(private) != memkey.PrivateKeySize:
		t.Fatalf("the node's key file holds %d bytes, want %d", len(private), memkey.PrivateKeySize)
	}
	t.Logf("node private key: sha256 %s…", scanHash(private))
	return []scanNeedle{
		{"private", scanPrivate, private},
		{"private-hex", scanPrivate, []byte(hex.EncodeToString(private))},
		{"private-base64", scanPrivate, []byte(base64.StdEncoding.EncodeToString(private))},
	}
}

// scanPlant puts the markers in the guest's RAM only: a file in a tmpfs,
// the environment of a detached command and a variable of a detached shell.
// Each is derived in the guest from the seed; nothing prints one.
func scanPlant(t *testing.T, client nodev1.NodeClient, id, seed string) {
	t.Helper()
	derive := func(label string) string {
		return fmt.Sprintf(`"$(printf '%%s' '%s:%s' | sha256sum | cut -c1-64)"`, seed, label)
	}
	out := resumekvmExec(t, client, id, `set -e
test "$(stat -f -c %T /dev/shm)" = tmpfs
printf '%s' `+derive("tmpfs")+` > /dev/shm/bbscan-marker
echo planted`)
	if strings.TrimSpace(out) != "planted" {
		t.Fatalf("plant the tmpfs marker: %q", out)
	}
	resumekvmStartProcess(t, client, id, 1, "bbscan-env", `export BBSCAN_ENV=`+derive("env")+`; exec `+scanEnvSleep)
	resumekvmStartProcess(t, client, id, 2, "bbscan-shell", `: bbscan-shell-loop; v=`+derive("shell")+`; while [ -n "$v" ]; do sleep 1; done`)
}

// scanVerify requires every marker in the guest, by a check that prints
// only ok or bad.
func scanVerify(t *testing.T, client nodev1.NodeClient, id, seed, when string) {
	t.Helper()
	script := fmt.Sprintf(`m() { printf '%%s' "%s:$1" | sha256sum | cut -c1-64; }
[ "$(cat /dev/shm/bbscan-marker 2>/dev/null)" = "$(m tmpfs)" ] && echo tmpfs=ok || echo tmpfs=bad
for i in $(seq 50); do p=$(pgrep -x -f '%s' | head -n1); [ -n "$p" ] && break; sleep 0.1; done
if [ -n "$p" ] && tr '\0' '\n' < /proc/$p/environ | grep -qx "BBSCAN_ENV=$(m env)"; then echo env=ok; else echo env=bad; fi
pgrep -f 'bbscan-shell-[l]oop' >/dev/null && echo shell=ok || echo shell=bad`, seed, scanEnvSleep)
	out := resumekvmExec(t, client, id, script)
	for _, name := range []string{"tmpfs", "env", "shell"} {
		if v := resumekvmField(t, out, name); v != "ok" {
			t.Fatalf("marker %s %s: %s", name, when, v)
		}
	}
}

// searchAll searches every place and asserts what the run expects.
func (e *scanEnv) searchAll(t *testing.T, when string, needles, private []scanNeedle) {
	t.Helper()
	unix.Sync()
	unix.Sync()
	all := append(append([]scanNeedle(nil), needles...), private...)

	mem := scanProcessMemory(t, "node memory "+when, e.nodePID, all)
	t.Log(mem)
	if mem.read == 0 {
		t.Fatalf("%s: read nothing", mem.where)
	}

	disk := scanFile(t, "raw data disk "+when, e.disk, false, needles)
	t.Log(disk)
	if disk.read != scanDiskSize {
		t.Fatalf("%s: read %d bytes of %d", disk.where, disk.read, int64(scanDiskSize))
	}

	data := newScanResult("data dir files " + when)
	// The key file holds the private key by design: only key and markers.
	scanTree(data, e.dataDir, 0, time.Time{}, nil, needles)
	t.Log(data)
	if data.files == 0 {
		t.Fatalf("%s: no file read", data.where)
	}

	system := newScanResult("system disk files written since the start " + when)
	for _, mnt := range scanDiskMounts(t, e.mnt) {
		var st unix.Stat_t
		if err := unix.Stat(mnt, &st); err != nil {
			t.Fatalf("stat %s: %v", mnt, err)
		}
		scanTree(system, mnt, uint64(st.Dev), e.since, map[string]bool{e.disk: true, e.swap: true, e.mnt: true}, all)
	}
	t.Log(system)
	if system.files == 0 {
		t.Fatalf("%s: no file read (the node's log at least is new)", system.where)
	}

	log := scanFile(t, "node log "+when, e.nodeLog, false, all)
	t.Log(log)
	if log.read == 0 {
		t.Fatalf("%s: empty", log.where)
	}

	var swap *scanResult
	var seen scanPressureSeen
	if e.swap != "" {
		swap = scanFile(t, "swap file "+when, e.swap, true, all)
		t.Log(swap)
		if swap.read != scanSwapSize {
			t.Fatalf("%s: read %d bytes of %d", swap.where, swap.read, int64(scanSwapSize))
		}
		seen = e.pressure.seen()
		t.Logf("pressure %s: %d helpers, %d reclaim rounds (%d killed at %v), VmLck up to %d kB, cgroup swap up to %d KiB, errors %q",
			when, seen.helpers, seen.rounds, seen.timeouts, scanReclaimTimeout, seen.maxLckKB, seen.maxSwap>>10, seen.errs)
	}
	// Without pressure on a helper the swap search proves nothing: the run
	// is void, after what the other places found (a hit stands, FOUND).
	pressureVoid := func() {
		t.Helper()
		if swap == nil {
			return
		}
		if seen.helpers == 0 || seen.rounds == 0 {
			scanVoid(t, "pressure %s: no helper was under pressure (%d helpers, %d rounds): the swap search proves nothing", when, seen.helpers, seen.rounds)
		}
		if len(seen.errs) > 0 {
			scanVoid(t, "pressure %s: %q", when, seen.errs)
		}
	}

	switch e.mutation {
	case "":
		for _, r := range []*scanResult{mem, disk, data, system, log, swap} {
			if r != nil && len(r.counts) > 0 {
				t.Errorf("FOUND %s", r)
			}
		}
		pressureVoid()
		if seen.maxLckKB == 0 {
			t.Errorf("pressure %s: the helper locked no memory (VmLck 0): the control is not the real helper", when)
		}
	case scanMutInProcess:
		if mem.classes[scanKey] == 0 {
			t.Errorf("MUTATION in-process %s: no key copy in the node's memory although the node opened the key; the search can't see it", when)
		}
	case scanMutNoMlock:
		pressureVoid()
		if seen.maxLckKB != 0 {
			t.Errorf("MUTATION no-mlock %s: the helper locked %d kB: the mutation is not in effect", when, seen.maxLckKB)
		}
		if seen.maxSwap == 0 {
			t.Errorf("MUTATION no-mlock %s: the unlocked helper put nothing in swap", when)
		}
		// The key or the guest's plain pages (markers) the helper held: either
		// is what the lock keeps out of the swap.
		if swap.classes[scanKey] == 0 && swap.classes[scanMarker] == 0 {
			t.Errorf("MUTATION no-mlock %s: no key copy and no marker in the swap file although the unlocked helper was pushed to swap; the search can't see it", when)
		}
	case scanMutPlainFile:
		if disk.classes[scanMarker] == 0 {
			t.Errorf("MUTATION plain-file %s: no marker on the raw disk although the snapshot is plain; the search can't see it", when)
		}
	}
}

// scanDiskMounts are the mount points of disk-backed filesystems (a /dev
// source, ext4, xfs or btrfs), one per device, except the test's own disk.
func scanDiskMounts(t *testing.T, own string) []string {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/mounts")
	if err != nil {
		t.Fatal(err)
	}
	var mnts []string
	devs := map[uint64]bool{}
	for line := range strings.Lines(string(raw)) {
		f := strings.Fields(line)
		if len(f) < 3 || !strings.HasPrefix(f[0], "/dev/") {
			continue
		}
		switch f[2] {
		case "ext4", "ext3", "xfs", "btrfs":
		default:
			continue
		}
		mnt := strings.ReplaceAll(f[1], `\040`, " ")
		if mnt == own {
			continue
		}
		var st unix.Stat_t
		if err := unix.Stat(mnt, &st); err != nil || devs[uint64(st.Dev)] {
			continue
		}
		devs[uint64(st.Dev)] = true
		mnts = append(mnts, mnt)
	}
	if len(mnts) == 0 {
		t.Fatal("no disk-backed filesystem in /proc/self/mounts")
	}
	return mnts
}

// ---- the node side ----

// TestKVMMemoryScanNode is the node TestKVMMemoryScan starts, as the node's
// user; it runs only when re-executed by it. Its memory helper is the real
// one, run through the cgroup wrapper script when given, unless a mutation
// replaces it.
func TestKVMMemoryScanNode(t *testing.T) {
	raw := os.Getenv(scanNodeEnv)
	if raw == "" {
		t.Skip("re-executed node; only run by TestKVMMemoryScan")
	}
	var cfg scanNodeConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("decode the node config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	// As the user QEMU runs as: TestKVMMemoryScan, as root, can't.
	if err := qemu.CheckHost(ctx, log); err != nil {
		t.Fatalf("KVM host check: %v", err)
	}
	viaHelper := func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
		spec.Executable = cfg.HelperExe
		return memhelper.Run(ctx, spec)
	}
	run := viaHelper
	switch cfg.Mutation {
	case "", scanMutNoMlock:
	case scanMutInProcess:
		run = newMemTestHelper(t).run
	case scanMutPlainFile:
		run = func(ctx context.Context, spec memhelper.Spec) (memhelper.Result, error) {
			if spec.Mode != memhelper.ModeSave {
				if spec.Mode == memhelper.ModeLoad {
					closeScanFiles(spec.Source, spec.Sink)
					return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeCorrupt, Message: "plain-file mutation: no load"}
				}
				return viaHelper(ctx, spec)
			}
			defer closeScanFiles(spec.Source, spec.Sink)
			n, err := io.Copy(spec.Sink, spec.Source)
			if err == nil {
				err = spec.Sink.Sync()
			}
			if err != nil {
				return memhelper.Result{}, &memhelper.HelperError{Code: memhelper.CodeIO, Message: err.Error()}
			}
			return memhelper.Result{Size: uint64(n)}, nil
		}
	default:
		t.Fatalf("mutation %q", cfg.Mutation)
	}
	cpuModel, allowHostCPU := kvmCPUOverride()
	mgr, err := New(ctx, Config{
		NodeID:              "kvm-memory-scan",
		DataDir:             cfg.DataDir,
		ImageDir:            cfg.ImageDir,
		CPUModel:            cpuModel,
		AllowHostCPU:        allowHostCPU,
		Capacity:            &nodev1.Resources{Vcpus: 16, MemoryMib: 32 << 10, DiskGib: 200},
		BootTimeout:         2 * time.Minute,
		AllowUserNetworking: true,
		MemorySnapshotsMax:  64 << 30,
		Log:                 log,
		memoryRun:           run,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() {
		sctx, scancel := context.WithTimeout(context.Background(), time.Minute)
		defer scancel()
		if err := mgr.Shutdown(sctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	}()
	srv := grpc.NewServer(nodelink.ServerOptions()...)
	mgr.Register(srv)
	lis, err := net.Listen("unix", cfg.Socket)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()
	if err := os.WriteFile(cfg.Ready, []byte("ready"), 0o600); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
}

// closeScanFiles closes the helper ends a replaced memoryRun owns.
func closeScanFiles(files ...*os.File) {
	for _, f := range files {
		if f != nil {
			_ = f.Close() // a second close only returns os.ErrClosed
		}
	}
}
