package node

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3/s3test"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Phase 2b exit tests on real KVM: a large lazy restore and the self-fence of
// the real node binary.

const (
	exitLargeDiskGiB = 20
	exitLargeFiles   = 8
	exitLargeFileMiB = 2048
	exitLargeDataGiB = exitLargeFiles * exitLargeFileMiB / 1024
	// exitReadyBound bounds lazy READY minus a plain boot of the same size
	// on the same node: the restore path's own cost, not the host's boot.
	exitReadyBound   = 5 * time.Second
	exitHydrateBound = 30 * time.Minute
)

// TestKVMLazyRestoreLarge: node A snapshots a 20 GiB VM holding 16 GiB of
// random files; node B (own data directory, empty 8 GiB chunk cache, same
// store) restores it lazily. CreateVM must return READY within 5 s of a plain
// VM's boot on the same node (the baseline it times first), the guest
// must read correct data while the disk hydrates, and every file must still be
// right once it has.
//
// Needs BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR and BBRAFT_TEST_S3_GARAGE=1
// (the garage binary on PATH: a memstore would hold the 16 GiB in RAM), and a
// TMPDIR on a disk with 60 GiB free:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  BBRAFT_TEST_S3_GARAGE=1 TMPDIR=/path/with/60GiB-free \
//	  go test ./internal/node -run TestKVMLazyRestoreLarge -v -timeout 90m
func TestKVMLazyRestoreLarge(t *testing.T) {
	imageDir := requireKVM(t)
	// With BBRAFT_TEST_REQUIRE_ALL=1, StartGarage fails instead.
	if os.Getenv("BBRAFT_TEST_S3_GARAGE") != "1" && os.Getenv("BBRAFT_TEST_REQUIRE_ALL") != "1" {
		t.Skipf("set BBRAFT_TEST_S3_GARAGE=1: this test stores %d GiB and a memstore would keep it in RAM", exitLargeDataGiB)
	}
	store, err := s3.New(t.Context(), s3test.StartGarage(t))
	if err != nil {
		t.Fatalf("s3.New against Garage: %v", err)
	}
	resources := &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: exitLargeDiskGiB}

	// Node A: no chunk cache, to leave the disk space to node B.
	a := newKVMManagerWith(t, imageDir, func(c *Config) {
		c.NodeID = "kvm-exit-a"
		c.MinCID, c.MaxCID = 40000, 40999
		c.Store = store
	})
	aClient := startNodeClient(t, &harness{mg: a})
	srcID := ids.Sandbox()
	if _, err := a.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: srcID, Resources: resources}); err != nil {
		t.Fatalf("node a: CreateVM: %v", err)
	}
	t.Cleanup(func() { exitDeleteVM(a, srcID) })

	out := lazyKVMExec(t, aClient, srcID, "df -B1 --output=avail /home/user | tail -n 1")
	avail, err := strconv.ParseUint(strings.TrimSpace(out), 10, 64)
	if err != nil {
		t.Fatalf("guest df output %q: %v", out, err)
	}
	if need := uint64(exitLargeDataGiB)<<30 + 128<<20; avail < need {
		t.Fatalf("guest has %d bytes free on its %d GiB disk, the test writes %d GiB (needs %d bytes)", avail, exitLargeDiskGiB, exitLargeDataGiB, need)
	}

	var sums [exitLargeFiles]string
	start := time.Now()
	for i := range sums {
		out := lazyKVMExec(t, aClient, srcID, fmt.Sprintf(
			"dd if=/dev/urandom of=%[1]s bs=1M count=%[2]d iflag=fullblock conv=fsync status=none && sync && sha256sum %[1]s",
			exitLargePath(i), exitLargeFileMiB))
		sums[i] = strings.Fields(out)[0]
	}
	t.Logf("node a: wrote %d files of %d MiB in %s", exitLargeFiles, exitLargeFileMiB, time.Since(start).Round(time.Second))

	snapCtx, snapCancel := context.WithTimeout(t.Context(), exitHydrateBound)
	defer snapCancel()
	start = time.Now()
	gen, err := a.SnapshotVM(snapCtx, &nodev1.SnapshotVMRequest{SandboxId: srcID, ChainId: uuid.NewV7().String()})
	if err != nil {
		t.Fatalf("node a: SnapshotVM: %v", err)
	}
	t.Logf("node a: snapshot in %s: %d chunks, %d uploaded", time.Since(start).Round(time.Second), gen.GetChunks(), gen.GetChunksUploaded())
	// Frees node A's overlay before node B needs the space.
	if _, err := a.DeleteVM(snapCtx, &nodev1.DeleteVMRequest{SandboxId: srcID}); err != nil {
		t.Fatalf("node a: DeleteVM: %v", err)
	}

	bFetches := &exitFetchStore{Store: store}
	b := newKVMManagerWith(t, imageDir, func(c *Config) {
		c.NodeID = "kvm-exit-b"
		// The command's default: the stream waits while the boot reads are
		// recorded (zero streams at once, competing with the boot).
		c.ReadOrderWindow = DefaultReadOrderWindow
		c.MinCID, c.MaxCID = 41000, 41999
		c.Store = bFetches
		c.ChunkCacheBytes = 8 << 30
	})
	// The baseline: a plain VM of the same size on B, timed the same way, so
	// the lazy READY time can be read against this host's boot time. It also
	// shows B what its QEMU can do (a fresh unjailed node restores eagerly
	// until then) and leaves the chunk cache empty.
	plainID := ids.Sandbox()
	t.Cleanup(func() { exitDeleteVM(b, plainID) })
	plainCtx, plainCancel := context.WithTimeout(t.Context(), 5*time.Minute)
	start = time.Now()
	_, err = b.CreateVM(plainCtx, &nodev1.CreateVMRequest{SandboxId: plainID, Resources: resources})
	plain := time.Since(start)
	plainCancel()
	if err != nil {
		t.Fatalf("node b: plain CreateVM after %s: %v", plain, err)
	}
	t.Logf("plain READY in %s (baseline)", plain)
	if _, err := b.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: plainID}); err != nil {
		t.Fatalf("node b: DeleteVM of the plain VM: %v", err)
	}
	lazyKVMWarmGate(t, b)
	info, err := b.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatalf("node b: Info: %v", err)
	}
	if !info.GetLazyRestore() {
		t.Fatal("node b: Info.lazy_restore is false")
	}
	bClient := startNodeClient(t, &harness{mg: b})
	id := ids.Sandbox()
	t.Cleanup(func() { exitDeleteVM(b, id) })
	createCtx, createCancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer createCancel()
	start = time.Now()
	vm, err := b.CreateVM(createCtx, &nodev1.CreateVMRequest{SandboxId: id, FromManifest: gen.GetManifestKey(), Resources: resources})
	ready := time.Since(start)
	if err != nil {
		t.Fatalf("node b: lazy CreateVM after %s: %v", ready, err)
	}
	t.Logf("lazy READY in %s (plain %s, lazy - plain %s): chunks_done at READY %d/%d", ready, plain, ready-plain, vm.GetHydration().GetChunksDone(), vm.GetHydration().GetChunksTotal())
	bFetches.report(t, "node b, first restore", start, start.Add(ready))
	if ready-plain > exitReadyBound {
		// Not fatal: the data checks and the hydration time are still wanted.
		t.Errorf("lazy CreateVM took %s to READY, %s more than a plain boot; want at most %s more", ready, ready-plain, exitReadyBound)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY {
		t.Fatalf("node b: CreateVM returned %s %q", vm.GetState(), vm.GetError())
	}
	if h := vm.GetHydration(); h.GetHydrated() {
		t.Fatalf("node b: hydrated already at READY (%+v): the restore was not lazy", h)
	}

	get := func() *nodev1.VM {
		t.Helper()
		vm, err := b.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("node b: GetVM: %v", err)
		}
		return vm
	}
	progressCtx, stopProgress := context.WithCancel(t.Context())
	var progress sync.WaitGroup
	defer progress.Wait()
	defer stopProgress()
	progress.Go(func() {
		for {
			select {
			case <-progressCtx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			vm, err := b.GetVM(progressCtx, &nodev1.GetVMRequest{SandboxId: id})
			if err != nil {
				t.Logf("hydration progress: GetVM: %v", err)
				continue
			}
			h := vm.GetHydration()
			if h.GetHydrated() {
				return
			}
			t.Logf("hydration after %s: chunks_done %d/%d, VM %s", time.Since(start).Round(time.Second), h.GetChunksDone(), h.GetChunksTotal(), vm.GetState())
		}
	})

	// The test's own reads below must not land in the recorded read order
	// that node C prefetches: wait for the recording to end first.
	for vm := get(); !vm.GetHydration().GetReadOrderFinal(); vm = get() {
		if time.Since(start) > 5*time.Minute {
			t.Fatalf("node b: read order not final after 5m: %+v", vm.GetHydration())
		}
		time.Sleep(time.Second)
	}
	t.Logf("read order final after %s", time.Since(start).Round(time.Second))

	// First and last file written: reads far apart on the disk.
	for _, i := range []int{0, exitLargeFiles - 1} {
		got := exitLargeSum(t, bClient, id, i)
		h := get().GetHydration()
		t.Logf("read %s after %s: chunks_done %d/%d, hydrated %t", exitLargePath(i), time.Since(start).Round(time.Second), h.GetChunksDone(), h.GetChunksTotal(), h.GetHydrated())
		if got != sums[i] {
			t.Fatalf("%s during hydration: sha %s, node a wrote %s", exitLargePath(i), got, sums[i])
		}
	}

	vm = get()
	for !vm.GetHydration().GetHydrated() {
		if vm.GetState() != nodev1.VMState_VM_STATE_READY {
			t.Fatalf("node b: VM %s %q during hydration", vm.GetState(), vm.GetError())
		}
		if time.Since(start) > exitHydrateBound {
			t.Fatalf("not hydrated after %s: %+v", exitHydrateBound, vm.GetHydration())
		}
		time.Sleep(time.Second)
		vm = get()
	}
	stopProgress()
	h := vm.GetHydration()
	// Both times count from the start of CreateVM.
	hydrated := time.UnixMilli(h.GetHydratedAtUnixMs()).Sub(start).Round(time.Second)
	t.Logf("hydration took %s: chunks_done %d/%d", hydrated, h.GetChunksDone(), h.GetChunksTotal())

	for i, want := range sums {
		if got := exitLargeSum(t, bClient, id, i); got != want {
			t.Fatalf("%s after hydration: sha %s, node a wrote %s", exitLargePath(i), got, want)
		}
	}
	t.Logf("node b: chunks/s over the whole hydration: %.1f", float64(h.GetChunksTotal())/time.UnixMilli(h.GetHydratedAtUnixMs()).Sub(start).Seconds())
	order := h.GetReadOrder()
	t.Logf("exit: disk %d GiB, data %d GiB, READY %s (plain boot %s, lazy - plain %s), hydrated in %s, read order %d chunks",
		exitLargeDiskGiB, exitLargeDataGiB, ready, plain, ready-plain, hydrated, len(order))

	// Node C restores the same manifest lazily with B's recorded read order
	// as prefetch_chunks: what a second restore of a sandbox costs. B's VM
	// goes first, to leave C the disk space.
	if _, err := b.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("node b: DeleteVM: %v", err)
	}
	cFetches := &exitFetchStore{Store: store}
	c := newKVMManagerWith(t, imageDir, func(c *Config) {
		c.NodeID = "kvm-exit-c"
		// The command's default: the stream waits while the boot reads are
		// recorded (zero streams at once, competing with the boot).
		c.ReadOrderWindow = DefaultReadOrderWindow
		c.MinCID, c.MaxCID = 42000, 42999
		c.Store = cFetches
		c.ChunkCacheBytes = 8 << 30
	})
	lazyKVMWarmGate(t, c)
	cID := ids.Sandbox()
	t.Cleanup(func() { exitDeleteVM(c, cID) })
	cCtx, cCancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cCancel()
	start = time.Now()
	cvm, err := c.CreateVM(cCtx, &nodev1.CreateVMRequest{SandboxId: cID, FromManifest: gen.GetManifestKey(), Resources: resources, PrefetchChunks: order})
	cReady := time.Since(start)
	if err != nil {
		t.Fatalf("node c: lazy CreateVM with prefetch after %s: %v", cReady, err)
	}
	if cvm.GetHydration().GetHydrated() {
		t.Fatalf("node c: hydrated already at READY (%+v): the restore was not lazy", cvm.GetHydration())
	}
	t.Logf("exit prefetch: second lazy restore with %d prefetch chunks READY in %s (plain %s, lazy - plain %s): chunks_done at READY %d/%d",
		len(order), cReady, plain, cReady-plain, cvm.GetHydration().GetChunksDone(), cvm.GetHydration().GetChunksTotal())
	cFetches.report(t, "node c, prefetch restore", start, start.Add(cReady))
}

// exitFetchStore records every chunk Get of one node: when it was asked for
// and when its body was closed (fully read).
type exitFetchStore struct {
	objstore.Store
	mu      sync.Mutex
	fetches []exitFetch
}

type exitFetch struct{ start, end time.Time }

func (s *exitFetchStore) Get(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if !strings.HasPrefix(key, "chunks/") {
		return s.Store.Get(ctx, key, offset, length)
	}
	start := time.Now()
	rc, err := s.Store.Get(ctx, key, offset, length)
	if err != nil {
		return nil, err
	}
	return &exitFetchBody{ReadCloser: rc, s: s, start: start}, nil
}

type exitFetchBody struct {
	io.ReadCloser
	s     *exitFetchStore
	start time.Time
	once  sync.Once
}

func (b *exitFetchBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() {
		b.s.mu.Lock()
		b.s.fetches = append(b.s.fetches, exitFetch{start: b.start, end: time.Now()})
		b.s.mu.Unlock()
	})
	return err
}

// report logs where a lazy CreateVM (begun at start, READY at ready) spent
// its time on chunk fetches: when the first one began, how many finished
// before READY, their latency and the fetch rate, and how many ran at once.
func (s *exitFetchStore) report(t *testing.T, label string, start, ready time.Time) {
	t.Helper()
	s.mu.Lock()
	var before []exitFetch
	for _, f := range s.fetches {
		if !f.start.Before(start) && !f.end.After(ready) {
			before = append(before, f)
		}
	}
	s.mu.Unlock()
	if len(before) == 0 {
		t.Logf("%s: no chunk fetch finished before READY", label)
		return
	}
	slices.SortFunc(before, func(a, b exitFetch) int { return a.start.Compare(b.start) })
	lat := make([]time.Duration, len(before))
	for i, f := range before {
		lat[i] = f.end.Sub(f.start)
	}
	slices.Sort(lat)
	pct := func(p int) time.Duration { return lat[(len(lat)-1)*p/100].Round(time.Millisecond) }
	// Most fetches in flight at once: +1 at each start, -1 at each end.
	type ev struct {
		at    time.Time
		delta int
	}
	evs := make([]ev, 0, 2*len(before))
	for _, f := range before {
		evs = append(evs, ev{f.start, 1}, ev{f.end, -1})
	}
	slices.SortFunc(evs, func(a, b ev) int {
		if c := a.at.Compare(b.at); c != 0 {
			return c
		}
		return a.delta - b.delta
	})
	inFlight, most := 0, 0
	for _, e := range evs {
		inFlight += e.delta
		most = max(most, inFlight)
	}
	first := before[0].start.Sub(start)
	busy := ready.Sub(before[0].start)
	t.Logf("%s: first chunk fetch at +%s, %d fetches finished before READY (+%s) over %s (%.1f chunks/s), latency p50 %s p90 %s max %s, at most %d in flight",
		label, first.Round(time.Millisecond), len(before), ready.Sub(start).Round(time.Millisecond), busy.Round(time.Millisecond),
		float64(len(before))/busy.Seconds(), pct(50), pct(90), lat[len(lat)-1].Round(time.Millisecond), most)
}

func exitLargePath(i int) string { return fmt.Sprintf("/home/user/large-%d.bin", i) }

// exitLargeSum is the sha256 of large file i, read with O_DIRECT so that it
// comes from the disk and not from the guest's page cache.
func exitLargeSum(t *testing.T, c nodev1.NodeClient, id string, i int) string {
	t.Helper()
	return strings.Fields(lazyKVMExec(t, c, id, "dd if="+exitLargePath(i)+" bs=4M iflag=direct status=none | sha256sum"))[0]
}

func exitDeleteVM(m *Manager, id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// Best effort cleanup; deleting an already deleted VM succeeds.
	_, _ = m.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
}

// TestKVMSelfFenceLinkLoss runs the real bbraft-node binary (built by the
// test, so its own watchdog is what fires) with -node.self-fence-seconds 30
// and user-mode networking, linked to a Hub through a TCP proxy. Cutting the
// proxy leaves nothing reaching the node: within 30 s + 2 s of the last byte
// it got from the server, the VM must be STOPPED and marked fenced, its QEMU
// gone and the operator's log line written. With the link back, StartVM brings
// the VM up again and clears the mark.
//
// While the link is down the test cannot ask the node, so it reads the
// durable record (vms/<id>/vm.json).
//
// Needs BBRAFT_TEST_KVM=1, BBRAFT_TEST_IMAGE_DIR and the go command:
//
//	BBRAFT_TEST_KVM=1 BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  go test ./internal/node -run TestKVMSelfFenceLinkLoss -v -timeout 15m
func TestKVMSelfFenceLinkLoss(t *testing.T) {
	imageDir := requireKVM(t)
	const bound = MinSelfFenceSeconds * time.Second
	const slack = 2 * time.Second

	bin := filepath.Join(t.TempDir(), "bbraft-node")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "github.com/nathabonfim59/bamboo-raft/cmd/bbraft-node").CombinedOutput(); err != nil {
		t.Fatalf("go build bbraft-node: %v\n%s", err, out)
	}
	hub, hubAddr := exitStartHub(t)
	proxy := exitStartProxy(t, hubAddr)
	dataDir := t.TempDir()
	nodeLog := exitStartNode(t, bin, proxy.addr, dataDir, imageDir)
	link := exitWaitLink(t, hub, nil)

	id := ids.Sandbox()
	var qemuPID int
	// Registered after the node's cleanup, so it runs while the node is alive.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		err := proxy.listen()
		if err == nil {
			var l *nodelink.Link
			if l, err = hub.Wait(ctx, "kvm-test"); err == nil {
				_, err = l.Client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id})
			}
		}
		if err != nil {
			t.Errorf("cleanup: delete VM %s (QEMU pid %d may be left running): %v", id, qemuPID, err)
		}
	})
	if _, err := link.Client.CreateVM(t.Context(), &nodev1.CreateVMRequest{
		SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
	}); err != nil {
		t.Fatalf("CreateVM over link: %v", err)
	}
	lazyKVMExec(t, link.Client, id, "echo fenced > /home/user/marker && sync")
	meta, err := exitReadMeta(dataDir, id)
	if err != nil {
		t.Fatal(err)
	}
	if meta.QEMU == nil || meta.QEMU.PID <= 0 {
		t.Fatalf("READY VM has no QEMU pid recorded: %+v", meta.QEMU)
	}
	qemuPID = meta.QEMU.PID
	if err := syscall.Kill(qemuPID, 0); err != nil {
		t.Fatalf("QEMU pid %d of the READY VM: %v", qemuPID, err)
	}

	lastContact := proxy.cut()
	deadline := lastContact.Add(bound + slack)
	t.Log("link cut")
	for {
		meta, err = exitReadMeta(dataDir, id)
		if err == nil && meta.Stopped() && meta.FencedAtUnixMs != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s after the last contact the VM is not fenced: stopped %t, fencedAtUnixMs %d, read error %v\nnode log:\n%s",
				time.Since(lastContact), meta.Stopped(), meta.FencedAtUnixMs, err, nodeLog)
		}
		time.Sleep(100 * time.Millisecond)
	}
	fencedAt := meta.FencedAtUnixMs
	silent := time.UnixMilli(fencedAt).Sub(lastContact)
	t.Logf("fenced %s after the last contact, STOPPED seen after %s", silent, time.Since(lastContact))
	if fencedAt < lastContact.Add(bound).UnixMilli() || fencedAt > deadline.UnixMilli() {
		t.Errorf("fenced %s after the last contact, want %s..%s", silent, bound, bound+slack)
	}
	if err := syscall.Kill(qemuPID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Errorf("QEMU pid %d after the fence: kill(0) = %v, want no such process", qemuPID, err)
	}

	// The line is written just after the record is durable.
	const msg = `msg="self-fence stopped VM"`
	for !strings.Contains(nodeLog.String(), msg) {
		if time.Now().After(deadline.Add(slack)) {
			t.Fatalf("node never logged %s:\n%s", msg, nodeLog)
		}
		time.Sleep(100 * time.Millisecond)
	}
	var lines []string
	for line := range strings.Lines(nodeLog.String()) {
		if strings.Contains(line, msg) {
			lines = append(lines, strings.TrimSpace(line))
		}
	}
	if len(lines) != 1 {
		t.Fatalf("%d lines with %s, want 1:\n%s", len(lines), msg, strings.Join(lines, "\n"))
	}
	t.Log(lines[0])
	fields := map[string]string{}
	for field := range strings.FieldsSeq(lines[0]) {
		k, v, _ := strings.Cut(field, "=")
		fields[k] = v
	}
	if fields["level"] != "WARN" || fields["sandbox_id"] != id || fields["fenced_at_unix_ms"] != strconv.FormatInt(fencedAt, 10) {
		t.Errorf("fence line %q, want level=WARN sandbox_id=%s fenced_at_unix_ms=%d", lines[0], id, fencedAt)
	}
	if s, err := strconv.Atoi(fields["silent_seconds"]); err != nil || s < MinSelfFenceSeconds || s > MinSelfFenceSeconds+int(slack/time.Second) {
		t.Errorf("fence line silent_seconds %q, want %d..%d", fields["silent_seconds"], MinSelfFenceSeconds, MinSelfFenceSeconds+int(slack/time.Second))
	}

	if err := proxy.listen(); err != nil {
		t.Fatalf("restore the link: %v", err)
	}
	link = exitWaitLink(t, hub, link)
	vm, err := link.Client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM after reconnecting: %v", err)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_STOPPED || vm.GetFencedAtUnixMs() != fencedAt {
		t.Fatalf("after reconnecting: %s fenced_at %d, want STOPPED fenced_at %d", vm.GetState(), vm.GetFencedAtUnixMs(), fencedAt)
	}
	vm, err = link.Client.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StartVM after the fence: %v", err)
	}
	if vm.GetState() != nodev1.VMState_VM_STATE_READY || vm.GetFencedAtUnixMs() != 0 {
		t.Fatalf("StartVM after the fence: %s fenced_at %d, want READY and 0", vm.GetState(), vm.GetFencedAtUnixMs())
	}
	if meta, err = exitReadMeta(dataDir, id); err != nil || meta.FencedAtUnixMs != 0 || meta.QEMU == nil {
		t.Fatalf("record after StartVM: fencedAtUnixMs %d, qemu %+v, %v", meta.FencedAtUnixMs, meta.QEMU, err)
	}
	qemuPID = meta.QEMU.PID
	res, err := nodetest.Exec(t.Context(), link.Client, &nodev1.ExecRequest{SandboxId: id, Command: "cat /home/user/marker"})
	if err != nil || res.Stdout != "fenced\n" {
		t.Fatalf("marker after the fence and restart: %+v, %v", res, err)
	}
}

func exitReadMeta(dataDir, id string) (storage.VMMeta, error) {
	var meta storage.VMMeta
	raw, err := os.ReadFile(filepath.Join(dataDir, "vms", id, "vm.json"))
	if err != nil {
		return meta, err
	}
	if err := json.Unmarshal(raw, &meta); err != nil {
		return meta, fmt.Errorf("decode vm.json of %s: %w", id, err)
	}
	return meta, nil
}

// exitStartHub runs a Hub on a loopback port and returns its address.
func exitStartHub(t *testing.T) (*nodelink.Hub, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hub := nodelink.NewHub(func(context.Context, nodelink.Hello) error { return nil }, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = hub.Serve(ctx, ln) })
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return hub, ln.Addr().String()
}

// exitWaitLink waits for the node's link, one other than old.
func exitWaitLink(t *testing.T, hub *nodelink.Hub, old *nodelink.Link) *nodelink.Link {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	for {
		changed := hub.Changes()
		if link, ok := hub.Get("kvm-test"); ok && link != old {
			return link
		}
		select {
		case <-changed:
		case <-ctx.Done():
			t.Fatalf("node did not connect: %v", ctx.Err())
		}
	}
}

// exitProxy forwards the node's link to the Hub and records when it last
// passed a byte from the server on to the node. cut makes the server
// unreachable: connections are closed and new ones refused until listen.
type exitProxy struct {
	addr     string // fixed by the first listen
	upstream string

	mu    sync.Mutex
	ln    net.Listener // nil while cut
	conns []net.Conn
	wg    sync.WaitGroup

	lastToNode atomic.Int64 // Unix nanoseconds
}

func exitStartProxy(t *testing.T, upstream string) *exitProxy {
	t.Helper()
	p := &exitProxy{addr: "127.0.0.1:0", upstream: upstream}
	if err := p.listen(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.cut() })
	return p
}

// listen starts forwarding; it does nothing if the proxy already does.
func (p *exitProxy) listen() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ln != nil {
		return nil
	}
	ln, err := net.Listen("tcp", p.addr)
	if err != nil {
		return fmt.Errorf("proxy listen on %s: %w", p.addr, err)
	}
	p.ln, p.addr = ln, ln.Addr().String()
	p.wg.Go(func() { p.accept(ln) })
	return nil
}

func (p *exitProxy) accept(ln net.Listener) {
	for {
		node, err := ln.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.upstream)
		if err != nil {
			node.Close()
			continue
		}
		p.mu.Lock()
		if p.ln != ln { // cut meanwhile
			node.Close()
			server.Close()
		} else {
			p.conns = append(p.conns, node, server)
			p.wg.Go(func() { exitPipe(server, node, node, server) })
			p.wg.Go(func() { exitPipe(exitStampWriter{node, &p.lastToNode}, server, node, server) })
		}
		p.mu.Unlock()
	}
}

// cut stops forwarding and returns when the node last got a byte.
func (p *exitProxy) cut() time.Time {
	p.mu.Lock()
	if p.ln != nil {
		p.ln.Close()
		p.ln = nil
	}
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
	p.mu.Unlock()
	p.wg.Wait()
	return time.Unix(0, p.lastToNode.Load())
}

// exitPipe copies src to dst until either side ends, then closes both ends of
// the forwarded connection.
func exitPipe(dst io.Writer, src io.Reader, node, server net.Conn) {
	// The error is the connection ending, which is how every pipe ends.
	_, _ = io.Copy(dst, src)
	node.Close()
	server.Close()
}

// exitStampWriter records the time of each write before making it, so the
// recorded time is never later than the reader's receipt.
type exitStampWriter struct {
	w    io.Writer
	last *atomic.Int64
}

func (s exitStampWriter) Write(b []byte) (int, error) {
	s.last.Store(time.Now().UnixNano())
	return s.w.Write(b)
}

// exitLog collects the node's stderr while the test reads it.
type exitLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *exitLog) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(b)
}

func (l *exitLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// exitStartNode starts the bbraft-node binary with a 30 s self-fence and
// stops it when the test ends. The caller's BBRAFT_* variables are not passed
// on.
func exitStartNode(t *testing.T, bin, serverAddr, dataDir, imageDir string) *exitLog {
	t.Helper()
	args := []string{
		"-server.addr=" + serverAddr,
		"-node.id=kvm-test",
		"-node.data-dir=" + dataDir,
		"-node.image-dir=" + imageDir,
		"-node.network-mode=user",
		"-node.vsock-cid-range=42000-42999",
		"-node.self-fence-seconds=" + strconv.Itoa(MinSelfFenceSeconds),
	}
	if model, allowHost := kvmCPUOverride(); model != "" {
		args = append(args, "-node.cpu-model="+model, "-node.cpu-allow-host="+strconv.FormatBool(allowHost))
	}
	cmd := exec.Command(bin, args...)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "BBRAFT_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "BBRAFT_NODE_TOKEN=test-token")
	log := &exitLog{}
	cmd.Stdout, cmd.Stderr = log, log
	// A node that outlived a crashed test would keep dialing forever.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	// QEMU outlives the node by design and may hold the output pipe.
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatalf("start bbraft-node: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM) // fails only if it already exited
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("bbraft-node exit: %v", err)
			}
		case <-time.After(30 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("bbraft-node did not exit 30s after SIGTERM")
		}
		if t.Failed() {
			t.Logf("node log:\n%s", log)
		}
	})
	return log
}
