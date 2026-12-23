package nodefake

// Phase 4: command output journals (phase4_output.go), environments
// (phase4_env.go), processes, erase and the chunk cache, plus the two crash
// hooks.
//
// Journals live in memory but follow the contract's durability rules: each
// stream remembers how much of it was "synced", only synced bytes go to the
// collector, and CrashNode drops the rest. The fake is strict where the
// contract leaves a choice, so that a server that relies on more fails
// against it: it releases acknowledged bytes at once, it never sends a
// chunk larger than 256 KiB, and it forgets a command when its end is
// acknowledged.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// Limits of the Phase 4 contract (node.proto).
const (
	// MaxListedProcesses bounds ListProcesses.
	MaxListedProcesses = 500
	// MaxSampledProcesses bounds SandboxSample.processes.
	MaxSampledProcesses = 12
	// MaxDropHashes bounds DropChunksRequest.hashes.
	MaxDropHashes = 65536
)

// phase4 is the fake's Phase 4 state, embedded in Node. Everything but the
// settings is guarded by Node.mu.
type phase4 struct {
	// DisablePhase4 makes the fake a node of the previous phase: Info reports
	// no Phase 4 capability, the RPCs are UNIMPLEMENTED and the new request
	// fields are ignored. Set before use.
	DisablePhase4 bool
	// OutputFlushAge is the longest a byte waits before CollectOutput sends
	// it. The contract allows up to 30 s; the fake defaults to 100 ms. Set
	// before use.
	OutputFlushAge time.Duration
	// JournalMax is the disk budget of all journals together, in bytes; 0 for
	// none. Set before use.
	JournalMax int64

	journals    map[journalKey]*journal
	unread      map[journalKey]bool // UnreadJournal
	unreadBoxes map[string]bool     // UnreadSandbox
	journalHeld int64               // bytes held by all journals
	journalSeq  uint64              // creation counter, for a stable order
	collector   *collector
	execs       map[*execRun]struct{}
	closing     map[string]int // sandboxes with a DeleteVM in progress

	life    context.Context // ends with the node process (RestartNode, CrashNode)
	endLife context.CancelCauseFunc

	environs   map[string]*environ
	held       map[string]bool     // SSH ingress held
	readOnly   map[string][]string // directories under home/user (SetReadOnlyDir)
	cached     map[snapformat.Hash]struct{}
	cacheEpoch uint64
	orphans    int // counter for orphan directory names
}

func newPhase4() phase4 {
	p := phase4{
		OutputFlushAge: 100 * time.Millisecond,
		journals:       map[journalKey]*journal{},
		unread:         map[journalKey]bool{},
		unreadBoxes:    map[string]bool{},
		execs:          map[*execRun]struct{}{},
		closing:        map[string]int{},
		environs:       map[string]*environ{},
		held:           map[string]bool{},
		readOnly:       map[string][]string{},
		cached:         map[snapformat.Hash]struct{}{},
	}
	p.life, p.endLife = context.WithCancelCause(context.Background())
	return p
}

// phase4Enabled is the guard of every Phase 4 RPC.
func (n *Node) phase4Enabled(rpc string) error {
	if n.DisablePhase4 {
		return status.Errorf(codes.Unimplemented, "%s: this node predates it", rpc)
	}
	return nil
}

// phase4ViewLocked adds the Phase 4 fields to a copy of a VM. Callers hold
// n.mu.
func (n *Node) phase4ViewLocked(out *nodev1.VM) {
	out.IngressHeld = n.held[out.SandboxId] && out.State != nodev1.VMState_VM_STATE_STOPPED
	out.EnvironmentRevision = 0
	if e := n.environs[out.SandboxId]; e != nil && out.State == nodev1.VMState_VM_STATE_READY {
		out.EnvironmentRevision = e.revision
	}
}

// endRAMLocked forgets what a VM keeps in guest RAM. Callers hold n.mu.
func (n *Node) endRAMLocked(id string) {
	delete(n.environs, id)
	delete(n.readOnly, id)
	os.RemoveAll(filepath.Join(n.vmDir(id), ramDir))
}

// --- Crashes -------------------------------------------------------------------

// RestartNode simulates a restart of the node process on a host that keeps
// running: every open stream and Exec ends with UNAVAILABLE, captured Execs
// are LOST, and nothing the journals hold is lost. VMs, detached processes
// (which are followed again), environments, held ingresses and publications
// stay. Boots in flight go on, which a real node may not do. Every inspector
// is deleted, as a node start does (Phase 7).
func (n *Node) RestartNode() { n.restart(false) }

// CrashNode simulates a crash of the host: what RestartNode ends, plus every
// VM. VMs that were not STOPPED come back FAILED with their disk, their
// captured commands LOST and truncated, without the output of up to the last
// second that was not synced. Output a collector received is never part of
// that.
func (n *Node) CrashNode() { n.restart(true) }

// UnreadJournal makes the journal of a command unreadable, as one the real
// node could not read when it started: ReadCommandOutput answers UNAVAILABLE
// for it, though its output is there. It lasts until RestartNode or CrashNode
// (the next start tries again) or an EraseSandbox that left nothing of the
// sandbox. Nothing else about the command changes.
func (n *Node) UnreadJournal(sandbox, command string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.unread[journalKey{sandbox, command}] = true
}

// UnreadSandbox makes the journals of a sandbox unreadable, as when the real
// node could not list the sandbox's directory when it started:
// ReadCommandOutput answers UNAVAILABLE for every command id of the sandbox,
// also for one that never was. A command made since is served as ever. It
// ends like UnreadJournal.
func (n *Node) UnreadSandbox(sandbox string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.unreadBoxes[sandbox] = true
	for key := range n.journals {
		if key.sandbox == sandbox {
			n.unread[key] = true // the real store has none of them in memory
		}
	}
}

func (n *Node) restart(host bool) {
	down := status.Error(codes.Unavailable, "the node restarted")
	n.mu.Lock()
	clear(n.unread)
	clear(n.unreadBoxes)
	n.dropAllInspectorsLocked() // a node start deletes every inspector (phase7.go)
	n.endLife(down)
	n.life, n.endLife = context.WithCancelCause(context.Background())
	n.collector = nil
	for _, streams := range n.streams {
		for ps := range streams {
			ps.kill(down)
		}
	}
	var crashed []string
	var boots []*booting
	if host {
		for _, j := range n.journals {
			if j.end == nil {
				n.dropUnsyncedLocked(j)
			}
		}
		for id, vm := range n.vms {
			if vm.State == nodev1.VMState_VM_STATE_STOPPED {
				continue
			}
			crashed = append(crashed, id)
			if bt := n.boots[id]; bt != nil {
				boots = append(boots, bt)
			}
			vm.State = nodev1.VMState_VM_STATE_STOPPING // nobody starts it until all is cleaned up
			n.pauseLazyLocked(id, time.Now())
			n.endRAMLocked(id)
			n.endCommandsLocked(id, nodev1.CommandStatus_COMMAND_STATUS_LOST, false)
		}
	}
	for ex := range n.execs {
		n.cutExecLocked(ex, nodev1.CommandStatus_COMMAND_STATUS_LOST, down)
	}
	n.mu.Unlock()
	for _, bt := range boots {
		bt.cancel()
		<-bt.done
	}
	for _, id := range crashed {
		n.endPhase3(id, true)
		n.killProcs(id, true)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, id := range crashed {
		if vm := n.vms[id]; vm != nil {
			vm.State = nodev1.VMState_VM_STATE_FAILED
			vm.Error = "the host crashed"
		}
	}
}

// --- Processes -------------------------------------------------------------------

// ListProcesses implements nodev1.NodeServer (node.proto: ListProcesses). A
// fake VM's processes are a synthetic pid 1 and the group leaders of its
// running detached processes and Execs; children are not listed.
func (n *Node) ListProcesses(_ context.Context, req *nodev1.ListProcessesRequest) (*nodev1.ProcessList, error) {
	if err := n.phase4Enabled("ListProcesses"); err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.readyLocked(req.GetSandboxId()); err != nil {
		return nil, err
	}
	limit := int(cmp.Or(req.GetLimit(), MaxListedProcesses))
	if limit > MaxListedProcesses {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is above %d", limit, MaxListedProcesses)
	}
	all := n.processesLocked(req.GetSandboxId(), 1000)
	return &nodev1.ProcessList{
		SampledAtUnixMs: time.Now().UnixMilli(),
		Total:           uint32(len(all)),
		Processes:       all[:min(limit, len(all))],
	}, nil
}

// SandboxStats implements nodev1.NodeServer (node.proto: SandboxStats).
func (n *Node) SandboxStats(context.Context, *nodev1.SandboxStatsRequest) (*nodev1.SandboxStatsResponse, error) {
	if err := n.phase4Enabled("SandboxStats"); err != nil {
		return nil, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	out := &nodev1.SandboxStatsResponse{}
	for _, id := range slices.Sorted(maps.Keys(n.vms)) {
		vm := n.vms[id]
		if vm.State != nodev1.VMState_VM_STATE_READY {
			continue
		}
		procs := n.processesLocked(id, 120)
		s := &nodev1.SandboxSample{
			SandboxId:        id,
			SampledAtUnixMs:  time.Now().UnixMilli(),
			Vcpus:            max(vm.GetResources().GetVcpus(), 1),
			MemoryTotalBytes: cmp.Or(vm.GetResources().GetMemoryMib(), 2048) << 20,
			DiskTotalBytes:   diskBytes(vm.GetResources()),
			ProcessesTotal:   uint32(len(procs)),
			Processes:        procs[:min(len(procs), MaxSampledProcesses)],
		}
		for _, p := range procs {
			s.CpuPercent += p.CpuPercent
			s.MemoryUsedBytes += p.MemoryBytes
		}
		s.CpuPercent = min(s.CpuPercent, 100*float64(s.Vcpus))
		s.MemoryUsedBytes = min(s.MemoryUsedBytes, s.MemoryTotalBytes)
		s.DiskUsedBytes = min(dirSize(n.vmDir(id)), s.DiskTotalBytes)
		out.Samples = append(out.Samples, s)
	}
	return out, nil
}

// processesLocked lists a VM's processes, busiest first, with commands cut
// to maxCommand characters. Callers hold n.mu.
func (n *Node) processesLocked(id string, maxCommand int) []*nodev1.ProcessInfo {
	boot := n.vms[id].StartedAtUnixMs
	out := []*nodev1.ProcessInfo{{Pid: 1, User: "root", MemoryBytes: 1 << 20, StartedAtUnixMs: boot, Command: "/sbin/init", GroupPid: 1}}
	add := func(pid int32, started int64, command, commandID string) {
		cpu, mem := procUsage(pid, started)
		out = append(out, &nodev1.ProcessInfo{
			Pid: pid, ParentPid: 1, User: "user", CpuPercent: cpu, MemoryBytes: mem,
			StartedAtUnixMs: started, Command: cutCommand("bash -c "+command, maxCommand), GroupPid: pid, CommandId: commandID,
		})
	}
	for pid, p := range n.procs[id] {
		if p.rec.State == nodev1.ProcessState_PROCESS_STATE_RUNNING {
			commandID := ""
			if j := n.journalOfProcessLocked(id, pid); j != nil {
				commandID = j.key.command
			}
			add(p.rec.Pid, p.rec.StartedAtUnixMs, p.rec.Command, commandID)
		}
	}
	for ex := range n.execs {
		if ex.sandbox == id {
			commandID := ""
			if ex.j != nil {
				commandID = ex.j.key.command
			}
			add(ex.pid, ex.started, ex.command, commandID)
		}
	}
	slices.SortFunc(out, func(a, b *nodev1.ProcessInfo) int {
		return cmp.Or(cmp.Compare(b.CpuPercent, a.CpuPercent), cmp.Compare(b.MemoryBytes, a.MemoryBytes), cmp.Compare(a.Pid, b.Pid))
	})
	return out
}

// cutCommand returns the first limit characters of s as valid UTF-8.
func cutCommand(s string, limit int) string {
	r := []rune(strings.ToValidUTF8(s, "�"))
	return string(r[:min(len(r), limit)])
}

// procUsage reads a host process's CPU use since it started and its resident
// memory; zeroes when it is gone.
func procUsage(pid int32, startedMs int64) (cpuPercent float64, memory uint64) {
	dir := filepath.Join("/proc", strconv.Itoa(int(pid)))
	if b, err := os.ReadFile(filepath.Join(dir, "stat")); err == nil {
		// The fields after the parenthesized name; utime and stime are the
		// 14th and 15th of the line, in ticks of 10 ms.
		if _, rest, ok := strings.CutLast(string(b), ")"); ok {
			if f := strings.Fields(rest); len(f) > 12 {
				utime, _ := strconv.ParseFloat(f[11], 64)
				stime, _ := strconv.ParseFloat(f[12], 64)
				if ran := time.Since(time.UnixMilli(startedMs)).Milliseconds(); ran > 0 {
					cpuPercent = (utime + stime) * 10 * 100 / float64(ran)
				}
			}
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "statm")); err == nil {
		if f := strings.Fields(string(b)); len(f) > 1 {
			pages, _ := strconv.ParseUint(f[1], 10, 64)
			memory = pages * uint64(os.Getpagesize())
		}
	}
	return cpuPercent, memory
}

// dirSize sums the regular files under dir.
func dirSize(dir string) uint64 {
	var total uint64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return nil // files come and go while the VM runs
		}
		if fi, err := d.Info(); err == nil {
			total += uint64(fi.Size())
		}
		return nil
	})
	return total
}

// --- Erase ------------------------------------------------------------------------

func (n *Node) orphanRoot() string { return filepath.Join(n.root, "orphans") }

// PlantOrphan leaves a quarantined copy of a VM's disk on the node, as a
// failure in the past would have: DeleteVM does not touch it, EraseSandbox
// must. The sandbox need not exist.
func (n *Node) PlantOrphan(sandboxID string) error {
	if err := checkSandboxID(sandboxID); err != nil {
		return fmt.Errorf("nodefake: PlantOrphan: %w", err)
	}
	n.mu.Lock()
	n.orphans++
	dir := filepath.Join(n.orphanRoot(), sandboxID+"-"+strconv.Itoa(n.orphans))
	n.mu.Unlock()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("nodefake: PlantOrphan: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "disk"), []byte("quarantined"), 0o600); err != nil {
		return fmt.Errorf("nodefake: PlantOrphan: %w", err)
	}
	return nil
}

// Traces names everything the node still holds of a sandbox: "vm", "disk",
// "journal <command id>", "orphan <name>" and "memory <memory id>", sorted. Empty after a complete
// EraseSandbox.
func (n *Node) Traces(sandboxID string) ([]string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.tracesLocked(sandboxID)
}

func (n *Node) tracesLocked(id string) ([]string, error) {
	var out []string
	if _, ok := n.vms[id]; ok {
		out = append(out, "vm")
	}
	if _, err := os.Lstat(n.vmDir(id)); err == nil {
		out = append(out, "disk")
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	for key := range n.journals {
		if key.sandbox == id {
			out = append(out, "journal "+key.command)
		}
	}
	orphans, err := n.orphansOf(id)
	if err != nil {
		return nil, err
	}
	for _, name := range orphans {
		out = append(out, "orphan "+name)
	}
	out = append(out, n.memoryTraceLocked(id)...)
	slices.Sort(out)
	return out, nil
}

// orphansOf returns the names of a sandbox's quarantined directories.
func (n *Node) orphansOf(id string) ([]string, error) {
	entries, err := os.ReadDir(n.orphanRoot())
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if owner, _, ok := strings.CutLast(e.Name(), "-"); ok && owner == id {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// checkSandboxID refuses ids that could name another directory.
func checkSandboxID(id string) error {
	if id == "" || len(id) > 64 || strings.ContainsAny(id, "/\\\x00") || strings.HasPrefix(id, ".") {
		return status.Errorf(codes.InvalidArgument, "bad sandbox_id %q", id)
	}
	return nil
}

// EraseSandbox implements nodev1.NodeServer (node.proto: EraseSandbox).
func (n *Node) EraseSandbox(ctx context.Context, req *nodev1.EraseSandboxRequest) (*nodev1.EraseSandboxResponse, error) {
	if err := n.phase4Enabled("EraseSandbox"); err != nil {
		return nil, err
	}
	id := req.GetSandboxId()
	if err := checkSandboxID(id); err != nil {
		return nil, err
	}
	if _, err := n.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		return nil, err
	}
	// A SnapshotVM in flight holds this lock until its last upload; one that
	// comes later finds no VM.
	n.snapLock(id)()

	n.mu.Lock()
	defer n.mu.Unlock()
	for key, j := range n.journals {
		if key.sandbox == id {
			n.dropJournalLocked(j)
		}
	}
	orphans, err := n.orphansOf(id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "erase %s: %v", id, err)
	}
	for _, name := range orphans {
		if err := os.RemoveAll(filepath.Join(n.orphanRoot(), name)); err != nil {
			return nil, status.Errorf(codes.Internal, "erase %s: %v", id, err)
		}
	}
	left, err := n.tracesLocked(id)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "erase %s: scan: %v", id, err)
	}
	if len(left) == 0 {
		for key := range n.unread {
			if key.sandbox == id {
				delete(n.unread, key)
			}
		}
		delete(n.unreadBoxes, id)
	}
	return &nodev1.EraseSandboxResponse{RemainingItems: uint32(len(left))}, nil
}

// --- Chunk cache -------------------------------------------------------------------

// CachedChunks returns the chunks the fake's cache holds: every one it wrote
// or restored and was not told to drop. The fake always reads the store; the
// cache exists only to be dropped from.
func (n *Node) CachedChunks() []snapformat.Hash {
	n.mu.Lock()
	defer n.mu.Unlock()
	return slices.Collect(maps.Keys(n.cached))
}

func (n *Node) noteChunk(h snapformat.Hash) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cached[h] = struct{}{}
}

// DropChunks implements nodev1.NodeServer (node.proto: DropChunks).
func (n *Node) DropChunks(_ context.Context, req *nodev1.DropChunksRequest) (*nodev1.DropChunksResponse, error) {
	if err := n.phase4Enabled("DropChunks"); err != nil {
		return nil, err
	}
	switch {
	case req.GetEpoch() == 0:
		return nil, status.Error(codes.InvalidArgument, "epoch is required")
	case len(req.GetHashes()) > MaxDropHashes:
		return nil, status.Errorf(codes.InvalidArgument, "%d hashes, at most %d", len(req.GetHashes()), MaxDropHashes)
	case req.GetAll() && len(req.GetHashes()) > 0:
		return nil, status.Error(codes.InvalidArgument, "hashes and all are exclusive")
	}
	hashes := make([]snapformat.Hash, 0, len(req.GetHashes()))
	for _, b := range req.GetHashes() {
		if len(b) != len(snapformat.Hash{}) {
			return nil, status.Errorf(codes.InvalidArgument, "hash of %d bytes", len(b))
		}
		hashes = append(hashes, snapformat.Hash(b))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case req.GetEpoch() <= n.cacheEpoch:
	case req.GetAll():
		clear(n.cached)
		n.cacheEpoch = req.GetEpoch()
	case req.GetEpoch() == n.cacheEpoch+1:
		for _, h := range hashes {
			delete(n.cached, h)
		}
		n.cacheEpoch = req.GetEpoch()
	}
	return &nodev1.DropChunksResponse{Epoch: n.cacheEpoch}, nil
}

// killGroup kills a host process group.
func killGroup(pid int32) { syscall.Kill(-int(pid), syscall.SIGKILL) }
