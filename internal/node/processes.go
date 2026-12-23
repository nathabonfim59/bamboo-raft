package node

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Processes and stats (node.proto: ListProcesses, SandboxStats).
//
// The guest is not trusted: the node bounds the size of its message, the
// number of entries, the length of every string, sorts again and replaces
// every field that is the node's own (sandbox_id, command_id, vcpus, the
// time). It does not check the truth of the rest.
//
// command_id comes from the commands the node knows to run, by the pid of
// their process group (runningCommands). A detached process has it once its
// StartProcess returned. A command ends its entry when its journal gets its
// end or its follower stops, so the id of a pid that was used again after the
// command ended is never set.

const (
	// maxListedProcesses is the largest limit of ListProcesses.
	maxListedProcesses = 500
	// maxSampledProcesses is how many processes a SandboxSample lists.
	maxSampledProcesses = 12
	// listCommandChars and sampleCommandChars are the longest commands, in
	// characters.
	listCommandChars   = 1000
	sampleCommandChars = 120
	// maxUserChars bounds the user name of a process.
	maxUserChars = 64

	// processesRecvBytes bounds a guest's ProcessList: 500 entries of 1000
	// characters of up to 4 bytes with room for the rest.
	processesRecvBytes = 3 << 20
	// statsRecvBytes bounds a guest's SandboxSample.
	statsRecvBytes = 256 << 10

	// processesCallTimeout bounds ListProcesses's guest call. A guest that
	// is stuck reading a command line does not hold the caller for longer.
	processesCallTimeout = 10 * time.Second
	// statsCallTimeout is SandboxStats's bound for each VM.
	statsCallTimeout = 5 * time.Second
)

// runKey names a command's process group leader.
type runKey struct {
	sandbox string
	pid     int32
}

// runningCommands is the commands whose process group leader the node knows,
// by pid, while they run. It is in memory only: after a node restart the
// followers fill it again from the records they read, so a detached process
// gets its command_id about a second after the node came back.
//
// An Exec is in it from its Started frame until its RPC returns. A detached
// process is in it from the moment its StartProcess knows the pid, before the
// RPC returns, and is held by its follower from then on: the start's record
// is the follower's first. A follower that starts fresh (after a node restart
// or a new session) sets it from its first RUNNING record that has a pid. The
// follower removes it when it sees another state, the journal ends, or it
// stops. The leader of a group stays a zombie, and so keeps its pid, until
// the group is empty, so the pid of a command in the map is not used by
// another process; the time between a command's end and its removal is
// below a second and needs a full pid wrap to matter.
//
// An entry counts its holders: a repeated StartProcess hands the same pid of
// the same command to a second follower, which finds the journal followed and
// gives its hold back without taking the first follower's away.
type runningCommands struct {
	mu sync.Mutex
	m  map[runKey]runEntry
}

// runEntry is the command of a pid and how many hold it.
type runEntry struct {
	commandID string
	holders   int
}

// set adds a holder of pid for commandID. A pid that another command held is
// commandID's from now on: the other command ended and its pid was used again.
func (r *runningCommands) set(sandbox string, pid int32, commandID string) {
	if pid <= 0 || commandID == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[runKey]runEntry{}
	}
	k := runKey{sandbox, pid}
	e := r.m[k]
	if e.commandID != commandID {
		e = runEntry{commandID: commandID}
	}
	e.holders++
	r.m[k] = e
}

// clear gives back a holder of pid if the entry is still commandID's, and
// removes it with its last holder. A late clear of an ended command must not
// remove the entry of a newer command that has the same pid (pids begin again
// after a reset or a new start).
func (r *runningCommands) clear(sandbox string, pid int32, commandID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	k := runKey{sandbox, pid}
	e, ok := r.m[k]
	if !ok || e.commandID != commandID {
		return
	}
	if e.holders--; e.holders > 0 {
		r.m[k] = e
	} else {
		delete(r.m, k)
	}
}

// of returns the command ids of one sandbox by pid.
func (r *runningCommands) of(sandbox string) map[int32]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[int32]string{}
	for k, e := range r.m {
		if k.sandbox == sandbox {
			out[k.pid] = e.commandID
		}
	}
	return out
}

// guestCall runs one bounded guest call of a ready session: it ends with the
// caller, with the session and after timeout.
func guestCall[T any](ctx context.Context, s *readySession, timeout time.Duration, call func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	out, err := call(ctx)
	if err != nil {
		var zero T
		if cause := s.Err(); cause != nil && ctx.Err() != nil {
			return zero, status.Error(codes.Unavailable, cause.Error())
		}
		return zero, err
	}
	return out, nil
}

// ListProcesses reads the guest's processes (node.proto: ListProcesses). One
// guest call, bound by the session of the VM.
func (m *Manager) ListProcesses(ctx context.Context, req *nodev1.ListProcessesRequest) (*nodev1.ProcessList, error) {
	s, err := m.readySession(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	if req.GetLimit() > maxListedProcesses {
		return nil, status.Errorf(codes.InvalidArgument, "limit %d is above %d", req.GetLimit(), maxListedProcesses)
	}
	limit := int(cmp.Or(req.GetLimit(), maxListedProcesses))
	vcpus := s.vcpus()
	list, err := guestCall(ctx, s, processesCallTimeout, func(ctx context.Context) (*nodev1.ProcessList, error) {
		return s.client.ListProcesses(ctx, &guestv1.ListProcessesRequest{Limit: uint32(limit)},
			grpc.MaxCallRecvMsgSize(processesRecvBytes))
	})
	if err != nil {
		return nil, err
	}
	return cleanProcessList(list, limit, vcpus, m.output.running.of(s.sandboxID), m.now()), nil
}

// SandboxStats samples every READY VM at once (node.proto: SandboxStats),
// five seconds for each. A VM whose guest is slow, old or broken is left out.
// The call ends with its context and leaves no goroutine behind.
func (m *Manager) SandboxStats(ctx context.Context, _ *nodev1.SandboxStatsRequest) (*nodev1.SandboxStatsResponse, error) {
	m.mu.Lock()
	ids := make([]string, 0, len(m.vms))
	for id := range m.vms {
		ids = append(ids, id)
	}
	m.mu.Unlock()
	slices.Sort(ids)
	samples := make([]*nodev1.SandboxSample, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Go(func() {
			s, err := m.readySession(id)
			if err != nil {
				return // not READY: left out
			}
			vcpus := s.vcpus()
			sample, err := guestCall(ctx, s, statsCallTimeout, func(ctx context.Context) (*nodev1.SandboxSample, error) {
				return s.client.Stats(ctx, &guestv1.StatsRequest{}, grpc.MaxCallRecvMsgSize(statsRecvBytes))
			})
			if err != nil {
				return
			}
			samples[i] = cleanSample(sample, id, vcpus, m.output.running.of(id), m.now())
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	out := &nodev1.SandboxStatsResponse{}
	for _, s := range samples {
		if s != nil {
			out.Samples = append(out.Samples, s)
		}
	}
	return out, nil
}

// vcpus is the VM's vCPU count from its record.
func (s *readySession) vcpus() uint32 {
	s.vm.mu.Lock()
	defer s.vm.mu.Unlock()
	return max(s.vm.meta.Resources.VCPUs, 1)
}

// cleanProcessList builds the answer from what a guest said.
func cleanProcessList(in *nodev1.ProcessList, limit int, vcpus uint32, commands map[int32]string, now time.Time) *nodev1.ProcessList {
	procs := cleanProcesses(in.GetProcesses(), limit, listCommandChars, vcpus, commands)
	return &nodev1.ProcessList{
		SampledAtUnixMs: now.UnixMilli(),
		Total:           max(in.GetTotal(), uint32(len(procs))),
		Processes:       procs,
	}
}

// cleanSample builds a sample from what a guest said.
func cleanSample(in *nodev1.SandboxSample, id string, vcpus uint32, commands map[int32]string, now time.Time) *nodev1.SandboxSample {
	procs := cleanProcesses(in.GetProcesses(), maxSampledProcesses, sampleCommandChars, vcpus, commands)
	memTotal := in.GetMemoryTotalBytes()
	diskTotal := in.GetDiskTotalBytes()
	return &nodev1.SandboxSample{
		SandboxId:         id,
		SampledAtUnixMs:   now.UnixMilli(),
		CpuPercent:        cleanCPU(in.GetCpuPercent(), 100*float64(vcpus)),
		Vcpus:             vcpus,
		MemoryTotalBytes:  memTotal,
		MemoryUsedBytes:   min(in.GetMemoryUsedBytes(), memTotal),
		DiskTotalBytes:    diskTotal,
		DiskUsedBytes:     min(in.GetDiskUsedBytes(), diskTotal),
		IoPressurePercent: cleanCPU(in.GetIoPressurePercent(), 100),
		ProcessesTotal:    max(in.GetProcessesTotal(), uint32(len(procs))),
		Processes:         procs,
	}
}

// cleanProcesses copies at most limit entries, with every string bounded and
// valid, the CPU value in range and the node's command_id, and sorts them
// again, busiest first.
func cleanProcesses(in []*nodev1.ProcessInfo, limit, maxCommand int, vcpus uint32, commands map[int32]string) []*nodev1.ProcessInfo {
	out := make([]*nodev1.ProcessInfo, 0, min(len(in), limit))
	for _, p := range in {
		if p == nil {
			continue
		}
		out = append(out, &nodev1.ProcessInfo{
			Pid:             p.GetPid(),
			ParentPid:       p.GetParentPid(),
			User:            cutChars(p.GetUser(), maxUserChars),
			CpuPercent:      cleanCPU(p.GetCpuPercent(), 100*float64(vcpus)),
			MemoryBytes:     p.GetMemoryBytes(),
			StartedAtUnixMs: max(p.GetStartedAtUnixMs(), 0),
			Command:         cutChars(p.GetCommand(), maxCommand),
			GroupPid:        p.GetGroupPid(),
			CommandId:       commands[p.GetGroupPid()],
		})
	}
	slices.SortFunc(out, func(a, b *nodev1.ProcessInfo) int {
		return cmp.Or(cmp.Compare(b.CpuPercent, a.CpuPercent), cmp.Compare(b.MemoryBytes, a.MemoryBytes), cmp.Compare(a.Pid, b.Pid))
	})
	return out[:min(len(out), limit)]
}

// cleanCPU maps what is not a number in [0, max] to 0, and a number above to
// max.
func cleanCPU(v, upper float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0
	}
	return min(v, upper)
}

// cutChars returns the first n characters of s as valid UTF-8. Only the part
// that can matter is converted, so a string of megabytes costs little.
func cutChars(s string, n int) string {
	if len(s) > 4*n+utf8.UTFMax {
		s = s[:4*n+utf8.UTFMax]
	}
	s = strings.ToValidUTF8(s, "�")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	i := 0
	for ; n > 0; n-- {
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	return s[:i]
}
