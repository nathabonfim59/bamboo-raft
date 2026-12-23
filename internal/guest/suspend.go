package guest

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// randomSeedLen is the size of ResumedRequest.random_seed.
const randomSeedLen = 32

// cgroupFreezer freezes and thaws the user's cgroups for PrepareSuspend. The
// real one is *Cgroups; tests inject a recorder.
type cgroupFreezer interface {
	// Freeze freezes the freeze set and returns the groups it froze. On an
	// error nothing it froze stays frozen.
	Freeze(ctx context.Context) ([]string, error)
	// Rescan freezes the groups of the freeze set missing from frozen. all
	// is frozen plus every group it tried to freeze, also on an error;
	// added are the new ones.
	Rescan(ctx context.Context, frozen []string) (all, added []string, err error)
	// Thaw thaws groups; a failed Thaw is retried with the same list.
	Thaw(groups []string) error
}

// kernelOps are the kernel calls of PrepareSuspend and Resumed. The real one
// is linuxKernel; tests inject a recorder so they run unprivileged.
type kernelOps interface {
	// Sync flushes every file system (sync(2)).
	Sync()
	// DropCaches drops the page cache, dentries and inodes.
	DropCaches() error
	// KVMInUse reports whether a process has /dev/kvm open.
	KVMInUse() bool
	// SetClock sets CLOCK_REALTIME.
	SetClock(unixNs int64) error
	// AddEntropy credits seed to the kernel's pool and forces a reseed of
	// its generator. The seed must never reach an error or a log.
	AddEntropy(seed []byte) error
}

// linuxKernel is the real kernelOps. procRoot is /proc, configurable so the
// /dev/kvm scan can be tested on a fake tree.
type linuxKernel struct {
	procRoot string
}

// Sync implements kernelOps.
func (linuxKernel) Sync() { syscall.Sync() }

// DropCaches implements kernelOps.
func (k linuxKernel) DropCaches() error {
	name := filepath.Join(k.procRoot, "sys", "vm", "drop_caches")
	if err := os.WriteFile(name, []byte("3"), 0); err != nil {
		return fmt.Errorf("drop caches: %w", err)
	}
	return nil
}

// KVMInUse implements kernelOps by reading every /proc/<pid>/fd link.
// Entries that cannot be read (processes gone, other namespaces) are
// skipped.
func (k linuxKernel) KVMInUse() bool {
	procs, err := os.ReadDir(k.procRoot)
	if err != nil {
		return false
	}
	for _, p := range procs {
		if _, err := strconv.Atoi(p.Name()); err != nil {
			continue
		}
		fdDir := filepath.Join(k.procRoot, p.Name(), "fd")
		fds, err := os.ReadDir(fdDir)
		if err != nil {
			continue
		}
		for _, fd := range fds {
			if target, err := os.Readlink(filepath.Join(fdDir, fd.Name())); err == nil && target == "/dev/kvm" {
				return true
			}
		}
	}
	return false
}

// SetClock implements kernelOps.
func (linuxKernel) SetClock(unixNs int64) error {
	ts := unix.NsecToTimespec(unixNs)
	if err := unix.ClockSettime(unix.CLOCK_REALTIME, &ts); err != nil {
		return fmt.Errorf("clock_settime: %w", err)
	}
	return nil
}

// AddEntropy implements kernelOps with RNDADDENTROPY (the seed credited in
// full, 8 bits a byte) and RNDRESEEDCRNG on /dev/random. The request buffer
// is cleared before it returns; errors name the step, never the bytes.
func (linuxKernel) AddEntropy(seed []byte) error {
	f, err := os.OpenFile("/dev/random", os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open /dev/random: %w", err)
	}
	defer f.Close()
	// struct rand_pool_info { int entropy_count; int buf_size; __u32 buf[]; }
	buf := make([]byte, 8+len(seed))
	defer clear(buf)
	binary.NativeEndian.PutUint32(buf[0:], uint32(len(seed)*8))
	binary.NativeEndian.PutUint32(buf[4:], uint32(len(seed)))
	copy(buf[8:], seed)
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), unix.RNDADDENTROPY, uintptr(unsafe.Pointer(&buf[0]))); errno != 0 {
		return fmt.Errorf("RNDADDENTROPY: %w", errno)
	}
	if _, _, errno := unix.Syscall(unix.SYS_IOCTL, f.Fd(), unix.RNDRESEEDCRNG, 0); errno != 0 {
		return fmt.Errorf("RNDRESEEDCRNG: %w", errno)
	}
	return nil
}

// PrepareSuspend readies the guest for a memory snapshot, in the proto's
// order: it freezes the user's cgroups ([Cgroups.FreezeSet]), syncs, drops
// the page cache when asked, freezes what appeared meanwhile
// ([Cgroups.Rescan]), and freezes the root file system as Freeze does. It shares
// Freeze's lease: Thaw with its token, or the watchdog at expiry, undoes all
// of it. Repeated while prepared it returns the same lease. A failure part
// way undoes what was done, in reverse. Nothing is logged between the file
// system freeze and the response.
func (s *Service) PrepareSuspend(ctx context.Context, req *guestv1.PrepareSuspendRequest) (*guestv1.PrepareSuspendResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	st := s.freezer
	lease, err := st.leaseFor(req.GetLeaseMs())
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if st.closing || st.closed {
		return nil, status.Error(codes.Unavailable, "guest service is shutting down")
	}
	if st.cgroups == nil {
		return nil, status.Error(codes.FailedPrecondition, "the commands cgroup is not set up; the guest cannot suspend")
	}
	if st.frozen {
		now := time.Now()
		if now.Before(st.leaseEnd) {
			if !st.prepared {
				return nil, status.Error(codes.FailedPrecondition, "the guest is frozen for a disk snapshot")
			}
			return st.prepareResponse(now), nil
		}
		if err := st.thawLocked(); err != nil {
			st.armWatchdogLocked(st.watchdogRetry)
			return nil, status.Errorf(codes.Internal, "thaw expired lease: %v", err)
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
	}
	token, err := newLeaseToken()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "lease token: %v", err)
	}
	st.log.Info("preparing the guest for a memory snapshot", "lease", lease.String(), "drop_caches", req.GetDropCaches())
	groups, err := st.cgroups.Freeze(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "freeze cgroups: %v", err)
	}
	// undo thaws the cgroups after a later step failed. If even that fails,
	// the groups stay under a lease nobody holds and the watchdog retries.
	undo := func(cause error) error {
		if err := st.cgroups.Thaw(groups); err != nil {
			st.holdOrphanedLocked(groups)
			return status.Errorf(codes.Internal, "%v (undo: %v)", cause, err)
		}
		return status.Errorf(codes.Internal, "%v", cause)
	}
	st.kernel.Sync()
	if req.GetDropCaches() {
		if err := st.kernel.DropCaches(); err != nil {
			return nil, undo(err)
		}
	}
	// A unit started since the freeze (a timer, socket activation) is frozen
	// too, last thing before the file system.
	groups, _, err = st.cgroups.Rescan(ctx, groups)
	if err != nil {
		return nil, undo(fmt.Errorf("rescan cgroups: %w", err))
	}
	// Last log line before the file system freezes.
	st.log.Info("freezing guest filesystem for suspend")
	if err := st.freezer.Freeze(); err != nil {
		return nil, undo(fmt.Errorf("freeze: %w", err))
	}
	st.gen++
	st.frozen, st.prepared, st.fsThawed = true, true, false
	st.cgFrozen = groups
	st.kvmInUse = st.kernel.KVMInUse()
	st.leaseToken = token
	st.leaseEnd = time.Now().Add(lease)
	st.thawFails = 0
	st.armWatchdogLocked(lease)
	return st.prepareResponse(time.Now()), nil
}

// holdOrphanedLocked keeps groups whose undo failed under a lease with a token
// nobody knows, so only the watchdog thaws them, retrying. Callers hold mu.
func (st *freezerState) holdOrphanedLocked(groups []string) {
	token, err := newLeaseToken()
	if err != nil {
		token = "orphaned" // never a hex token a caller could hold
	}
	st.gen++
	st.frozen, st.prepared, st.fsThawed = true, true, true
	st.cgFrozen = groups
	st.leaseToken = token
	st.leaseEnd = time.Now()
	st.armWatchdogLocked(st.watchdogRetry)
}

func (st *freezerState) prepareResponse(now time.Time) *guestv1.PrepareSuspendResponse {
	r := st.leaseResponse(now)
	return &guestv1.PrepareSuspendResponse{
		LeaseToken:           r.GetLeaseToken(),
		LeaseExpiresAtUnixMs: r.GetLeaseExpiresAtUnixMs(),
		LeaseRemainingMs:     r.GetLeaseRemainingMs(),
		KvmInUse:             st.kvmInUse,
	}
}

// leaseFor checks a requested lease and applies the default.
func (st *freezerState) leaseFor(ms uint32) (time.Duration, error) {
	if ms > maxLeaseMs {
		return 0, status.Errorf(codes.InvalidArgument, "lease_ms %d exceeds the maximum %d ms", ms, maxLeaseMs)
	}
	if ms == 0 {
		return st.defaultLease, nil
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// resumePlan is a validated ResumedRequest.
type resumePlan struct {
	nowUnixNs int64
	seed      []byte
	network   *resumeNetwork
	hostname  string
}

// parseResumed validates every field of req before anything changes. The
// errors never quote the seed.
func parseResumed(req *guestv1.ResumedRequest) (resumePlan, error) {
	p := resumePlan{nowUnixNs: req.GetNowUnixNs(), seed: req.GetRandomSeed(), hostname: req.GetHostname()}
	if p.nowUnixNs <= 0 {
		return p, errors.New("now_unix_ns must be positive")
	}
	if len(p.seed) != randomSeedLen {
		return p, fmt.Errorf("random_seed must be %d bytes", randomSeedLen)
	}
	if n := req.GetNetwork(); n != nil {
		rn, err := parseResumeNetwork(n.GetAddress(), n.GetGateway(), n.GetMac(), n.GetResolvers())
		if err != nil {
			return p, err
		}
		p.network = &rn
	}
	if p.hostname != "" {
		if err := validateHostname(p.hostname); err != nil {
			return p, err
		}
	}
	return p, nil
}

// Resumed finishes a memory resume: wall clock, file system thaw,
// randomness, network move, sockets of the old address, hostname, and last
// the thaw of the user's cgroups.
//
// How this reads the proto's order ("... sets the hostname, and then thaws
// what PrepareSuspend froze"): the file system freeze only served the disk
// side of the snapshot, which is taken by now, and while it holds, journald,
// networkd, the network script and the hostname file can all block on the
// root file system. What keeps the user's code from running with the old
// identity is the cgroup freeze, and the cgroups are what is thawed last:
// nothing of the user runs before that. So the file system thaws right after
// the clock is set (the clock first, so nothing written after the thaw
// carries the old time).
//
// The freeze set is looked at again ([Cgroups.Rescan]) before the first step
// and after the clock, the file system thaw, the randomness and the network
// move. Every rescan freezes the groups it finds unfrozen and Resumed goes on;
// it refuses only when a freeze, or the rescan itself, fails. That holds for
// the first one too: a group that appeared while the guest was prepared (a
// timer, socket activation) is frozen before the clock step and thawed with
// the rest, and the names are logged at debug level once the file system is
// thawed. One that appears during Resumed (a wall-clock timer that fires at
// the new time starts a unit) is frozen at the next rescan likewise; the
// post-move rescan comes before the old address's sockets are closed, so a
// socket such a unit opened is closed with the others. What is left is one
// window: a unit that starts between two looks (or since the last one in
// PrepareSuspend) runs until the next rescan, milliseconds that may still show
// it the old network, hostname or time.
//
// Every field is validated before the first step. Any failure returns at
// once and leaves the user's cgroups frozen (the file system thaw, once done,
// stays done): the node discards the guest, and the lease's watchdog, or a
// Thaw with the token, thaws it.
func (s *Service) Resumed(ctx context.Context, req *guestv1.ResumedRequest) (*guestv1.ResumedResponse, error) {
	plan, err := parseResumed(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	st := s.freezer
	st.mu.Lock()
	defer st.mu.Unlock()
	if !st.frozen || !st.prepared || req.GetLeaseToken() != st.leaseToken || !time.Now().Before(st.leaseEnd) {
		return nil, status.Error(codes.FailedPrecondition, "lease_token is not the current suspend preparation")
	}
	// fail ends a failed Resumed with the cgroups still frozen. It logs only
	// once the file system is thawed: a write to a frozen one blocks.
	fail := func(err error) (*guestv1.ResumedResponse, error) {
		if st.fsThawed {
			s.log.Error("memory resume failed", "err", err)
		}
		return nil, status.Errorf(codes.Internal, "resume: %v", err)
	}
	// rescan freezes the groups that appeared since the last look.
	rescan := func() ([]string, error) {
		all, added, err := st.cgroups.Rescan(ctx, st.cgFrozen)
		st.cgFrozen = all
		if err != nil {
			return added, fmt.Errorf("rescan cgroups: %w", err)
		}
		return added, nil
	}
	// 0. Groups that appeared while the guest was prepared are frozen now,
	// before the clock step. They are logged once the file system is thawed.
	early, err := rescan()
	if err != nil {
		return fail(err)
	}
	// 1. The wall clock, before anything else may read it.
	if err := st.kernel.SetClock(plan.nowUnixNs); err != nil {
		return fail(fmt.Errorf("set clock: %w", err))
	}
	if _, err := rescan(); err != nil {
		return fail(err)
	}
	// 2. The file system. A failure leaves it to the watchdog, cgroups
	// included: with the root frozen the later steps could block.
	if !st.fsThawed {
		if err := st.freezer.Thaw(); err != nil {
			st.armWatchdogLocked(st.watchdogRetry)
			return fail(fmt.Errorf("thaw file system: %w", err))
		}
		st.fsThawed = true
	}
	if len(early) > 0 {
		s.log.Debug("froze cgroups that appeared while the guest was prepared", "count", len(early), "groups", strings.Join(early, ", "))
	}
	if _, err := rescan(); err != nil {
		return fail(err)
	}
	// 3. Randomness.
	if err := st.kernel.AddEntropy(plan.seed); err != nil {
		return fail(fmt.Errorf("add entropy: %w", err))
	}
	if _, err := rescan(); err != nil {
		return fail(err)
	}
	// 4 and 5. Network, then the sockets of the old address: the rescan in
	// between freezes a unit started during the move before its sockets of
	// the old address are closed with the rest.
	if plan.network != nil {
		old, err := s.network.Move(ctx, *plan.network)
		if err != nil {
			return fail(fmt.Errorf("move network: %w", err))
		}
		if _, err := rescan(); err != nil {
			return fail(err)
		}
		if old.IsValid() && old != plan.network.addr.Addr() {
			if err := s.network.CloseSockets(ctx, old); err != nil {
				return fail(fmt.Errorf("close sockets of the old address: %w", err))
			}
		}
	}
	// 6. Hostname.
	if plan.hostname != "" {
		if err := s.applyHostname(plan.hostname); err != nil {
			return fail(err)
		}
	}
	// 7. The user's cgroups, last.
	if err := st.thawLocked(); err != nil {
		st.armWatchdogLocked(st.watchdogRetry)
		return fail(fmt.Errorf("thaw cgroups: %w", err))
	}
	s.log.Info("memory resume finished", "network", plan.network != nil, "hostname", plan.hostname)
	return &guestv1.ResumedResponse{EnvironmentRevision: s.environ.revision.Load()}, nil
}
