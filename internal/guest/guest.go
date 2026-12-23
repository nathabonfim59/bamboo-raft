// Package guest implements the guest agent service: exec,
// file operations, SSH key installation and freeze/thaw inside a sandbox VM,
// served over AF_VSOCK to bbraft-node. The service mirrors the Exec and
// PutFile semantics of the frozen nodev1 contract, reusing its message types.
//
// The agent runs as root. Exec drops to the unprivileged sandbox user for
// every command. Every file operation runs as that user too: when the agent
// is not already the configured sandbox uid/gid it executes a one-shot,
// credential-dropped helper process (see [FileHelperMain]) that performs the
// operation, so the kernel enforces mode bits, access ACLs, sticky
// directories and ownership rather than user-space emulation. In either path
// all filesystem access is confined with [os.Root] to the configured home
// and tmp roots, which also rejects symlink escapes. If the sandbox user
// cannot open one of those roots as a directory (a search-only 0111 root),
// file RPCs return INVALID_ARGUMENT naming the logical root while Exec keeps
// working for known paths.
package guest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/procstat"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// Spec path prefixes as the v1 API sees them. Relative paths resolve
// under the home prefix; every path must end up under one of the two.
const (
	homeSpec = "/home/user"
	tmpSpec  = "/tmp"
)

// maxID is the largest acceptable uid/gid: 0 is root and 4294967295 is
// setuid(2)'s "no change" sentinel; neither may name the sandbox user.
const maxID = 4294967294

// Config configures a Service. The zero value is not usable: fill in at
// least Log; the rest have defaults for the standard guest layout.
type Config struct {
	// Log receives structured diagnostics. nil: logs are discarded.
	Log *slog.Logger
	// Version is reported by Ping. Default "dev".
	Version string

	// UID and GID are the sandbox user's ids used as the exec credential
	// and the owner of uploaded files, each in 1..4294967294. Default
	// 1000/1000. The account name is resolved from the system user
	// database for this uid; a uid without an account is a configuration
	// error.
	UID int
	GID int
	// GroupFile is the group(5) file the user's supplementary groups are
	// resolved from, on every credential build. Default /etc/group. An
	// unreadable or malformed file fails the credential rather than
	// silently dropping the user's membership; the field exists so tests
	// can inject a deterministic database.
	GroupFile string
	// NoSetGroups keeps the agent's supplementary groups instead of
	// installing the resolved ones. Only for the agent running
	// unprivileged (tests, smoke runs outside a VM): adopting an explicit
	// group list needs CAP_SETGID. The real agent installs the resolved
	// list and passes none of root's groups on.
	NoSetGroups bool

	// ForceFileHelper runs every file operation in the credential-dropped
	// helper even when the agent already runs as the configured sandbox
	// user. It is a test seam for exercising the helper protocol as an
	// unprivileged process; production never needs it.
	ForceFileHelper bool

	// HomeRoot is the directory relative paths resolve under and the
	// value of HOME. Default /home/user.
	HomeRoot string
	// TmpRoot is the directory /tmp paths map to. Default /tmp.
	TmpRoot string

	// DefaultLease is the freeze lease used when a FreezeRequest omits
	// it. It must be positive and no larger than maxLease. Default 2m.
	DefaultLease time.Duration
	// WatchdogRetry is how long the freeze watchdog waits between thaw
	// attempts when a thaw fails. Default 5s.
	WatchdogRetry time.Duration

	// Freezer freezes and thaws the guest root filesystem. nil: the real
	// FIFREEZE/FITHAW ioctl freezer (requires CAP_SYS_ADMIN).
	Freezer Freezer
	// SyncDir makes a directory entry durable after PutFile's rename.
	// nil: fsync the directory. Tests inject failures; a failed sync is
	// reported to the uploader.
	SyncDir func(*os.File) error
	// SyncFile makes a file durable after process state writes (process
	// metadata, final records, the log sync before them). nil: fsync the
	// file. Tests inject failures; a failed sync before the final process
	// record leaves it undurable, so a restart recovers the process LOST.
	SyncFile func(*os.File) error

	// SSHHostKeyFile is the guest's ed25519 host public key that AddSSHKey
	// publishes, in OpenSSH format. The image generates it fresh on every
	// boot in tmpfs before sshd starts, so it never reaches the image or a
	// snapshot. Default /run/ssh/ssh_host_ed25519_key.pub.
	SSHHostKeyFile string

	// EnvDir is where the environment store is mounted (ApplyEnvironment).
	// Default /run/bbraft/env.
	EnvDir string
	// EnvMounter mounts the environment store. nil: an unswapped tmpfs, which
	// needs root. Tests without root inject a plain directory.
	EnvMounter EnvMounter

	// EtcDir is the directory holding hostname (SetHostname). Default /etc.
	// Tests point it at a temporary directory.
	EtcDir string
	// Hostname sets the running system's hostname. nil: sethostname(2), which
	// needs CAP_SYS_ADMIN. Tests inject a recorder; production leaves it nil.
	Hostname hostnameSyscall

	// Cgroups is the agent's delegated cgroup subtree from [SetupCgroups]:
	// commands start in its commands group and PrepareSuspend freezes the
	// user's groups. nil: commands stay in the agent's group and
	// PrepareSuspend answers FAILED_PRECONDITION (an agent whose cgroup
	// setup failed, or a test).
	Cgroups *Cgroups
}

// Service implements guestv1.GuestServer. Construct with [New].
type Service struct {
	guestv1.UnimplementedGuestServer

	log     *slog.Logger
	version string

	uid, gid    int
	noSetGroups bool
	groupFile   string // group(5) file the user's groups are resolved from
	homeDir     string // configured home root, also HOME and cwd base for execs
	homeRoot    *os.Root
	tmpRoot     *os.Root

	files      fileOps
	ssh        sshInstaller // serializes authorized_keys updates; host key path
	environ    *environStore
	freezer    *freezerState
	syncDir    func(*os.File) error
	syncFile   func(*os.File) error
	closeRoots func() error
	calls      guestCalls // guest-call channel, owned by calls.go

	// Memory suspend and resume (suspend.go): the cgroup commands start in
	// (nil: the agent's own) and the network move of Resumed.
	cgroups *Cgroups
	network networkMover

	// SetHostname state, owned by hostname.go.
	hostnameMu  sync.Mutex // serializes SetHostname: one fixed temp file
	hostnameSys hostnameSyscall
	etcDir      string
	// healthPort is the port of the health listener (health.go), which Ping
	// reports; 0 while there is none.
	healthPort atomic.Uint32

	// OpenPort state, owned by openport.go: the streams open now, their
	// bound, and the dialer (a per-service seam for tests).
	portStreams atomic.Int32
	portLimit   int32
	dialContext func(ctx context.Context, network, address string) (net.Conn, error)

	// Desktop state, owned by desktop.go: desktopMu serializes
	// EnsureDesktop so racing callers cannot double-start the unit;
	// desktopUnitFile is the image's desktop unit file and desktopAddr
	// the loopback noVNC probe. runSystemctl is a per-service seam for
	// tests.
	desktopMu       sync.Mutex
	desktopUnitFile string
	desktopAddr     string
	runSystemctl    func(ctx context.Context, args ...string) (stdout string, exitCode int, err error)
	// Browser view (desktop.go): its unit file, noVNC probe address and
	// the root-written profile file; browserViews is whether the image has
	// the unit, decided once so Ping touches no filesystem.
	browserUnitFile    string
	browserAddr        string
	browserProfileFile string
	browserViews       atomic.Bool

	// Detached-process registry and state, owned by process.go. procs maps
	// server-chosen process ids to their live or recovered entries;
	// procDir is the pinned no-follow handle on <home>/.bbraft/processes.
	// groupScan and killProve are per-service seams for the kill machinery
	// (the /proc group scan and the SIGKILL proof bound): supervisors
	// deliberately outlive RPCs and Shutdown, so test injection lives on
	// the service, never in shared package state. procFS is the seam table
	// for the process-state filesystem and signaling calls; nil fields use
	// the real syscall.
	procMu        sync.Mutex
	procs         map[uint32]*detachedProc
	procDir       *os.File
	procDirClosed bool
	procStopping  bool // Quiesce ran: no new detached process starts
	groupScan     func(pgid int, includeZombies bool) bool
	killProve     time.Duration
	preSignal     func()
	procFS        procFS
	groups        groupWatcher                    // shared scan of the detached processes' groups
	listGroups    func() (map[int]struct{}, bool) // seam for tests; nil: liveGroupSet

	// sampler serves ListProcesses and Stats (procstat_rpc.go).
	sampler *procstat.Sampler
}

// New builds a Service and opens the confinement roots. Call
// [Service.Shutdown] when done.
func New(cfg Config) (*Service, error) {
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	if cfg.Version == "" {
		cfg.Version = "dev"
	}
	if cfg.UID == 0 {
		cfg.UID = 1000
	}
	if cfg.GID == 0 {
		cfg.GID = 1000
	}
	for _, id := range []struct {
		name string
		val  int
	}{{"UID", cfg.UID}, {"GID", cfg.GID}} {
		if id.val < 1 || id.val > maxID {
			return nil, fmt.Errorf("guest: %s %d out of range 1..%d", id.name, id.val, maxID)
		}
	}
	if cfg.HomeRoot == "" {
		cfg.HomeRoot = homeSpec
	}
	if cfg.TmpRoot == "" {
		cfg.TmpRoot = tmpSpec
	}
	if cfg.DefaultLease <= 0 {
		cfg.DefaultLease = 2 * time.Minute
	}
	if cfg.DefaultLease > maxLease {
		return nil, fmt.Errorf("guest: DefaultLease %s exceeds the maximum %s", cfg.DefaultLease, maxLease)
	}
	if cfg.WatchdogRetry <= 0 {
		cfg.WatchdogRetry = 5 * time.Second
	}
	if cfg.GroupFile == "" {
		cfg.GroupFile = "/etc/group"
	}
	if cfg.SSHHostKeyFile == "" {
		cfg.SSHHostKeyFile = defaultSSHHostKeyFile
	}
	cfg.EnvDir = cmp.Or(cfg.EnvDir, session.DefaultDir)
	if cfg.EnvMounter == nil {
		cfg.EnvMounter = tmpfsMounter{}
	}
	homeRoot, err := os.OpenRoot(cfg.HomeRoot)
	if err != nil {
		return nil, err
	}
	tmpRoot, err := os.OpenRoot(cfg.TmpRoot)
	if err != nil {
		homeRoot.Close()
		return nil, err
	}
	if cfg.Freezer == nil {
		cfg.Freezer, err = newIoctlFreezer("/")
		if err != nil {
			homeRoot.Close()
			tmpRoot.Close()
			return nil, err
		}
	}
	fz := newFreezerState(cfg.Freezer, cfg.DefaultLease, cfg.WatchdogRetry, cfg.Log)
	fz.kernel = linuxKernel{procRoot: "/proc"}
	if cfg.Cgroups != nil {
		fz.cgroups = cfg.Cgroups
		if pending := cfg.Cgroups.pending; len(pending) > 0 {
			// An earlier agent left these frozen and SetupCgroups could
			// not thaw them: the watchdog retries until they thaw.
			cfg.Log.Warn("cgroups left frozen by an earlier agent; the watchdog retries the thaw", "groups", pending)
			fz.mu.Lock()
			fz.holdOrphanedLocked(pending)
			fz.mu.Unlock()
			cfg.Cgroups.pending = nil
		}
	}
	if cfg.SyncDir == nil {
		cfg.SyncDir = func(d *os.File) error { return d.Sync() }
	}
	if cfg.SyncFile == nil {
		cfg.SyncFile = func(f *os.File) error { return f.Sync() }
	}
	svc := &Service{
		log:                cfg.Log,
		version:            cfg.Version,
		uid:                cfg.UID,
		gid:                cfg.GID,
		noSetGroups:        cfg.NoSetGroups,
		groupFile:          cfg.GroupFile,
		homeDir:            cfg.HomeRoot,
		homeRoot:           homeRoot,
		tmpRoot:            tmpRoot,
		ssh:                sshInstaller{gate: newSSHGate(), hostKeyFile: cfg.SSHHostKeyFile},
		freezer:            fz,
		cgroups:            cfg.Cgroups,
		network:            newHostNetwork(),
		syncDir:            cfg.SyncDir,
		syncFile:           cfg.SyncFile,
		portLimit:          maxPortStreams,
		dialContext:        (&net.Dialer{}).DialContext,
		hostnameSys:        cmp.Or[hostnameSyscall](cfg.Hostname, kernelHostname{}),
		etcDir:             cmp.Or(cfg.EtcDir, defaultEtcDir),
		desktopUnitFile:    defaultDesktopUnitFile,
		desktopAddr:        defaultDesktopAddr,
		runSystemctl:       execSystemctl,
		browserUnitFile:    defaultBrowserUnitFile,
		browserAddr:        defaultBrowserAddr,
		browserProfileFile: defaultBrowserProfileFile,
		procs:              map[uint32]*detachedProc{},
		sampler:            procstat.New(procstat.Config{Log: cfg.Log}),
		closeRoots: sync.OnceValue(func() error {
			return errors.Join(homeRoot.Close(), tmpRoot.Close())
		}),
	}
	svc.refreshBrowserViews()
	svc.environ = &environStore{
		dir:     cfg.EnvDir,
		uid:     cfg.UID,
		gid:     cfg.GID,
		mounter: cfg.EnvMounter,
		log:     cfg.Log,
		gate:    newSSHGate(),
	}
	if cfg.ForceFileHelper || os.Geteuid() != cfg.UID || os.Getegid() != cfg.GID {
		// The agent is not the sandbox user (production root): every file
		// operation runs in a credential-dropped helper so the kernel
		// enforces the user's access. Tests can force this path even when
		// the process already owns the files.
		helper, err := newHelperFiles(homeRoot, tmpRoot, cfg.UID, cfg.GID, svc.credential)
		if err != nil {
			homeRoot.Close()
			tmpRoot.Close()
			return nil, err
		}
		svc.files, svc.environ.home = helper, helper
	} else {
		files := newFileServer(homeRoot, tmpRoot, cfg.SyncDir, cfg.Log)
		svc.files, svc.environ.home = files, files
	}
	// Rebuild the detached-process registry from the durable records:
	// unfinished processes recover as LOST, finished ones stay EXITED.
	svc.initProcesses()
	svc.environ.recoverStore()
	return svc, nil
}

// Register adds the service to a gRPC server.
func (s *Service) Register(g *grpc.Server) { guestv1.RegisterGuestServer(g, s) }

// Quiesce is the first half of Shutdown, for an agent that stops its gRPC
// server before it closes the service: it thaws the guest — an exiting agent
// must never leave it frozen — retrying failed thaws on the watchdog cadence
// until ctx ends, refuses new freezes and new detached processes (StartProcess
// answers UNAVAILABLE before it creates anything) and ends the Calls stream,
// so that a graceful stop does not wait for it. The roots and the process
// directory stay open for the calls that are still running. If the thaw never
// succeeds it returns an error and the watchdog stays armed, as Shutdown
// documents. Calling it again is harmless.
func (s *Service) Quiesce(ctx context.Context) error {
	thawErr := s.freezer.shutdown(ctx)
	if !s.freezer.isClosed() {
		return thawErr
	}
	s.procMu.Lock()
	s.procStopping = true
	s.procMu.Unlock()
	// The Calls stream lasts as long as the node keeps it open: end it here
	// so a graceful stop of the server does not wait for it.
	s.calls.shutdown()
	return thawErr
}

// Shutdown thaws the guest if it is still frozen (see [Service.Quiesce]) and
// then closes the confinement roots. Detached processes are deliberately left
// running with their supervisor goroutines alive: they are independent of the
// service's lifetime, and their exit records must still land durably. If
// Shutdown gives up with the guest still frozen, the watchdog stays armed so
// the guest thaws by itself, and it returns an error; the caller must keep the
// process alive after that error, or the watchdog dies with it and the guest
// stays frozen. Passing context.Background() makes Shutdown wait for the thaw
// instead. An agent with a gRPC server calls Quiesce first, stops the server
// and only then Shutdown, so that no call finds the roots closed.
func (s *Service) Shutdown(ctx context.Context) error {
	thawErr := s.Quiesce(ctx)
	if !s.freezer.isClosed() {
		// The thaw failed: keep the confinement roots and the freezer open
		// so the watchdog's retries and outstanding handlers stay valid.
		// Closing them here would break the very recovery path that keeps
		// the guest from staying frozen.
		return thawErr
	}
	closeProcState := sync.OnceValue(func() error {
		// Outstanding supervisors keep their own per-process handles; this
		// releases only the shared directory pin.
		s.procMu.Lock()
		defer s.procMu.Unlock()
		s.procDirClosed = true
		if s.procDir == nil {
			return nil
		}
		err := s.procDir.Close()
		s.procDir = nil
		return err
	})
	return errors.Join(thawErr, s.closeRoots(), closeProcState())
}

// Ping answers the guest's readiness and health probe, naming the port of the
// health listener (see StartHealth) and the environment revision in force. It
// touches no filesystem and writes no logs, so it keeps answering while the
// root filesystem is frozen.
func (s *Service) Ping(context.Context, *guestv1.PingRequest) (*guestv1.PingResponse, error) {
	return &guestv1.PingResponse{
		Version:             s.version,
		HealthPort:          s.healthPort.Load(),
		EnvironmentRevision: s.environ.revision.Load(),
		DesktopViews:        s.browserViews.Load(),
	}, nil
}

// freezerState is the in-memory freeze bookkeeping. Nothing here touches
// the filesystem: the guest must keep serving (Thaw above all) while its
// root filesystem is frozen, and the handlers log nothing between a
// successful freeze and a successful thaw, so nothing can block on the
// frozen filesystem.
type freezerState struct {
	log           *slog.Logger
	freezer       Freezer
	defaultLease  time.Duration
	watchdogRetry time.Duration

	// kernel holds the kernel calls of PrepareSuspend and Resumed.
	kernel kernelOps
	// cgroups freezes the user's groups for PrepareSuspend (suspend.go);
	// nil when the commands cgroup could not be set up.
	cgroups cgroupFreezer

	mu         sync.Mutex
	frozen     bool // a lease is held (Freeze or PrepareSuspend)
	fsThawed   bool // the lease is held but its file system freeze is undone already
	prepared   bool // the lease is PrepareSuspend's
	cgFrozen   []string
	kvmInUse   bool // PrepareSuspend's answer, repeated while prepared
	closing    bool // Shutdown began; new freezes are refused
	closed     bool // Shutdown thawed and closed; no new freeze may start
	leaseToken string
	leaseEnd   time.Time
	watchdog   *time.Timer
	thawFails  int
	closeErr   error
	gen        uint64 // lease generation; stale watchdog callbacks no-op
}
