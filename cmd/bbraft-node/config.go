// Configuration for bbraft-node: flags with BBRAFT_* environment fallback,
// token loading, the server address rule (plaintext or TLS) and host capacity
// detection.
package main

import (
	"cmp"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/node"
	nodenet "github.com/nathabonfim59/bamboo-raft/internal/node/net"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3"
	"github.com/nathabonfim59/bamboo-raft/internal/overcommit"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	defaultServerAddr = "127.0.0.1:7701"
	defaultDataDir    = "/var/lib/bbraft"
	defaultImageDir   = "/var/lib/bbraft/images"

	defaultBootTimeout      = 2 * time.Minute
	defaultReserveVCPUs     = 1
	defaultReserveMemoryMiB = 1024
	defaultReserveDiskGiB   = 1
	defaultOvercommit       = 1.0

	// Production VM networking is always TAP on a per-node bridge; the
	// user-mode network is the explicit dev/test fallback.
	networkModeTap  = "tap"
	networkModeUser = "user"

	// defaultNetworkBridge is the per-node bridge the manager creates when
	// absent. It is a harmless built-in default: the dev/test user mode does
	// not treat it as operator-supplied configuration.
	defaultNetworkBridge = "bbraft0"

	// defaultNetworkResolvers are public unicast resolvers handed to guests;
	// the operator overrides them when the host must use different ones.
	defaultNetworkResolvers = "1.1.1.1,9.9.9.9"

	// maxGuestResolvers is QEMU's limit: the direct-boot ip= parameter takes
	// at most two IPv4 nameservers, so more are refused at the CLI boundary
	// even though nodenet.Config could carry more.
	maxGuestResolvers = 2

	// networkStateDirName is the nodenet state directory below the node data
	// dir. It holds one allocation record per sandbox and must stay on the
	// node's own filesystem.
	networkStateDirName = "net"

	// maxTokenBytes bounds a token from file or environment; real tokens
	// are short, so anything larger is a configuration mistake, not a
	// secret.
	maxTokenBytes = 8192

	// maxCAFileBytes bounds the TLS CA bundle read from
	// -server.tls-ca-file; a real bundle is a few KiB.
	maxCAFileBytes = 1 << 20

	// meminfoPath is the procfs file host memory is read from.
	meminfoPath = "/proc/meminfo"

	// defaultChunkCacheBytes is the local chunk cache cap: 8 GiB. Zero
	// disables the cache.
	defaultChunkCacheBytes = uint64(8 << 30)

	// defaultJailQEMUBinary is the Debian QEMU the jailer stages.
	defaultJailQEMUBinary = "/usr/bin/qemu-system-x86_64"
	// defaultJailToolBinary is the trusted qemu-img the jailer stages for
	// image tools (node.DefaultJailToolBinary).
	defaultJailToolBinary = "/usr/bin/qemu-img"
)

// options is the parsed command line. It never holds the node token; the S3
// secret is held only inside s3.Config, whose String and LogValue redact it,
// so no dump or log line prints it.
type options struct {
	serverAddr string
	nodeID     string
	tokenFile  string
	// Link TLS: serverTLS enables it, serverTLSCAFile and
	// serverTLSServerName refine verification, and tlsConfig is the client
	// configuration built once at startup (nil: plaintext).
	serverTLS           bool
	serverTLSCAFile     string
	serverTLSServerName string
	tlsConfig           *tls.Config
	dataDir             string
	imageDir            string
	defaultImage        string
	cpuModel            string
	cpuNested           string
	cpuFeatures         []string
	cpuAllowHost        bool
	bootTimeout         time.Duration

	// Phase 2 object store: the resolved -s3.* values (off when
	// s3Configured is false) and the local chunk cache cap.
	s3Config        s3.Config
	s3Configured    bool
	chunkCacheBytes uint64

	// Phase 4 command output: the disk space the output journals may use, of
	// all sandboxes and of one (0: a quarter).
	outputJournalMax           uint64
	outputJournalMaxPerSandbox uint64

	// consoleLogMax is the disk space of one VM's serial console log.
	consoleLogMax uint64

	// Phase 5 memory snapshots: the bytes the snapshot files may hold in all;
	// 0 keeps the feature off.
	memorySnapshotsMax uint64

	// inspectorsMax is -node.inspectors-max (Phase 7): the snapshot
	// inspectors the node holds at once; 0 turns them off.
	inspectorsMax uint

	// vsockKickFix is -node.vsock-kick-fix (Phase 7): auto, present or absent,
	// what the node says of its host kernel's vhost_vsock fix.
	vsockKickFix string

	// Phase 2b lazy restore: background fetch parallelism, the bound on a
	// chunk the guest waits for, the read-order window and QEMU's NBD
	// reconnect delay.
	lazyFetchParallel    int
	lazyFetchTimeout     time.Duration
	readOrderWindow      time.Duration
	lazyReconnectSeconds uint

	// selfFenceSeconds is -node.self-fence-seconds: 0 turns the self-fence
	// off, otherwise every VM stops after that much server-link silence.
	selfFenceSeconds uint

	capacityVCPUs     uint64
	capacityMemoryMiB uint64
	capacityDiskGiB   uint64
	reserveVCPUs      uint64
	reserveMemoryMiB  uint64
	reserveDiskGiB    uint64
	cpuOvercommit     float64
	memoryOvercommit  float64
	diskOvercommit    float64

	// VM networking. The mode is networkModeTap (production) or
	// networkModeUser (the explicit dev/test fallback); networking() turns
	// the rest into a validated nodenet.Config.
	networkMode       string
	networkBridge     string
	networkPrefix     string
	networkGateway    string
	networkResolvers  string
	networkManagement string
	sshIngressAddr    string
	sshIngressIface   string
	sshPortRange      string
	rawPortRange      string

	// aiproxy is the relay from guests to the AI proxy (tap mode only).
	aiproxy aiproxyFlags

	// vsockCIDRange is -node.vsock-cid-range as given; vsockMinCID and
	// vsockMaxCID are its parsed bounds. Both stay zero when the flag is
	// empty, which leaves the Manager's default range in place.
	vsockCIDRange string
	vsockMinCID   uint32
	vsockMaxCID   uint32

	// Phase 3: OpenPort stream caps, the mark of node-originated guest
	// connections (portMarkText as given, portMark parsed) and the health
	// probe period.
	portStreamsPerVM uint64
	portStreams      uint64
	portMarkText     string
	portMark         uint32
	healthInterval   time.Duration

	// Jailed QEMU (tap mode). jail() turns these into a validated plan.
	jailUIDRange    string
	jailCgroup      string
	jailQEMUBinary  string
	jailToolBinary  string
	jailFirmware    string
	jailLibraryDirs string
	jailIODevice    string
	jailIOReadBPS   uint64
	jailIOWriteBPS  uint64
	jailIOReadIOPS  uint64
	jailIOWriteIOPS uint64

	// supplied records flags set explicitly or through their BBRAFT_*
	// variable. networking() uses it to refuse operator-supplied TAP/SSH
	// settings in the dev/test user mode while letting built-in defaults
	// through.
	supplied map[string]bool
}

// envName maps a flag name to its BBRAFT_* variable: dots and dashes become
// underscores, upper-cased (parkana style).
func envName(flagName string) string {
	rep := strings.NewReplacer(".", "_", "-", "_")
	return "BBRAFT_" + strings.ToUpper(rep.Replace(flagName))
}

// parseFlags fills options from flags and environment. Flags always win: an
// env value is parsed only for a flag the command line did not set, so a
// malformed env var cannot break an explicit override.
//
// Network flags are only syntax-checked here (mode name, address and port
// range forms). Completeness — a full tap configuration or a clean dev/test
// user mode — is networking()'s job, because that is the boundary the startup
// wiring calls before the manager exists.
func parseFlags(args []string, out io.Writer, lookupEnv func(string) (string, bool), hostname func() (string, error)) (*options, error) {
	fs := flag.NewFlagSet("bbraft-node", flag.ContinueOnError)
	fs.SetOutput(out)

	var o options
	fs.StringVar(&o.serverAddr, "server.addr", defaultServerAddr,
		"control-plane node port as host:port; plaintext keeps the host to localhost, a loopback or a private IP, -server.tls allows any host (env BBRAFT_SERVER_ADDR)")
	fs.BoolVar(&o.serverTLS, "server.tls", false,
		"dial the server over TLS 1.3, verified against the system roots or -server.tls-ca-file (env BBRAFT_SERVER_TLS)")
	fs.StringVar(&o.serverTLSCAFile, "server.tls-ca-file", "",
		"PEM CA bundle that signed the server certificate, for a private CA; empty uses the system roots (env BBRAFT_SERVER_TLS_CA_FILE)")
	fs.StringVar(&o.serverTLSServerName, "server.tls-server-name", "",
		"certificate name verified against the server; empty uses the host part of -server.addr (env BBRAFT_SERVER_TLS_SERVER_NAME)")
	fs.StringVar(&o.nodeID, "node.id", "",
		"node id reported to the server; empty uses the hostname (env BBRAFT_NODE_ID)")
	fs.StringVar(&o.tokenFile, "node.token-file", "",
		"file holding the raw node token: a regular file, mode 0600 or stricter (env BBRAFT_NODE_TOKEN_FILE; BBRAFT_NODE_TOKEN is the fallback)")
	fs.StringVar(&o.dataDir, "node.data-dir", defaultDataDir,
		"writable node state root: lock, VM disks and control sockets (env BBRAFT_NODE_DATA_DIR)")
	fs.StringVar(&o.imageDir, "node.image-dir", defaultImageDir,
		"read-only root of verified image versions (env BBRAFT_NODE_IMAGE_DIR)")
	fs.StringVar(&o.defaultImage, "node.default-image", "",
		"image id for requests that name none; empty uses the first verified image, sorted by id (env BBRAFT_NODE_DEFAULT_IMAGE)")
	fs.StringVar(&o.cpuModel, "node.cpu-model", qemu.DefaultCPUModel,
		"fixed named QEMU CPU model; max is refused, host requires -node.cpu-allow-host (env BBRAFT_NODE_CPU_MODEL)")
	fs.StringVar(&o.cpuNested, "node.cpu-nested", "auto",
		"nested virtualization passed to guests: auto (vmx on GenuineIntel hosts, none otherwise), on (require it) or off (env BBRAFT_NODE_CPU_NESTED)")
	var cpuFeatures string
	fs.StringVar(&cpuFeatures, "node.cpu-features", "",
		"extra QEMU CPU feature toggles, comma-separated +name/-name (e.g. -vmx-apicv-vid); vmx/svm belong to -node.cpu-nested; enforce still applies (env BBRAFT_NODE_CPU_FEATURES)")
	fs.BoolVar(&o.cpuAllowHost, "node.cpu-allow-host", false,
		"dev/test opt-in: permits -node.cpu-model=host exactly (max stays refused); never enable in production (env BBRAFT_NODE_CPU_ALLOW_HOST)")
	fs.DurationVar(&o.bootTimeout, "node.boot-timeout", defaultBootTimeout,
		"bound on one VM boot, from create or start until the guest answers Ping, not counting a snapshot copy or restore (env BBRAFT_NODE_BOOT_TIMEOUT)")
	fs.Uint64Var(&o.capacityVCPUs, "node.capacity-vcpus", 0,
		"vCPUs offered to sandboxes; 0 detects host CPUs and deducts the reserve (env BBRAFT_NODE_CAPACITY_VCPUS)")
	fs.Uint64Var(&o.capacityMemoryMiB, "node.capacity-memory-mib", 0,
		"MiB of memory offered to sandboxes; 0 detects MemTotal and deducts the reserve (env BBRAFT_NODE_CAPACITY_MEMORY_MIB)")
	fs.Uint64Var(&o.capacityDiskGiB, "node.capacity-disk-gib", 0,
		"GiB of disk offered to sandboxes; 0 measures free space under the data dir and deducts the reserve (env BBRAFT_NODE_CAPACITY_DISK_GIB)")
	fs.Uint64Var(&o.reserveVCPUs, "node.reserve-vcpus", defaultReserveVCPUs,
		"vCPUs kept for the host; deducted only from detected capacity (env BBRAFT_NODE_RESERVE_VCPUS)")
	fs.Uint64Var(&o.reserveMemoryMiB, "node.reserve-memory-mib", defaultReserveMemoryMiB,
		"MiB of memory kept for the host; deducted only from detected capacity (env BBRAFT_NODE_RESERVE_MEMORY_MIB)")
	fs.Uint64Var(&o.reserveDiskGiB, "node.reserve-disk-gib", defaultReserveDiskGiB,
		"GiB of disk kept for the host; deducted only from detected capacity (env BBRAFT_NODE_RESERVE_DISK_GIB)")
	fs.Float64Var(&o.cpuOvercommit, "node.cpu-overcommit", defaultOvercommit,
		"multiplier for detected host vCPUs before the reserve; finite and >0 (env BBRAFT_NODE_CPU_OVERCOMMIT)")
	fs.Float64Var(&o.memoryOvercommit, "node.memory-overcommit", defaultOvercommit,
		"multiplier for detected host memory before the reserve; finite and >0 (env BBRAFT_NODE_MEMORY_OVERCOMMIT)")
	fs.Float64Var(&o.diskOvercommit, "node.disk-overcommit", defaultOvercommit,
		"multiplier for detected free disk (and live disk promise) before the reserve; finite and >0 (env BBRAFT_NODE_DISK_OVERCOMMIT)")
	fs.StringVar(&o.networkMode, "node.network-mode", networkModeTap,
		"VM networking: tap (production, requires a complete network configuration) or user (dev/test fallback that refuses TAP settings) (env BBRAFT_NODE_NETWORK_MODE)")
	fs.StringVar(&o.networkBridge, "node.network-bridge", defaultNetworkBridge,
		"per-node bridge carrying every VM TAP; created when absent (env BBRAFT_NODE_NETWORK_BRIDGE)")
	fs.StringVar(&o.networkPrefix, "node.network-prefix", "",
		"private IPv4 range guests are allocated from, /8 to /30; required in tap mode (env BBRAFT_NODE_NETWORK_PREFIX)")
	fs.StringVar(&o.networkGateway, "node.network-gateway", "",
		"node address inside node.network-prefix and the guests' default gateway; required in tap mode (env BBRAFT_NODE_NETWORK_GATEWAY)")
	fs.StringVar(&o.networkResolvers, "node.network-resolvers", defaultNetworkResolvers,
		"public IPv4 DNS resolvers for guests, comma-separated, at most two (QEMU ip= limit) (env BBRAFT_NODE_NETWORK_RESOLVERS)")
	fs.StringVar(&o.networkManagement, "node.network-management", "",
		"networks guests must never reach, comma-separated IPv4 prefixes (for example a tailnet) (env BBRAFT_NODE_NETWORK_MANAGEMENT)")
	fs.StringVar(&o.sshIngressAddr, "node.ssh-ingress-addr", "",
		"node address SSH ingress ports are published on; required in tap mode (env BBRAFT_NODE_SSH_INGRESS_ADDR)")
	fs.StringVar(&o.sshIngressIface, "node.ssh-ingress-iface", "",
		"host interface SSH ingress is bound to; optional here, the production role requires it (env BBRAFT_NODE_SSH_INGRESS_IFACE)")
	fs.StringVar(&o.sshPortRange, "node.ssh-port-range", "",
		"inclusive SSH ingress port pool as min-max, for example 22000-22999; required in tap mode (env BBRAFT_NODE_SSH_PORT_RANGE)")
	fs.StringVar(&o.rawPortRange, "node.raw-port-range", "",
		"inclusive pool of TCP/UDP ports published to guests on the SSH ingress address, as min-max, for example 23000-23999; must not overlap node.ssh-port-range; empty disables raw ports (env BBRAFT_NODE_RAW_PORT_RANGE)")
	registerAIProxyFlags(fs, &o.aiproxy)

	fs.StringVar(&o.jailUIDRange, "node.jail-uid-range", "",
		"inclusive host uid range min-max, the jailer's pool: one uid per jailed VM, probe or tool attempt; required in tap mode (env BBRAFT_NODE_JAIL_UID_RANGE)")
	fs.StringVar(&o.jailCgroup, "node.jail-cgroup", "",
		"delegated cgroup v2 directory for jailed processes: <service cgroup>/vms; required in tap mode (env BBRAFT_NODE_JAIL_CGROUP)")
	fs.StringVar(&o.jailQEMUBinary, "node.jail-qemu-binary", defaultJailQEMUBinary,
		"trusted root-owned QEMU executable staged into every jail (env BBRAFT_NODE_JAIL_QEMU_BINARY)")
	fs.StringVar(&o.jailToolBinary, "node.jail-tool-binary", defaultJailToolBinary,
		"trusted root-owned qemu-img staged into every image-tool jail (env BBRAFT_NODE_JAIL_TOOL_BINARY)")
	fs.StringVar(&o.jailFirmware, "node.jail-firmware", "",
		"comma-separated trusted firmware files staged read-only into every jail (env BBRAFT_NODE_JAIL_FIRMWARE)")
	fs.StringVar(&o.jailLibraryDirs, "node.jail-library-dirs", "",
		"comma-separated trusted directories searched for QEMU's ELF libraries; empty uses the Debian multiarch defaults (env BBRAFT_NODE_JAIL_LIBRARY_DIRS)")
	fs.StringVar(&o.jailIODevice, "node.jail-io-device", "",
		"MAJ:MIN of the whole disk holding the data and image dirs, bounded per VM by io.max; required in tap mode (env BBRAFT_NODE_JAIL_IO_DEVICE)")
	fs.Uint64Var(&o.jailIOReadBPS, "node.jail-io-read-bps", 0, "per-VM read bytes/s limit; 0 omits it (env BBRAFT_NODE_JAIL_IO_READ_BPS)")
	fs.Uint64Var(&o.jailIOWriteBPS, "node.jail-io-write-bps", 0, "per-VM write bytes/s limit; 0 omits it (env BBRAFT_NODE_JAIL_IO_WRITE_BPS)")
	fs.Uint64Var(&o.jailIOReadIOPS, "node.jail-io-read-iops", 0, "per-VM read IOPS limit; 0 omits it (env BBRAFT_NODE_JAIL_IO_READ_IOPS)")
	fs.Uint64Var(&o.jailIOWriteIOPS, "node.jail-io-write-iops", 0, "per-VM write IOPS limit; 0 omits it (env BBRAFT_NODE_JAIL_IO_WRITE_IOPS)")

	// Phase 2 object store: the same -s3.* flags every binary registers, and
	// the node's local chunk cache cap (implemented in M2).
	s3Flags := s3.RegisterFlags(fs)
	fs.Uint64Var(&o.chunkCacheBytes, "node.chunk-cache-bytes", defaultChunkCacheBytes,
		"local chunk cache cap in bytes under node.data-dir; 0 disables it (env BBRAFT_NODE_CHUNK_CACHE_BYTES)")
	fs.Uint64Var(&o.outputJournalMax, "node.output-journal-max", node.DefaultOutputJournalMax,
		"disk space in bytes under node.data-dir for command output the server has not collected yet (env BBRAFT_NODE_OUTPUT_JOURNAL_MAX)")
	fs.Uint64Var(&o.outputJournalMaxPerSandbox, "node.output-journal-max-per-sandbox", 0,
		"one sandbox's share of node.output-journal-max in bytes; 0 means a quarter (env BBRAFT_NODE_OUTPUT_JOURNAL_MAX_PER_SANDBOX)")
	fs.Uint64Var(&o.consoleLogMax, "node.console-log-max", node.DefaultConsoleLogMax,
		"disk space in bytes of each VM's serial console log; the oldest output goes first (env BBRAFT_NODE_CONSOLE_LOG_MAX)")
	fs.Uint64Var(&o.memorySnapshotsMax, "node.memory-snapshots-max", 0,
		"disk space in bytes under node.data-dir the memory snapshots of suspended sandboxes may hold in all; 0 turns memory snapshots off (env BBRAFT_NODE_MEMORY_SNAPSHOTS_MAX)")
	fs.UintVar(&o.inspectorsMax, "node.inspectors-max", node.DefaultInspectorsMax,
		fmt.Sprintf("snapshot inspectors (one CPU and 512 MiB each) the node holds at once, 0..%d; 0 turns them off (env BBRAFT_NODE_INSPECTORS_MAX)", node.MaxInspectors))
	fs.StringVar(&o.vsockKickFix, "node.vsock-kick-fix", node.VsockKickFixAuto,
		"whether the host kernel has Linux commit bb52825eddec (vhost_vsock, first in Linux 7.4): auto reads it from the kernel release, present or absent says so; only reported, the ring fill covers a host without it (env BBRAFT_NODE_VSOCK_KICK_FIX)")
	fs.IntVar(&o.lazyFetchParallel, "node.lazy-fetch-parallel", node.DefaultLazyFetchParallel,
		"background chunk fetches one lazy restore runs at once, 1..64 (env BBRAFT_NODE_LAZY_FETCH_PARALLEL)")
	fs.DurationVar(&o.lazyFetchTimeout, "node.lazy-fetch-timeout", node.DefaultLazyFetchTimeout,
		"how long a lazy restore retries a chunk the guest waits for before the VM fails, 10s..1h (env BBRAFT_NODE_LAZY_FETCH_TIMEOUT)")
	fs.DurationVar(&o.readOrderWindow, "node.read-order-window", node.DefaultReadOrderWindow,
		"how long a lazy restore records the guest's first reads before the background copy streams; 0 records nothing, at most 10m (env BBRAFT_NODE_READ_ORDER_WINDOW)")
	fs.UintVar(&o.lazyReconnectSeconds, "node.lazy-reconnect-seconds", node.DefaultLazyReconnectSeconds,
		"seconds QEMU keeps reconnecting a lost lazy restore export, 1..3600 (env BBRAFT_NODE_LAZY_RECONNECT_SECONDS)")
	fs.UintVar(&o.selfFenceSeconds, "node.self-fence-seconds", 0,
		"stop every running VM after this many seconds without a server link, 0 (off) or 30..3600 (env BBRAFT_NODE_SELF_FENCE_SECONDS)")
	fs.StringVar(&o.vsockCIDRange, "node.vsock-cid-range", "",
		"guest vsock CIDs are allocated from this inclusive MIN-MAX range, for example 3-999; empty uses the built-in default range, and two node processes on one host use different ranges to avoid allocating the same CID (env BBRAFT_NODE_VSOCK_CID_RANGE)")

	fs.Uint64Var(&o.portStreamsPerVM, "node.port-streams-per-vm", uint64(node.DefaultPortStreamsPerVM),
		fmt.Sprintf("open port streams allowed per VM, 1..%d (env BBRAFT_NODE_PORT_STREAMS_PER_VM)", node.MaxPortStreamsPerVM))
	fs.Uint64Var(&o.portStreams, "node.port-streams", uint64(node.DefaultPortStreams),
		"open port streams allowed per node; at least node.port-streams-per-vm (env BBRAFT_NODE_PORT_STREAMS)")
	fs.StringVar(&o.portMarkText, "node.port-mark", fmt.Sprintf("%#x", node.DefaultPortMark),
		"non-zero firewall mark (SO_MARK and conntrack mark) of the node's own connections to guests, decimal or 0x hex (env BBRAFT_NODE_PORT_MARK)")
	fs.DurationVar(&o.healthInterval, "node.health-interval", node.DefaultHealthInterval,
		fmt.Sprintf("period of the per-VM health probe, %s..%s (env BBRAFT_NODE_HEALTH_INTERVAL)", node.MinHealthInterval, node.MaxHealthInterval))

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	supplied := make(map[string]bool, fs.NFlag())
	fs.Visit(func(f *flag.Flag) { supplied[f.Name] = true })
	var envErrs []error
	fs.VisitAll(func(f *flag.Flag) {
		if supplied[f.Name] {
			return
		}
		v, ok := lookupEnv(envName(f.Name))
		if !ok {
			return
		}
		supplied[f.Name] = true
		if err := fs.Set(f.Name, v); err != nil {
			envErrs = append(envErrs, fmt.Errorf("%s: %w", envName(f.Name), err))
		}
	})
	if err := errors.Join(envErrs...); err != nil {
		return nil, err
	}
	o.supplied = supplied

	// The object store resolves like the node token: flags first, BBRAFT_S3_*
	// as the fallback, and the secret only from its variable or a 0600 file.
	// A malformed secret file stops startup; errors never print the secret.
	s3Cfg, s3Configured, err := s3Flags.Config(lookupEnv)
	if err != nil {
		return nil, fmt.Errorf("object store: %w", err)
	}
	o.s3Config, o.s3Configured = s3Cfg, s3Configured

	if strings.TrimSpace(o.nodeID) == "" {
		h, err := hostname()
		if err != nil || strings.TrimSpace(h) == "" {
			return nil, errors.New("node.id is empty and the hostname is unavailable; pass -node.id or set BBRAFT_NODE_ID")
		}
		o.nodeID = h
	}
	if err := checkServerAddr(o.serverAddr, o.serverTLS); err != nil {
		return nil, err
	}
	if !o.serverTLS && (o.serverTLSCAFile != "" || o.serverTLSServerName != "") {
		return nil, errors.New("-server.tls-ca-file and -server.tls-server-name need -server.tls")
	}
	if o.serverTLS {
		// Built once here so a bad CA stops startup before any manager
		// state exists, and the dialer never reads the file again.
		cfg, err := serverTLSConfig(o.serverAddr, o.serverTLSCAFile, o.serverTLSServerName)
		if err != nil {
			return nil, err
		}
		o.tlsConfig = cfg
	}
	if o.dataDir == "" {
		return nil, errors.New("node.data-dir must not be empty")
	}
	if o.imageDir == "" {
		return nil, errors.New("node.image-dir must not be empty")
	}
	if o.bootTimeout <= 0 {
		return nil, errors.New("node.boot-timeout must be positive")
	}
	if o.chunkCacheBytes > math.MaxInt64 {
		return nil, fmt.Errorf("node.chunk-cache-bytes %d exceeds %d", o.chunkCacheBytes, uint64(math.MaxInt64))
	}
	if o.memorySnapshotsMax > math.MaxInt64 {
		return nil, fmt.Errorf("node.memory-snapshots-max %d exceeds %d", o.memorySnapshotsMax, uint64(math.MaxInt64))
	}
	if o.inspectorsMax > node.MaxInspectors {
		return nil, fmt.Errorf("node.inspectors-max %d is outside 0..%d", o.inspectorsMax, node.MaxInspectors)
	}
	if o.vsockKickFix == "" {
		return nil, errors.New("node.vsock-kick-fix is empty: want auto, present or absent")
	}
	if err := node.ValidateVsockKickFix(o.vsockKickFix); err != nil {
		return nil, fmt.Errorf("node.vsock-kick-fix: %w", err)
	}
	if o.outputJournalMax == 0 {
		return nil, errors.New("node.output-journal-max must be positive")
	}
	if err := node.ValidateOutputJournal(o.outputJournalMax, o.outputJournalMaxPerSandbox); err != nil {
		return nil, fmt.Errorf("node.output-journal-max, node.output-journal-max-per-sandbox: %w", err)
	}
	if err := node.ValidateConsoleLogMax(o.consoleLogMax); err != nil {
		return nil, fmt.Errorf("node.console-log-max: %w", err)
	}
	if err := checkLazyFlags(&o); err != nil {
		return nil, err
	}
	if err := checkSelfFence(o.selfFenceSeconds); err != nil {
		return nil, err
	}
	minCID, maxCID, err := parseVSockCIDRange(o.vsockCIDRange)
	if err != nil {
		return nil, err
	}
	o.vsockMinCID, o.vsockMaxCID = minCID, maxCID
	if err := checkCPUModel(o.cpuModel, o.cpuAllowHost); err != nil {
		return nil, err
	}
	if _, err := qemu.ParseNestedMode(o.cpuNested); err != nil {
		return nil, err
	}
	features, err := qemu.ParseCPUFeatures(cpuFeatures)
	if err != nil {
		return nil, err
	}
	o.cpuFeatures = features
	if o.capacityVCPUs > math.MaxUint32 {
		return nil, fmt.Errorf("node.capacity-vcpus %d exceeds %d", o.capacityVCPUs, uint64(math.MaxUint32))
	}
	if o.reserveVCPUs > math.MaxUint32 {
		return nil, fmt.Errorf("node.reserve-vcpus %d exceeds %d", o.reserveVCPUs, uint64(math.MaxUint32))
	}
	for _, ratio := range []struct {
		name  string
		value float64
	}{
		{"node.cpu-overcommit", o.cpuOvercommit},
		{"node.memory-overcommit", o.memoryOvercommit},
		{"node.disk-overcommit", o.diskOvercommit},
	} {
		if err := overcommit.Validate(ratio.value); err != nil {
			return nil, fmt.Errorf("-%s: %w", ratio.name, err)
		}
	}
	if o.networkMode != networkModeTap && o.networkMode != networkModeUser {
		return nil, fmt.Errorf("node.network-mode %q: want %q or %q", o.networkMode, networkModeTap, networkModeUser)
	}
	if _, err := parseNetworkValues(&o); err != nil {
		return nil, err
	}
	if err := checkPhase3(&o); err != nil {
		return nil, err
	}
	if err := checkAIProxy(&o); err != nil {
		return nil, err
	}
	return &o, nil
}

// checkPhase3 validates the Phase 3 flags and parses -node.port-mark.
func checkPhase3(o *options) error {
	if o.portStreamsPerVM < 1 || o.portStreamsPerVM > uint64(node.MaxPortStreamsPerVM) {
		return fmt.Errorf("node.port-streams-per-vm %d is outside 1..%d", o.portStreamsPerVM, node.MaxPortStreamsPerVM)
	}
	if o.portStreams < o.portStreamsPerVM || o.portStreams > uint64(node.MaxPortStreams) {
		return fmt.Errorf("node.port-streams %d is outside node.port-streams-per-vm (%d)..%d", o.portStreams, o.portStreamsPerVM, node.MaxPortStreams)
	}
	mark, err := parsePortMark(o.portMarkText)
	if err != nil {
		return err
	}
	o.portMark = mark
	if o.healthInterval < node.MinHealthInterval || o.healthInterval > node.MaxHealthInterval {
		return fmt.Errorf("node.health-interval %s is outside %s..%s", o.healthInterval, node.MinHealthInterval, node.MaxHealthInterval)
	}
	return nil
}

// parsePortMark parses a non-zero 32-bit mark given in decimal or as 0x hex.
func parsePortMark(value string) (uint32, error) {
	digits, base := value, 10
	if rest, ok := strings.CutPrefix(strings.ToLower(value), "0x"); ok {
		digits, base = rest, 16
	}
	mark, err := strconv.ParseUint(digits, base, 32)
	if err != nil || digits == "" {
		return 0, fmt.Errorf("node.port-mark %q: want a non-zero 32-bit number, decimal or 0x hex", value)
	}
	if mark == 0 {
		return 0, fmt.Errorf("node.port-mark %q must not be zero", value)
	}
	return uint32(mark), nil
}

// networkValues is the parsed form of the network flags. A zero field means
// the operator did not supply a usable value; networking() decides whether
// that is complete enough for the selected mode.
type networkValues struct {
	prefix       netip.Prefix
	gateway      netip.Addr
	resolvers    []netip.Addr
	management   []netip.Prefix
	ingressAddr  netip.Addr
	ingressIface string
	sshPorts     nodenet.PortRange
	rawPorts     nodenet.PortRange
}

// parseNetworkValues syntax-checks every network flag without deciding
// whether the set is complete. It is called by parseFlags (so a malformed
// value fails at startup) and by networking() (which owns completeness and
// reuses the result).
func parseNetworkValues(o *options) (networkValues, error) {
	var v networkValues
	if s := o.networkPrefix; s != "" {
		p, err := netip.ParsePrefix(s)
		if err != nil || !p.Addr().Is4() || p.Addr().Is4In6() {
			return networkValues{}, fmt.Errorf("-node.network-prefix %q is not an IPv4 prefix such as 10.42.0.0/16", s)
		}
		v.prefix = p
	}
	if s := o.networkGateway; s != "" {
		a, err := netip.ParseAddr(s)
		if err != nil || !a.Is4() || a.Is4In6() {
			return networkValues{}, fmt.Errorf("-node.network-gateway %q is not an IPv4 address", s)
		}
		v.gateway = a
	}
	resolvers, err := parseAddrList("node.network-resolvers", o.networkResolvers, maxGuestResolvers)
	if err != nil {
		return networkValues{}, err
	}
	v.resolvers = resolvers
	management, err := parsePrefixList("node.network-management", o.networkManagement)
	if err != nil {
		return networkValues{}, err
	}
	v.management = management
	if s := o.sshIngressAddr; s != "" {
		a, err := netip.ParseAddr(s)
		if err != nil || !a.Is4() || a.Is4In6() {
			return networkValues{}, fmt.Errorf("-node.ssh-ingress-addr %q is not an IPv4 address", s)
		}
		v.ingressAddr = a
	}
	v.ingressIface = o.sshIngressIface
	if s := o.sshPortRange; s != "" {
		ports, err := parsePortRange("node.ssh-port-range", s)
		if err != nil {
			return networkValues{}, err
		}
		v.sshPorts = ports
	}
	if s := o.rawPortRange; s != "" {
		ports, err := parsePortRange("node.raw-port-range", s)
		if err != nil {
			return networkValues{}, err
		}
		v.rawPorts = ports
	}
	return v, nil
}

// parseAddrList splits a strict comma-separated IPv4 list. An empty value is
// an empty list; an empty entry, surrounding space or a non-IPv4 entry is a
// configuration error. maxLen bounds the list (QEMU's ip= parameter for
// resolvers); zero means no bound.
func parseAddrList(flagName, value string, maxLen int) ([]netip.Addr, error) {
	if value == "" {
		return nil, nil
	}
	parts := strings.Split(value, ",")
	if maxLen > 0 && len(parts) > maxLen {
		return nil, fmt.Errorf("-%s has %d entries; at most %d are supported", flagName, len(parts), maxLen)
	}
	out := make([]netip.Addr, 0, len(parts))
	for _, p := range parts {
		if p == "" || p != strings.TrimSpace(p) {
			return nil, fmt.Errorf("-%s %q: entries must be non-empty IPv4 addresses separated by commas without spaces", flagName, value)
		}
		a, err := netip.ParseAddr(p)
		if err != nil || !a.Is4() || a.Is4In6() {
			return nil, fmt.Errorf("-%s %q: entry %q is not an IPv4 address", flagName, value, p)
		}
		out = append(out, a)
	}
	return out, nil
}

// parsePrefixList splits a strict comma-separated IPv4 prefix list.
func parsePrefixList(flagName, value string) ([]netip.Prefix, error) {
	if value == "" {
		return nil, nil
	}
	parts := strings.Split(value, ",")
	out := make([]netip.Prefix, 0, len(parts))
	for _, p := range parts {
		if p == "" || p != strings.TrimSpace(p) {
			return nil, fmt.Errorf("-%s %q: entries must be non-empty IPv4 prefixes separated by commas without spaces", flagName, value)
		}
		prefix, err := netip.ParsePrefix(p)
		if err != nil || !prefix.Addr().Is4() || prefix.Addr().Is4In6() {
			return nil, fmt.Errorf("-%s %q: entry %q is not an IPv4 prefix", flagName, value, p)
		}
		out = append(out, prefix)
	}
	return out, nil
}

// parsePortRange parses an inclusive "min-max" port range given to flagName.
// Only decimal ports 1..65535 with min <= max are accepted; nodenet
// additionally refuses published ingress ports below 1024.
func parsePortRange(flagName, value string) (nodenet.PortRange, error) {
	lo, hi, ok := strings.Cut(value, "-")
	if !ok || lo == "" || hi == "" {
		return nodenet.PortRange{}, fmt.Errorf("-%s %q is not min-max, for example 22000-22999", flagName, value)
	}
	minPort, err := strconv.ParseUint(lo, 10, 16)
	if err != nil || minPort == 0 {
		return nodenet.PortRange{}, fmt.Errorf("-%s %q: minimum %q is not a port in 1..65535", flagName, value, lo)
	}
	maxPort, err := strconv.ParseUint(hi, 10, 16)
	if err != nil || maxPort == 0 {
		return nodenet.PortRange{}, fmt.Errorf("-%s %q: maximum %q is not a port in 1..65535", flagName, value, hi)
	}
	if minPort > maxPort {
		return nodenet.PortRange{}, fmt.Errorf("-%s %q: minimum %d is above maximum %d", flagName, value, minPort, maxPort)
	}
	return nodenet.PortRange{Min: uint16(minPort), Max: uint16(maxPort)}, nil
}

// parseVSockCIDRange parses -node.vsock-cid-range "MIN-MAX". An empty value
// leaves the Manager's built-in default range and returns zero bounds. Linux
// vsock reserves CIDs 0..2 and 2^32-1 is VMADDR_CID_ANY, so both bounds must
// stay inside the Manager's accepted range; the flag layer refuses them by
// name before normalizeConfig ever sees them.
func parseVSockCIDRange(value string) (uint32, uint32, error) {
	if value == "" {
		return 0, 0, nil
	}
	lo, hi, ok := strings.Cut(value, "-")
	if !ok || lo == "" || hi == "" {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q is not MIN-MAX, for example 3-999", value)
	}
	minCID, err := strconv.ParseUint(lo, 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q: minimum %q is not a decimal integer in 0..4294967295", value, lo)
	}
	maxCID, err := strconv.ParseUint(hi, 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q: maximum %q is not a decimal integer in 0..4294967295", value, hi)
	}
	if minCID < uint64(node.DefaultMinCID) {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q: minimum %d is below %d, the first CID Linux vsock does not reserve", value, minCID, node.DefaultMinCID)
	}
	if maxCID > uint64(node.DefaultMaxCID) {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q: maximum %d is above %d, which is VMADDR_CID_ANY rather than a guest CID", value, maxCID, node.DefaultMaxCID)
	}
	if minCID > maxCID {
		return 0, 0, fmt.Errorf("-node.vsock-cid-range %q: minimum %d is above maximum %d", value, minCID, maxCID)
	}
	return uint32(minCID), uint32(maxCID), nil
}

// networkPlan is the resolved VM networking for one node process: either a
// complete production TAP plan or the explicit dev/test user-mode fallback.
type networkPlan struct {
	// Mode is networkModeTap or networkModeUser.
	Mode string
	// Tap is the validated production configuration; nil in user mode.
	Tap *nodenet.Config
}

// networking is the single authoritative, fail-closed check of this node's VM
// networking configuration. The startup wiring must call it before the
// manager exists.
//
// In tap mode it requires the operator's guest prefix, gateway, SSH ingress
// address and SSH port range, then validates the whole nodenet.Config,
// including the state directory below the node data dir. The ingress
// interface stays optional here; the production role requires it. In user
// mode it returns no TAP plan and refuses any operator-supplied TAP or SSH
// setting, so the dev/test fallback is never reached with production
// configuration silently ignored.
func (o *options) networking() (networkPlan, error) {
	switch o.networkMode {
	case networkModeUser:
		// A local fixed array keeps package state immutable.
		for _, name := range [...]string{
			"node.network-bridge",
			"node.network-prefix",
			"node.network-gateway",
			"node.network-resolvers",
			"node.network-management",
			"node.ssh-ingress-addr",
			"node.ssh-ingress-iface",
			"node.ssh-port-range",
			"node.raw-port-range",
		} {
			if o.supplied[name] {
				return networkPlan{}, fmt.Errorf("-%s cannot be combined with -node.network-mode=%s: the dev/test user fallback never uses TAP or SSH ingress settings", name, networkModeUser)
			}
		}
		if o.aiproxy.forward != "" {
			return networkPlan{}, errAIProxyUserMode
		}
		return networkPlan{Mode: networkModeUser}, nil
	case networkModeTap:
	default:
		return networkPlan{}, fmt.Errorf("node.network-mode %q: want %q or %q", o.networkMode, networkModeTap, networkModeUser)
	}

	var missing []string
	if o.networkPrefix == "" {
		missing = append(missing, "-node.network-prefix")
	}
	if o.networkGateway == "" {
		missing = append(missing, "-node.network-gateway")
	}
	if o.sshIngressAddr == "" {
		missing = append(missing, "-node.ssh-ingress-addr")
	}
	if o.sshPortRange == "" {
		missing = append(missing, "-node.ssh-port-range")
	}
	if len(missing) > 0 {
		return networkPlan{}, fmt.Errorf("node.network-mode=tap requires %s; pass -node.network-mode=user only for unprivileged dev/test runs", strings.Join(missing, ", "))
	}
	values, err := parseNetworkValues(o)
	if err != nil {
		return networkPlan{}, err
	}
	cfg := nodenet.Config{
		Bridge:       o.networkBridge,
		Prefix:       values.prefix,
		Gateway:      values.gateway,
		Resolvers:    values.resolvers,
		Management:   values.management,
		IngressAddr:  values.ingressAddr,
		IngressIface: values.ingressIface,
		SSHPorts:     values.sshPorts,
		RawPorts:     values.rawPorts,
		StateDir:     filepath.Join(o.dataDir, networkStateDirName),
		PortMark:     o.portMark,
	}
	if o.aiproxy.forward != "" {
		cfg.ForwardPort = uint16(o.aiproxy.port)
	}
	if err := cfg.Validate(); err != nil {
		return networkPlan{}, fmt.Errorf("node networking: %w", err)
	}
	return networkPlan{Mode: networkModeTap, Tap: &cfg}, nil
}

// splitServerAddr splits host:port and checks the port range. The plaintext
// and TLS address rules differ only in which hosts they allow, so both share
// this parsing.
func splitServerAddr(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", fmt.Errorf("server.addr %q: %w", addr, err)
	}
	if host == "" {
		return "", fmt.Errorf("server.addr %q: a host is required; the wildcard address is not a usable server address", addr)
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return "", fmt.Errorf("server.addr %q: port %q is not a number in 1..65535", addr, port)
	}
	return host, nil
}

// checkServerAddr enforces the transport rule for the selected mode. A
// plaintext link must stay on loopback or a private network; with TLS the
// certificate authenticates the server, so any resolvable host is allowed.
// Both modes refuse the wildcard address, which names no server.
func checkServerAddr(addr string, useTLS bool) error {
	host, err := splitServerAddr(addr)
	if err != nil {
		return err
	}
	if useTLS {
		if ip, err := netip.ParseAddr(host); err == nil && ip.Unmap().IsUnspecified() {
			return fmt.Errorf("server.addr %q: the wildcard address is not a usable server address", addr)
		}
		return nil
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("server.addr %q: host %q is not a literal IP; plaintext links only allow localhost, a loopback or a private IP", addr, host)
	}
	ip = ip.Unmap() // ::ffff:8.8.8.8 must not smuggle a public address past the check
	if ip.IsUnspecified() {
		return fmt.Errorf("server.addr %q: the wildcard address is not a usable server address", addr)
	}
	if !ip.IsLoopback() && !ip.IsPrivate() {
		return fmt.Errorf("server.addr %q: host %s is not loopback or private; plaintext links must stay on loopback or a private network", addr, ip)
	}
	return nil
}

// serverTLSConfig builds the link's client configuration from the
// -server.tls* flags. It never disables verification and never presents a
// client certificate: the node authenticates to the server with its token.
func serverTLSConfig(addr, caFile, serverName string) (*tls.Config, error) {
	host, err := splitServerAddr(addr)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		// SplitHostPort already removed the brackets of an IPv6 literal.
		ServerName: cmp.Or(serverName, host),
	}
	if caFile != "" {
		pool, err := loadCAPool(caFile)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	return cfg, nil
}

// loadCAPool reads a PEM CA bundle and returns it as a verification pool.
func loadCAPool(path string) (*x509.CertPool, error) {
	b, err := readCAFile(path)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, fmt.Errorf("server.tls-ca-file %s holds no PEM CERTIFICATE block", path)
	}
	return pool, nil
}

// readRegularFile reads a bounded file whose descriptor, not its path, is
// validated: O_NOFOLLOW refuses a symlink swapped in after any check,
// O_NONBLOCK keeps a FIFO or device from blocking the open, and the read is
// bounded before and after. what prefixes every error with the operator's
// name for the file; check, when set, applies the caller's extra rules to the
// open descriptor.
func readRegularFile(what, path string, limit int64, check func(fs.FileInfo) error) ([]byte, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("%s %s is a symlink; refusing", what, path)
		}
		return nil, fmt.Errorf("%s %s: %w", what, path, err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", what, path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s %s is not a regular file", what, path)
	}
	if check != nil {
		if err := check(info); err != nil {
			return nil, err
		}
	}
	if info.Size() > limit {
		return nil, fmt.Errorf("%s %s is %d bytes; at most %d", what, path, info.Size(), limit)
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", what, path, err)
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("%s %s exceeds %d bytes", what, path, limit)
	}
	return b, nil
}

// readCAFile reads a CA bundle. The bundle is public, so unlike the token file
// it has no permission rule.
func readCAFile(path string) ([]byte, error) {
	return readRegularFile("server.tls-ca-file", path, maxCAFileBytes, nil)
}

// checkCPUModel accepts only fixed named models: "host" and "max" track the
// machine and would break memory snapshots and cluster moves.
// allowHost is the dev/test opt-in: it lifts the refusal for exactly "host"
// (the shared qemu.ResolveTestCPU policy); "max" stays refused either way.
func checkCPUModel(s string, allowHost bool) error {
	if s == "" {
		return errors.New("node.cpu-model must not be empty")
	}
	if !(allowHost && s == "host") && (strings.EqualFold(s, "host") || strings.EqualFold(s, "max")) {
		return fmt.Errorf("node.cpu-model %q is host-dependent; use a fixed named model", s)
	}
	if len(s) > 64 {
		return fmt.Errorf("node.cpu-model %q is too long", s)
	}
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.', c == '_', c == '+', c == '-':
		default:
			return fmt.Errorf("node.cpu-model %q contains invalid character %q", s, c)
		}
	}
	return nil
}

// hostFacts is what the host can offer before the reserve.
type hostFacts struct {
	vcpus     uint64
	memoryMiB uint64
	diskGiB   uint64
}

// probeHostFacts reads CPU count, total memory and free space under the
// data dir.
func probeHostFacts(dataDir string) (hostFacts, error) {
	mem, err := memTotalMiB(meminfoPath)
	if err != nil {
		return hostFacts{}, err
	}
	disk, err := diskFreeGiB(dataDir)
	if err != nil {
		return hostFacts{}, err
	}
	return hostFacts{
		vcpus:     uint64(max(runtime.NumCPU(), 0)),
		memoryMiB: mem,
		diskGiB:   disk,
	}, nil
}

// memTotalMiB parses MemTotal from a procfs meminfo file.
func memTotalMiB(path string) (uint64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	for line := range strings.Lines(string(b)) {
		v, ok := strings.CutPrefix(line, "MemTotal:")
		if !ok {
			continue
		}
		fields := strings.Fields(v)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, fmt.Errorf("%s: malformed MemTotal line %q", path, line)
		}
		kb, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%s: MemTotal: %w", path, err)
		}
		return kb / 1024, nil
	}
	return 0, fmt.Errorf("%s: no MemTotal line", path)
}

// diskFreeGiB measures available space on the filesystem holding dir. If
// dir does not exist yet, its deepest existing ancestor stands in for it.
func diskFreeGiB(dir string) (uint64, error) {
	p := filepath.Clean(dir)
	for {
		var st syscall.Statfs_t
		err := syscall.Statfs(p, &st)
		if err == nil {
			return statfsAvailGiB(&st, p)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return 0, fmt.Errorf("statfs %s: %w", p, err)
		}
		parent := filepath.Dir(p)
		if parent == p {
			return 0, fmt.Errorf("statfs %s: no existing ancestor", dir)
		}
		p = parent
	}
}

// statfsAvailGiB converts Bavail, the blocks usable by unprivileged
// processes, into GiB with checked arithmetic.
func statfsAvailGiB(st *syscall.Statfs_t, p string) (uint64, error) {
	if st.Bsize <= 0 {
		return 0, fmt.Errorf("statfs %s: invalid block size %d", p, st.Bsize)
	}
	bsize := uint64(st.Bsize)
	if st.Bavail > math.MaxUint64/bsize {
		return 0, fmt.Errorf("statfs %s: free space overflows uint64", p)
	}
	return st.Bavail * bsize / (1 << 30), nil
}

// resolveCapacity computes the offer advertised in Info: explicit capacity
// flags are checked against the detected host (no reserve is deducted from
// them); each zero field detects the host and deducts only that resource's
// reserve.
func resolveCapacity(o *options, f hostFacts) (*nodev1.Resources, error) {
	vcpus, err := offerResource(o.capacityVCPUs, o.reserveVCPUs, f.vcpus, effectiveRatio(o.cpuOvercommit),
		"vcpus", "node.capacity-vcpus", "node.reserve-vcpus", "node.cpu-overcommit")
	if err != nil {
		return nil, err
	}
	if vcpus > math.MaxUint32 {
		return nil, fmt.Errorf("node.capacity-vcpus %d exceeds %d", vcpus, uint64(math.MaxUint32))
	}
	memory, err := offerResource(o.capacityMemoryMiB, o.reserveMemoryMiB, f.memoryMiB, effectiveRatio(o.memoryOvercommit),
		"MiB of memory", "node.capacity-memory-mib", "node.reserve-memory-mib", "node.memory-overcommit")
	if err != nil {
		return nil, err
	}
	if memory > math.MaxUint64>>20 {
		return nil, fmt.Errorf("node.capacity-memory-mib %d overflows byte conversion", memory)
	}
	disk, err := offerResource(o.capacityDiskGiB, o.reserveDiskGiB, f.diskGiB, effectiveRatio(o.diskOvercommit),
		"GiB of disk", "node.capacity-disk-gib", "node.reserve-disk-gib", "node.disk-overcommit")
	if err != nil {
		return nil, err
	}
	if disk > math.MaxUint64>>30 {
		return nil, fmt.Errorf("node.capacity-disk-gib %d overflows byte conversion", disk)
	}
	return &nodev1.Resources{Vcpus: uint32(vcpus), MemoryMib: memory, DiskGib: disk}, nil
}

// effectiveRatio preserves resolveCapacity's zero-value behavior for callers
// that construct options directly; parsed command lines always carry a
// validated ratio (explicit zero is rejected before this point).
func effectiveRatio(ratio float64) float64 {
	if ratio == 0 {
		return 1
	}
	return ratio
}

// offerResource picks one resource. Detected capacity is scaled by the exact
// shared ratio first; an explicit flag is the operator's offer and must fit
// inside that scaled promise (no reserve is deducted from explicit values). A
// zero detects the host, scales it and deducts the reserve, failing cleanly
// rather than fabricating capacity.
func offerResource(explicit, reserve, detected uint64, ratio float64, unit, capFlag, resFlag, ratioFlag string) (uint64, error) {
	if detected == 0 {
		return 0, fmt.Errorf("cannot verify host %s; cannot offer or detect -%s", unit, capFlag)
	}
	scaled, err := overcommit.Scale(detected, ratio)
	if err != nil {
		return 0, fmt.Errorf("-%s for host %s: %w", ratioFlag, unit, err)
	}
	if scaled == 0 {
		return 0, fmt.Errorf("-%s=%g scales host %d %s to zero; increase the ratio", ratioFlag, ratio, detected, unit)
	}
	if explicit != 0 {
		if explicit > scaled {
			return 0, fmt.Errorf("-%s=%d exceeds the scaled host promise of %d %s (-%s=%g of detected %d)",
				capFlag, explicit, scaled, unit, ratioFlag, ratio, detected)
		}
		return explicit, nil
	}
	if reserve >= scaled {
		return 0, fmt.Errorf("host has %d %s scaled to %d by -%s=%g but -%s=%d leaves nothing to offer; lower the reserve or set -%s",
			detected, unit, scaled, ratioFlag, ratio, resFlag, reserve, capFlag)
	}
	return scaled - reserve, nil
}

// loadToken resolves the node credential. A configured token file wins;
// BBRAFT_NODE_TOKEN is the fallback. Errors name files and variables, never
// token contents.
func loadToken(lookupEnv func(string) (string, bool), tokenFile string) (string, error) {
	if tokenFile != "" {
		return readTokenFile(tokenFile)
	}
	if v, ok := lookupEnv("BBRAFT_NODE_TOKEN"); ok {
		if len(v) > maxTokenBytes {
			return "", fmt.Errorf("BBRAFT_NODE_TOKEN exceeds %d bytes", maxTokenBytes)
		}
		if tok := strings.TrimSpace(v); tok != "" {
			return tok, nil
		}
		return "", errors.New("BBRAFT_NODE_TOKEN is set but empty; provide a token with -node.token-file")
	}
	return "", errors.New("no node token: pass -node.token-file or set BBRAFT_NODE_TOKEN_FILE / BBRAFT_NODE_TOKEN")
}

// readTokenFile reads a token from a regular file with private permissions.
func readTokenFile(path string) (string, error) {
	b, err := readRegularFile("token file", path, maxTokenBytes, func(info fs.FileInfo) error {
		if perm := info.Mode().Perm(); perm&^0o600 != 0 {
			return fmt.Errorf("token file %s has mode %04o; must be 0600 or stricter", path, perm)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return "", fmt.Errorf("token file %s is empty", path)
	}
	return tok, nil
}

// checkLazyFlags validates the lazy restore flags' ranges.
func checkLazyFlags(o *options) error {
	switch {
	case o.lazyFetchParallel < 1 || o.lazyFetchParallel > node.MaxLazyFetchParallel:
		return fmt.Errorf("node.lazy-fetch-parallel %d is outside 1..%d", o.lazyFetchParallel, node.MaxLazyFetchParallel)
	case o.lazyFetchTimeout < node.MinLazyFetchTimeout || o.lazyFetchTimeout > node.MaxLazyFetchTimeout:
		return fmt.Errorf("node.lazy-fetch-timeout %s is outside %s..%s", o.lazyFetchTimeout, node.MinLazyFetchTimeout, node.MaxLazyFetchTimeout)
	case o.readOrderWindow < 0 || o.readOrderWindow > node.MaxReadOrderWindow:
		return fmt.Errorf("node.read-order-window %s is outside 0..%s", o.readOrderWindow, node.MaxReadOrderWindow)
	case o.lazyReconnectSeconds < 1 || o.lazyReconnectSeconds > node.MaxLazyReconnectSeconds:
		return fmt.Errorf("node.lazy-reconnect-seconds %d is outside 1..%d", o.lazyReconnectSeconds, node.MaxLazyReconnectSeconds)
	}
	return nil
}

// Bounds of -node.self-fence-seconds, node.Config's rule: off, or a bound
// longer than an idle healthy link's silence (node.MinSelfFenceSeconds) and
// short enough to fire before the server's lost-node grace.
const (
	minSelfFenceSeconds = node.MinSelfFenceSeconds
	maxSelfFenceSeconds = node.MaxSelfFenceSeconds
)

// checkSelfFence validates -node.self-fence-seconds.
func checkSelfFence(v uint) error {
	if v == 0 {
		return nil
	}
	if v < minSelfFenceSeconds || v > maxSelfFenceSeconds {
		return fmt.Errorf("node.self-fence-seconds %d is outside 0 or %d..%d", v, minSelfFenceSeconds, maxSelfFenceSeconds)
	}
	return nil
}
