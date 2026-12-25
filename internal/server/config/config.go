// Package config parses bbraft-server's flags and their BBRAFT_*
// environment fallbacks (AGENTS.md "Configuration"): a flag -a.b-c reads
// BBRAFT_A_B_C when the flag is not given. Secrets come only from files or
// the environment, never from flags, and never appear in errors.
//
// Flag names, defaults and rules are the contracts other packages consume:
// internal/server/run starts listeners, internal/auth loads the credential
// files named here, and internal/lifecycle reads the intervals.
package config

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3"
)

// Config is the validated server configuration.
type Config struct {
	Roles     Roles
	Server    Server
	Database  Database
	Auth      Auth
	Node      Node
	Commands  Commands
	Lifecycle Lifecycle
	GC        GC
	Secrets   Secrets
	// ObjectStore is the S3-compatible object store (the shared -s3.* flags
	// and BBRAFT_S3_* variables), or nil when no bucket is configured: Phase
	// 1 mode, with no snapshot uploads and no fork or cross-node resume.
	ObjectStore *s3.Config
	// Edge holds the public names of hosted ports (the -edge.* flags).
	Edge Edge
	// Webhooks holds the webhook settings (the -webhooks.* flags).
	Webhooks Webhooks
	// Telemetry holds the OpenTelemetry export settings (the -telemetry.* flags).
	Telemetry Telemetry
	// EdgeSkipped reports that -roles all left the edge role out because no
	// -edge.domain is configured.
	EdgeSkipped bool
	// Quota holds the account quota profiles (the -quota.* flags).
	Quota Quota
	// Logs holds the logs role's settings (the -logs.* flags).
	Logs Logs
	// LogSink holds the optional log sink's settings (the -logs.loki-* flags).
	LogSink LogSink
	// Pool holds the warm pool's settings (the -pool.* flags).
	Pool Pool
	// Agents holds the agent settings (the -agents.* flags).
	Agents Agents
	// AIProxy holds the AI credentials proxy settings (the -aiproxy.* flags).
	AIProxy AIProxy
	// API holds the api role's request settings (the -api.* flags).
	API API
}

// Server holds the public HTTP API listener.
type Server struct {
	// Listen is host:port, default 127.0.0.1:7700 (-server.listen).
	Listen string
	// TLSCertFile and TLSKeyFile (-server.tls-cert-file/-key-file) enable
	// HTTPS; both or neither.
	TLSCertFile string
	TLSKeyFile  string
	// PublicURL is the trusted absolute base URL clients use to reach this
	// server (-server.public-url). Signed upload URLs are built from it;
	// request Host and proxy headers are never trusted. It is required when
	// Server.Listen binds a wildcard address; otherwise empty resolves to
	// the scheme implied by the TLS pair and the listen host:port.
	PublicURL string

	// TrustedProxies is the parsed -server.trusted-proxies CIDR list: the
	// proxy hops whose X-Forwarded-For entries the api honors when naming
	// the client. Empty trusts no peer.
	TrustedProxies []netip.Prefix
	// IPRateLimit is the -server.ip-rate-limit value: requests one client
	// address may make in the 60-second sliding window; 0 disables.
	IPRateLimit int
	// IPRateLimitTracked is the -server.ip-rate-limit-tracked cap on how
	// many client addresses the limiter holds at once.
	IPRateLimitTracked int
	// EventStreamsPerAccount (-server.event-streams-per-account) and
	// EventStreamsMax (-server.event-streams-max) limit the open event streams
	// of an account and of the api instance; a stream over a limit answers
	// 429 rate_limited.
	EventStreamsPerAccount int
	EventStreamsMax        int
}

// Database holds the PostgreSQL connection. URL is a secret: it never goes
// to flags, errors or logs.
type Database struct {
	// URL is the resolved postgres:// connection string, from
	// -database.url-file (or BBRAFT_DATABASE_URL_FILE) contents or the
	// BBRAFT_DATABASE_URL environment value.
	URL string
	// URLFile names the file URL was read from, empty when it came from
	// the environment. Kept for diagnostics only.
	URLFile string
}

// Auth holds the API key configuration.
type Auth struct {
	// KeysFile is the JSON file of configured keys (-auth.keys-file), the
	// shape auth.LoadKeysFile reads.
	KeysFile string
	// KeyPrefix is the required API key prefix (-auth.key-prefix),
	// default "bmb_".
	KeyPrefix string
	// AdminAccounts are the names of the personal accounts that are the
	// install admins (-auth.admin-accounts), none by default. The api role
	// makes the database agree at every start.
	AdminAccounts []string
}

// parseAdminAccounts splits the -auth.admin-accounts comma list into account
// names, each once; blank entries are dropped.
func parseAdminAccounts(raw string) []string {
	var out []string
	for name := range strings.SplitSeq(raw, ",") {
		if name = strings.TrimSpace(name); name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	return out
}

// Node holds the hub listener nodes dial, its credential file and the
// internal node gateway.
type Node struct {
	// Listen is where nodes dial in, default 127.0.0.1:7701 (-node.listen).
	Listen string
	// TLSCertFile and TLSKeyFile secure the listener. Without them a
	// plaintext bind is allowed only on loopback or private addresses
	// (Phase 0.5 rule).
	TLSCertFile string
	TLSKeyFile  string
	// TokensFile is the JSON file of per-node token digests
	// (-node.tokens-file), the shape auth.LoadNodeTokensFile reads.
	TokensFile string
	// GatewayListen is the internal node gateway address, default
	// 127.0.0.1:7702 (-node.gateway-listen). Off loopback it requires TLS.
	GatewayListen      string
	GatewayTLSCertFile string
	GatewayTLSKeyFile  string
	// GatewayDial is the address the api and lifecycle roles dial to reach
	// the gateway (-node.gateway-dial). Empty uses GatewayListen, with a
	// wildcard bind mapped to 127.0.0.1, so a process that binds elsewhere
	// still has a trusted dial target.
	GatewayDial string
	// GatewayCACertFile is a PEM bundle of CAs that verify the gateway's
	// certificate (-node.gateway-ca-file). Optional: without it the system
	// roots are used, and a private CA is expected to be installed there.
	GatewayCACertFile string
	// GatewayServerName overrides the verified certificate name
	// (-node.gateway-server-name). Optional; empty verifies the dial host.
	GatewayServerName string
	// GatewayTokenFile names the file holding the shared server credential
	// (-node.gateway-token-file); BBRAFT_NODE_GATEWAY_TOKEN supplies it
	// directly. GatewayToken is the resolved secret.
	GatewayTokenFile string
	GatewayToken     string
}

// Commands holds command execution limits.
type Commands struct {
	// StreamMaxSeconds caps streamed command timeouts, the approved
	// Phase 0.5 difference: default 7200 instead of the API's 600
	// (-commands.stream-max-seconds).
	StreamMaxSeconds int
	// SyncMemoryMiB is the memory all synchronous command answers may hold
	// together (-commands.sync-memory-mib), from MinSyncMemoryMiB to
	// MaxSyncMemoryMiB.
	SyncMemoryMiB int
}

// Lifecycle holds the worker intervals.
type Lifecycle struct {
	// RetrySeconds is the base job retry backoff (-lifecycle.retry-seconds).
	RetrySeconds int
	// ReaperSeconds is the TTL expiry scan interval (-lifecycle.reaper-seconds).
	ReaperSeconds int
	// JobPollSeconds is the LISTEN/NOTIFY fallback poll
	// (-lifecycle.job-poll-seconds).
	JobPollSeconds int
	// StoppedRetentionSeconds is how long an archived sandbox keeps its
	// retained disk before the reaper deletes the sandbox through the normal
	// deletion path (-lifecycle.stopped-retention-seconds). Without an
	// object store the default is seven days; with one the default is zero
	// (off), because the data itself expires and only an explicit deletion
	// removes the row. Zero disables retention deletion.
	StoppedRetentionSeconds int

	// DataRetentionSeconds is how long an archived sandbox's stored data is
	// kept before the reaper expires it
	// (-lifecycle.data-retention-seconds, default fourteen days). Zero never
	// expires data. It applies only when an object store is configured.
	DataRetentionSeconds int

	// SnapshotIntervalSeconds is the period between generations of one
	// ready sandbox (-lifecycle.snapshot-interval-seconds, default 60).
	SnapshotIntervalSeconds int
	// SnapshotTimeoutSeconds bounds one SnapshotVM call
	// (-lifecycle.snapshot-timeout-seconds, default 600).
	SnapshotTimeoutSeconds int

	// NodeLostSeconds is how long a node may go without a connected
	// inventory observation before the lifecycle role treats it as lost and
	// moves its sandboxes (-lifecycle.node-lost-seconds, default 120). Zero
	// disables node loss; otherwise it is at least MinNodeLostSeconds.
	NodeLostSeconds int

	// DiskLowPercent is the share of a node's total disk below which the
	// lifecycle role evicts the retained disks of archived sandboxes on it
	// (-lifecycle.disk-low-percent, default 10). Zero disables
	// disk-pressure eviction; otherwise it is 1..90. It applies only when
	// an object store is configured.
	DiskLowPercent int

	// HydrationPollSeconds is the hydration watcher's period: how often the
	// lifecycle role asks nodes whether pending lazy restores are fully
	// local (-lifecycle.hydration-poll-seconds, default 5, at least 1).
	HydrationPollSeconds int

	// Rebalance lets the API role make room for a create, fork or resume that
	// answers out_of_capacity only for want of disk by giving up stopped
	// sandboxes' safe disks on one node (-lifecycle.rebalance, env
	// BBRAFT_LIFECYCLE_REBALANCE, default false). A moved sandbox later
	// resumes from the object store instead of booting its kept disk, so it
	// applies only when an object store is configured.
	Rebalance bool

	// SetupTimeoutSeconds is how long one setup script of an environment may
	// run before it is killed (-lifecycle.setup-timeout-seconds, default 3600,
	// 1 to 7200). The logs role's sweeps wait at least as long for a script's
	// command record.
	SetupTimeoutSeconds int

	// MemorySnapshots lets a stop keep the guest's memory on its node so the
	// next resume continues where the sandbox was
	// (-lifecycle.memory-snapshots, env BBRAFT_LIFECYCLE_MEMORY_SNAPSHOTS,
	// default false).
	MemorySnapshots bool
	// MemoryExpiry is how long a kept memory snapshot may wait for its resume
	// before it is erased (-lifecycle.memory-expiry, a Go duration, default
	// 72h, always positive).
	MemoryExpiry time.Duration
}

// GC holds the chunk collector's settings; it runs in the lifecycle role and
// only with an object store.
type GC struct {
	// IntervalSeconds is the time between rounds (-gc.interval-seconds).
	IntervalSeconds int
	// GraceSeconds is how old an object must be before it can be deleted
	// (-gc.grace-seconds).
	GraceSeconds int
	// HistorySeconds is how long completed generations other than a chain's
	// latest stay live (-gc.history-seconds).
	HistorySeconds int
	// Batch is the number of objects deleted per fenced batch (-gc.batch).
	Batch int
}

// The setup scripts' limit: default and largest.
const (
	DefaultSetupTimeoutSeconds = 3600
	// DefaultMemoryExpiry is how long a kept memory snapshot waits: 72 hours.
	DefaultMemoryExpiry    = 72 * time.Hour
	MaxSetupTimeoutSeconds = 7200
)

// Defaults, overridable by flags and BBRAFT_* environment.
const (
	DefaultRoles            = RolesAll
	DefaultServerListen     = "127.0.0.1:7700"
	DefaultKeyPrefix        = "bmb_"
	DefaultNodeListen       = "127.0.0.1:7701"
	DefaultGatewayListen    = "127.0.0.1:7702"
	DefaultStreamMaxSeconds = 7200
	DefaultSyncMemoryMiB    = 256
	MinSyncMemoryMiB        = 16
	MaxSyncMemoryMiB        = 1 << 20
	DefaultRetrySeconds     = 5
	DefaultReaperSeconds    = 60
	DefaultJobPollSeconds   = 15
	// DefaultStoppedRetentionSeconds is the stopped-disk retention without an
	// object store: seven days. With an object store the stopped row is kept
	// and only its data expires, so the default is zero (off).
	DefaultStoppedRetentionSeconds = 604800
	// DefaultDataRetentionSeconds is how long a stopped sandbox's stored data
	// is kept before it expires: fourteen days.
	DefaultDataRetentionSeconds = 1209600

	// DefaultSnapshotIntervalSeconds and DefaultSnapshotTimeoutSeconds are
	// the snapshot worker's period and per-call bound.
	DefaultSnapshotIntervalSeconds = 60
	DefaultSnapshotTimeoutSeconds  = 600

	// DefaultNodeLostSeconds is the node-loss grace. MinNodeLostSeconds is
	// the smallest one accepted: two inventory polls (30 s each), so a
	// healthy node is never older than the grace between two observations.
	DefaultNodeLostSeconds = 120
	MinNodeLostSeconds     = 60

	// DefaultDiskLowPercent is the free-disk share below which a node's
	// retained stopped disks are evicted; 0 disables the eviction and it is
	// never configured above 90.
	DefaultDiskLowPercent = 10
	MaxDiskLowPercent     = 90

	// DefaultHydrationPollSeconds is the hydration watcher's period.
	DefaultHydrationPollSeconds = 5
	// The chunk collector's defaults: a round every six hours, objects must
	// be a day old before deletion, a day of history, 1000 objects a batch.
	DefaultGCIntervalSeconds = 21600
	DefaultGCGraceSeconds    = 86400
	DefaultGCHistorySeconds  = 86400
	DefaultGCBatch           = 1000
)

// Env names of secrets that have no flag: they arrive through the
// environment directly, and conflict with their file source when both are
// set.
const (
	EnvDatabaseURL      = "BBRAFT_DATABASE_URL"
	EnvGatewayToken     = "BBRAFT_NODE_GATEWAY_TOKEN"
	EnvSecretsMasterKey = "BBRAFT_SECRETS_MASTER_KEY"
)

// envName maps a flag name to its environment fallback: dots and dashes
// become underscores, upper-cased, under BBRAFT_.
func envName(name string) string {
	return "BBRAFT_" + strings.ToUpper(strings.NewReplacer(".", "_", "-", "_").Replace(name))
}

// Load parses args (the command line, without argv[0]) with env fallbacks
// (os.LookupEnv works directly) into a validated Config. Unknown flags and
// positional arguments are errors; -h/-help returns flag.ErrHelp. Secrets
// are resolved from their file or environment source, so the returned
// Config holds Database.URL, Node.GatewayToken and Secrets.MasterKey —
// keep them out of logs.
func Load(ctx context.Context, args []string, env func(string) (string, bool)) (*Config, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if env == nil {
		env = os.LookupEnv
	}
	fs := flag.NewFlagSet("bbraft-server", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	s3Flags := s3.RegisterFlags(fs)

	str := func(name, def string) *string {
		if v, ok := env(envName(name)); ok {
			def = v
		}
		return fs.String(name, def, "")
	}
	envErrs := map[string]error{}
	num := func(name string, def int) *int {
		if v, ok := env(envName(name)); ok {
			n, err := strconv.Atoi(v)
			if err != nil {
				envErrs[name] = fmt.Errorf("config: %s: %q is not an integer", envName(name), v)
			} else {
				def = n
			}
		}
		return fs.Int(name, def, "")
	}
	boolean := func(name string, def bool) *bool {
		if v, ok := env(envName(name)); ok {
			b, err := strconv.ParseBool(v)
			if err != nil {
				envErrs[name] = fmt.Errorf("config: %s: %q is not a boolean", envName(name), v)
			} else {
				def = b
			}
		}
		return fs.Bool(name, def, "")
	}

	roles := str("roles", DefaultRoles)
	serverListen := str("server.listen", DefaultServerListen)
	serverCert := str("server.tls-cert-file", "")
	serverKey := str("server.tls-key-file", "")
	serverPublicURL := str("server.public-url", "")
	serverTrustedProxies := str("server.trusted-proxies", "")
	apiOrgHeaderAliases := str("api.org-header-aliases", "")
	apiSecondsPerDollar := num("api.seconds-per-dollar", 0)
	apiSnapshotDownload := boolean("api.snapshot-download", false)
	serverIPRateLimit := num("server.ip-rate-limit", DefaultIPRateLimit)
	serverIPRateLimitTracked := num("server.ip-rate-limit-tracked", DefaultIPRateLimitTracked)
	serverEventStreamsPerAccount := num("server.event-streams-per-account", DefaultEventStreamsPerAccount)
	serverEventStreamsMax := num("server.event-streams-max", DefaultEventStreamsMax)
	dbURLFile := str("database.url-file", "")
	keysFile := str("auth.keys-file", "")
	keyPrefix := str("auth.key-prefix", DefaultKeyPrefix)
	adminAccounts := str("auth.admin-accounts", "")
	nodeListen := str("node.listen", DefaultNodeListen)
	nodeCert := str("node.tls-cert-file", "")
	nodeKey := str("node.tls-key-file", "")
	tokensFile := str("node.tokens-file", "")
	gwListen := str("node.gateway-listen", DefaultGatewayListen)
	gwCert := str("node.gateway-tls-cert-file", "")
	gwKey := str("node.gateway-tls-key-file", "")
	gwDial := str("node.gateway-dial", "")
	gwCA := str("node.gateway-ca-file", "")
	gwServerName := str("node.gateway-server-name", "")
	gwTokenFile := str("node.gateway-token-file", "")
	streamMax := num("commands.stream-max-seconds", DefaultStreamMaxSeconds)
	syncMemory := num("commands.sync-memory-mib", DefaultSyncMemoryMiB)
	retry := num("lifecycle.retry-seconds", DefaultRetrySeconds)
	reaper := num("lifecycle.reaper-seconds", DefaultReaperSeconds)
	jobPoll := num("lifecycle.job-poll-seconds", DefaultJobPollSeconds)
	stoppedRetention := num("lifecycle.stopped-retention-seconds", DefaultStoppedRetentionSeconds)
	dataRetention := num("lifecycle.data-retention-seconds", DefaultDataRetentionSeconds)
	snapshotInterval := num("lifecycle.snapshot-interval-seconds", DefaultSnapshotIntervalSeconds)
	snapshotTimeout := num("lifecycle.snapshot-timeout-seconds", DefaultSnapshotTimeoutSeconds)
	nodeLost := num("lifecycle.node-lost-seconds", DefaultNodeLostSeconds)
	diskLow := num("lifecycle.disk-low-percent", DefaultDiskLowPercent)
	hydrationPoll := num("lifecycle.hydration-poll-seconds", DefaultHydrationPollSeconds)
	rebalance := boolean("lifecycle.rebalance", false)
	setupTimeout := num("lifecycle.setup-timeout-seconds", DefaultSetupTimeoutSeconds)
	memorySnapshots := boolean("lifecycle.memory-snapshots", false)
	memoryExpiry := str("lifecycle.memory-expiry", DefaultMemoryExpiry.String())
	gcInterval := num("gc.interval-seconds", DefaultGCIntervalSeconds)
	gcGrace := num("gc.grace-seconds", DefaultGCGraceSeconds)
	gcHistory := num("gc.history-seconds", DefaultGCHistorySeconds)
	gcBatch := num("gc.batch", DefaultGCBatch)
	masterKeyFile := str("secrets.master-key-file", "")
	allowEphemeral := boolean("secrets.allow-ephemeral", false)
	edge := edgeFlags(str, num)
	webhooks := webhookFlags(boolean, str)
	telemetry := telemetryFlags(boolean, str)
	quotas := quotaFlags(str)
	pool := poolFlags(str, env)
	agents := agentsFlags(str)
	aiProxy := aiProxyFlags(str, boolean)
	logs := logsFlags(num)
	logSink := logSinkFlags(boolean, str, num)

	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("config: unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	// A malformed environment fallback is only an error when the flag did
	// not override it: explicit flags win.
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })
	for name, err := range envErrs {
		if !set[name] {
			return nil, err
		}
	}
	objects, objectsConfigured, err := s3Flags.Config(env)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	// With an object store a stopped sandbox's data expires and its row is
	// kept, so row deletion is off unless the operator asked for it
	// explicitly. Without one, today's seven-day stopped-disk deletion stays
	// the default: there is no stored data to expire instead.
	if objectsConfigured && !explicit(set, env, "lifecycle.stopped-retention-seconds") {
		*stoppedRetention = 0
	}

	parsed, err := ParseRoles(*roles)
	if err != nil {
		return nil, err
	}
	memoryExpiryValue, err := time.ParseDuration(*memoryExpiry)
	if err != nil {
		return nil, fmt.Errorf("config: lifecycle.memory-expiry: %q is not a duration", *memoryExpiry)
	}
	c := &Config{
		Roles: parsed,
		Server: Server{
			Listen:             *serverListen,
			TLSCertFile:        *serverCert,
			TLSKeyFile:         *serverKey,
			PublicURL:          *serverPublicURL,
			IPRateLimit:        *serverIPRateLimit,
			IPRateLimitTracked: *serverIPRateLimitTracked,

			EventStreamsPerAccount: *serverEventStreamsPerAccount,
			EventStreamsMax:        *serverEventStreamsMax,
		},
		API:      API{SecondsPerDollar: *apiSecondsPerDollar, SnapshotDownload: *apiSnapshotDownload},
		Database: Database{URLFile: *dbURLFile},
		Auth: Auth{
			KeysFile:      *keysFile,
			KeyPrefix:     *keyPrefix,
			AdminAccounts: parseAdminAccounts(*adminAccounts),
		},
		Node: Node{
			Listen:             *nodeListen,
			TLSCertFile:        *nodeCert,
			TLSKeyFile:         *nodeKey,
			TokensFile:         *tokensFile,
			GatewayListen:      *gwListen,
			GatewayTLSCertFile: *gwCert,
			GatewayTLSKeyFile:  *gwKey,
			GatewayDial:        *gwDial,
			GatewayCACertFile:  *gwCA,
			GatewayServerName:  *gwServerName,
			GatewayTokenFile:   *gwTokenFile,
		},
		Commands: Commands{StreamMaxSeconds: *streamMax, SyncMemoryMiB: *syncMemory},
		Lifecycle: Lifecycle{
			RetrySeconds:            *retry,
			ReaperSeconds:           *reaper,
			JobPollSeconds:          *jobPoll,
			StoppedRetentionSeconds: *stoppedRetention,
			DataRetentionSeconds:    *dataRetention,
			SnapshotIntervalSeconds: *snapshotInterval,
			SnapshotTimeoutSeconds:  *snapshotTimeout,
			NodeLostSeconds:         *nodeLost,
			DiskLowPercent:          *diskLow,
			HydrationPollSeconds:    *hydrationPoll,
			Rebalance:               *rebalance,
			SetupTimeoutSeconds:     *setupTimeout,
			MemorySnapshots:         *memorySnapshots,
			MemoryExpiry:            memoryExpiryValue,
		},
		GC: GC{
			IntervalSeconds: *gcInterval,
			GraceSeconds:    *gcGrace,
			HistorySeconds:  *gcHistory,
			Batch:           *gcBatch,
		},
		Secrets: Secrets{
			MasterKeyFile:  *masterKeyFile,
			AllowEphemeral: *allowEphemeral,
		},
	}
	if objectsConfigured {
		c.ObjectStore = &objects
	}
	c.Edge = edge()
	c.Webhooks = webhooks()
	c.Telemetry = telemetry()
	c.Logs = logs()
	if c.LogSink, err = logSink(); err != nil {
		return nil, err
	}
	c.skipUnconfiguredEdge(*roles)
	if c.Quota, err = quotas(); err != nil {
		return nil, err
	}
	if c.Pool, err = pool(parsed.Has(RoleAPI) || parsed.Has(RoleLifecycle)); err != nil {
		return nil, err
	}
	if c.Agents, err = agents(); err != nil {
		return nil, err
	}
	if c.AIProxy, err = aiProxy(ctx); err != nil {
		return nil, err
	}
	c.addConfiguredAIProxy(*roles)
	if c.Server.TrustedProxies, err = parseTrustedProxies(*serverTrustedProxies); err != nil {
		return nil, err
	}
	if c.API.OrgHeaderAliases, err = parseOrgHeaderAliases(*apiOrgHeaderAliases); err != nil {
		return nil, err
	}
	if err := c.resolve(ctx, env); err != nil {
		return nil, err
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// explicit reports whether a setting came from the command line or its
// BBRAFT_* environment fallback, rather than keeping its default.
func explicit(set map[string]bool, env func(string) (string, bool), name string) bool {
	if set[name] {
		return true
	}
	_, ok := env(envName(name))
	return ok
}

// resolve fills the secret fields from their file or environment source
// and checks that every named file exists.
func (c *Config) resolve(ctx context.Context, env func(string) (string, bool)) error {
	url, err := secret("database.url", c.Database.URLFile, EnvDatabaseURL, env)
	if err != nil {
		return err
	}
	c.Database.URL = url

	token, err := secret("node.gateway-token", c.Node.GatewayTokenFile, EnvGatewayToken, env)
	if err != nil {
		return err
	}
	c.Node.GatewayToken = token

	if err := c.resolveSecrets(ctx, env); err != nil {
		return err
	}
	c.resolveEndpoints()

	for _, p := range []string{
		c.Database.URLFile, c.Auth.KeysFile, c.Node.TokensFile,
		c.Node.GatewayTokenFile, c.Node.GatewayCACertFile,
		c.Server.TLSCertFile, c.Server.TLSKeyFile,
		c.Node.TLSCertFile, c.Node.TLSKeyFile,
		c.Node.GatewayTLSCertFile, c.Node.GatewayTLSKeyFile,
	} {
		if p == "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := checkFile(p); err != nil {
			return err
		}
	}
	return nil
}

// resolveEndpoints fills the trusted absolute URLs from the listener when
// they were not configured explicitly. A wildcard API bind has no trusted
// public host, so it keeps PublicURL empty and Validate requires an explicit
// value instead of advertising 0.0.0.0 or an empty host.
func (c *Config) resolveEndpoints() {
	if c.Node.GatewayDial == "" {
		c.Node.GatewayDial = dialHost(c.Node.GatewayListen)
	}
	if c.Server.PublicURL != "" || wildcardListen(c.Server.Listen) {
		return
	}
	scheme := "http"
	if c.Server.TLSCertFile != "" {
		scheme = "https"
	}
	c.Server.PublicURL = scheme + "://" + c.Server.Listen
}

// wildcardListen reports a bind that has no stable public host.
func wildcardListen(listen string) bool {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return false // Validate reports the malformed address
	}
	switch host {
	case "", "0.0.0.0", "::":
		return true
	default:
		return false
	}
}

// dialHost turns a listen address into a dialable default: a wildcard bind
// (empty host, 0.0.0.0 or ::) becomes loopback, and a hostname is kept.
func dialHost(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return listen // Validate reports the malformed address
	}
	switch host {
	case "", "0.0.0.0", "::":
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// secret resolves one secret from a file (path may itself come from the
// flag's env fallback) or a direct environment value. Setting both is a
// conflict error, and the value never appears in it.
func secret(name, file, directEnv string, env func(string) (string, bool)) (string, error) {
	direct, hasDirect := env(directEnv)
	if file != "" && hasDirect {
		return "", fmt.Errorf("config: %s: file and %s both set; pick one", name, directEnv)
	}
	if hasDirect {
		if direct == "" {
			return "", fmt.Errorf("config: %s is empty", directEnv)
		}
		return direct, nil
	}
	if file == "" {
		return "", nil
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("config: %s: read file: %w", name, err)
	}
	v := strings.TrimSpace(string(raw))
	if v == "" {
		return "", fmt.Errorf("config: %s: file is empty", name)
	}
	return v, nil
}

func checkFile(path string) error {
	st, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("config: %s: %w", path, err)
	}
	if !st.Mode().IsRegular() {
		return fmt.Errorf("config: %s: not a regular file", path)
	}
	return nil
}

// Validate checks the assembled Config; Load already ran it.
func (c *Config) Validate() error {
	if len(c.Roles) == 0 {
		return errors.New("config: no roles selected")
	}
	if err := listenAddr("server.listen", c.Server.Listen); err != nil {
		return err
	}
	if err := tlsPair("server", c.Server.TLSCertFile, c.Server.TLSKeyFile); err != nil {
		return err
	}
	if err := listenAddr("node.listen", c.Node.Listen); err != nil {
		return err
	}
	if err := tlsPair("node", c.Node.TLSCertFile, c.Node.TLSKeyFile); err != nil {
		return err
	}
	if err := listenAddr("node.gateway-listen", c.Node.GatewayListen); err != nil {
		return err
	}
	if err := tlsPair("node.gateway", c.Node.GatewayTLSCertFile, c.Node.GatewayTLSKeyFile); err != nil {
		return err
	}
	if c.Roles.Has(RoleAPI) && c.Server.PublicURL == "" {
		return errors.New("config: server.public-url is required when server.listen binds a wildcard address")
	}
	if c.Server.PublicURL != "" {
		if err := publicURL("server.public-url", c.Server.PublicURL); err != nil {
			return err
		}
	}
	if err := dialAddr("node.gateway-dial", c.Node.GatewayDial); err != nil {
		return err
	}
	if (c.Node.GatewayCACertFile != "" || c.Node.GatewayServerName != "") && c.Node.GatewayTLSCertFile == "" {
		return errors.New("config: node.gateway-ca-file and node.gateway-server-name need the gateway TLS pair")
	}
	if c.Node.GatewayServerName != "" && strings.IndexFunc(c.Node.GatewayServerName, func(r rune) bool { return unicode.IsSpace(r) || r == 0 }) >= 0 {
		return errors.New("config: node.gateway-server-name must be nonempty without whitespace")
	}

	// Phase 0.5 transport rules: plaintext node binds only on loopback or
	// private addresses; the internal gateway needs TLS off loopback.
	if c.Node.TLSCertFile == "" {
		public, err := publicHost("node.listen", c.Node.Listen)
		if err != nil {
			return err
		}
		if public {
			return errors.New("config: node.listen: plaintext binds are limited to loopback or private addresses; set -node.tls-cert-file/-node.tls-key-file")
		}
	}
	if c.Node.GatewayTLSCertFile == "" {
		loopback, err := loopbackHost("node.gateway-listen", c.Node.GatewayListen)
		if err != nil {
			return err
		}
		if !loopback {
			return errors.New("config: node.gateway-listen: TLS is required off loopback; set -node.gateway-tls-cert-file/-node.gateway-tls-key-file")
		}
		if !loopbackDial(c.Node.GatewayDial) {
			return errors.New("config: node.gateway-dial: a plaintext gateway is limited to loopback; set the gateway TLS pair")
		}
	}

	if c.Roles.Has(RoleAPI) {
		if c.Auth.KeysFile == "" {
			return errors.New("config: role api needs -auth.keys-file or BBRAFT_AUTH_KEYS_FILE")
		}
	}
	if c.Roles.Has(RoleNodeHub) && c.Node.TokensFile == "" {
		return errors.New("config: role nodehub needs -node.tokens-file or BBRAFT_NODE_TOKENS_FILE")
	}
	// Every role touches PostgreSQL: api and lifecycle for state and jobs,
	// nodehub for the node inventory writer.
	if c.Database.URL == "" {
		return fmt.Errorf("config: a database URL is required: -database.url-file, BBRAFT_DATABASE_URL_FILE or %s", EnvDatabaseURL)
	}
	if c.Node.GatewayToken == "" {
		return fmt.Errorf("config: the internal node gateway needs -node.gateway-token-file, BBRAFT_NODE_GATEWAY_TOKEN_FILE or %s", EnvGatewayToken)
	}

	if c.Auth.KeyPrefix == "" || strings.ContainsAny(c.Auth.KeyPrefix, " \t") {
		return errors.New("config: auth.key-prefix must be nonempty without spaces")
	}
	if c.Commands.StreamMaxSeconds < 1 {
		return errors.New("config: commands.stream-max-seconds must be at least 1")
	}
	if c.Commands.SyncMemoryMiB < MinSyncMemoryMiB || c.Commands.SyncMemoryMiB > MaxSyncMemoryMiB {
		return fmt.Errorf("config: commands.sync-memory-mib must be from %d to %d", MinSyncMemoryMiB, MaxSyncMemoryMiB)
	}
	if c.API.SecondsPerDollar < 0 {
		return errors.New("config: api.seconds-per-dollar must not be negative")
	}
	if c.Server.IPRateLimit < 0 {
		return errors.New("config: server.ip-rate-limit must not be negative")
	}
	if c.Server.IPRateLimitTracked < 1 {
		return errors.New("config: server.ip-rate-limit-tracked must be at least 1")
	}
	if c.Server.EventStreamsPerAccount < 1 {
		return errors.New("config: server.event-streams-per-account must be at least 1")
	}
	if c.Server.EventStreamsMax < 1 {
		return errors.New("config: server.event-streams-max must be at least 1")
	}
	for _, iv := range []struct {
		name string
		n    int
	}{
		{"lifecycle.retry-seconds", c.Lifecycle.RetrySeconds},
		{"lifecycle.reaper-seconds", c.Lifecycle.ReaperSeconds},
		{"lifecycle.job-poll-seconds", c.Lifecycle.JobPollSeconds},
	} {
		if iv.n < 1 {
			return fmt.Errorf("config: %s must be at least 1", iv.name)
		}
	}
	if c.Lifecycle.StoppedRetentionSeconds < 0 {
		return errors.New("config: lifecycle.stopped-retention-seconds must not be negative")
	}
	if c.Lifecycle.StoppedRetentionSeconds > maxRetentionSeconds {
		return errors.New("config: lifecycle.stopped-retention-seconds is too large")
	}
	if c.Lifecycle.DataRetentionSeconds < 0 {
		return errors.New("config: lifecycle.data-retention-seconds must not be negative")
	}
	if c.Lifecycle.DataRetentionSeconds > maxRetentionSeconds {
		return errors.New("config: lifecycle.data-retention-seconds is too large")
	}
	// The snapshot interval and timeout and the hydration poll are at least
	// 1 s and fit a duration.
	for _, iv := range []struct {
		name string
		n    int
	}{
		{"lifecycle.snapshot-interval-seconds", c.Lifecycle.SnapshotIntervalSeconds},
		{"lifecycle.snapshot-timeout-seconds", c.Lifecycle.SnapshotTimeoutSeconds},
		{"lifecycle.hydration-poll-seconds", c.Lifecycle.HydrationPollSeconds},
	} {
		if iv.n < 1 {
			return fmt.Errorf("config: %s must be at least 1", iv.name)
		}
		if iv.n > maxRetentionSeconds {
			return fmt.Errorf("config: %s is too large", iv.name)
		}
	}
	// Node loss: off, or a grace that spans two inventory polls.
	if n := c.Lifecycle.NodeLostSeconds; n != 0 && (n < MinNodeLostSeconds || n > maxRetentionSeconds) {
		return fmt.Errorf("config: lifecycle.node-lost-seconds must be 0 or between %d and %d", MinNodeLostSeconds, maxRetentionSeconds)
	}
	// Disk pressure: off, or a percentage between 1 and 90.
	if n := c.Lifecycle.DiskLowPercent; n != 0 && (n < 1 || n > MaxDiskLowPercent) {
		return fmt.Errorf("config: lifecycle.disk-low-percent must be 0 or between 1 and %d", MaxDiskLowPercent)
	}
	// Setup scripts: from a second to two hours.
	if n := c.Lifecycle.SetupTimeoutSeconds; n < 1 || n > MaxSetupTimeoutSeconds {
		return fmt.Errorf("config: lifecycle.setup-timeout-seconds must be between 1 and %d", MaxSetupTimeoutSeconds)
	}
	// A memory snapshot that never expires would keep guest memory forever.
	if c.Lifecycle.MemoryExpiry <= 0 {
		return errors.New("config: lifecycle.memory-expiry must be positive")
	}
	// The chunk collector: every setting is positive. A grace of zero would
	// delete a chunk an attempt has just uploaded and not yet committed.
	for _, iv := range []struct {
		name string
		n    int
	}{
		{"gc.interval-seconds", c.GC.IntervalSeconds},
		{"gc.grace-seconds", c.GC.GraceSeconds},
		{"gc.history-seconds", c.GC.HistorySeconds},
	} {
		if iv.n < 1 {
			return fmt.Errorf("config: %s must be at least 1", iv.name)
		}
		if iv.n > maxRetentionSeconds {
			return fmt.Errorf("config: %s is too large", iv.name)
		}
	}
	if c.GC.Batch < 1 {
		return errors.New("config: gc.batch must be at least 1")
	}
	if err := c.Edge.validate(); err != nil {
		return err
	}
	if err := c.validateEdgeRole(); err != nil {
		return err
	}
	if err := c.validateAIProxyRole(); err != nil {
		return err
	}
	if err := c.Logs.validate(); err != nil {
		return err
	}
	return c.Pool.Validate()
}

// maxRetentionSeconds is the largest stopped-retention that fits a
// time.Duration when converted from seconds.
const maxRetentionSeconds = int(math.MaxInt64 / int64(time.Second))

// StoppedRetentionOption converts the configured stopped-retention into the
// lifecycle worker's optional duration. The config always carries an explicit
// value (the flag default), so the result is never nil: without an object
// store the default becomes seven days, with one it becomes zero, and an
// explicit zero disables retention deletion.
func (l Lifecycle) StoppedRetentionOption() *time.Duration {
	return new(time.Duration(l.StoppedRetentionSeconds) * time.Second)
}

// DataRetentionOption converts the configured data retention into the
// lifecycle worker's optional duration. The config always carries an explicit
// value (the flag default), so the result is never nil: the default becomes
// fourteen days and an explicit zero never expires data.
func (l Lifecycle) DataRetentionOption() *time.Duration {
	return new(time.Duration(l.DataRetentionSeconds) * time.Second)
}

// listenAddr checks a host:port value: a numeric port and a host that is
// empty (wildcard), "localhost" or an IP literal.
func listenAddr(flag, addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("config: %s: %q: %w", flag, addr, err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 || !asciiDigits(port) {
		return fmt.Errorf("config: %s: %q: port must be 1-65535", flag, addr)
	}
	switch host {
	case "", "localhost":
		return nil
	}
	if _, err := netip.ParseAddr(host); err != nil {
		return fmt.Errorf("config: %s: %q: host must be an IP literal or localhost", flag, addr)
	}
	return nil
}

// tlsPair checks cert and key are set together or not at all.
func tlsPair(name, cert, key string) error {
	if (cert == "") != (key == "") {
		return fmt.Errorf("config: %s.tls-cert-file and %s.tls-key-file must be set together", name, name)
	}
	return nil
}

// publicHost reports whether the listen host exposes the socket beyond
// loopback/private space (wildcard and public IPs included).
func publicHost(flag, addr string) (bool, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false, fmt.Errorf("config: %s: %q: %w", flag, addr, err)
	}
	if host == "localhost" {
		return false, nil
	}
	if host == "" {
		return true, nil // wildcard binds every interface
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false, fmt.Errorf("config: %s: %q: host must be an IP literal or localhost", flag, addr)
	}
	return !ip.IsLoopback() && !ip.IsPrivate() && !ip.IsLinkLocalUnicast(), nil
}

// publicURL checks the trusted absolute base URL used for signed links. The
// server never derives it from request Host or proxy headers. Diagnostics
// name the source only: a rejected URL may carry credentials or a query, so
// its raw form is never echoed.
func publicURL(flag, raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("config: %s: not a valid URL", flag)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("config: %s: scheme must be http or https", flag)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("config: %s: URL needs a host", flag)
	}
	if u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("config: %s: URL must not carry credentials, a query or a fragment", flag)
	}
	return nil
}

// asciiDigits reports whether s is nonempty ASCII decimal digits only.
func asciiDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// dialAddr checks a client dial target: host:port with a nonempty host and an
// ASCII decimal port. Unlike a listen address it may name a host.
func dialAddr(flag, addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("config: %s: %q: %w", flag, addr, err)
	}
	if host == "" {
		return fmt.Errorf("config: %s: %q: host must not be empty", flag, addr)
	}
	if !asciiDigits(port) {
		return fmt.Errorf("config: %s: %q: port must be 1-65535", flag, addr)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("config: %s: %q: port must be 1-65535", flag, addr)
	}
	return nil
}

// loopbackDial reports whether a plaintext dial target stays on loopback.
func loopbackDial(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

// loopbackHost reports whether the listen host is loopback only.
func loopbackHost(flag, addr string) (bool, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false, fmt.Errorf("config: %s: %q: %w", flag, addr, err)
	}
	if host == "localhost" {
		return true, nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return false, fmt.Errorf("config: %s: %q: host must be an IP literal or localhost", flag, addr)
	}
	return ip.IsLoopback(), nil
}
