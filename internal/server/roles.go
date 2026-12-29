package server

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/agents"
	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/envupgrade"
	"github.com/nathabonfim59/bamboo-raft/internal/gc"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	snapshotsplugin "github.com/nathabonfim59/bamboo-raft/internal/lifecycle/snapshots"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/server/nodegateway"
	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
	"github.com/nathabonfim59/bamboo-raft/internal/version"
	"github.com/nathabonfim59/bamboo-raft/internal/warmpool"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// HTTP server bounds. There is deliberately no ReadTimeout or WriteTimeout:
// streamed commands and uploads may take as long as both sides allow. Header
// size and idle time are still bounded.
const (
	httpReadHeaderTimeout = 10 * time.Second
	httpIdleTimeout       = 120 * time.Second
	httpMaxHeaderBytes    = 1 << 20
)

// runAPI starts the public HTTP role. It owns one store handle, the auth
// bootstrap and the bearer stack; it reaches nodes only through the internal
// gateway client factory.
//
// objects is the object store, nil when none is configured. Its presence
// enables resume on another node and fork (both need a generation), and its
// absence makes the fork handler answer 409 snapshots_disabled. The api role
// also reads stored command output from it (the command history's logs).
func runAPI(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, openStore StoreOpener, shutdownTimeout time.Duration, objects objstore.Store) error {
	store, err := openStore(ctx, config.RoleAPI)
	if err != nil {
		return err
	}
	defer store.Close()

	keys, err := auth.LoadKeysFileWithPrefix(ctx, cfg.Auth.KeysFile, cfg.Auth.KeyPrefix)
	if err != nil {
		return err
	}
	authn, err := bootstrapAuth(ctx, store, keys, cfg.Auth.KeyPrefix, logger, options.APIKeys)
	if err != nil {
		return err
	}
	// After the bootstrap, so that the account of a configured key exists.
	unknown, err := store.SyncInstallAdmins(ctx, cfg.Auth.AdminAccounts)
	if err != nil {
		return fmt.Errorf("api: set the install admins: %w", err)
	}
	for _, name := range unknown {
		logger.WarnContext(ctx, "api: -auth.admin-accounts names no account; none is created", "account", name)
	}
	// Key use is counted per request and written every 10 s. The recorder
	// stops only after the last request returned (this defer runs after
	// serveHTTP joined every handler) and before the store closes, and its
	// last flush writes what the final requests counted.
	usesCtx, stopUses := context.WithCancel(context.WithoutCancel(ctx))
	var usesWG sync.WaitGroup
	usesWG.Go(func() { authn.uses.run(usesCtx) })
	defer usesWG.Wait()
	defer stopUses()
	gatewayTLS, err := gatewayClientTLS(ctx, &cfg.Node)
	if err != nil {
		return err
	}
	factory := nodegateway.NewClientFactory(cfg.Node.GatewayDial, cfg.Node.GatewayToken, gatewayTLS)
	schedOpts := scheduler.Options{
		Store:   store,
		Dial:    gatewaySchedulerDial(factory),
		Log:     logger,
		Restore: snapshotRestoreResolver{store: store},
		// The warm pool in admission: whatever -pool.size says here, ready
		// rows may exist (another role's sizes, or sizes just lowered). A
		// config not from Load has no max age: Load's default then.
		Pool:       store,
		PoolMaxAge: cmp.Or(cfg.Pool.MaxAge, config.DefaultPoolMaxAge),
		PoolAgents: cfg.Pool.Agents,

		MemorySnapshots: cfg.Lifecycle.MemorySnapshots,
	}
	// with an object store, an archived sandbox whose disk node
	// cannot take it resumes on another node from its last generation.
	if objects != nil {
		schedOpts.ResumeElsewhere = store
		// -lifecycle.rebalance: a create that fits only after giving up safe
		// stopped disks makes room first (off by default).
		if cfg.Lifecycle.Rebalance {
			schedOpts.RebalanceStore = store
			schedOpts.Evictor = gatewayEvictor{factory: factory}
		}
	}
	placer, err := scheduler.New(schedOpts)
	if err != nil {
		return err
	}
	hosting, err := newAPIHosting(cfg, store, logger)
	if err != nil {
		return err
	}
	core, err := api.NewCoreHandlers(api.CoreOptions{
		Hosting:   hosting,
		Store:     store,
		Admission: apiAdmission{placer: placer, batches: placer},
		Batch:     apiAdmission{placer: placer, batches: placer},
		Logger:    logger,
		Clients:   gatewayAPICommands(factory),

		SecondsPerDollar: int64(cfg.API.SecondsPerDollar),
	})
	if err != nil {
		return err
	}
	lifecycleRoutes, err := api.NewLifecycleHandlers(api.LifecycleOptions{
		Store:  store,
		Resume: apiResumeAdmission{scheduler: placer},
		Logger: logger,
		Memory: memorySettings(cfg.Lifecycle, objects != nil),
	})
	if err != nil {
		return err
	}
	// With an object store a save pins a generation instead of a node artifact.
	saved, err := api.NewSavedSnapshotHandlers(api.SavedSnapshotOptions{Store: store, Logger: logger, ObjectStore: objects != nil})
	if err != nil {
		return err
	}
	// The named-snapshot routes are the same handlers on the same store; only
	// the answers' type names differ.
	named, err := api.NewNamedSnapshotHandlers(api.SavedSnapshotOptions{Store: store, Logger: logger, ObjectStore: objects != nil})
	if err != nil {
		return err
	}
	snapshotShares, err := api.NewSnapshotShareHandlers(api.SnapshotShareOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	snapshotListings, err := api.NewGenerationHandlers(api.GenerationOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	lookup := commandTargets{store: store}
	clients := gatewayAPICommands(factory)
	commandOptions := commandsOptions(cfg, store, clients, logger)
	commands, err := api.NewCommandsHandler(commandOptions)
	if err != nil {
		return err
	}
	status, err := api.NewCommandStatusHandler(commandOptions)
	if err != nil {
		return err
	}
	attach, err := api.NewCommandAttachHandler(api.CommandAttachOptions{CommandsOptions: commandOptions})
	if err != nil {
		return err
	}
	stop, err := api.NewCommandStopHandler(commandOptions)
	if err != nil {
		return err
	}
	files, err := api.NewFilesHandlers(api.FilesOptions{
		Lookup:  lookup,
		Clients: clients,
		Logger:  logger,
	})
	if err != nil {
		return err
	}
	ssh, err := api.NewSSHKeyHandler(api.SSHKeyOptions{
		Store:   store,
		Clients: clients,
		Logger:  logger,
	})
	if err != nil {
		return err
	}
	recoverSandbox, err := api.NewRecoverHandler(api.RecoverOptions{
		Store:   store,
		Clients: clients,
		Logger:  logger,
	})
	if err != nil {
		return err
	}
	shareRoutes, err := api.NewShareHandlers(store, logger)
	if err != nil {
		return err
	}
	// A fork is admitted through placement and the store; without an object
	// store the handler refuses it (409 snapshots_disabled).
	forkSandbox, err := api.NewForkHandler(api.ForkOptions{
		Store:       store,
		Admission:   apiForkAdmission{placer: placer, store: store},
		ObjectStore: objects != nil,
		Logger:      logger,
	})
	if err != nil {
		return err
	}
	info, err := api.NewInfoHandler(api.InfoOptions{
		Version:          version.Version,
		StreamMaxSeconds: cfg.Commands.StreamMaxSeconds,
		Detached:         true,
	})
	if err != nil {
		return err
	}
	uploadKey, err := DeriveUploadSigningKey(cfg.Secrets.MasterKey)
	if err != nil {
		return err
	}
	downloadKey, err := DeriveDownloadSigningKey(cfg.Secrets.MasterKey)
	if err != nil {
		return err
	}

	// Account quotas: the store enforces the profiles, GET /limits reports
	// them and the routes that start a sandbox carry the rate limit headers.
	store.SetQuotas(cfg.Quota.Profiles)
	// The wallet of a request is picked in one place; -api.org-header-aliases
	// adds names of the org header to the built-in one.
	wallets, err := api.NewWalletResolver(api.WalletOptions{
		Store: store, HeaderAliases: cfg.API.OrgHeaderAliases, Logger: logger,
	})
	if err != nil {
		return err
	}
	limits, err := api.NewLimits(api.LimitsOptions{Store: store, Wallets: wallets, Logger: logger})
	if err != nil {
		return err
	}
	orgs, err := api.NewOrgHandlers(api.OrgOptions{Store: store, Wallets: wallets, Logger: logger})
	if err != nil {
		return err
	}
	members, err := api.NewMemberHandlers(api.MemberOptions{
		Store: store, Wallets: wallets, KeyPrefix: cfg.Auth.KeyPrefix, Logger: logger,
		SecondsPerDollar: int64(cfg.API.SecondsPerDollar),
	})
	if err != nil {
		return err
	}
	policies, err := api.NewPolicyHandlers(store, logger)
	if err != nil {
		return err
	}
	core = limits.StartLimitHeaders(core)
	lifecycleRoutes = limits.StartLimitHeaders(lifecycleRoutes)
	forkSandbox = limits.StartLimitHeaders(api.Handlers{ForkSandbox: forkSandbox}).ForkSandbox

	// Every route registers through a recorder: before the role serves,
	// authz.Check proves the route table and the registered routes match. The
	// access wrapper uses the same table and runs after ServeMux path matching.
	routes := api.AuthzRoutes()
	access, err := api.NewSandboxAccess(api.SandboxAccessOptions{Store: store, Wallets: wallets, Logger: logger})
	if err != nil {
		return err
	}
	if err := access.Check(routes); err != nil {
		return err
	}
	protectedMux := http.NewServeMux()
	protected := authz.NewRecorder(protectedMux)
	protected.Wrap(routes, access.Wrap)
	api.RegisterLimits(protected, limits)
	api.RegisterOrgs(protected, orgs)
	api.RegisterMembers(protected, members)
	api.RegisterPolicies(protected, policies)
	api.Register(protected, core)
	api.Register(protected, lifecycleRoutes)
	api.Register(protected, api.Handlers{RecoverSandbox: recoverSandbox})
	api.Register(protected, api.Handlers{ForkSandbox: forkSandbox})
	api.Register(protected, shareRoutes)
	// Fork from a named snapshot: the v1 fork's handler, a second way to find
	// its source. It shares the fork's limits and rate limit headers.
	snapshotFork, err := api.NewSnapshotForkHandler(api.ForkOptions{
		Store:       store,
		Admission:   apiForkAdmission{placer: placer, store: store},
		ObjectStore: objects != nil,
		Logger:      logger,
	}, store)
	if err != nil {
		return err
	}
	snapshotFork = limits.StartLimitHeaders(api.Handlers{ForkSandbox: snapshotFork}).ForkSandbox
	protected.HandleFunc("POST "+api.PathSnapshotFork, snapshotFork)
	api.RegisterSavedSnapshots(protected, saved)
	api.RegisterNamedSnapshots(protected, named)
	// The caller's address uses the rule of the per-IP limit: the peer, or the
	// client a trusted proxy forwarded.
	api.RegisterCallerAddress(protected, api.NewCallerAddressHandler(api.CallerAddressOptions{
		TrustedProxies: cfg.Server.TrustedProxies,
	}))
	api.RegisterSnapshotShares(protected, snapshotShares)
	api.Register(protected, snapshotListings)
	protected.HandleFunc("POST "+api.CommandsPath, commands.ServeHTTP)
	protected.HandleFunc("GET "+api.ProcessStatusPath, status.ServeHTTP)
	protected.HandleFunc("GET "+api.CommandAttachPath, attach.ServeHTTP)
	protected.HandleFunc("DELETE "+api.ProcessStatusPath, stop.ServeHTTP)
	api.RegisterFiles(protected, files)
	// Command history: the logs read stored output, objects included.
	history, err := api.NewHistoryHandlers(api.HistoryOptions{Store: store, Objects: objects, Clients: clients, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterHistory(protected, history)
	processList, err := api.NewProcessesHandler(api.ProcessesOptions{Store: store, Lookup: lookup, Clients: clients, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterProcesses(protected, processList)
	protected.Handle("POST "+api.PathSandboxSSHKey, ssh)

	bearer := authn.Middleware

	rootMux := http.NewServeMux()
	root := authz.NewRecorder(rootMux)
	// protectedStack serves every root mount of the protected mux; guardRoot
	// puts the bearer stack and, inside it, the access step around each route
	// registered on root itself, unless its rule is public.
	protectedStack, guardRoot := authzStacks(bearer, routes, access.Wrap, protectedMux, rootMux)
	root.Wrap(routes, guardRoot)
	// The warning for nodes whose output nobody collects comes from a value
	// the api role refreshes in the background; /healthz never queries.
	collectorWarn := &collectorWarning{}
	root.HandleFunc("GET "+HealthPath, healthWithWarning(collectorWarn))
	root.Mount("/api/v1/", protectedStack)
	root.Handle("GET "+api.PathInfo, info)
	// The members extension and the admin routes, extension paths under
	// prefixes of their own, with the same bearer stack.
	for _, path := range []string{
		api.PathExtOrgs, api.PathExtOrgs + "/", api.PathExtInviteAccept,
		api.PathAdminAccounts, api.PathAdminAccounts + "/",
		api.PathAdminPolicies, api.PathAdminPolicies + "/", api.PathSandboxPolicies,
	} {
		root.Mount(path, protectedStack)
	}
	// Hosted ports: the v1 host route and the list/hide extensions live on
	// the protected mux; the extension paths need their own root entries to
	// get the same bearer stack.
	api.RegisterHosting(protected, hosting)
	// The v1 list and removal of hosted ports are under /api/v1, so the shared
	// bearer mount covers them.
	api.RegisterHostedPorts(protected, hosting)
	root.Mount(api.PathSandboxHosts, protectedStack)
	root.Mount(api.PathSandboxHostPort, protectedStack)
	// The desktop route lives on the protected mux under /api/v1, so the
	// shared bearer mount already covers it.
	desktop, err := newAPIDesktop(cfg, store, clients, logger)
	if err != nil {
		return err
	}
	api.RegisterDesktop(protected, desktop)
	// The browser-only view is an extension: its path needs its own root
	// entry to get the same bearer stack.
	api.RegisterBrowser(protected, api.NewBrowser(desktop))
	root.Mount("POST "+api.PathSandboxBrowser, protectedStack)
	api.RegisterDesktopStart(protected, api.NewDesktopStart(desktop))
	root.Mount("POST "+api.PathSandboxDesktopStart, protectedStack)
	// Raw ports, extension paths with the same bearer stack.
	rawPorts, err := api.NewRawPortHandlers(api.RawPortOptions{Store: store, Clients: clients, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterRawPorts(protected, rawPorts)
	root.Mount(api.PathSandboxPorts, protectedStack)
	root.Mount(api.PathSandboxPort, protectedStack)
	tunnels, err := api.NewTunnelHandlers(api.TunnelOptions{Store: store, Clients: clients, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterTunnels(protected, tunnels)
	root.Mount(api.PathSandboxTunnels, protectedStack)
	root.Mount(api.PathSandboxTunnel, protectedStack)
	root.Mount("POST "+api.PathSnapshotFork, protectedStack)
	// Memory snapshots: the suspend, and the read and erase of a sandbox's memory.
	root.Mount(api.PathSandboxSuspend, protectedStack)
	root.Mount(api.PathSandboxMemory, protectedStack)
	// The share with its options.
	root.Mount(api.PathSandboxShareOptions, protectedStack)
	// Webhooks live under /api/v1, so the shared bearer mount covers them.
	webhookRoutes, err := api.NewWebhookHandlers(api.WebhookOptions{
		Store:               store,
		AllowPrivateTargets: cfg.Webhooks.AllowPrivateTargets,
		Logger:              logger,
	})
	if err != nil {
		return err
	}
	api.RegisterWebhooks(protected, webhookRoutes)
	// API keys: /api/v1/api-keys, under the same bearer mount.
	apiKeyRoutes, err := api.NewAPIKeyHandlers(api.APIKeyOptions{
		Store:  store,
		Prefix: cfg.Auth.KeyPrefix,
		Logger: logger,

		SecondsPerDollar: int64(cfg.API.SecondsPerDollar),
	})
	if err != nil {
		return err
	}
	api.RegisterAPIKeys(protected, apiKeyRoutes)
	// The account's OpenTelemetry export: /api/v1/telemetry, with its test export.
	telemetryRoots, err := webhooks.LoadRootCAs(cfg.Telemetry.CAFile)
	if err != nil {
		return err
	}
	telemetryRoutes, err := api.NewTelemetryHandlers(api.TelemetryOptions{
		Store: store,
		Tester: telemetry.NewTester(store, telemetry.NewExporter(telemetry.ExporterOptions{
			AllowPrivate: cfg.Telemetry.AllowPrivateTargets, RootCAs: telemetryRoots,
		}), version.Version, 0),
		AllowPrivateTargets: cfg.Telemetry.AllowPrivateTargets,
		Logger:              logger,
	})
	if err != nil {
		return err
	}
	api.RegisterTelemetry(protected, telemetryRoutes)
	// Environments, /secrets and POST /repos live under /api/v1 too. The upgrade
	// route and the hot push of /secrets share one runner.
	upgrades, err := envupgrade.New(envupgrade.Options{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	store.SetAllowPrivateCustomAPIs(cfg.AIProxy.AllowPrivateCustomAPIs)
	environmentRoutes, err := api.NewEnvironmentHandlers(api.EnvironmentOptions{
		Store: store, Usage: store, Profiles: store, Logger: logger,
		Upgrader: upgrades, Pusher: environmentPusher{runner: upgrades, counter: store, log: logger},
		ProxyMode: store.AIProxyMode,
	})
	if err != nil {
		return err
	}
	api.RegisterEnvironments(protected, environmentRoutes)
	// The AI credential profiles live under /api/v1 too.
	credentialProfiles, err := api.NewCredentialProfileHandlers(api.CredentialProfileOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterCredentialProfiles(protected, credentialProfiles)
	// The AI proxy switch, usage and per-sandbox access live under /api/v1 too.
	aiUsage, err := api.NewAIUsageHandlers(api.AIUsageOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterAIUsage(protected, aiUsage)
	// The events listing lives under /api/v1 too.
	events, err := api.NewEventsHandler(api.EventsOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterEvents(protected, events)
	// The event stream: one LISTEN connection for the instance (the hub) and a
	// small pool of its own for the streams' reads, so that open streams never
	// take a connection the other routes wait for. Both are held only while
	// streams are open: the pool gives back the connection that opened it and
	// closes a connection idle for a minute (poolIdle), and the hub dials while
	// it has subscriptions. The hub stops and is joined before its store
	// closes.
	streamStore, err := openStore(ctx, roleAgentStream)
	if err != nil {
		return err
	}
	defer streamStore.Close()
	streamStore.CloseIdle()
	streamHub, err := agents.NewStreamHub(agents.StreamHubOptions{Store: streamStore, Logger: logger})
	if err != nil {
		return err
	}
	hubCtx, stopHub := context.WithCancel(ctx)
	var hubWG sync.WaitGroup
	hubWG.Go(func() { _ = streamHub.Run(hubCtx) })
	defer hubWG.Wait()
	defer stopHub()
	eventStream, err := api.NewEventStreamHandler(api.EventStreamOptions{
		Store: streamStore, Hub: streamHub, Logger: logger,
		PerAccount: cfg.Server.EventStreamsPerAccount, PerInstance: cfg.Server.EventStreamsMax,
	})
	if err != nil {
		return err
	}
	api.RegisterEventStream(protected, eventStream)
	// The setup of a sandbox's latest start (P12).
	setupRoutes, err := api.NewSetupHandlers(api.SetupOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterSetup(protected, setupRoutes)
	root.Mount(api.PathSandboxSetup, protectedStack)
	// Git credentials, registered repositories and GET /repos (P10). The
	// extension paths need their own root entries for the bearer stack; GET
	// /repos is under /api/v1/. The repository sync runs under the role's context
	// and is joined before the store closes.
	gitCredentials, err := api.NewGitCredentialHandlers(api.GitCredentialOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterGitCredentials(protected, gitCredentials)
	root.Mount(api.PathGitCredentials, protectedStack)
	root.Mount(api.PathGitCredential, protectedStack)
	root.Mount(api.PathRepositories, protectedStack)
	// A deletion with its steps and their evidence (P17).
	deletionSteps, err := api.NewDeletionStepsHandler(api.DeletionStepsOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterDeletionSteps(protected, deletionSteps)
	root.Mount(api.PathDeletionSteps, protectedStack)
	// The account's data retention (P19): /api/v1/account/data-retention and the
	// two extension routes under /api/bbraft/data-retention.
	dataRetention, err := api.NewDataRetentionHandlers(api.DataRetentionOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterDataRetention(protected, dataRetention)
	root.Mount(api.PathDataRetentionImpact, protectedStack)
	root.Mount(api.PathDataRetentionOperations, protectedStack)
	// Snapshot deletions (P18): DELETE /snapshots/{id} and
	// DELETE /sandboxes/{id}/snapshots, under the /api/v1/ mount.
	snapshotDeletions, err := api.NewSnapshotDeletionHandlers(api.SnapshotDeletionOptions{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterSnapshotDeletions(protected, snapshotDeletions)
	// Snapshot reads: the tree and the files through an inspector on a node, the
	// download as signed URLs of the object store when the operator allows it.
	snapshotReads, err := api.NewSnapshotReadHandlers(api.SnapshotReadOptions{
		Store: store, Nodes: placer, Clients: clients, Objects: objects,
		DownloadURLs: cfg.API.SnapshotDownload, Logger: logger,
	})
	if err != nil {
		return err
	}
	api.RegisterSnapshotReads(protected, snapshotReads)
	// The syncs run under a context of their own, cancelled before they are
	// joined: when the role ends by an error ctx is still alive, and a running
	// sync would hold the exit until its own timeout.
	syncCtx, stopSyncs := context.WithCancel(ctx)
	repoListing, err := api.NewRepoListing(api.RepoListingOptions{Store: store, BaseContext: syncCtx, Logger: logger})
	if err != nil {
		stopSyncs()
		return err
	}
	defer repoListing.Wait()
	defer stopSyncs()
	api.RegisterRepoListing(protected, repoListing)
	// The credential route of a sandbox's git is reached only through the guest
	// calls (the pump runs on `protected`; no bearer entry in root).
	gitCredentialRoute, err := api.NewGitCredentialRoute(api.GitCredentialRouteOptions{Pins: store, Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterGitCredentialRoute(protected, gitCredentialRoute)
	// The agents: the v1 routes live under /api/v1 (the shared bearer mount);
	// the agent server's hello and event batches are reached only through the
	// guest calls, like the git credential route. Commands are delivered by
	// the lifecycle role's dispatcher: nothing here reaches a node.
	agentRoutes, err := api.NewAgentHandlers(api.AgentOptions{Store: store, Logger: logger, Catalog: cfg.Agents.Catalog})
	if err != nil {
		return err
	}
	api.RegisterAgents(protected, agentRoutes)
	// The account's agent settings are an extension path (/api/bbraft): it needs
	// its own root entry for the bearer stack.
	root.Mount(api.PathAgentSettings, protectedStack)
	agentService, err := agents.New(agents.Options{Store: store, Logger: logger})
	if err != nil {
		return err
	}
	agentGuest, err := api.NewAgentGuestHandlers(api.AgentGuestOptions{Service: agentService, Store: store, Logger: logger})
	if err != nil {
		return err
	}
	api.RegisterAgentGuest(protected, agentGuest)
	if options.APIHooks.RegisterUploads != nil {
		if err := options.APIHooks.RegisterUploads(root, UploadDeps{
			Lookup:     lookup,
			Clients:    clients,
			SigningKey: uploadKey[:],
			BaseURL:    cfg.Server.PublicURL,
			Logger:     logger,
		}); err != nil {
			return err
		}
	} else {
		uploads, err := api.NewUploadsHandlers(api.UploadsOptions{
			Lookup:     lookup,
			Clients:    clients,
			SigningKey: uploadKey[:],
			BaseURL:    cfg.Server.PublicURL,
			Logger:     logger,
		})
		if err != nil {
			return err
		}
		root.Handle("POST "+api.UploadsPath, http.HandlerFunc(uploads.Issue))
		root.Handle("PUT "+api.UploadReceiverPath, uploads.Receive)
	}
	downloads, err := api.NewDownloadsHandlers(api.DownloadsOptions{
		Lookup:     lookup,
		Clients:    clients,
		SigningKey: downloadKey[:],
		BaseURL:    cfg.Server.PublicURL,
		Logger:     logger,
	})
	if err != nil {
		return err
	}
	root.Handle("POST "+api.DownloadsPath, http.HandlerFunc(downloads.Issue))
	root.Handle("GET "+api.DownloadReceiverPath, downloads.Receive)
	// Every route is registered: a route without a rule, or a rule without
	// a route, stops the role here. The error names only route patterns.
	if err := authz.Check(routes, slices.Concat(protected.Patterns(), root.Patterns())); err != nil {
		logger.ErrorContext(ctx, "api: route table does not match the registered routes", "error", err)
		return err
	}
	if unwrapped := slices.Concat(protected.Unwrapped(), root.Unwrapped()); len(unwrapped) > 0 {
		return fmt.Errorf("api: routes registered without the access step: %s", strings.Join(unwrapped, ", "))
	}

	// Guest calls (D3, D4): in-VM tools reach the allowlisted protected
	// routes as the stamped sandbox's owner, without the bearer stack (and
	// without authz.Enforce: their allowlist decides). The pump stops and is
	// joined before the store closes.
	guestPump, err := newGuestCallPump(store, factory, safeDefaults(protectedMux), logger)
	if err != nil {
		return err
	}
	guestCtx, stopGuestCalls := context.WithCancel(ctx)
	var guestCalls sync.WaitGroup
	guestCalls.Go(func() {
		if err := guestPump.Run(guestCtx); err != nil {
			logger.ErrorContext(guestCtx, "guest calls: pump stopped", "error", err)
		}
	})
	defer guestCalls.Wait()
	defer stopGuestCalls()
	// The health warning for uncollected output: refreshed every 30 s, joined
	// before the store closes.
	warnCtx, stopWarn := context.WithCancel(ctx)
	var warnWG sync.WaitGroup
	warnWG.Go(func() {
		collectorWarn.run(warnCtx, newCollectorWatch(store, nil, options.CollectorWarning), cmp.Or(options.CollectorWarning.HealthEvery, healthRefreshEvery))
	})
	defer warnWG.Wait()
	defer stopWarn()

	// Per-IP request limit: covers /api/v1 and /api/bbraft only (the health
	// endpoint and the in-process guest-call path stay uncounted). It runs
	// before authentication — a flood of bad tokens is limited too.
	ipLimiter, err := api.NewIPLimiter(api.IPLimiterOptions{
		Limit:          cfg.Server.IPRateLimit,
		Tracked:        cfg.Server.IPRateLimitTracked,
		TrustedProxies: cfg.Server.TrustedProxies,
		Logger:         logger,
	})
	if err != nil {
		return err
	}

	tracker := newRequestTracker()
	handler := tracker.wrap(apierr.RequestID(api.NoStore(ipLimiter.Wrap(safeDefaults(rootMux)))))
	requestCtx, cancelRequests := context.WithCancel(ctx)
	defer cancelRequests()
	listener, err := roleListener(ctx, options.Listeners.API, cfg.Server.Listen)
	if err != nil {
		return err
	}
	if cfg.Server.TLSCertFile != "" {
		listener, err = tlsListener(listener, cfg.Server.TLSCertFile, cfg.Server.TLSKeyFile)
		if err != nil {
			return err
		}
	}
	return serveHTTP(ctx, logger, &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpIdleTimeout,
		MaxHeaderBytes:    httpMaxHeaderBytes,
		BaseContext:       func(net.Listener) context.Context { return requestCtx },
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
	}, listener, tracker, cancelRequests, shutdownTimeout)
}

// roleAgentDispatch names the lifecycle role's second store handle, the
// agents' command dispatcher's ([agents.DispatchConns] connections).
const roleAgentDispatch config.Role = "agent-dispatch"

// roleAgentStream names the api role's second store handle, the event
// streams' ([agents.StreamHubConns] connections).
const roleAgentStream config.Role = "agent-stream"

// runLifecycle starts the durable job workers with a private store and a
// gateway dialer. Handlers are fixed at construction: the saved-snapshot
// plugin supplies its map and the snapshot reconciler runs beside the workers
// under the same role context.
func runLifecycle(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, openStore StoreOpener, objects objstore.Store) error {
	store, err := openStore(ctx, config.RoleLifecycle)
	if err != nil {
		return err
	}
	defer store.Close()

	gatewayTLS, err := gatewayClientTLS(ctx, &cfg.Node)
	if err != nil {
		return err
	}
	factory := nodegateway.NewClientFactory(cfg.Node.GatewayDial, cfg.Node.GatewayToken, gatewayTLS)
	dial := gatewayLifecycleDial(factory)
	// The plugin exists before the worker (it supplies the handler map); a
	// generation-backed save reaches the worker's CutGeneration through this
	// late-bound adapter. Without an object store the node-local path stays.
	cutter := &snapshotCutter{}
	pluginOptions := snapshotsplugin.Options{
		Store:  store,
		Dial:   dial,
		Logger: logger,
	}
	if objects != nil {
		pluginOptions.Cutter = cutter
	}
	plugin, err := snapshotsplugin.New(pluginOptions)
	if err != nil {
		return err
	}
	reconciler, err := snapshotsplugin.NewReconciler(snapshotsplugin.ReconcilerOptions{
		Store:  store,
		Dial:   dial,
		Logger: logger,
	})
	if err != nil {
		return err
	}
	// the provision job re-places a manifest restore refused by a
	// node without an object store, through the same gateway factory.
	placer, err := scheduler.New(scheduler.Options{
		Store:      store,
		Dial:       gatewaySchedulerDial(factory),
		Log:        logger,
		Pool:       store,
		PoolMaxAge: cmp.Or(cfg.Pool.MaxAge, config.DefaultPoolMaxAge),
		PoolAgents: cfg.Pool.Agents,
	})
	if err != nil {
		return err
	}
	worker, err := lifecycle.New(lifecycle.Options{
		Store:            store,
		Dial:             dial,
		Logger:           logger,
		RetryBase:        seconds(cfg.Lifecycle.RetrySeconds),
		JobPoll:          seconds(cfg.Lifecycle.JobPollSeconds),
		ReaperInterval:   seconds(cfg.Lifecycle.ReaperSeconds),
		StoppedRetention: cfg.Lifecycle.StoppedRetentionOption(),
		DataRetention:    cfg.Lifecycle.DataRetentionOption(),
		Handlers:         plugin.Handlers(),
		ObjectStore:      objects,
		SnapshotInterval: seconds(cfg.Lifecycle.SnapshotIntervalSeconds),
		SnapshotTimeout:  seconds(cfg.Lifecycle.SnapshotTimeoutSeconds),
		Placer:           placer,
		NodeLostAfter:    seconds(cfg.Lifecycle.NodeLostSeconds),
		DiskLowPercent:   cfg.Lifecycle.DiskLowPercent,
		HydrationPoll:    seconds(cfg.Lifecycle.HydrationPollSeconds),
		SetupTimeout:     seconds(cfg.Lifecycle.SetupTimeoutSeconds),

		EnvironmentWorkers:    lifecycle.DefaultEnvironmentWorkers,
		EnvironmentAccountMax: lifecycle.DefaultEnvironmentAccountMax,

		DeletionQuiet: options.DeletionQuiet,

		MemorySnapshots: cfg.Lifecycle.MemorySnapshots,
	})
	if err != nil {
		return err
	}
	cutter.worker = worker

	// The chunk collector runs only with an object store: without one no
	// generation exists to collect.
	runners := 3
	var collector *gc.Collector
	if objects != nil {
		collector, err = gc.New(gc.Options{
			Store:           store,
			Objects:         objects,
			Logger:          logger,
			Interval:        seconds(cmp.Or(cfg.GC.IntervalSeconds, config.DefaultGCIntervalSeconds)),
			Grace:           seconds(cmp.Or(cfg.GC.GraceSeconds, config.DefaultGCGraceSeconds)),
			History:         seconds(cmp.Or(cfg.GC.HistorySeconds, config.DefaultGCHistorySeconds)),
			Batch:           cmp.Or(cfg.GC.Batch, config.DefaultGCBatch),
			SnapshotTimeout: seconds(cfg.Lifecycle.SnapshotTimeoutSeconds),
		})
		if err != nil {
			return err
		}
		runners++
	}

	// The warm pool always runs: with every size 0 a round only recovers and
	// deletes what rows are left (an operator who turned the pool off), and
	// calls neither placement nor a node's Info.
	warm, err := warmpool.New(warmpool.Options{
		Store:          store,
		Placer:         placer,
		Dial:           gatewayPoolDial(factory),
		Logger:         logger,
		Size:           cfg.Pool.Size,
		MaxAge:         cfg.Pool.MaxAge,
		Interval:       cfg.Pool.Interval,
		DiskLowPercent: cfg.Lifecycle.DiskLowPercent,
		Agents:         cfg.Pool.AgentList(),
		AgentsTimeout:  cfg.Pool.AgentsTimeout,
		AgentsDeny:     cfg.Pool.AgentsDeny,
	})
	if err != nil {
		return err
	}
	runners++

	// The agents' command dispatcher: the one way commands reach the agent
	// server in a sandbox, over the node gateway's port streams. It has a
	// pool of its own: its workers hold a lock connection for a whole send
	// loop, and must never take the connections the lifecycle's jobs need.
	dispatchStore, err := openStore(ctx, roleAgentDispatch)
	if err != nil {
		return err
	}
	defer dispatchStore.Close()
	agentPorts, err := newEdgePortDialer(factory, logger)
	if err != nil {
		return err
	}
	defer agentPorts.Close()
	dispatcher, err := agents.NewDispatcher(agents.DispatcherOptions{Store: dispatchStore, Dial: agentPorts, Logger: logger})
	if err != nil {
		return err
	}
	runners++

	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errCh := make(chan error, runners)
	go func() { errCh <- worker.Run(runCtx) }()
	go func() { errCh <- dispatcher.Run(runCtx) }()
	go func() { errCh <- reconciler.Run(runCtx) }()
	// The warning for nodes whose command output nobody collects (a split
	// install without the logs role); it only logs.
	watch := newCollectorWatch(store, logger, options.CollectorWarning)
	go func() {
		runCollectorWatch(runCtx, watch, cmp.Or(options.CollectorWarning.LifecycleEvery, collectorWatchEvery))
		errCh <- nil
	}()
	if collector != nil {
		go func() { errCh <- collector.Run(runCtx) }()
	}
	go func() { errCh <- warm.Run(runCtx) }()
	var first error
	for range runners {
		if err := <-errCh; err != nil && first == nil {
			first = err
			cancel(err)
		}
	}
	return first
}

// runNodeHub starts the node link listener, the authenticated internal
// gateway and the inventory poller. The hub exists only in this role.
func runNodeHub(ctx context.Context, cfg *config.Config, logger *slog.Logger, options Options, openStore StoreOpener) error {
	store, err := openStore(ctx, config.RoleNodeHub)
	if err != nil {
		return err
	}
	defer store.Close()

	tokens, err := auth.LoadNodeTokensFile(ctx, cfg.Node.TokensFile)
	if err != nil {
		return err
	}
	hub := nodelink.NewHub(refuseForgottenNodes(store, tokens.Authenticator()), logger)
	gateway, err := nodegateway.New(hub, cfg.Node.GatewayToken)
	if err != nil {
		return err
	}
	nodeListener, err := roleListener(ctx, options.Listeners.Node, cfg.Node.Listen)
	if err != nil {
		return err
	}
	defer nodeListener.Close()
	if cfg.Node.TLSCertFile != "" {
		nodeListener, err = tlsListener(nodeListener, cfg.Node.TLSCertFile, cfg.Node.TLSKeyFile)
		if err != nil {
			return err
		}
	}
	gatewayListener, err := roleListener(ctx, options.Listeners.Gateway, cfg.Node.GatewayListen)
	if err != nil {
		return err
	}
	defer gatewayListener.Close()
	var gatewayOptions []grpc.ServerOption
	if cfg.Node.GatewayTLSCertFile != "" {
		creds, err := nodegateway.ServerCredentials(ctx, cfg.Node.GatewayTLSCertFile, cfg.Node.GatewayTLSKeyFile)
		if err != nil {
			return err
		}
		gatewayOptions = append(gatewayOptions, grpc.Creds(creds))
	}
	inventory, err := nodegateway.NewInventory(hub, inventoryWriter{store: store, now: time.Now, kernel: newNodeKernelLog(logger)}, logger)
	if err != nil {
		return err
	}
	if options.InventoryInterval > 0 {
		inventory.Interval = options.InventoryInterval
	}

	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errCh := make(chan error, 3)
	run := func(task func(context.Context) error) {
		go func() { errCh <- task(runCtx) }()
	}
	run(func(ctx context.Context) error { return hub.Serve(ctx, nodeListener) })
	run(func(ctx context.Context) error { return gateway.Serve(ctx, gatewayListener, gatewayOptions...) })
	run(inventory.Run)

	var first error
	for range 3 {
		if err := <-errCh; err != nil && first == nil {
			first = err
			cancel(err)
		}
	}
	return first
}

// roleListener uses a provided test listener or binds the configured
// address with the run context.
func roleListener(ctx context.Context, provided net.Listener, addr string) (net.Listener, error) {
	if provided != nil {
		return provided, nil
	}
	var lc net.ListenConfig
	return lc.Listen(ctx, "tcp", addr)
}

// tlsListener wraps ln with the certificate pair. A malformed pair closes
// ln so startup failure leaks no socket.
func tlsListener(ln net.Listener, certFile, keyFile string) (net.Listener, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		ln.Close()
		return nil, fmt.Errorf("server: load TLS pair: %w", err)
	}
	return tls.NewListener(ln, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}), nil
}

// gatewayClientTLS builds the api/lifecycle trust for the internal gateway.
// Nil means a plaintext loopback gateway. A configured pair always verifies
// the certificate; InsecureSkipVerify is never set.
func gatewayClientTLS(ctx context.Context, node *config.Node) (*tls.Config, error) {
	if node.GatewayTLSCertFile == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	conf := &tls.Config{MinVersion: tls.VersionTLS12}
	if node.GatewayCACertFile != "" {
		pem, err := os.ReadFile(node.GatewayCACertFile)
		if err != nil {
			return nil, fmt.Errorf("server: gateway CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("server: gateway CA file has no certificates")
		}
		conf.RootCAs = pool
	}
	if node.GatewayServerName != "" {
		conf.ServerName = node.GatewayServerName
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return conf, nil
}

// requestTracker counts live HTTP handlers so shutdown joins them instead of
// trusting Serve's return (Close does not join ServeHTTP goroutines). stop
// gates new entries before the wait begins, so no Add races with Wait.
type requestTracker struct {
	mu     sync.Mutex
	active int
	closed bool
	idle   chan struct{} // non-nil after stop; closed when active reaches 0
}

func newRequestTracker() *requestTracker { return &requestTracker{} }

// wrap counts every request for the whole handler lifetime.
func (t *requestTracker) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.enter() {
			http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
			return
		}
		defer t.leave()
		next.ServeHTTP(w, r)
	})
}

func (t *requestTracker) enter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.active++
	return true
}

func (t *requestTracker) leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active--
	if t.closed && t.active == 0 && t.idle != nil {
		close(t.idle)
		t.idle = nil
	}
}

// stop refuses new requests and returns a channel closed when every tracked
// handler has returned.
func (t *requestTracker) stop() <-chan struct{} {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	if t.active == 0 {
		done := make(chan struct{})
		close(done)
		return done
	}
	t.idle = make(chan struct{})
	return t.idle
}

// serveHTTP serves until ctx ends or the listener fails, then stops new
// requests, bounds graceful shutdown, force-closes stragglers and waits for
// every tracked handler before returning. A graceful timeout only triggers
// the force close; it never abandons handlers.
func serveHTTP(ctx context.Context, logger *slog.Logger, srv *http.Server, ln net.Listener, tracker *requestTracker, cancelRequests context.CancelFunc, shutdownTimeout time.Duration) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	select {
	case err := <-serveErr:
		// The listener failed without a shutdown request: cancel every
		// request context, refuse new requests, close active connections
		// and join their handlers.
		idle := tracker.stop()
		cancelRequests()
		_ = srv.Close()
		<-idle
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		idle := tracker.stop()
		cancelRequests()
		shutdownCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		err := srv.Shutdown(shutdownCtx)
		stop()
		if err != nil {
			logger.Warn("api: graceful shutdown timed out; closing", "error", safeErrorName(err))
			_ = srv.Close()
		}
		// Join every handler unconditionally. Production handlers observe
		// the canceled request context or the force-closed body; a handler
		// that does not is a bug, never a reason to close its store under
		// it.
		<-idle
		if err := <-serveErr; err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	}
}

// seconds converts a positive configured interval to a duration.
func seconds(n int) time.Duration { return time.Duration(n) * time.Second }

// authzStacks builds the api role's bearer stacks with the route table's
// action check inside them, after the key lookup bearer ends with.
// protectedStack serves every root mount of the protected mux, checked
// against the protected pattern a request matches; the protected mux's own
// recorder puts access around its handlers. guardRoot is the wrapper of the
// routes registered on root itself: the bearer stack checked against root's
// pattern, with access inside it, because access needs the identity the bearer
// stack sets. Only a route whose rule is public runs without a bearer: a route
// without a rule is guarded too.
func authzStacks(bearer func(http.Handler) http.Handler, routes authz.Table, access authz.Wrapper, protected, root *http.ServeMux) (protectedStack http.Handler, guardRoot authz.Wrapper) {
	protectedStack = bearer(authz.Enforce(protected, routes, safeDefaults(protected)))
	guardRoot = func(pattern string, rule authz.Rule, next http.Handler) http.Handler {
		if rule.Level == authz.Public {
			return next
		}
		return bearer(authz.Enforce(root, routes, access(pattern, rule, next)))
	}
	return protectedStack, guardRoot
}

// safeDefaults converts the ServeMux's unmatched-path and wrong-method
// answers into the API error envelope. Matched routes pass through
// untouched, so streaming and handlers that already write envelopes keep
// full control.
func safeDefaults(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		buffered := &bufferedResponse{header: make(http.Header)}
		handler.ServeHTTP(buffered, r)
		switch buffered.status {
		case http.StatusNotFound:
			apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeNotFound, "not found"))
		case http.StatusMethodNotAllowed:
			if allow := buffered.header.Get("Allow"); allow != "" {
				w.Header().Set("Allow", allow)
			}
			apierr.WriteError(w, r, apierr.New(http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed"))
		default:
			buffered.flush(w)
		}
	})
}

// bufferedResponse captures the small default error answers so they can be
// replaced by an envelope.
type bufferedResponse struct {
	header http.Header
	status int
	body   []byte
}

func (b *bufferedResponse) Header() http.Header { return b.header }

func (b *bufferedResponse) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
}

func (b *bufferedResponse) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	b.body = append(b.body, p...)
	return len(p), nil
}

// flush copies the captured response to the real writer.
func (b *bufferedResponse) flush(w http.ResponseWriter) {
	for key, values := range b.header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	status := b.status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(b.body)
}
