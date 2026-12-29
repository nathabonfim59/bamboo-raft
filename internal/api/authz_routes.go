package api

import "github.com/nathabonfim59/bamboo-raft/internal/authz"

// PathHealth is the api role's unauthenticated liveness endpoint. It lives
// here so that the route table can name it.
const PathHealth = "/healthz"

// AuthzRoutes returns the route table of the api role: for every pattern the
// server registers, the API-key action a request needs and the access level
// it needs. The server refuses to start when the table and the registered
// routes differ (authz.Check) or a sandbox route names no sandbox
// (SandboxAccess.Check), and refuses a request whose key lacks the action
// (authz.Enforce) or whose caller lacks the level (SandboxAccess.Wrap).
//
// A new route gets its entry here, in the same change, written with the path
// constant it is registered with. Each call returns a new map.
func AuthzRoutes() authz.Table {
	return authz.Table{
		// Public: no bearer stack. The receivers check their signed token.
		"GET " + PathHealth:           {Level: authz.Public},
		"PUT " + UploadReceiverPath:   {Level: authz.Public},
		"GET " + DownloadReceiverPath: {Level: authz.Public},

		// An account-level route is closed to org keys unless its rule says
		// OrgKey (authz.Rule). These open now: they answer an org key from
		// what it may know (the person's identity, the limits of the wallet it
		// resolves to, the server, its own org), and the sandbox, snapshot and
		// environment routes whose handlers resolve and filter by that wallet.
		"GET " + PathMe:     {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"GET " + PathLimits: {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"GET " + PathInfo:   {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},

		// The address the server sees the caller at. The v1 API lets any key
		// read it; here it needs account.read, like /me.
		"GET " + PathCallerAddress: {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},

		// Organizations. Listing is account.read and an org key sees only its
		// own org; the active wallet and an org's settings change with
		// account.admin, which an org key never uses.
		"GET " + PathOrgs:         {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"PATCH " + PathOrg:        {Action: authz.AccountAdmin, Level: authz.Account},
		"PATCH " + PathOrgsActive: {Action: authz.AccountAdmin, Level: authz.Account},

		// Members and invites. No org key: a person manages an organization.
		// What a role may do is the store's check.
		"POST " + PathExtOrgs:          {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathExtOrg:         {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathExtOrgTransfer:   {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathExtOrgMembers:     {Action: authz.AccountRead, Level: authz.Account},
		"PATCH " + PathExtOrgMember:    {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathExtOrgMember:   {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathExtOrgInvites:    {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathExtOrgInvites:     {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathExtOrgInvite:   {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathExtInviteAccept:  {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathExtOrgReassign:   {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathExtOrgSnapshots:   {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathExtOrgUsage:       {Action: authz.AccountRead, Level: authz.Account},
		"DELETE " + PathExtOrgSnapshot: {Action: authz.AccountAdmin, Level: authz.Account},

		// Accounts of the install, for install admins alone.
		"POST " + PathAdminAccounts:         {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"GET " + PathAdminAccounts:          {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"POST " + PathAdminAccountSuspend:   {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"POST " + PathAdminAccountUnsuspend: {Action: authz.AccountAdmin, Level: authz.InstallAdmin},

		// Policies: an install admin sets them, and who may use a sandbox reads
		// what they come to for it.
		"GET " + PathAdminPolicies:      {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"PUT " + PathAdminPolicy:        {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"PUT " + PathAdminAccountPolicy: {Action: authz.AccountAdmin, Level: authz.InstallAdmin},
		"GET " + PathSandboxPolicies:    {Action: authz.SandboxRead, Level: authz.SandboxUse},

		// API keys. Reading them is account.read; making, revoking and
		// rotating them is account.admin.
		"GET " + PathAPIKeys:        {Action: authz.AccountRead, Level: authz.Account},
		"POST " + PathAPIKeysScoped: {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathAPIKey:      {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathAPIKeyRotate:  {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathAPIKeyUsage:    {Action: authz.AccountRead, Level: authz.Account},

		// Sandboxes, their stops, events, setup, history and memory.
		"GET " + PathSandboxes:          {Action: authz.SandboxRead, Level: authz.Account, OrgKey: true},
		"POST " + PathSandboxes:         {Action: authz.SandboxCreate, Level: authz.Account, OrgKey: true},
		"GET " + PathSandbox:            {Action: authz.SandboxRead, Level: authz.SandboxView},
		"PATCH " + PathSandbox:          {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},
		"DELETE " + PathSandbox:         {Action: authz.SandboxDelete, Level: authz.SandboxOwner},
		"GET " + PathDeletionOperation:  {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"GET " + PathDeletionSteps:      {Action: authz.AccountRead, Level: authz.Account, OrgKey: true},
		"POST " + PathSandboxStop:       {Action: authz.SandboxStop, Level: authz.SandboxView},
		"GET " + PathSandboxStops:       {Action: authz.SandboxRead, Level: authz.SandboxView},
		"POST " + PathSandboxResume:     {Action: authz.SandboxResume, Level: authz.SandboxUse},
		"POST " + PathSandboxRecover:    {Action: authz.SandboxUpdate, Level: authz.SandboxUse},
		"POST " + PathSandboxFork:       {Action: authz.SandboxFork, Level: authz.SandboxOwner},
		"POST " + PathSandboxShare:      {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},
		"POST " + PathSandboxUnshare:    {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},
		"GET " + PathSandboxEvents:      {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathSandboxSetup:       {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistory:     {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistoryItem: {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistoryLogs: {Action: authz.SandboxRead, Level: authz.SandboxView},
		"POST " + PathSandboxSuspend:    {Action: authz.SandboxStop, Level: authz.SandboxView},
		"GET " + PathSandboxMemory:      {Action: authz.SandboxRead, Level: authz.SandboxView},
		"DELETE " + PathSandboxMemory:   {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},

		// The share with its options.
		"POST " + PathSandboxShareOptions: {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},

		// Reached only through guest calls: no bearer mount leads to them.
		"POST " + PathSandboxGitCredential: {Action: authz.AccountAdmin, Level: authz.GuestOnly},
		"POST " + PathSandboxAgentHello:    {Action: authz.AccountAdmin, Level: authz.GuestOnly},
		"POST " + PathSandboxAgentEvents:   {Action: authz.AccountAdmin, Level: authz.GuestOnly},

		// The agents of a sandbox (the events list is above).
		"POST " + PathSandboxPrompt:       {Action: authz.AgentPrompt, Level: authz.SandboxUse},
		"POST " + PathSandboxSteer:        {Action: authz.AgentPrompt, Level: authz.SandboxUse},
		"POST " + PathSandboxInterrupt:    {Action: authz.AgentPrompt, Level: authz.SandboxUse},
		"GET " + PathSandboxPromptRun:     {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathSandboxConversations: {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathSandboxEventsStream:  {Action: authz.SandboxRead, Level: authz.SandboxView},

		// The model catalog, the agents' activity and the account's agent
		// defaults.
		"GET " + PathProviderModels: {Action: authz.AccountRead, Level: authz.Account},
		"GET " + PathAgentsActivity: {Action: authz.SandboxRead, Level: authz.Account, OrgKey: true},
		"GET " + PathAgentSettings:  {Action: authz.AccountRead, Level: authz.Account},
		"PUT " + PathAgentSettings:  {Action: authz.AccountAdmin, Level: authz.Account},

		// AI credential profiles: the list reads, everything else changes keys.
		"GET " + PathCredentialProfiles:      {Action: authz.AccountRead, Level: authz.Account},
		"POST " + PathCredentialProfiles:     {Action: authz.AccountAdmin, Level: authz.Account},
		"PUT " + PathCredentialProfile:       {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathCredentialProfile:    {Action: authz.AccountAdmin, Level: authz.Account},
		"PUT " + PathCredentialProfileKey:    {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathCredentialProfileKey: {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathCredentialAccounts:      {Action: authz.AccountRead, Level: authz.Account},
		"POST " + PathCredentialAccounts:     {Action: authz.AccountAdmin, Level: authz.Account},
		"PUT " + PathCredentialAccountActive: {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathCredentialAccount:    {Action: authz.AccountAdmin, Level: authz.Account},
		"PUT " + PathCredentialCustomAPI:     {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathCredentialCustomAPI:  {Action: authz.AccountAdmin, Level: authz.Account},

		// The AI credentials proxy: its switch and blocking change what the
		// account's keys reach (account.admin); usage reads.
		"GET " + PathAIProxy:         {Action: authz.AccountRead, Level: authz.Account},
		"PUT " + PathAIProxy:         {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathAIUsage:         {Action: authz.AccountRead, Level: authz.Account},
		"GET " + PathSandboxAIUsage:  {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathSandboxUsage:    {Action: authz.SandboxRead, Level: authz.SandboxView},
		"PUT " + PathSandboxAIAccess: {Action: authz.AccountAdmin, Level: authz.SandboxOwner},

		// Commands and processes.
		"POST " + CommandsPath:        {Action: authz.Exec, Level: authz.SandboxUse},
		"GET " + ProcessStatusPath:    {Action: authz.Exec, Level: authz.SandboxUse},
		"DELETE " + ProcessStatusPath: {Action: authz.Exec, Level: authz.SandboxUse},
		"GET " + CommandAttachPath:    {Action: authz.Exec, Level: authz.SandboxUse},
		"GET " + PathSandboxProcesses: {Action: authz.Exec, Level: authz.SandboxUse},

		// Files.
		"GET " + FilesPath:             {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET " + FilesListPath:         {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET " + FilesInfoPath:         {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET " + FilesSearchPath:       {Action: authz.FileRead, Level: authz.SandboxUse},
		"GET " + FilesFindPath:         {Action: authz.FileRead, Level: authz.SandboxUse},
		"POST " + FilesReplacePath:     {Action: authz.FileWrite, Level: authz.SandboxUse},
		"GET " + ArtifactPath:          {Action: authz.FileRead, Level: authz.SandboxUse},
		"POST " + DownloadsPath:        {Action: authz.FileRead, Level: authz.SandboxUse},
		"PUT " + FilesPath:             {Action: authz.FileWrite, Level: authz.SandboxUse},
		"DELETE " + FilesPath:          {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesFolderPath:      {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesMovePath:        {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesPermissionsPath: {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + UploadsPath:          {Action: authz.FileWrite, Level: authz.SandboxUse},

		// SSH, desktop, hosted and raw ports.
		"POST " + PathSandboxSSHKey:       {Action: authz.SSH, Level: authz.SandboxUse},
		"POST " + PathSandboxDesktop:      {Action: authz.Desktop, Level: authz.SandboxUse},
		"POST " + PathSandboxBrowser:      {Action: authz.Desktop, Level: authz.SandboxUse},
		"POST " + PathSandboxDesktopStart: {Action: authz.Desktop, Level: authz.SandboxUse},
		"POST " + PathSandboxHost:         {Action: authz.Host, Level: authz.SandboxUse},
		"GET " + PathSandboxHosts:         {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxHostPort:   {Action: authz.Host, Level: authz.SandboxUse},
		"POST " + PathSandboxPorts:        {Action: authz.Host, Level: authz.SandboxUse},
		"GET " + PathSandboxPorts:         {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxPort:       {Action: authz.Host, Level: authz.SandboxUse},
		"POST " + PathSandboxTunnels:      {Action: authz.Host, Level: authz.SandboxUse},
		"GET " + PathSandboxTunnels:       {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxTunnel:     {Action: authz.Host, Level: authz.SandboxUse},

		// The v1 spelling of the hosted-port list and removal: the rules of
		// the extension routes they alias.
		"GET " + PathSandboxHostedPorts:   {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxHostedPort: {Action: authz.Host, Level: authz.SandboxUse},

		// Snapshots of sandboxes, saved snapshots and their share codes.
		"GET " + PathSnapshots:             {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"DELETE " + PathSnapshot:           {Action: authz.SnapshotWrite, Level: authz.SandboxOwner, SandboxID: authz.SandboxIDSnapshot},
		"POST " + PathSnapshotFork:         {Action: authz.SandboxFork, Level: authz.SandboxOwner, SandboxID: authz.SandboxIDSnapshot},
		"GET " + PathSnapshotTree:          {Action: authz.SnapshotRead, Level: authz.SandboxView, SandboxID: authz.SandboxIDSnapshot},
		"GET " + PathSnapshotFiles:         {Action: authz.SnapshotRead, Level: authz.SandboxView, SandboxID: authz.SandboxIDSnapshot},
		"GET " + PathSnapshotDownload:      {Action: authz.SnapshotRead, Level: authz.SandboxView, SandboxID: authz.SandboxIDSnapshot},
		"GET " + PathSandboxSnapshots:      {Action: authz.SnapshotRead, Level: authz.SandboxView},
		"DELETE " + PathSandboxSnapshots:   {Action: authz.SnapshotWrite, Level: authz.SandboxOwner},
		"GET " + PathSandboxSnapshotLatest: {Action: authz.SnapshotRead, Level: authz.SandboxView},
		"GET " + PathSavedSnapshots:        {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"POST " + PathSavedSnapshots:       {Action: authz.SnapshotWrite, Level: authz.SandboxOwner, SandboxID: authz.SandboxIDBody},
		"GET " + PathSavedSnapshot:         {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"DELETE " + PathSavedSnapshot:      {Action: authz.SnapshotWrite, Level: authz.Account, OrgKey: true},
		"GET " + PathSavedSnapshotShares:   {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"POST " + PathSavedSnapshotShares:  {Action: authz.SnapshotWrite, Level: authz.Account, OrgKey: true},
		"DELETE " + PathSavedSnapshotShare: {Action: authz.SnapshotWrite, Level: authz.Account, OrgKey: true},

		// The named-snapshot spelling of the saved snapshots: the rules of the
		// saved-snapshot routes they alias.
		"GET " + PathNamedSnapshots:   {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"POST " + PathNamedSnapshots:  {Action: authz.SnapshotWrite, Level: authz.SandboxOwner, SandboxID: authz.SandboxIDBody},
		"GET " + PathNamedSnapshot:    {Action: authz.SnapshotRead, Level: authz.Account, OrgKey: true},
		"DELETE " + PathNamedSnapshot: {Action: authz.SnapshotWrite, Level: authz.Account, OrgKey: true},

		// Environments, secrets and repositories. An org key reaches its org's
		// environments; /secrets and the repository routes are the person's own.
		"GET " + PathEnvironments:              {Action: authz.EnvironmentRead, Level: authz.Account, OrgKey: true},
		"POST " + PathEnvironments:             {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"PUT " + PathEnvironment:               {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"DELETE " + PathEnvironment:            {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"POST " + PathEnvironmentUpgrade:       {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"PUT " + PathEnvironmentVar:            {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"DELETE " + PathEnvironmentVar:         {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"PUT " + PathEnvironmentSecretFiles:    {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"DELETE " + PathEnvironmentSecretFiles: {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"POST " + PathEnvironmentRepos:         {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"DELETE " + PathEnvironmentRepo:        {Action: authz.EnvironmentWrite, Level: authz.Account, OrgKey: true},
		"GET " + PathSecrets:                   {Action: authz.EnvironmentRead, Level: authz.Account},
		"POST " + PathSecrets:                  {Action: authz.EnvironmentWrite, Level: authz.Account},
		"GET " + PathReposListing:              {Action: authz.EnvironmentRead, Level: authz.Account},
		"POST " + PathSelectRepo:               {Action: authz.EnvironmentWrite, Level: authz.Account},

		// Account settings: webhooks, telemetry, data retention, git
		// credentials and registered repositories.
		"GET " + PathWebhooks:                {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathWebhooks:               {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathWebhook:                 {Action: authz.AccountAdmin, Level: authz.Account},
		"PATCH " + PathWebhook:               {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathWebhook:              {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathWebhookRotate:          {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathTelemetry:               {Action: authz.AccountAdmin, Level: authz.Account},
		"PUT " + PathTelemetry:               {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathTelemetry:            {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathDataRetention:           {Action: authz.AccountAdmin, Level: authz.Account},
		"PATCH " + PathDataRetention:         {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathDataRetentionImpact:     {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathDataRetentionOperations: {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathGitCredentials:          {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathGitCredentials:         {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathGitCredential:        {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathRepositories:           {Action: authz.AccountAdmin, Level: authz.Account},
	}
}
