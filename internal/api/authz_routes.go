package api

import "github.com/nathabonfim59/bamboo-raft/internal/authz"

// PathHealth is the api role's unauthenticated liveness endpoint. It lives
// here so that the route table can name it.
const PathHealth = "/healthz"

// AuthzRoutes returns the route table of the api role: for every pattern the
// server registers, the API-key action a request needs and the access level
// it will need. The server refuses to start when the table and the
// registered routes differ (authz.Check), and refuses a request whose key
// lacks the action (authz.Enforce).
//
// A new route gets its entry here, in the same change, written with the path
// constant it is registered with. Each call returns a new map.
func AuthzRoutes() authz.Table {
	return authz.Table{
		// Public: no bearer stack. The receivers check their signed token.
		"GET " + PathHealth:           {Level: authz.Public},
		"PUT " + UploadReceiverPath:   {Level: authz.Public},
		"GET " + DownloadReceiverPath: {Level: authz.Public},

		// The account.
		"GET " + PathMe:     {Action: authz.AccountRead, Level: authz.Account},
		"GET " + PathLimits: {Action: authz.AccountRead, Level: authz.Account},
		"GET " + PathInfo:   {Action: authz.AccountRead, Level: authz.Account},

		// The address the server sees the caller at. The v1 API lets any key
		// read it; here it needs account.read, like /me.
		"GET " + PathCallerAddress: {Action: authz.AccountRead, Level: authz.Account},

		// API keys. Reading them is account.read; making, revoking and
		// rotating them is account.admin.
		"GET " + PathAPIKeys:        {Action: authz.AccountRead, Level: authz.Account},
		"POST " + PathAPIKeysScoped: {Action: authz.AccountAdmin, Level: authz.Account},
		"DELETE " + PathAPIKey:      {Action: authz.AccountAdmin, Level: authz.Account},
		"POST " + PathAPIKeyRotate:  {Action: authz.AccountAdmin, Level: authz.Account},
		"GET " + PathAPIKeyUsage:    {Action: authz.AccountRead, Level: authz.Account},

		// Sandboxes, their stops, events, setup, history and memory.
		"GET " + PathSandboxes:          {Action: authz.SandboxRead, Level: authz.SandboxView},
		"POST " + PathSandboxes:         {Action: authz.SandboxCreate, Level: authz.Account},
		"GET " + PathSandbox:            {Action: authz.SandboxRead, Level: authz.SandboxView},
		"PATCH " + PathSandbox:          {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},
		"DELETE " + PathSandbox:         {Action: authz.SandboxDelete, Level: authz.SandboxOwner},
		"GET " + PathDeletionOperation:  {Action: authz.AccountRead, Level: authz.Account},
		"GET " + PathDeletionSteps:      {Action: authz.AccountRead, Level: authz.Account},
		"POST " + PathSandboxStop:       {Action: authz.SandboxStop, Level: authz.SandboxView},
		"GET " + PathSandboxStops:       {Action: authz.SandboxRead, Level: authz.SandboxView},
		"POST " + PathSandboxResume:     {Action: authz.SandboxResume, Level: authz.SandboxUse},
		"POST " + PathSandboxRecover:    {Action: authz.SandboxUpdate, Level: authz.SandboxUse},
		"POST " + PathSandboxFork:       {Action: authz.SandboxFork, Level: authz.SandboxOwner},
		"GET " + PathSandboxEvents:      {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathSandboxSetup:       {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistory:     {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistoryItem: {Action: authz.SandboxRead, Level: authz.SandboxView},
		"GET " + PathCommandHistoryLogs: {Action: authz.SandboxRead, Level: authz.SandboxView},
		"POST " + PathSandboxSuspend:    {Action: authz.SandboxStop, Level: authz.SandboxView},
		"GET " + PathSandboxMemory:      {Action: authz.SandboxRead, Level: authz.SandboxView},
		"DELETE " + PathSandboxMemory:   {Action: authz.SandboxUpdate, Level: authz.SandboxOwner},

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
		"GET " + PathAgentsActivity: {Action: authz.SandboxRead, Level: authz.Account},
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
		"POST " + DownloadsPath:        {Action: authz.FileRead, Level: authz.SandboxUse},
		"PUT " + FilesPath:             {Action: authz.FileWrite, Level: authz.SandboxUse},
		"DELETE " + FilesPath:          {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesFolderPath:      {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesMovePath:        {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + FilesPermissionsPath: {Action: authz.FileWrite, Level: authz.SandboxUse},
		"POST " + UploadsPath:          {Action: authz.FileWrite, Level: authz.SandboxUse},

		// SSH, desktop, hosted and raw ports.
		"POST " + PathSandboxSSHKey:     {Action: authz.SSH, Level: authz.SandboxUse},
		"POST " + PathSandboxDesktop:    {Action: authz.Desktop, Level: authz.SandboxUse},
		"POST " + PathSandboxBrowser:    {Action: authz.Desktop, Level: authz.SandboxUse},
		"POST " + PathSandboxHost:       {Action: authz.Host, Level: authz.SandboxUse},
		"GET " + PathSandboxHosts:       {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxHostPort: {Action: authz.Host, Level: authz.SandboxUse},
		"POST " + PathSandboxPorts:      {Action: authz.Host, Level: authz.SandboxUse},
		"GET " + PathSandboxPorts:       {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxPort:     {Action: authz.Host, Level: authz.SandboxUse},

		// The v1 spelling of the hosted-port list and removal: the rules of
		// the extension routes they alias.
		"GET " + PathSandboxHostedPorts:   {Action: authz.Host, Level: authz.SandboxUse},
		"DELETE " + PathSandboxHostedPort: {Action: authz.Host, Level: authz.SandboxUse},

		// Snapshots of sandboxes, saved snapshots and their share codes.
		"GET " + PathSnapshots:             {Action: authz.SnapshotRead, Level: authz.Account},
		"DELETE " + PathSnapshot:           {Action: authz.SnapshotWrite, Level: authz.SandboxOwner},
		"POST " + PathSnapshotFork:         {Action: authz.SandboxFork, Level: authz.SandboxOwner},
		"GET " + PathSandboxSnapshots:      {Action: authz.SnapshotRead, Level: authz.SandboxView},
		"DELETE " + PathSandboxSnapshots:   {Action: authz.SnapshotWrite, Level: authz.SandboxOwner},
		"GET " + PathSandboxSnapshotLatest: {Action: authz.SnapshotRead, Level: authz.SandboxView},
		"GET " + PathSavedSnapshots:        {Action: authz.SnapshotRead, Level: authz.Account},
		"POST " + PathSavedSnapshots:       {Action: authz.SnapshotWrite, Level: authz.SandboxOwner},
		"GET " + PathSavedSnapshot:         {Action: authz.SnapshotRead, Level: authz.Account},
		"DELETE " + PathSavedSnapshot:      {Action: authz.SnapshotWrite, Level: authz.Account},
		"GET " + PathSavedSnapshotShares:   {Action: authz.SnapshotRead, Level: authz.Account},
		"POST " + PathSavedSnapshotShares:  {Action: authz.SnapshotWrite, Level: authz.Account},
		"DELETE " + PathSavedSnapshotShare: {Action: authz.SnapshotWrite, Level: authz.Account},

		// The named-snapshot spelling of the saved snapshots: the rules of the
		// saved-snapshot routes they alias.
		"GET " + PathNamedSnapshots:   {Action: authz.SnapshotRead, Level: authz.Account},
		"POST " + PathNamedSnapshots:  {Action: authz.SnapshotWrite, Level: authz.SandboxOwner},
		"GET " + PathNamedSnapshot:    {Action: authz.SnapshotRead, Level: authz.Account},
		"DELETE " + PathNamedSnapshot: {Action: authz.SnapshotWrite, Level: authz.Account},

		// Environments, secrets and repositories.
		"GET " + PathEnvironments:              {Action: authz.EnvironmentRead, Level: authz.Account},
		"POST " + PathEnvironments:             {Action: authz.EnvironmentWrite, Level: authz.Account},
		"PUT " + PathEnvironment:               {Action: authz.EnvironmentWrite, Level: authz.Account},
		"DELETE " + PathEnvironment:            {Action: authz.EnvironmentWrite, Level: authz.Account},
		"POST " + PathEnvironmentUpgrade:       {Action: authz.EnvironmentWrite, Level: authz.Account},
		"PUT " + PathEnvironmentVar:            {Action: authz.EnvironmentWrite, Level: authz.Account},
		"DELETE " + PathEnvironmentVar:         {Action: authz.EnvironmentWrite, Level: authz.Account},
		"PUT " + PathEnvironmentSecretFiles:    {Action: authz.EnvironmentWrite, Level: authz.Account},
		"DELETE " + PathEnvironmentSecretFiles: {Action: authz.EnvironmentWrite, Level: authz.Account},
		"POST " + PathEnvironmentRepos:         {Action: authz.EnvironmentWrite, Level: authz.Account},
		"DELETE " + PathEnvironmentRepo:        {Action: authz.EnvironmentWrite, Level: authz.Account},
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
