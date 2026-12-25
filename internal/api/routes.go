package api

import (
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/authz"
)

// Route patterns of the Phase 0.5 core subset. They include the /api/v1 prefix
// and match the v1 API paths.
const (
	PathMe                = "/api/v1/me"
	PathSandboxes         = "/api/v1/sandboxes"
	PathSandbox           = "/api/v1/sandboxes/{sandboxId}"
	PathSandboxStop       = "/api/v1/sandboxes/{sandboxId}/stop"
	PathSandboxStops      = "/api/v1/sandboxes/{sandboxId}/stops/{stopId}"
	PathSandboxResume     = "/api/v1/sandboxes/{sandboxId}/resume"
	PathSandboxRecover    = "/api/v1/sandboxes/{sandboxId}/recover"
	PathSandboxFork       = "/api/v1/sandboxes/{sandboxId}/fork"
	PathSandboxShare      = "/api/v1/sandboxes/{sandboxId}/share"
	PathSandboxUnshare    = "/api/v1/sandboxes/{sandboxId}/unshare"
	PathDeletionOperation = "/api/v1/deletion-operations/{operationId}"
)

// Memory snapshot extension route patterns, described by api/bbraft-ext.yaml.
const (
	PathSandboxSuspend = "/api/bbraft/sandboxes/{sandboxId}/suspend"
	PathSandboxMemory  = "/api/bbraft/sandboxes/{sandboxId}/memory"
)

// PathSandboxShareOptions is the share with the options that the v1 one has no
// place for, described by api/bbraft-ext.yaml.
const PathSandboxShareOptions = "/api/bbraft/sandboxes/{sandboxId}/share"

// Snapshot listing route patterns.
const (
	PathSnapshots             = "/api/v1/snapshots"
	PathSandboxSnapshots      = "/api/v1/sandboxes/{sandboxId}/snapshots"
	PathSandboxSnapshotLatest = "/api/v1/sandboxes/{sandboxId}/snapshots/latest"
)

// Saved-snapshot share-code route patterns.
const (
	PathSavedSnapshotShares = "/api/v1/saved-snapshots/{name}/shares"
	PathSavedSnapshotShare  = "/api/v1/saved-snapshots/{name}/shares/{shareId}"
)

// Path parameter names set by the route patterns. Handlers read them with
// r.PathValue.
const (
	ParamSandboxID   = "sandboxId"
	ParamStopID      = "stopId"
	ParamOperationID = "operationId"
)

// Handlers holds the phase 0.5 core and Phase 1 lifecycle route handlers. The
// server owns the middleware stack (request id, auth, error rendering);
// Register only maps the paths. A nil handler leaves its route unregistered,
// so a partial server can start while a feature is disabled.
type Handlers struct {
	Me                   http.HandlerFunc
	ListSandboxes        http.HandlerFunc
	CreateSandbox        http.HandlerFunc
	GetSandbox           http.HandlerFunc
	UpdateSandbox        http.HandlerFunc
	DeleteSandbox        http.HandlerFunc
	GetDeletionOperation http.HandlerFunc
	StopSandbox          http.HandlerFunc
	GetSandboxStop       http.HandlerFunc
	ResumeSandbox        http.HandlerFunc
	RecoverSandbox       http.HandlerFunc
	ForkSandbox          http.HandlerFunc
	GetSandboxUsage      http.HandlerFunc

	// Who may use a sandbox. NewShareHandlers sets exactly these three.
	ShareSandbox        http.HandlerFunc
	ShareSandboxOptions http.HandlerFunc
	UnshareSandbox      http.HandlerFunc

	// Memory snapshot extensions under /api/bbraft. NewLifecycleHandlers
	// sets exactly these three.
	SuspendSandbox      http.HandlerFunc
	GetSandboxMemory    http.HandlerFunc
	DeleteSandboxMemory http.HandlerFunc

	// Snapshot listings. NewGenerationHandlers sets exactly these three.
	ListSnapshots            http.HandlerFunc
	ListSandboxSnapshots     http.HandlerFunc
	GetLatestSandboxSnapshot http.HandlerFunc
}

// Register adds the core v1 routes to mux. The mux should be the
// server's root mux; the patterns carry the /api/v1 prefix.
func Register(mux authz.Mux, h Handlers) {
	handle := func(pattern string, handler http.HandlerFunc) {
		if handler != nil {
			mux.HandleFunc(pattern, handler)
		}
	}
	handle("GET "+PathMe, h.Me)
	handle("GET "+PathSandboxes, h.ListSandboxes)
	handle("POST "+PathSandboxes, h.CreateSandbox)
	handle("GET "+PathSandbox, h.GetSandbox)
	handle("PATCH "+PathSandbox, h.UpdateSandbox)
	handle("DELETE "+PathSandbox, h.DeleteSandbox)
	handle("GET "+PathDeletionOperation, h.GetDeletionOperation)
	handle("POST "+PathSandboxStop, h.StopSandbox)
	handle("GET "+PathSandboxStops, h.GetSandboxStop)
	handle("POST "+PathSandboxResume, h.ResumeSandbox)
	handle("POST "+PathSandboxRecover, h.RecoverSandbox)
	handle("POST "+PathSandboxFork, h.ForkSandbox)
	handle("GET "+PathSandboxUsage, h.GetSandboxUsage)
	handle("POST "+PathSandboxShare, h.ShareSandbox)
	handle("POST "+PathSandboxShareOptions, h.ShareSandboxOptions)
	handle("POST "+PathSandboxUnshare, h.UnshareSandbox)
	handle("POST "+PathSandboxSuspend, h.SuspendSandbox)
	handle("GET "+PathSandboxMemory, h.GetSandboxMemory)
	handle("DELETE "+PathSandboxMemory, h.DeleteSandboxMemory)
	handle("GET "+PathSnapshots, h.ListSnapshots)
	handle("GET "+PathSandboxSnapshots, h.ListSandboxSnapshots)
	handle("GET "+PathSandboxSnapshotLatest, h.GetLatestSandboxSnapshot)
}
