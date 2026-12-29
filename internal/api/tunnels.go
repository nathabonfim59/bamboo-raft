package api

// Quick tunnels: the extension routes under
// /api/bbraft/sandboxes/{sandboxId}/tunnels, described by api/bbraft-ext.yaml.
// cloudflared runs in the sandbox (package quicktunnel); the row of a tunnel is
// written first and goes last (db/tunnels.go), so the job that ends what the
// policy denies finds every tunnel that was opened here.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel"
)

// Quick tunnel route patterns.
const (
	PathSandboxTunnels = "/api/bbraft/sandboxes/{sandboxId}/tunnels"
	PathSandboxTunnel  = "/api/bbraft/sandboxes/{sandboxId}/tunnels/{port}"
)

// Quick tunnel response types.
const (
	TypeTunnelOpened = "tunnel.opened"
	TypeTunnelsList  = "tunnels.list"
	TypeTunnelClosed = "tunnel.closed"
)

// tunnelCleanupTimeout bounds taking back a tunnel that failed or was denied
// meanwhile, which must run even when the request is gone.
const tunnelCleanupTimeout = quicktunnel.StopTimeout + 5*time.Second

// TunnelStore is the persistence of quick tunnels. *db.Store implements it.
type TunnelStore interface {
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	SandboxPolicy(ctx context.Context, owner uuid.UUID, sandboxID string, person uuid.UUID, feature db.PolicyFeature) (db.PolicyDecision, error)
	OpenTunnel(ctx context.Context, owner uuid.UUID, sandboxID string, person uuid.UUID, port int) error
	SetTunnelURL(ctx context.Context, owner uuid.UUID, sandboxID string, port int, url string) error
	Tunnels(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.Tunnel, error)
	CloseTunnel(ctx context.Context, owner uuid.UUID, sandboxID string, port int) error
}

var _ TunnelStore = (*db.Store)(nil)

// TunnelOptions are the dependencies of the quick tunnel handlers.
type TunnelOptions struct {
	// Store is the persistence. Required.
	Store TunnelStore
	// Clients returns a client for the sandbox's node. Required.
	Clients NodeClientFactory
	// Release is the cloudflared that sandboxes run; zero is
	// [quicktunnel.Pinned].
	Release quicktunnel.Release
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// TunnelHandlers serves the quick tunnel routes.
type TunnelHandlers struct {
	store   TunnelStore
	clients NodeClientFactory
	release quicktunnel.Release
	logger  *slog.Logger
}

// NewTunnelHandlers returns the handlers. Register their routes with
// [RegisterTunnels].
func NewTunnelHandlers(options TunnelOptions) (*TunnelHandlers, error) {
	if options.Store == nil || options.Clients == nil {
		return nil, errors.New("api: quick tunnels need a store and a node client factory")
	}
	h := &TunnelHandlers{store: options.Store, clients: options.Clients, release: options.Release, logger: options.Logger}
	if h.release == (quicktunnel.Release{}) {
		h.release = quicktunnel.Pinned
	}
	if h.logger == nil {
		h.logger = slog.New(slog.DiscardHandler)
	}
	return h, nil
}

// RegisterTunnels adds the quick tunnel routes to mux.
func RegisterTunnels(mux authz.Mux, h *TunnelHandlers) {
	mux.HandleFunc("POST "+PathSandboxTunnels, h.open)
	mux.HandleFunc("GET "+PathSandboxTunnels, h.list)
	mux.HandleFunc("DELETE "+PathSandboxTunnel, h.close)
}

// Tunnel is one quick tunnel on the wire.
type Tunnel struct {
	Port int `json:"port"`
	// URL is the public address; null while the tunnel does not run.
	URL     *string `json:"url"`
	Running bool    `json:"running"`
}

// TunnelRequest is the body of POST …/tunnels.
type TunnelRequest struct {
	Port int `json:"port"`
}

// TunnelResponse is the 200 envelope of opening a tunnel.
type TunnelResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	Tunnel    Tunnel `json:"tunnel"`
}

// TunnelListResponse is the 200 envelope of the list.
type TunnelListResponse struct {
	SuccessBase
	SandboxID string   `json:"sandboxId"`
	Tunnels   []Tunnel `json:"tunnels"`
}

// TunnelClosedResponse is the 200 envelope of closing a tunnel.
type TunnelClosedResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	Port      int    `json:"port"`
}

// open serves POST /api/bbraft/sandboxes/{sandboxId}/tunnels.
func (h *TunnelHandlers) open(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	port, apiErr := parseTunnelBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID, person := r.PathValue(ParamSandboxID), requestPerson(ctx, owner)
	node, done, ok := h.node(w, r, owner, sandboxID)
	if !ok {
		return
	}
	defer done()
	if err := h.store.OpenTunnel(ctx, owner, sandboxID, person, port); err != nil {
		h.fail(w, r, owner, person, err)
		return
	}
	url, err := h.release.Start(ctx, node, sandboxID, port)
	if err == nil {
		err = h.store.SetTunnelURL(ctx, owner, sandboxID, port, url)
	}
	if err != nil {
		h.takeBack(ctx, node, owner, sandboxID, port)
		h.fail(w, r, owner, person, err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeTunnelOpened, TunnelResponse{
		SuccessBase: success(TypeTunnelOpened), SandboxID: sandboxID, Tunnel: Tunnel{Port: port, URL: &url, Running: true},
	})
}

// takeBack ends a tunnel that is not to be, also when the request is gone. While
// the guest does not say that it ended the row stays, for the list to show.
func (h *TunnelHandlers) takeBack(ctx context.Context, node quicktunnel.Execer, owner uuid.UUID, sandboxID string, port int) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tunnelCleanupTimeout)
	defer cancel()
	err := quicktunnel.Stop(ctx, node, sandboxID, port)
	if err == nil {
		err = h.store.CloseTunnel(ctx, owner, sandboxID, port)
	}
	if err != nil {
		h.logger.WarnContext(ctx, "api: take back a quick tunnel failed", "sandbox_id", sandboxID, "error", tunnelErrorName(err))
	}
}

// list serves GET /api/bbraft/sandboxes/{sandboxId}/tunnels.
func (h *TunnelHandlers) list(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	sandbox, err := h.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, owner, owner, err)
		return
	}
	rows, err := h.store.Tunnels(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, owner, owner, err)
		return
	}
	var running map[int]bool
	if _, up := runningOn(sandbox); up && len(rows) > 0 {
		node, done, ok := h.node(w, r, owner, sandboxID)
		if !ok {
			return
		}
		defer done()
		ports := make([]int, len(rows))
		for i, row := range rows {
			ports[i] = row.Port
		}
		if running, err = quicktunnel.Running(ctx, node, sandboxID, ports...); err != nil {
			h.fail(w, r, owner, owner, err)
			return
		}
	}
	response := TunnelListResponse{SuccessBase: success(TypeTunnelsList), SandboxID: sandboxID, Tunnels: []Tunnel{}}
	for _, row := range rows {
		tunnel := Tunnel{Port: row.Port}
		if running[row.Port] && row.URL != "" {
			tunnel.URL, tunnel.Running = &row.URL, true
		}
		response.Tunnels = append(response.Tunnels, tunnel)
	}
	apierr.Write(w, http.StatusOK, TypeTunnelsList, response)
}

// close serves DELETE /api/bbraft/sandboxes/{sandboxId}/tunnels/{port}.
func (h *TunnelHandlers) close(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	port, ok := parsePathPort(r.PathValue(ParamPort))
	if !ok {
		apierr.WriteError(w, r, invalidRawPort())
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	node, done, ok := h.node(w, r, owner, sandboxID)
	if !ok {
		return
	}
	defer done()
	err := quicktunnel.Stop(ctx, node, sandboxID, port)
	if err == nil {
		err = h.store.CloseTunnel(ctx, owner, sandboxID, port)
	}
	if err != nil {
		h.fail(w, r, owner, owner, err)
		return
	}
	apierr.Write(w, http.StatusOK, TypeTunnelClosed, TunnelClosedResponse{
		SuccessBase: success(TypeTunnelClosed), SandboxID: sandboxID, Port: port,
	})
}

// node returns the client of a running sandbox's node, or answers the request.
func (h *TunnelHandlers) node(w http.ResponseWriter, r *http.Request, owner uuid.UUID, sandboxID string) (quicktunnel.Execer, func(), bool) {
	sandbox, err := h.store.Sandbox(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, owner, owner, err)
		return nil, nil, false
	}
	nodeID, up := runningOn(sandbox)
	if !up {
		apierr.WriteError(w, r, apierr.New(http.StatusConflict, apierr.CodeSandboxNotReady,
			"the sandbox is not running; resume it first"))
		return nil, nil, false
	}
	client, closeClient, err := h.clients(nodeID)
	if err != nil {
		h.logger.WarnContext(r.Context(), "api: quick tunnel node client failed", "sandbox_id", sandboxID, "error", tunnelErrorName(err))
		apierr.WriteError(w, r, rawPortDirectFailed())
		return nil, nil, false
	}
	return client, func() {
		if closeClient != nil {
			closeClient()
		}
	}, true
}

// fail answers an error of the store or of a script. A canceled request writes
// nothing.
func (h *TunnelHandlers) fail(w http.ResponseWriter, r *http.Request, owner, person uuid.UUID, err error) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, coreNotFound())
	case errors.Is(err, db.ErrTooManyTunnels):
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeTooManyPorts,
			"a sandbox can have at most "+strconv.Itoa(db.MaxTunnels)+" quick tunnels"))
	case errors.Is(err, db.ErrTunnelDenied):
		message := "you may not open a quick tunnel in this sandbox"
		if d, err := h.store.SandboxPolicy(ctx, owner, r.PathValue(ParamSandboxID), person, db.PolicyQuickTunnels); err == nil && !d.Allowed {
			message = "quick tunnels are denied by the policy of the " + policySourceName(d.Source) + "; ask an install admin"
		}
		apierr.WriteError(w, r, apierr.New(http.StatusForbidden, apierr.CodeForbidden, message))
	case errors.Is(err, quicktunnel.ErrDownload):
		apierr.WriteError(w, r, tunnelFailed("the sandbox could not download cloudflared from github.com"))
	case errors.Is(err, quicktunnel.ErrNoTunnel):
		apierr.WriteError(w, r, tunnelFailed("cloudflared got no tunnel from Cloudflare; try again"))
	default:
		h.logger.WarnContext(ctx, "api: quick tunnel failed", "sandbox_id", r.PathValue(ParamSandboxID), "error", tunnelErrorName(err))
		apierr.WriteError(w, r, rawPortDirectFailed())
	}
}

func tunnelFailed(message string) *apierr.Error {
	return apierr.New(http.StatusBadGateway, apierr.CodeSandboxDirectFailed, message).Retryable(true)
}

func policySourceName(source db.PolicySource) string {
	if source == db.PolicyFromAccount {
		return "person"
	}
	return string(source)
}

// tunnelErrorName classifies a failure for logs without echoing node text.
func tunnelErrorName(err error) string {
	if st, ok := status.FromError(err); ok {
		return "grpc_" + st.Code().String()
	}
	return coreErrorName(err)
}

// parseTunnelBody reads {port}.
func parseTunnelBody(r *http.Request) (int, *apierr.Error) {
	const notObject = "request body must be a JSON object with a port"
	raw, present, err := coreReadCreateBody(r)
	if err != nil || !present {
		return 0, coreInvalidJSON(notObject)
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return 0, apiErr
	}
	var body struct {
		Port jsontext.Value `json:"port,omitzero"`
	}
	if !coreJSONObject(raw) || json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)) != nil {
		return 0, coreInvalidJSON(notObject)
	}
	var port int
	if !coreJSONInteger(body.Port) || json.Unmarshal(body.Port, &port) != nil || port < 1 || port > 65535 {
		return 0, invalidRawPort()
	}
	return port, nil
}
