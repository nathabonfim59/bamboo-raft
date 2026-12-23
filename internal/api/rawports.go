package api

// Raw ports: the extension routes under
// /api/bbraft/sandboxes/{sandboxId}/ports, described by api/bbraft-ext.yaml.
//
// A raw port is a stored wish. While the sandbox runs, the node forwards a
// port of its ingress address to it; these handlers publish and unpublish at
// once, and the lifecycle role publishes every open port again after each
// boot.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Raw port route patterns.
const (
	PathSandboxPorts = "/api/bbraft/sandboxes/{sandboxId}/ports"
	PathSandboxPort  = "/api/bbraft/sandboxes/{sandboxId}/ports/{protocol}/{port}"
)

// ParamProtocol is the path parameter naming a raw port's protocol.
const ParamProtocol = "protocol"

// Raw port response types.
const (
	TypePortPublished = "port.published"
	TypePortsList     = "ports.list"
	TypePortClosed    = "port.closed"
)

const (
	// rawPortRPCTimeout bounds one publish or unpublish call.
	rawPortRPCTimeout = 15 * time.Second
	// rawPortCleanupTimeout bounds undoing a port after a failed publish,
	// which must run even when the request is gone.
	rawPortCleanupTimeout = 5 * time.Second
)

// RawPortStore is the persistence of raw ports. *db.Store implements it.
type RawPortStore interface {
	// Sandbox returns one live sandbox owned by owner.
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// NodeHasFeature reports whether the node last reported feature.
	NodeHasFeature(ctx context.Context, nodeID, feature string) (bool, error)
	// OpenRawPort records a wanted port; created is false when it was open.
	OpenRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) (db.RawPort, bool, error)
	// RawPorts lists a sandbox's ports, ascending by port then protocol.
	RawPorts(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.RawPort, error)
	// CloseRawPort removes a port; a port that is not open is not an error.
	CloseRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) error
	// DiscardRawPort removes a port only while it is not published.
	DiscardRawPort(ctx context.Context, owner uuid.UUID, sandboxID string, guestPort int, protocol string) error
	// SetRawPortPublished stores a node's answer, fenced to one boot.
	SetRawPortPublished(ctx context.Context, p db.RawPortPublication) (db.RawPort, error)
}

var _ RawPortStore = (*db.Store)(nil)

// RawPortOptions are the dependencies of the raw port handlers.
type RawPortOptions struct {
	// Store is the owner-scoped persistence. Required.
	Store RawPortStore
	// Clients returns a client for the sandbox's node. Required.
	Clients NodeClientFactory
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// RawPortHandlers serves the raw port routes.
type RawPortHandlers struct {
	store   RawPortStore
	clients NodeClientFactory
	logger  *slog.Logger
}

// NewRawPortHandlers validates options and returns the raw port handlers.
// Register their routes with [RegisterRawPorts].
func NewRawPortHandlers(options RawPortOptions) (*RawPortHandlers, error) {
	if options.Store == nil {
		return nil, errors.New("api: raw ports need a store")
	}
	if options.Clients == nil {
		return nil, errors.New("api: raw ports need a node client factory")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &RawPortHandlers{store: options.Store, clients: options.Clients, logger: logger}, nil
}

// RegisterRawPorts adds the raw port routes to mux. The server owns the
// middleware stack; all three routes need a bearer identity.
func RegisterRawPorts(mux authz.Mux, h *RawPortHandlers) {
	mux.HandleFunc("POST "+PathSandboxPorts, h.openPort)
	mux.HandleFunc("GET "+PathSandboxPorts, h.listPorts)
	mux.HandleFunc("DELETE "+PathSandboxPort, h.closePort)
}

// RawPort is one raw port on the wire. Host and HostPort are null while the
// port is not published.
type RawPort struct {
	Port      int     `json:"port"`
	Protocol  string  `json:"protocol"`
	Host      *string `json:"host"`
	HostPort  *int    `json:"hostPort"`
	Published bool    `json:"published"`
}

// RawPortResponse is the 200 envelope of opening a port.
type RawPortResponse struct {
	SuccessBase
	SandboxID string  `json:"sandboxId"`
	Port      RawPort `json:"port"`
}

// RawPortListResponse is the 200 envelope of the raw port listing.
type RawPortListResponse struct {
	SuccessBase
	SandboxID string    `json:"sandboxId"`
	Ports     []RawPort `json:"ports"`
}

// RawPortClosedResponse is the 200 envelope of closing a port.
type RawPortClosedResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	Port      int    `json:"port"`
	Protocol  string `json:"protocol"`
}

func rawPortWire(p db.RawPort) RawPort {
	out := RawPort{Port: p.GuestPort, Protocol: p.Protocol}
	if p.Published() {
		out.Host, out.HostPort, out.Published = p.Host, p.HostPort, true
	}
	return out
}

// openPort serves POST /api/bbraft/sandboxes/{sandboxId}/ports.
func (h *RawPortHandlers) openPort(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	port, protocol, apiErr := parseRawPortBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	sandbox, err := h.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, "open raw port sandbox", err)
		return
	}
	if nodeID, running := runningOn(sandbox); running {
		// Refused before anything is stored: this machine can never publish.
		has, err := h.store.NodeHasFeature(ctx, nodeID, db.FeatureRawPorts)
		if err != nil {
			h.fail(w, r, "open raw port node", err)
			return
		}
		if !has {
			apierr.WriteError(w, r, rawPortsUnavailable())
			return
		}
	}
	row, created, err := h.store.OpenRawPort(ctx, owner, sandboxID, port, protocol)
	if err != nil {
		h.fail(w, r, "open raw port", err)
		return
	}
	// Read again now that the port is stored: a boot that finished since the
	// first read listed the ports without it, and one that finishes after this
	// read will include it.
	sandbox, err = h.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, "open raw port sandbox", err)
		return
	}
	if nodeID, running := runningOn(sandbox); running {
		published, apiErr, err := h.publish(ctx, owner, sandbox, nodeID, row)
		switch {
		case apiErr != nil:
			if created {
				h.discard(ctx, owner, sandboxID, port, protocol)
			}
			if ctx.Err() == nil {
				apierr.WriteError(w, r, apiErr)
			}
			return
		case err != nil:
			h.fail(w, r, "record raw port", err)
			return
		}
		row = published
	}
	apierr.Write(w, http.StatusOK, TypePortPublished, RawPortResponse{
		SuccessBase: success(TypePortPublished),
		SandboxID:   sandboxID,
		Port:        rawPortWire(row),
	})
}

// publish asks the node to forward row's port and records the answer. A
// machine that stopped or changed meanwhile is not a failure: the returned row
// is unpublished and the next boot publishes it. apiErr is a node failure the
// client must see; err a storage failure.
func (h *RawPortHandlers) publish(ctx context.Context, owner uuid.UUID, sandbox db.Sandbox, nodeID string, row db.RawPort) (db.RawPort, *apierr.Error, error) {
	unpublished := row
	unpublished.Host, unpublished.HostPort = nil, nil

	client, closeClient, err := h.clients(nodeID)
	if err != nil {
		h.logger.WarnContext(ctx, "api: raw port node client failed",
			"sandbox_id", sandbox.ID, "node_id", nodeID, "error", rawPortErrorName(err))
		return db.RawPort{}, rawPortDirectFailed(), nil
	}
	defer h.closeClient(closeClient)

	rpcCtx, cancel := context.WithTimeout(ctx, rawPortRPCTimeout)
	defer cancel()
	answer, err := client.PublishPort(rpcCtx, &nodev1.PublishPortRequest{
		SandboxId: sandbox.ID,
		GuestPort: uint32(row.GuestPort),
		Protocol:  rawPortProtocol(row.Protocol),
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound, codes.FailedPrecondition:
			return unpublished, nil, nil
		case codes.Unimplemented:
			return db.RawPort{}, rawPortsUnavailable(), nil
		case codes.ResourceExhausted:
			return db.RawPort{}, apierr.New(http.StatusServiceUnavailable, apierr.CodeOutOfCapacity,
				"the machine has no free port to publish on"), nil
		}
		h.logger.WarnContext(ctx, "api: publish port failed",
			"sandbox_id", sandbox.ID, "node_id", nodeID, "error", rawPortErrorName(err))
		return db.RawPort{}, rawPortDirectFailed(), nil
	}
	stored, err := h.store.SetRawPortPublished(ctx, db.RawPortPublication{
		Owner:      owner,
		SandboxID:  sandbox.ID,
		GuestPort:  row.GuestPort,
		Protocol:   row.Protocol,
		NodeID:     nodeID,
		Generation: sandbox.LifecycleGeneration,
		Host:       answer.GetHost(),
		HostPort:   int(answer.GetPort()),
	})
	switch {
	case err == nil:
		return stored, nil, nil
	case errors.Is(err, db.ErrRawPortStale):
		return unpublished, nil, nil
	case errors.Is(err, db.ErrRawPortNotFound):
		// Closed while the node was publishing it: take it back.
		if _, err := client.UnpublishPort(rpcCtx, &nodev1.UnpublishPortRequest{
			SandboxId: sandbox.ID,
			GuestPort: uint32(row.GuestPort),
			Protocol:  rawPortProtocol(row.Protocol),
		}); err != nil {
			h.logger.WarnContext(ctx, "api: unpublish closed port failed",
				"sandbox_id", sandbox.ID, "node_id", nodeID, "error", rawPortErrorName(err))
		}
		return unpublished, nil, nil
	default:
		return db.RawPort{}, nil, err
	}
}

// listPorts serves GET /api/bbraft/sandboxes/{sandboxId}/ports.
func (h *RawPortHandlers) listPorts(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	if _, err := h.store.Sandbox(r.Context(), owner, sandboxID); err != nil {
		h.fail(w, r, "list raw ports sandbox", err)
		return
	}
	rows, err := h.store.RawPorts(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, "list raw ports", err)
		return
	}
	ports := make([]RawPort, len(rows))
	for i, row := range rows {
		ports[i] = rawPortWire(row)
	}
	apierr.Write(w, http.StatusOK, TypePortsList, RawPortListResponse{
		SuccessBase: success(TypePortsList),
		SandboxID:   sandboxID,
		Ports:       ports,
	})
}

// closePort serves DELETE
// /api/bbraft/sandboxes/{sandboxId}/ports/{protocol}/{port}. The row goes
// first, so no later boot publishes the port even when the node call fails;
// repeating the request calls the node again.
func (h *RawPortHandlers) closePort(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	protocol := r.PathValue(ParamProtocol)
	if protocol != db.ProtocolTCP && protocol != db.ProtocolUDP {
		apierr.WriteError(w, r, invalidProtocol())
		return
	}
	port, ok := parsePathPort(r.PathValue(ParamPort))
	if !ok {
		apierr.WriteError(w, r, invalidRawPort())
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	sandbox, err := h.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		h.fail(w, r, "close raw port sandbox", err)
		return
	}
	if err := h.store.CloseRawPort(ctx, owner, sandboxID, port, protocol); err != nil {
		h.fail(w, r, "close raw port", err)
		return
	}
	if nodeID, running := runningOn(sandbox); running {
		if apiErr := h.unpublish(ctx, sandboxID, nodeID, port, protocol); apiErr != nil {
			if ctx.Err() == nil {
				apierr.WriteError(w, r, apiErr)
			}
			return
		}
	}
	apierr.Write(w, http.StatusOK, TypePortClosed, RawPortClosedResponse{
		SuccessBase: success(TypePortClosed),
		SandboxID:   sandboxID,
		Port:        port,
		Protocol:    protocol,
	})
}

// unpublish asks the node to stop forwarding a port. A machine that is gone or
// not running forwards nothing, and neither does a node without raw ports.
func (h *RawPortHandlers) unpublish(ctx context.Context, sandboxID, nodeID string, port int, protocol string) *apierr.Error {
	client, closeClient, err := h.clients(nodeID)
	if err != nil {
		h.logger.WarnContext(ctx, "api: raw port node client failed",
			"sandbox_id", sandboxID, "node_id", nodeID, "error", rawPortErrorName(err))
		return rawPortDirectFailed()
	}
	defer h.closeClient(closeClient)

	rpcCtx, cancel := context.WithTimeout(ctx, rawPortRPCTimeout)
	defer cancel()
	_, err = client.UnpublishPort(rpcCtx, &nodev1.UnpublishPortRequest{
		SandboxId: sandboxID,
		GuestPort: uint32(port),
		Protocol:  rawPortProtocol(protocol),
	})
	switch status.Code(err) {
	case codes.OK, codes.NotFound, codes.FailedPrecondition, codes.Unimplemented:
		return nil
	}
	h.logger.WarnContext(ctx, "api: unpublish port failed",
		"sandbox_id", sandboxID, "node_id", nodeID, "error", rawPortErrorName(err))
	return rawPortDirectFailed()
}

// discard removes a port this request created and could not publish.
func (h *RawPortHandlers) discard(ctx context.Context, owner uuid.UUID, sandboxID string, port int, protocol string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rawPortCleanupTimeout)
	defer cancel()
	if err := h.store.DiscardRawPort(ctx, owner, sandboxID, port, protocol); err != nil {
		h.logger.ErrorContext(ctx, "api: discard raw port failed",
			"sandbox_id", sandboxID, "error", coreErrorName(err))
	}
}

func (h *RawPortHandlers) closeClient(closeClient func() error) {
	if closeClient == nil {
		return
	}
	if err := closeClient(); err != nil {
		h.logger.Debug("api: close raw port node client", "error", rawPortErrorName(err))
	}
}

// fail answers a storage failure. A canceled request writes nothing.
func (h *RawPortHandlers) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, coreNotFound())
	case errors.Is(err, db.ErrTooManyRawPorts):
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeTooManyPorts,
			"a sandbox can have at most "+strconv.Itoa(db.MaxRawPorts)+" raw ports"))
	default:
		h.logger.ErrorContext(r.Context(), "api: "+operation+" failed", "error", coreErrorName(err))
		apierr.WriteError(w, r, coreInternal())
	}
}

// runningOn returns the node of a sandbox that has a running machine.
func runningOn(sandbox db.Sandbox) (string, bool) {
	switch sandbox.State {
	case db.StateReady, db.StateIdle, db.StateRunning:
	default:
		return "", false
	}
	if sandbox.NodeID == nil || *sandbox.NodeID == "" {
		return "", false
	}
	return *sandbox.NodeID, true
}

// parseRawPortBody reads {port, protocol}; protocol defaults to tcp.
func parseRawPortBody(r *http.Request) (int, string, *apierr.Error) {
	const notObject = "request body must be a JSON object with a port, and optionally a protocol"
	raw, present, err := coreReadCreateBody(r)
	if err != nil || !present {
		return 0, "", coreInvalidJSON(notObject)
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return 0, "", apiErr
	}
	if !coreJSONObject(raw) {
		return 0, "", coreInvalidJSON(notObject)
	}
	var body struct {
		Port     jsontext.Value `json:"port,omitzero"`
		Protocol jsontext.Value `json:"protocol,omitzero"`
	}
	if err := json.Unmarshal(raw, &body, json.RejectUnknownMembers(true)); err != nil {
		return 0, "", coreInvalidJSON(notObject)
	}
	var port int
	if !coreJSONInteger(body.Port) || json.Unmarshal(body.Port, &port) != nil || port < 1 || port > 65535 {
		return 0, "", invalidRawPort()
	}
	protocol := db.ProtocolTCP
	if !coreJSONAbsent(body.Protocol) {
		if !coreJSONString(body.Protocol) || json.Unmarshal(body.Protocol, &protocol) != nil ||
			(protocol != db.ProtocolTCP && protocol != db.ProtocolUDP) {
			return 0, "", invalidProtocol()
		}
	}
	return port, protocol, nil
}

// rawPortProtocol is the node contract's name of a stored protocol.
func rawPortProtocol(protocol string) nodev1.Protocol {
	if protocol == db.ProtocolUDP {
		return nodev1.Protocol_PROTOCOL_UDP
	}
	return nodev1.Protocol_PROTOCOL_TCP
}

// rawPortErrorName classifies a failure for logs without echoing node text.
func rawPortErrorName(err error) string {
	if st, ok := status.FromError(err); ok {
		return "grpc_" + st.Code().String()
	}
	return coreErrorName(err)
}

func invalidRawPort() *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidPort, "port must be an integer from 1 to 65535")
}

func invalidProtocol() *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidProtocol, `protocol must be "tcp" or "udp"`)
}

func rawPortsUnavailable() *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeRawPortsUnavailable,
		"the machine running this sandbox cannot publish raw ports")
}

// rawPortDirectFailed is a node call that failed for no stated reason; both
// calls are idempotent, so retrying is safe.
func rawPortDirectFailed() *apierr.Error {
	return apierr.New(http.StatusBadGateway, apierr.CodeSandboxDirectFailed,
		"the sandbox machine could not complete the call").Retryable(true)
}
