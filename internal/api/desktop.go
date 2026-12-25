package api

// The sandbox desktop: POST /api/v1/sandboxes/{sandboxId}/desktop answers a
// secret-bearing noVNC URL for a running sandbox. The guest serves the
// desktop stack on its loopback and the edge relays
// <subdomain>-desktop.<domain> to it; this handler owns request validation,
// the owner-scoped and state gates, the node's feature check, the
// EnsureDesktop call and the gated URL.
//
// The URL carries an open ticket in its fragment unless the desktop is
// public: it is written to the response only, never to a log. Only the vnc mode exists;
// the API's other streaming modes are later work, so ?vnc=1 is the only
// accepted mode flag and theme is accepted and ignored.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// PathSandboxDesktop is the route of the desktop endpoint. The server must
// register it with the POST method.
const PathSandboxDesktop = "/api/v1/sandboxes/{sandboxId}/desktop"

// Desktop response types.
const (
	// TypeDesktopURL is the 200 answer of a ready desktop.
	TypeDesktopURL = "desktop.url"
	// TypeDesktopProvisioning is the 200 answer while the desktop starts:
	// the client calls again.
	TypeDesktopProvisioning = "desktop.provisioning"
)

// desktopModeVNC is the only streaming mode. The response reports it with or
// without ?vnc=1.
const desktopModeVNC = "vnc"

// nodeFeatureDesktop is the nodes feature the desktop needs.
const nodeFeatureDesktop = "desktop"

// DesktopRequest is the optional body of POST /sandboxes/{sandboxId}/desktop.
// Unknown members are allowed, as the API specifies.
type DesktopRequest struct {
	// PublicAccess removes the token gate of the desktop URL.
	PublicAccess bool `json:"publicAccess"`
}

// DesktopURLResponse is the 200 envelope of a ready desktop.
type DesktopURLResponse struct {
	SuccessBase
	Success      bool   `json:"success"`
	DesktopURL   string `json:"desktopUrl"`
	Mode         string `json:"mode"`
	Provisioning bool   `json:"provisioning"`
	PublicAccess bool   `json:"publicAccess"`
}

// DesktopProvisioningResponse is the 200 envelope while the desktop starts.
type DesktopProvisioningResponse struct {
	SuccessBase
	Provisioning bool   `json:"provisioning"`
	Message      string `json:"message"`
}

// DesktopStore is the persistence the desktop handler needs. *db.Store
// implements it.
type DesktopStore interface {
	// Sandbox returns one live sandbox owned by owner.
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// EnsureSubdomain returns the sandbox's subdomain, assigning one first
	// when it has none.
	EnsureSubdomain(ctx context.Context, owner uuid.UUID, sandboxID string) (string, error)
	// HostDesktop sets the desktop gate of a sandbox and returns it.
	HostDesktop(ctx context.Context, owner uuid.UUID, sandboxID string, spec db.DesktopSpec) (db.DesktopRoute, error)
	// HostBrowser sets the browser-view gate of a sandbox and returns it.
	HostBrowser(ctx context.Context, owner uuid.UUID, sandboxID string, public bool) (db.BrowserRoute, error)
	// IssueOpenTicket stores the hash of a new open ticket of one view, issued
	// to person.
	IssueOpenTicket(ctx context.Context, owner, person uuid.UUID, sandboxID string, kind db.ViewKind, ticketSHA256 []byte) error
}

var _ DesktopStore = (*db.Store)(nil)

// DesktopOptions are the dependencies of the desktop handler.
type DesktopOptions struct {
	// Store is the owner-scoped persistence. Required.
	Store DesktopStore
	// Clients returns a client for the sandbox's node. Required. The
	// server passes its gateway adapter, the same seam commands use.
	Clients NodeClientFactory
	// Domain is the edge's domain: the desktop is served on
	// <subdomain>-desktop.<Domain>. Empty disables the desktop: every call
	// answers 409 hosting_disabled.
	Domain string
	// URLPort is the port written into URLs; zero means 443, which is left
	// out.
	URLPort int
	// TokenKey derives the desktop access token, at least 32 bytes, the
	// same key hosted ports use. Required with a Domain.
	TokenKey []byte
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// Desktop serves POST /api/v1/sandboxes/{sandboxId}/desktop.
type Desktop struct {
	store   DesktopStore
	clients NodeClientFactory
	domain  string
	urlPort int
	key     []byte
	logger  *slog.Logger
}

// NewDesktop validates options and returns the desktop handler. Register
// its route with [RegisterDesktop].
func NewDesktop(options DesktopOptions) (*Desktop, error) {
	if options.Store == nil {
		return nil, errors.New("api: desktop needs a store")
	}
	if options.Clients == nil {
		return nil, errors.New("api: desktop needs a node client factory")
	}
	if options.Domain != "" && len(options.TokenKey) < minPortTokenKeyBytes {
		return nil, fmt.Errorf("api: desktop needs a token key of at least %d bytes", minPortTokenKeyBytes)
	}
	urlPort := options.URLPort
	if urlPort == 0 {
		urlPort = defaultHostedURLPort
	}
	if urlPort < 1 || urlPort > 65535 {
		return nil, errors.New("api: desktop URL port out of range")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Desktop{
		store:   options.Store,
		clients: options.Clients,
		domain:  options.Domain,
		urlPort: urlPort,
		key:     append([]byte(nil), options.TokenKey...),
		logger:  logger,
	}, nil
}

// RegisterDesktop adds the desktop route to mux. The server owns the
// middleware stack; the route needs a bearer identity.
func RegisterDesktop(mux authz.Mux, d *Desktop) {
	mux.HandleFunc("POST "+PathSandboxDesktop, d.serveHTTP)
}

// enabled reports whether the installation can serve a desktop URL. The
// handler exists either way: without an edge domain it answers
// hosting_disabled.
func (d *Desktop) enabled() bool { return d.domain != "" }

func (d *Desktop) serveHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if apiErr := desktopQuery(r); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	request, apiErr := decodeDesktopRequest(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	// The read comes first so that a foreign or deleted sandbox is a 404
	// before anything else about it is answered.
	row, err := d.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		d.fail(w, r, "desktop sandbox", err)
		return
	}
	if apiErr := desktopReady(row, owner, sandboxID); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !d.enabled() {
		apierr.WriteError(w, r, hostingDisabled())
		return
	}
	nodeID := *row.NodeID
	client, closeClient, apiErr := d.dial(ctx, nodeID)
	if apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if ctx.Err() != nil {
		d.closeClient(closeClient)
		return
	}
	defer d.closeClient(closeClient)

	if apiErr := d.checkFeature(ctx, client, false); apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	desktop, apiErr := d.ensure(ctx, client, &nodev1.EnsureDesktopRequest{SandboxId: sandboxID})
	if apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if !desktop.GetReady() {
		apierr.Write(w, http.StatusOK, TypeDesktopProvisioning, DesktopProvisioningResponse{
			SuccessBase:  success(TypeDesktopProvisioning),
			Provisioning: true,
			Message:      desktop.GetMessage(),
		})
		return
	}
	if ctx.Err() != nil {
		return
	}
	subdomain, err := d.subdomain(ctx, owner, row)
	if err != nil {
		d.fail(w, r, "desktop subdomain", err)
		return
	}
	route, err := d.store.HostDesktop(ctx, owner, sandboxID, d.spec(owner, sandboxID, request))
	if err != nil {
		d.fail(w, r, "desktop gate", err)
		return
	}
	if ctx.Err() != nil {
		return
	}
	ticket, apiErr := d.openTicket(ctx, owner, sandboxID, db.ViewDesktop, route.Public)
	if apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	apierr.Write(w, http.StatusOK, TypeDesktopURL, DesktopURLResponse{
		SuccessBase:  success(TypeDesktopURL),
		Success:      true,
		DesktopURL:   viewURL(hostedOrigin(subdomain, "desktop", d.domain, d.urlPort)+"/vnc.html?autoconnect=1&resize=remote", ticket),
		Mode:         desktopModeVNC,
		Provisioning: false,
		PublicAccess: route.Public,
	})
}

// desktopQuery validates the declared query parameters. vnc accepts only 1
// and theme only light or dark; every other parameter or value is
// invalid_query.
func desktopQuery(r *http.Request) *apierr.Error {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return apiErr
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		switch name {
		case "vnc":
			for _, value := range values["vnc"] {
				if value != "1" {
					return coreInvalidQuery("vnc", "must be 1")
				}
			}
		case "theme":
			for _, value := range values["theme"] {
				if value != "light" && value != "dark" {
					return coreInvalidQuery("theme", "must be light or dark")
				}
			}
		default:
			return coreInvalidQuery(name, "unsupported query parameter")
		}
	}
	return nil
}

// decodeDesktopRequest reads the optional body. An absent body is the
// default request; a present body must be a JSON object whose publicAccess,
// when given, is a boolean. Unknown members pass, as the API specifies.
func decodeDesktopRequest(r *http.Request) (DesktopRequest, *apierr.Error) {
	raw, present, err := coreReadCreateBody(r)
	if err != nil {
		return DesktopRequest{}, coreInvalidJSON("request body is too large")
	}
	if !present {
		return DesktopRequest{}, nil
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return DesktopRequest{}, apiErr
	}
	const notObject = "request body must be a JSON object"
	if !coreJSONObject(raw) {
		return DesktopRequest{}, coreInvalidJSON(notObject)
	}
	var syntax struct {
		PublicAccess jsontext.Value `json:"publicAccess,omitzero"`
	}
	if err := json.Unmarshal(raw, &syntax); err != nil {
		return DesktopRequest{}, coreInvalidJSON("request body is not valid JSON")
	}
	if !coreJSONAbsent(syntax.PublicAccess) && !coreJSONBool(syntax.PublicAccess) {
		return DesktopRequest{}, coreInvalidJSON("publicAccess must be a boolean")
	}
	var request DesktopRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		return DesktopRequest{}, coreInvalidJSON(notObject)
	}
	return request, nil
}

// desktopReady gates the node call on the durable row identity and state.
// A store that returns another owner's row, another sandbox id or a deleted
// row is a contract violation, not a client error. Only a READY-ish sandbox
// has a machine to start a desktop on.
func desktopReady(row db.Sandbox, owner uuid.UUID, sandboxID string) *apierr.Error {
	if row.ID != sandboxID || row.OwnerID != owner || row.DeletedAt != nil {
		return desktopInternal()
	}
	switch row.State {
	case db.StateReady, db.StateIdle, db.StateRunning:
	default:
		return desktopNotReady(row.State)
	}
	if row.NodeID == nil || *row.NodeID == "" {
		return desktopNotReady(row.State)
	}
	return nil
}

// checkFeature refuses the call when the node reports no desktop
// capability, or, with needViews, no browser-only view. Until node features
// are durable, one Info call per POST is the check.
func (d *Desktop) checkFeature(ctx context.Context, client nodev1.NodeClient, needViews bool) *apierr.Error {
	info, err := client.Info(ctx, &nodev1.InfoRequest{})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		d.logger.WarnContext(ctx, "api: desktop node info failed", "error", desktopErrorName(err))
		return desktopNodeError(err)
	}
	if info == nil {
		d.logger.ErrorContext(ctx, "api: desktop node info is nil")
		return desktopInternal()
	}
	if !info.GetDesktop() {
		return desktopUnavailable()
	}
	if needViews && !info.GetDesktopViews() {
		return browserViewUnsupported()
	}
	return nil
}

// ensure runs the non-blocking EnsureDesktop call.
func (d *Desktop) ensure(ctx context.Context, client nodev1.NodeClient, request *nodev1.EnsureDesktopRequest) (*nodev1.Desktop, *apierr.Error) {
	desktop, err := client.EnsureDesktop(ctx, request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil
		}
		d.logger.WarnContext(ctx, "api: ensure desktop failed",
			"sandbox_id", request.GetSandboxId(), "error", desktopErrorName(err))
		return nil, desktopNodeError(err)
	}
	if desktop == nil {
		d.logger.ErrorContext(ctx, "api: ensure desktop returned nil", "sandbox_id", request.GetSandboxId())
		return nil, desktopInternal()
	}
	return desktop, nil
}

// dial returns the node client of nodeID and releases it when done. Any
// cleanup the factory supplies is called even on failure; a factory that
// cancels the request writes no error response. A nil client is a wiring
// error, not a node failure.
func (d *Desktop) dial(ctx context.Context, nodeID string) (nodev1.NodeClient, func() error, *apierr.Error) {
	client, closeClient, err := d.clients(nodeID)
	if closeClient == nil {
		closeClient = func() error { return nil }
	}
	if err != nil {
		d.closeClient(closeClient)
		if ctx.Err() != nil {
			return nil, nil, nil
		}
		d.logger.WarnContext(ctx, "api: desktop node client", "node_id", nodeID, "error", desktopErrorName(err))
		return nil, nil, apierr.NodeMap{Retryable: true}.Map(err)
	}
	if client == nil {
		d.closeClient(closeClient)
		if ctx.Err() != nil {
			return nil, nil, nil
		}
		d.logger.ErrorContext(ctx, "api: desktop node client is nil", "node_id", nodeID)
		return nil, nil, desktopInternal()
	}
	return client, closeClient, nil
}

// closeClient releases a node client, logging a failure without failing the
// already-finished response.
func (d *Desktop) closeClient(closeClient func() error) {
	if closeClient == nil {
		return
	}
	if err := closeClient(); err != nil {
		d.logger.Debug("api: close desktop node client", "error", desktopErrorName(err))
	}
}

// fail answers a storage failure. A canceled request writes nothing.
func (d *Desktop) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, coreNotFound())
	default:
		d.logger.ErrorContext(r.Context(), "api: "+operation+" failed", "error", desktopErrorName(err))
		apierr.WriteError(w, r, coreInternal())
	}
}

// spec is the stored form of one desktop call. The store gets the token's
// hash for whatever epoch the row is at, never the token.
func (d *Desktop) spec(owner uuid.UUID, sandboxID string, request DesktopRequest) db.DesktopSpec {
	return db.DesktopSpec{
		Public: request.PublicAccess,
		TokenSHA256: func(epoch uint) []byte {
			return portTokenHash(PortToken(d.key, owner, sandboxID, PortTokenDesktop, epoch))
		},
	}
}

// subdomain returns the row's subdomain, assigning one when it has none.
func (d *Desktop) subdomain(ctx context.Context, owner uuid.UUID, sandbox db.Sandbox) (string, error) {
	if sandbox.Subdomain != nil {
		return *sandbox.Subdomain, nil
	}
	return d.store.EnsureSubdomain(ctx, owner, sandbox.ID)
}

// newOpenTicket returns a random open ticket: 32 bytes, unpadded base64url.
func newOpenTicket() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("api: open ticket: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// openTicket mints and stores the ticket of a protected view, issued to the
// person of ctx: the edge admits it only while they may use the sandbox. A
// public view has none: the answer is "".
func (d *Desktop) openTicket(ctx context.Context, owner uuid.UUID, sandboxID string, kind db.ViewKind, public bool) (string, *apierr.Error) {
	if public {
		return "", nil
	}
	ticket, err := newOpenTicket()
	if err == nil {
		sum := sha256.Sum256([]byte(ticket))
		err = d.store.IssueOpenTicket(ctx, owner, requestPerson(ctx, owner), sandboxID, kind, sum[:])
	}
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return "", coreNotFound()
		}
		if ctx.Err() == nil {
			d.logger.ErrorContext(ctx, "api: open ticket failed", "error", desktopErrorName(err))
		}
		return "", coreInternal()
	}
	return ticket, nil
}

// viewURL is the address a client opens: the view's page, plus the open
// ticket in the fragment while the view is gated. The fragment never reaches a
// server, a log or a Referer.
func viewURL(page, ticket string) string {
	if ticket == "" {
		return page
	}
	return page + "#token=" + ticket
}

// desktopNodeError maps an Info or EnsureDesktop failure. Both calls are
// idempotent, so the ambiguous failure is retryable; UNIMPLEMENTED is the
// desktop's own 409. The node's own text never reaches the client.
func desktopNodeError(err error) *apierr.Error {
	if status.Code(err) == codes.Unimplemented {
		return desktopUnavailable()
	}
	return apierr.NodeMap{
		InvalidArgument: apierr.CodeInvalidJSON,
		Retryable:       true,
	}.Map(err)
}

// desktopErrorName classifies a failure for logs without echoing node or
// store text.
func desktopErrorName(err error) string {
	switch {
	case errors.Is(err, db.ErrNotFound):
		return "not_found"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	}
	if st, ok := status.FromError(err); ok {
		return "grpc_" + st.Code().String()
	}
	return fmt.Sprintf("%T", err)
}

// desktopNotReady is the pinned 409 for a sandbox that has no machine to run
// a desktop on, in the sandbox_not_ready family the other node-touching
// routes answer.
func desktopNotReady(state db.SandboxState) *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeSandboxNotReady,
		"sandbox is not ready").WithDetail("state", string(state)).Retryable(false)
}

// desktopUnavailable is the 409 for a node or image without a desktop.
// Retrying cannot help: the image decides the feature.
func desktopUnavailable() *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeDesktopUnavailable,
		"the sandbox has no desktop").Retryable(false)
}

// browserViewUnsupported is the 409 for a node that cannot run the
// browser-only view: asking it would show the full desktop.
func browserViewUnsupported() *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeBrowserViewUnsupported,
		"the sandbox's node has no browser-only view").Retryable(false)
}

// desktopInternal is the safe 500 for failures that are not the node's
// answer.
func desktopInternal() *apierr.Error {
	return apierr.New(http.StatusInternalServerError, apierr.CodeInternal, "internal server error")
}

// NodeFeatureReader reports a node's Phase 3 feature set. *db.Store
// satisfies it; a store that does not implement it leaves every sandbox
// reading as no desktop.
type NodeFeatureReader interface {
	// NodeHasFeature reports whether the node supports feature.
	NodeHasFeature(ctx context.Context, nodeID, feature string) (bool, error)
}

// desktopFeatureProbe resolves and memoizes one request's node feature
// answers, so a list does not probe the same node twice. A failed probe
// answers false and is not retried within the request.
type desktopFeatureProbe struct {
	reader  NodeFeatureReader
	logger  *slog.Logger
	support map[string]bool // node id -> desktop support, once probed
}

// newDesktopFeatureProbe resolves the store's feature reader. A store
// without one probes nothing and marks nothing.
func newDesktopFeatureProbe(store any, logger *slog.Logger) *desktopFeatureProbe {
	reader, _ := store.(NodeFeatureReader)
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &desktopFeatureProbe{reader: reader, logger: logger, support: map[string]bool{}}
}

// mark sets view.DesktopAvailable for row: true while the sandbox is
// READY-ish and its node reports the desktop feature. The URL itself stays
// out of get and list: it is a credential only POST /desktop returns.
func (p *desktopFeatureProbe) mark(ctx context.Context, view *Sandbox, row db.Sandbox) {
	if p.reader == nil || row.NodeID == nil || *row.NodeID == "" {
		return
	}
	switch row.State {
	case db.StateReady, db.StateIdle, db.StateRunning:
	default:
		return
	}
	nodeID := *row.NodeID
	has, probed := p.support[nodeID]
	if !probed {
		var err error
		has, err = p.reader.NodeHasFeature(ctx, nodeID, nodeFeatureDesktop)
		if err != nil {
			if ctx.Err() == nil {
				p.logger.WarnContext(ctx, "api: node feature probe failed",
					"node_id", nodeID, "error", desktopErrorName(err))
			}
			has = false
		}
		p.support[nodeID] = has
	}
	view.DesktopAvailable = has
}
