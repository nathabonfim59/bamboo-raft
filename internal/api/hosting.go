package api

// Hosted ports: POST /api/v1/sandboxes/{sandboxId}/host, the create
// hostedPorts member, and the list and hide extensions under /api/bbraft.
//
// A hosted port is a database row; the edge serves it. None of these handlers
// contacts a node, so they work in every state of a live sandbox. Access URLs
// carry a credential: they are written to the response only, never to a log.

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Hosting route patterns. The last two are bamboo-raft extensions described
// by api/bbraft-ext.yaml.
const (
	PathSandboxHost     = "/api/v1/sandboxes/{sandboxId}/host"
	PathSandboxHosts    = "/api/bbraft/sandboxes/{sandboxId}/hosts"
	PathSandboxHostPort = "/api/bbraft/sandboxes/{sandboxId}/hosts/{port}"
)

// ParamPort is the path parameter naming a hosted port.
const ParamPort = "port"

// Hosting response types.
const (
	TypePortHosted = "port.hosted"
	TypeHostsList  = "hosts.list"
	TypePortHidden = "port.hidden"
)

// Access values of a hosted port.
const (
	accessPrivate = "private"
	accessPublic  = "public"
)

// defaultHostedURLPort is the port left out of hosted URLs.
const defaultHostedURLPort = 443

// minPortTokenKeyBytes is the shortest accepted token key.
const minPortTokenKeyBytes = 32

// HostedPortStore is the persistence of hosted ports. *db.Store implements it.
type HostedPortStore interface {
	// Sandbox returns one live sandbox owned by owner.
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	// EnsureSubdomain returns the sandbox's subdomain, assigning one first
	// when it has none.
	EnsureSubdomain(ctx context.Context, owner uuid.UUID, sandboxID string) (string, error)
	// HostPort hosts, updates or un-hides one port.
	HostPort(ctx context.Context, owner uuid.UUID, sandboxID string, spec db.HostedPortSpec) (db.HostedPort, error)
	// RenewHostedPortTokens returns every port of a sandbox, hidden ones
	// included, ascending by port, after storing the hash of each token that a
	// loss of access retired, at its port's current epoch: the URLs written
	// from the rows work.
	RenewHostedPortTokens(ctx context.Context, owner uuid.UUID, sandboxID string, tokenSHA256 func(port int, epoch uint) []byte) ([]db.HostedPort, error)
	// HideHostedPort stops routing one port.
	HideHostedPort(ctx context.Context, owner uuid.UUID, sandboxID string, port int) error
}

var _ HostedPortStore = (*db.Store)(nil)

// HostingOptions configures port hosting.
type HostingOptions struct {
	// Store is the hosted-port persistence. Required.
	Store HostedPortStore
	// Domain is the edge's domain: a port is served on
	// <subdomain>-<port>.<Domain>. Empty disables hosting: asking to host a
	// port answers 409 hosting_disabled.
	Domain string
	// URLPort is the port written into URLs; zero means 443, which is left
	// out.
	URLPort int
	// TokenKey derives the access tokens, at least 32 bytes. Required with a
	// Domain.
	TokenKey []byte
	// Logger receives operational failures. Nil discards them.
	Logger *slog.Logger
}

// Hosting serves the hosted-port routes and the hostedPorts of a create.
type Hosting struct {
	store   HostedPortStore
	domain  string
	urlPort int
	key     []byte
	logger  *slog.Logger
}

// NewHosting validates options and returns the hosting handlers. Register
// their routes with [RegisterHosting].
func NewHosting(options HostingOptions) (*Hosting, error) {
	if options.Store == nil {
		return nil, errors.New("api: hosting needs a store")
	}
	if options.Domain != "" && len(options.TokenKey) < minPortTokenKeyBytes {
		return nil, fmt.Errorf("api: hosting needs a token key of at least %d bytes", minPortTokenKeyBytes)
	}
	urlPort := options.URLPort
	if urlPort == 0 {
		urlPort = defaultHostedURLPort
	}
	if urlPort < 1 || urlPort > 65535 {
		return nil, errors.New("api: hosting URL port out of range")
	}
	logger := options.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &Hosting{
		store:   options.Store,
		domain:  options.Domain,
		urlPort: urlPort,
		key:     append([]byte(nil), options.TokenKey...),
		logger:  logger,
	}, nil
}

// RegisterHosting adds the hosting routes to mux. The server owns the
// middleware stack, as with [Register]; all three routes need a bearer
// identity.
func RegisterHosting(mux authz.Mux, h *Hosting) {
	mux.HandleFunc("POST "+PathSandboxHost, h.hostPort)
	mux.HandleFunc("GET "+PathSandboxHosts, h.listHosts)
	mux.HandleFunc("DELETE "+PathSandboxHostPort, h.hidePort)
}

// enabled reports whether the installation can serve hosted ports. A nil
// Hosting cannot.
func (h *Hosting) enabled() bool { return h != nil && h.domain != "" }

// HostPortResponse is the 200 envelope of POST /sandboxes/{sandboxId}/host.
// URL carries the access token unless the port is public.
type HostPortResponse struct {
	SuccessBase
	Success     bool   `json:"success"`
	Port        int    `json:"port"`
	URL         string `json:"url"`
	IsProtected bool   `json:"isProtected"`
	Access      string `json:"access"`
	Localhost   bool   `json:"localhost"`
}

// HostedPortEntry is one port of the listing. URL never carries a token.
type HostedPortEntry struct {
	Port        int       `json:"port"`
	Title       *string   `json:"title"`
	Access      string    `json:"access"`
	IsProtected bool      `json:"isProtected"`
	Localhost   bool      `json:"localhost"`
	URL         string    `json:"url"`
	CreatedAt   time.Time `json:"createdAt"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

// HostedPortListResponse is the 200 envelope of the hosted-port listing.
type HostedPortListResponse struct {
	SuccessBase
	SandboxID string            `json:"sandboxId"`
	Hosts     []HostedPortEntry `json:"hosts"`
}

// HostedPortHiddenResponse is the 200 envelope of hiding a port.
type HostedPortHiddenResponse struct {
	SuccessBase
	SandboxID string `json:"sandboxId"`
	Port      int    `json:"port"`
	Hidden    bool   `json:"hidden"`
}

// hostPort serves POST /api/v1/sandboxes/{sandboxId}/host.
func (h *Hosting) hostPort(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	if !h.enabled() {
		apierr.WriteError(w, r, hostingDisabled())
		return
	}
	request, apiErr := parseHostPortBody(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	// The read comes first so that a foreign or deleted sandbox is a 404
	// before anything is assigned to it.
	if _, err := h.store.Sandbox(r.Context(), owner, sandboxID); err != nil {
		h.fail(w, r, "host port sandbox", err)
		return
	}
	subdomain, err := h.store.EnsureSubdomain(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, "host port subdomain", err)
		return
	}
	row, err := h.store.HostPort(r.Context(), owner, sandboxID, h.spec(owner, sandboxID, request))
	if err != nil {
		h.fail(w, r, "host port", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypePortHosted, HostPortResponse{
		SuccessBase: success(TypePortHosted),
		Success:     true,
		Port:        row.Port,
		URL:         h.accessURL(owner, sandboxID, subdomain, row),
		IsProtected: !row.Public,
		Access:      access(row.Public),
		Localhost:   row.Localhost,
	})
}

// listHosts serves GET /api/bbraft/sandboxes/{sandboxId}/hosts.
func (h *Hosting) listHosts(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	sandbox, err := h.store.Sandbox(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, "list hosted ports sandbox", err)
		return
	}
	hosts := []HostedPortEntry{}
	// Without an edge domain no port has an address, so there is nothing to
	// list.
	rows, subdomain, err := h.visiblePorts(r.Context(), owner, sandbox)
	if err != nil {
		h.fail(w, r, "list hosted ports", err)
		return
	}
	for _, row := range rows {
		hosts = append(hosts, HostedPortEntry{
			Port:        row.Port,
			Title:       row.Title,
			Access:      access(row.Public),
			IsProtected: !row.Public,
			Localhost:   row.Localhost,
			URL:         h.bareURL(subdomain, row.Port),
			CreatedAt:   row.CreatedAt.UTC(),
			UpdatedAt:   row.UpdatedAt.UTC(),
		})
	}
	apierr.Write(w, http.StatusOK, TypeHostsList, HostedPortListResponse{
		SuccessBase: success(TypeHostsList),
		SandboxID:   sandboxID,
		Hosts:       hosts,
	})
}

// hidePort serves DELETE /api/bbraft/sandboxes/{sandboxId}/hosts/{port}. It
// is a control-plane write only and needs no edge domain.
func (h *Hosting) hidePort(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	port, ok := parsePathPort(r.PathValue(ParamPort))
	if !ok {
		apierr.WriteError(w, r, apierr.New(http.StatusBadRequest, apierr.CodeInvalidPort,
			"port must be an integer from 1 to 65535"))
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	if err := h.store.HideHostedPort(r.Context(), owner, sandboxID, port); err != nil {
		if errors.Is(err, db.ErrHostedPortNotFound) {
			apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodeHostedPortNotFound,
				"Port "+strconv.Itoa(port)+" is not hosted on this sandbox."))
			return
		}
		h.fail(w, r, "hide hosted port", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypePortHidden, HostedPortHiddenResponse{
		SuccessBase: success(TypePortHidden),
		SandboxID:   sandboxID,
		Port:        port,
		Hidden:      true,
	})
}

// fail answers a storage failure. A canceled request writes nothing.
func (h *Hosting) fail(w http.ResponseWriter, r *http.Request, operation string, err error) {
	if r.Context().Err() != nil {
		return
	}
	switch {
	case errors.Is(err, db.ErrNotFound):
		apierr.WriteError(w, r, coreNotFound())
	case errors.Is(err, db.ErrTooManyHostedPorts):
		apierr.WriteError(w, r, invalidHostedPorts(
			"a sandbox can have at most "+strconv.Itoa(db.MaxHostedPorts)+" hosted ports"))
	default:
		h.logger.ErrorContext(r.Context(), "api: "+operation+" failed", "error", coreErrorName(err))
		apierr.WriteError(w, r, coreInternal())
	}
}

// spec is the stored form of one host request. The store gets the token's hash
// for whatever epoch the row is at, never the token.
func (h *Hosting) spec(owner uuid.UUID, sandboxID string, request HostedPortRequest) db.HostedPortSpec {
	spec := db.HostedPortSpec{
		Port:      request.Port,
		Public:    request.Public != nil && *request.Public,
		Localhost: request.Localhost != nil && *request.Localhost,
		TokenSHA256: func(epoch uint) []byte {
			return portTokenHash(h.token(owner, sandboxID, request.Port, epoch))
		},
	}
	if request.Title != nil && *request.Title != "" {
		spec.Title = new(*request.Title)
	}
	return spec
}

// createSpecs is the stored form of a create's hostedPorts.
func (h *Hosting) createSpecs(owner uuid.UUID, sandboxID string, requests []HostedPortRequest) []db.HostedPortSpec {
	if len(requests) == 0 {
		return nil
	}
	specs := make([]db.HostedPortSpec, len(requests))
	for i, request := range requests {
		specs[i] = h.spec(owner, sandboxID, request)
	}
	return specs
}

// createdPorts builds the hostedPorts of a create response, in request order,
// from the rows the create wrote. A replay reads the same rows and so answers
// the same URLs. The sandbox exists either way, so a failure here is reported
// on the entry and never fails the create.
func (h *Hosting) createdPorts(ctx context.Context, owner uuid.UUID, sandbox db.Sandbox, requests []HostedPortRequest) []HostedPortInfo {
	subdomain, err := h.subdomain(ctx, owner, sandbox)
	var rows []db.HostedPort
	if err == nil {
		rows, err = h.store.RenewHostedPortTokens(ctx, owner, sandbox.ID, h.tokenHash(owner, sandbox.ID))
	}
	if err != nil && ctx.Err() == nil {
		h.logger.ErrorContext(ctx, "api: create hosted ports failed", "sandbox", sandbox.ID, "error", coreErrorName(err))
	}
	byPort := make(map[int]db.HostedPort, len(rows))
	for _, row := range rows {
		byPort[row.Port] = row
	}
	out := make([]HostedPortInfo, len(requests))
	for i, request := range requests {
		row, ok := byPort[request.Port]
		if !ok {
			out[i] = HostedPortInfo{
				Port:    request.Port,
				Error:   "hosting_failed",
				Message: "the port could not be hosted; host it again with POST /api/v1/sandboxes/{sandboxId}/host",
			}
			continue
		}
		out[i] = HostedPortInfo{
			Port:        row.Port,
			URL:         h.accessURL(owner, sandbox.ID, subdomain, row),
			Access:      access(row.Public),
			IsProtected: new(!row.Public),
			Localhost:   new(row.Localhost),
		}
	}
	return out
}

// subdomain returns the row's subdomain, assigning one when it has none.
func (h *Hosting) subdomain(ctx context.Context, owner uuid.UUID, sandbox db.Sandbox) (string, error) {
	if sandbox.Subdomain != nil {
		return *sandbox.Subdomain, nil
	}
	return h.store.EnsureSubdomain(ctx, owner, sandbox.ID)
}

func (h *Hosting) token(owner uuid.UUID, sandboxID string, port int, epoch uint) string {
	return PortToken(h.key, owner, sandboxID, strconv.Itoa(port), epoch)
}

// tokenHash is the stored form of the tokens of a sandbox's ports: what
// [HostedPortStore.RenewHostedPortTokens] stores for a token that a loss of
// access retired.
func (h *Hosting) tokenHash(owner uuid.UUID, sandboxID string) func(port int, epoch uint) []byte {
	return func(port int, epoch uint) []byte { return portTokenHash(h.token(owner, sandboxID, port, epoch)) }
}

// hostedOrigin is the scheme and host of a hosted address
// (<sub>-<label>.<domain>), with the URL port only when it is not the default
// HTTPS port. Both hosted ports and the desktop build on it.
func hostedOrigin(subdomain, label, domain string, urlPort int) string {
	host := subdomain + "-" + label + "." + domain
	if urlPort != defaultHostedURLPort {
		host += ":" + strconv.Itoa(urlPort)
	}
	return "https://" + host
}

// bareURL is a port's address without any credential.
func (h *Hosting) bareURL(subdomain string, port int) string {
	return hostedOrigin(subdomain, strconv.Itoa(port), h.domain, h.urlPort) + "/"
}

// accessURL is the address a client opens: the bare URL, plus the token while
// the port is protected.
func (h *Hosting) accessURL(owner uuid.UUID, sandboxID, subdomain string, row db.HostedPort) string {
	url := h.bareURL(subdomain, row.Port)
	if !row.Public {
		url += "?_token=" + h.token(owner, sandboxID, row.Port, row.TokenEpoch)
	}
	return url
}

func access(public bool) string {
	if public {
		return accessPublic
	}
	return accessPrivate
}

func hostingDisabled() *apierr.Error {
	return apierr.New(http.StatusConflict, apierr.CodeHostingDisabled,
		"port hosting is not configured on this server (-edge.domain)")
}

func invalidHostedPorts(message string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidHostedPorts, message)
}

// parsePathPort reads the {port} path segment: plain decimal digits naming a
// port.
func parsePathPort(raw string) (int, bool) {
	if raw == "" || strings.Trim(raw, "0123456789") != "" {
		return 0, false
	}
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, false
	}
	return port, true
}

// parseHostPortBody reads the body of a host request.
func parseHostPortBody(r *http.Request) (HostedPortRequest, *apierr.Error) {
	raw, present, err := coreReadCreateBody(r)
	if err != nil || !present {
		return HostedPortRequest{}, coreInvalidJSON("request body must be a JSON object with a port")
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return HostedPortRequest{}, apiErr
	}
	request, reason := decodeHostPort(raw)
	if reason != "" {
		return HostedPortRequest{}, coreInvalidJSON(reason)
	}
	return request, nil
}

// decodeHostPort strictly decodes one host request object. A non-empty reason
// refuses it; reasons are fixed text and never echo the input.
func decodeHostPort(raw []byte) (HostedPortRequest, string) {
	const notObject = "a hosted port must be a JSON object with a port, and optionally public, localhost and title"
	if !coreJSONObject(raw) {
		return HostedPortRequest{}, notObject
	}
	var syntax struct {
		Port      jsontext.Value `json:"port,omitzero"`
		Public    jsontext.Value `json:"public,omitzero"`
		Localhost jsontext.Value `json:"localhost,omitzero"`
		Title     jsontext.Value `json:"title,omitzero"`
	}
	if err := json.Unmarshal(raw, &syntax, json.RejectUnknownMembers(true)); err != nil {
		return HostedPortRequest{}, notObject
	}
	switch {
	case !coreJSONInteger(syntax.Port):
		return HostedPortRequest{}, "port must be an integer from 1 to 65535"
	case !coreJSONAbsent(syntax.Public) && !coreJSONBool(syntax.Public):
		return HostedPortRequest{}, "public must be a boolean"
	case !coreJSONAbsent(syntax.Localhost) && !coreJSONBool(syntax.Localhost):
		return HostedPortRequest{}, "localhost must be a boolean"
	case !coreJSONAbsent(syntax.Title) && !coreJSONString(syntax.Title):
		return HostedPortRequest{}, "title must be a string"
	}
	var request HostedPortRequest
	if err := json.Unmarshal(raw, &request); err != nil || request.Port < 1 || request.Port > 65535 {
		return HostedPortRequest{}, "port must be an integer from 1 to 65535"
	}
	// The database cannot store a NUL in text.
	if request.Title != nil && strings.ContainsRune(*request.Title, 0) {
		return HostedPortRequest{}, "title must not contain NUL characters"
	}
	return request, ""
}

// coreValidateHostedPorts checks the entries of a create's hostedPorts array:
// each one well formed, no port twice and no more than a sandbox can hold.
func coreValidateHostedPorts(raw jsontext.Value) *apierr.Error {
	var entries []jsontext.Value
	if err := json.Unmarshal(raw, &entries); err != nil {
		return coreInvalidJSON("request body is not valid JSON")
	}
	if len(entries) > db.MaxHostedPorts {
		return invalidHostedPorts("hostedPorts must contain at most " + strconv.Itoa(db.MaxHostedPorts) + " entries")
	}
	seen := make(map[int]bool, len(entries))
	for _, entry := range entries {
		request, reason := decodeHostPort(entry)
		if reason != "" {
			return invalidHostedPorts("hostedPorts: " + reason)
		}
		if seen[request.Port] {
			return invalidHostedPorts("hostedPorts lists a port twice")
		}
		seen[request.Port] = true
	}
	return nil
}
