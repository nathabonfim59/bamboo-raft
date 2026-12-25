package api

// The v1 spelling of the hosted-port list and removal:
// GET /api/v1/sandboxes/{sandboxId}/ports and
// DELETE /api/v1/sandboxes/{sandboxId}/ports/{port}. They read and write the
// rows behind the extension routes (/api/bbraft/sandboxes/{sandboxId}/hosts),
// check ownership the same way, and answer in the v1 shapes and codes. Access
// URLs carry a credential: they are written to the response only, never to a
// log.

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Route patterns of the v1 hosted-port list and removal. The extension
// patterns of the raw ports (PathSandboxPorts) live under /api/bbraft and are
// another feature.
const (
	PathSandboxHostedPorts = "/api/v1/sandboxes/{sandboxId}/ports"
	PathSandboxHostedPort  = "/api/v1/sandboxes/{sandboxId}/ports/{port}"
)

// Response types of the v1 hosted-port routes.
const (
	TypePortList     = "port.list"
	TypePortUnhosted = "port.unhosted"
)

// PortListEntry is one hosted port of GET /api/v1/sandboxes/{sandboxId}/ports:
// what POST /sandboxes/{sandboxId}/host answers for the port, plus its title
// and when it was first hosted. URL carries the access token unless the port is
// public.
type PortListEntry struct {
	Port        int       `json:"port"`
	URL         string    `json:"url"`
	IsProtected bool      `json:"isProtected"`
	Access      string    `json:"access"`
	Localhost   bool      `json:"localhost"`
	Title       *string   `json:"title"`
	CreatedAt   time.Time `json:"createdAt"`
}

// PortListResponse is the 200 envelope of GET /api/v1/sandboxes/{sandboxId}/ports.
type PortListResponse struct {
	SuccessBase
	Ports []PortListEntry `json:"ports"`
}

// PortUnhostedResponse is the 200 envelope of
// DELETE /api/v1/sandboxes/{sandboxId}/ports/{port}.
type PortUnhostedResponse struct {
	SuccessBase
	Success bool `json:"success"`
	Port    int  `json:"port"`
}

// RegisterHostedPorts adds the v1 list and removal routes to mux. They share
// [Hosting] with [RegisterHosting].
func RegisterHostedPorts(mux authz.Mux, h *Hosting) {
	mux.HandleFunc("GET "+PathSandboxHostedPorts, h.listPortsV1)
	mux.HandleFunc("DELETE "+PathSandboxHostedPort, h.unhostPortV1)
}

// listPortsV1 serves GET /api/v1/sandboxes/{sandboxId}/ports: the ports the
// sandbox hosts, oldest first, hidden ports left out. Without an edge domain
// no port has an address, so the list is empty.
func (h *Hosting) listPortsV1(w http.ResponseWriter, r *http.Request) {
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	sandbox, err := h.store.Sandbox(r.Context(), owner, sandboxID)
	if err != nil {
		h.fail(w, r, "list ports sandbox", err)
		return
	}
	rows, subdomain, err := h.visiblePorts(r.Context(), owner, sandbox)
	if err != nil {
		h.fail(w, r, "list ports", err)
		return
	}
	slices.SortStableFunc(rows, func(a, b db.HostedPort) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.Port, b.Port))
	})
	ports := make([]PortListEntry, len(rows))
	for i, row := range rows {
		ports[i] = PortListEntry{
			Port:        row.Port,
			URL:         h.accessURL(owner, sandboxID, subdomain, row),
			IsProtected: !row.Public,
			Access:      access(row.Public),
			Localhost:   row.Localhost,
			Title:       row.Title,
			CreatedAt:   row.CreatedAt.UTC(),
		}
	}
	apierr.Write(w, http.StatusOK, TypePortList, PortListResponse{
		SuccessBase: success(TypePortList),
		Ports:       ports,
	})
}

// unhostPortV1 serves DELETE /api/v1/sandboxes/{sandboxId}/ports/{port}. It
// stops routing the port, as the extension's hide does, and needs no edge
// domain. A port that was never hosted answers 404 port_not_hosted; a
// sandbox that is not the caller's answers 404 not_found.
func (h *Hosting) unhostPortV1(w http.ResponseWriter, r *http.Request) {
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
	if err := h.store.HideHostedPort(r.Context(), owner, r.PathValue(ParamSandboxID), port); err != nil {
		if errors.Is(err, db.ErrHostedPortNotFound) {
			apierr.WriteError(w, r, apierr.New(http.StatusNotFound, apierr.CodePortNotHosted,
				"Port "+strconv.Itoa(port)+" is not hosted on this sandbox."))
			return
		}
		h.fail(w, r, "unhost port", err)
		return
	}
	apierr.Write(w, http.StatusOK, TypePortUnhosted, PortUnhostedResponse{
		SuccessBase: success(TypePortUnhosted),
		Success:     true,
		Port:        port,
	})
}

// visiblePorts returns the sandbox's ports that are not hidden, with the
// subdomain their addresses are built on. It returns none, and assigns no
// subdomain, when the server has no edge domain or the sandbox hosts nothing.
func (h *Hosting) visiblePorts(ctx context.Context, owner uuid.UUID, sandbox db.Sandbox) ([]db.HostedPort, string, error) {
	if !h.enabled() {
		return nil, "", nil
	}
	// A token that a loss of access retired gets its successor here, so the
	// URLs written from these rows work.
	rows, err := h.store.RenewHostedPortTokens(ctx, owner, sandbox.ID, h.tokenHash(owner, sandbox.ID))
	if err != nil {
		return nil, "", err
	}
	var visible []db.HostedPort
	for _, row := range rows {
		if !row.Hidden {
			visible = append(visible, row)
		}
	}
	if len(visible) == 0 {
		return nil, "", nil
	}
	subdomain, err := h.subdomain(ctx, owner, sandbox)
	if err != nil {
		return nil, "", err
	}
	return visible, subdomain, nil
}
