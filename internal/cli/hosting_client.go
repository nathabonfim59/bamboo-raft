package cli

import (
	"context"
	"net/http"
	"net/url"
	"strconv"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// hostingSandboxPath returns the owner-scoped v1 sandbox path the host and
// desktop routes extend. The extension routes live under /api/bbraft and are
// built by hostingExtPath.
func hostingSandboxPath(id string) string {
	return "/api/v1/sandboxes/" + url.PathEscape(id)
}

// hostingExtPath returns the owner-scoped extension path under /api/bbraft.
func hostingExtPath(id string) string {
	return "/api/bbraft/sandboxes/" + url.PathEscape(id)
}

// DesktopResponse is the CLI decode of the two POST /desktop envelopes: a
// ready desktop (TypeDesktopURL) and a still-starting one
// (TypeDesktopProvisioning). Optional members keep their wire presence so a
// --json re-encode matches what the server sent.
type DesktopResponse struct {
	api.SuccessBase
	Success      bool    `json:"success,omitzero"`
	DesktopURL   string  `json:"desktopUrl,omitzero"`
	IP           *string `json:"ip,omitzero"`
	Mode         string  `json:"mode,omitzero"`
	Provisioning bool    `json:"provisioning"`
	PublicAccess bool    `json:"publicAccess,omitzero"`
	Message      string  `json:"message,omitzero"`
}

// BrowserResponse is the CLI decode of the two POST /browser envelopes: a
// ready view (TypeBrowserURL) and a still-starting one
// (TypeBrowserProvisioning).
type BrowserResponse struct {
	api.SuccessBase
	Success      bool   `json:"success,omitzero"`
	BrowserURL   string `json:"browserUrl,omitzero"`
	Provisioning bool   `json:"provisioning"`
	PublicAccess bool   `json:"publicAccess,omitzero"`
	Message      string `json:"message,omitzero"`
}

// rawPortRequest is the body of POST /api/bbraft/sandboxes/{id}/ports. The
// protocol is always sent so the command's --udp choice is explicit.
type rawPortRequest struct {
	Port     int    `json:"port"`
	Protocol string `json:"protocol"`
}

// HostPort implements APIClient. POST /api/v1/sandboxes/{id}/host answers the
// port.hosted envelope; the URL carries the access token unless the port is
// public.
func (c *Client) HostPort(ctx context.Context, id string, req api.HostedPortRequest) (api.HostPortResponse, error) {
	var out api.HostPortResponse
	err := c.do(ctx, http.MethodPost, hostingSandboxPath(id)+"/host", nil, nil, req, &out, api.TypePortHosted)
	return out, err
}

// ListHostedPorts implements APIClient. The hosts.list listing never carries
// access tokens.
func (c *Client) ListHostedPorts(ctx context.Context, id string) (api.HostedPortListResponse, error) {
	var out api.HostedPortListResponse
	err := c.do(ctx, http.MethodGet, hostingExtPath(id)+"/hosts", nil, nil, nil, &out, api.TypeHostsList)
	return out, err
}

// HideHostedPort implements APIClient. Hiding is idempotent; a port that was
// never hosted answers 404 hosted_port_not_found.
func (c *Client) HideHostedPort(ctx context.Context, id string, port int) (api.HostedPortHiddenResponse, error) {
	var out api.HostedPortHiddenResponse
	path := hostingExtPath(id) + "/hosts/" + strconv.Itoa(port)
	err := c.do(ctx, http.MethodDelete, path, nil, nil, nil, &out, api.TypePortHidden)
	return out, err
}

// SandboxDesktop implements APIClient. Both documented 200 types are
// accepted: desktop.url carries the secret-bearing noVNC URL, and
// desktop.provisioning asks the caller to poll again.
func (c *Client) SandboxDesktop(ctx context.Context, id string, req api.DesktopRequest) (DesktopResponse, error) {
	var out DesktopResponse
	query := url.Values{"vnc": []string{"1"}}
	err := c.do(ctx, http.MethodPost, hostingSandboxPath(id)+"/desktop", query, nil, req, &out,
		api.TypeDesktopURL, api.TypeDesktopProvisioning)
	return out, err
}

// SandboxBrowser implements APIClient. Both documented 200 types are
// accepted: browser.url carries the secret-bearing URL of the browser-only
// view, and browser.provisioning asks the caller to poll again.
func (c *Client) SandboxBrowser(ctx context.Context, id string, req api.BrowserRequest) (BrowserResponse, error) {
	var out BrowserResponse
	err := c.do(ctx, http.MethodPost, hostingExtPath(id)+"/browser", nil, nil, req, &out,
		api.TypeBrowserURL, api.TypeBrowserProvisioning)
	return out, err
}

// OpenRawPort implements APIClient. The answer is port.published; the port is
// unpublished while the sandbox is not running.
func (c *Client) OpenRawPort(ctx context.Context, id string, port int, protocol string) (api.RawPortResponse, error) {
	var out api.RawPortResponse
	body := rawPortRequest{Port: port, Protocol: protocol}
	err := c.do(ctx, http.MethodPost, hostingExtPath(id)+"/ports", nil, nil, body, &out, api.TypePortPublished)
	return out, err
}

// ListRawPorts implements APIClient.
func (c *Client) ListRawPorts(ctx context.Context, id string) (api.RawPortListResponse, error) {
	var out api.RawPortListResponse
	err := c.do(ctx, http.MethodGet, hostingExtPath(id)+"/ports", nil, nil, nil, &out, api.TypePortsList)
	return out, err
}

// CloseRawPort implements APIClient. Closing is idempotent and works in every
// sandbox state.
func (c *Client) CloseRawPort(ctx context.Context, id, protocol string, port int) (api.RawPortClosedResponse, error) {
	var out api.RawPortClosedResponse
	path := hostingExtPath(id) + "/ports/" + url.PathEscape(protocol) + "/" + strconv.Itoa(port)
	err := c.do(ctx, http.MethodDelete, path, nil, nil, nil, &out, api.TypePortClosed)
	return out, err
}
