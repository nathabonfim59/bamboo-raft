package api

// The browser-only view: POST /api/bbraft/sandboxes/{sandboxId}/browser
// starts a second screen that shows only Chromium, with no clipboard, and
// answers the URL of <subdomain>-browser.<edge domain>. It is an extension, so
// the v1 API gains no path or field for it. It shares everything else with
// the desktop endpoint: owner and state gates, the node's feature check (here
// InfoResponse.desktop_views, so that a node without it is a 409 and never a
// silent full desktop), EnsureDesktop, the open ticket in the URL's fragment.

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/desktopview"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// PathSandboxBrowser is the route of the browser-view endpoint. The server
// must register it with the POST method.
const PathSandboxBrowser = "/api/bbraft/sandboxes/{sandboxId}/browser"

// Browser response types.
const (
	// TypeBrowserURL is the 200 answer of a ready browser view.
	TypeBrowserURL = "browser.url"
	// TypeBrowserProvisioning is the 200 answer while the view starts: the
	// client calls again.
	TypeBrowserProvisioning = "browser.provisioning"
)

// BrowserRequest is the optional body of POST /sandboxes/{sandboxId}/browser.
// Unknown members are allowed.
type BrowserRequest struct {
	// ChromeProfileDir is the absolute path in the sandbox of Chromium's
	// profile; empty is the default profile.
	ChromeProfileDir string `json:"chromeProfileDir,omitempty"`
	// PublicAccess removes the gate of the URL.
	PublicAccess bool `json:"publicAccess"`
}

// BrowserURLResponse is the 200 envelope of a ready browser view.
type BrowserURLResponse struct {
	SuccessBase
	Success      bool   `json:"success"`
	BrowserURL   string `json:"browserUrl"`
	Provisioning bool   `json:"provisioning"`
	PublicAccess bool   `json:"publicAccess"`
}

// Browser serves POST /api/bbraft/sandboxes/{sandboxId}/browser. It is built
// on the desktop handler's store, node clients and edge settings.
type Browser struct{ d *Desktop }

// NewBrowser returns the browser-view handler that shares d's dependencies.
func NewBrowser(d *Desktop) *Browser { return &Browser{d: d} }

// RegisterBrowser adds the browser-view route to mux. The route needs a bearer
// identity.
func RegisterBrowser(mux authz.Mux, b *Browser) {
	mux.HandleFunc("POST "+PathSandboxBrowser, b.serveHTTP)
}

func (b *Browser) serveHTTP(w http.ResponseWriter, r *http.Request) {
	d := b.d
	ctx := r.Context()
	if ctx.Err() != nil {
		return
	}
	owner, apiErr := coreOwner(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	values, apiErr := coreParseQuery(r)
	if apiErr == nil {
		apiErr = coreRejectUnknownQuery(values)
	}
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	request, apiErr := decodeBrowserRequest(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	nodeRequest := &nodev1.EnsureDesktopRequest{
		SandboxId:        r.PathValue(ParamSandboxID),
		View:             nodev1.DesktopView_DESKTOP_VIEW_BROWSER,
		ChromeProfileDir: request.ChromeProfileDir,
	}
	if err := desktopview.Validate(nodeRequest.GetView(), nodeRequest.GetChromeProfileDir()); err != nil {
		apierr.WriteError(w, r, invalidChromeProfileDir(status.Convert(err).Message()))
		return
	}
	sandboxID := nodeRequest.GetSandboxId()
	row, err := d.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		d.fail(w, r, "browser sandbox", err)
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
	client, closeClient, apiErr := d.dial(ctx, *row.NodeID)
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
	if apiErr := d.checkFeature(ctx, client, true); apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	view, err := client.EnsureDesktop(ctx, nodeRequest)
	if err != nil {
		if ctx.Err() == nil {
			d.logger.WarnContext(ctx, "api: ensure browser view failed",
				"sandbox_id", sandboxID, "error", desktopErrorName(err))
			apierr.WriteError(w, r, browserNodeError(err))
		}
		return
	}
	if view == nil {
		d.logger.ErrorContext(ctx, "api: ensure browser view returned nil", "sandbox_id", sandboxID)
		apierr.WriteError(w, r, desktopInternal())
		return
	}
	if !view.GetReady() {
		apierr.Write(w, http.StatusOK, TypeBrowserProvisioning, DesktopProvisioningResponse{
			SuccessBase:  success(TypeBrowserProvisioning),
			Provisioning: true,
			Message:      view.GetMessage(),
		})
		return
	}
	if ctx.Err() != nil {
		return
	}
	subdomain, err := d.subdomain(ctx, owner, row)
	if err != nil {
		d.fail(w, r, "browser subdomain", err)
		return
	}
	route, err := d.store.HostBrowser(ctx, owner, sandboxID, request.PublicAccess)
	if err != nil {
		d.fail(w, r, "browser gate", err)
		return
	}
	ticket, apiErr := d.openTicket(ctx, owner, sandboxID, db.ViewBrowser, route.Public)
	if apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if ctx.Err() != nil {
		return
	}
	apierr.Write(w, http.StatusOK, TypeBrowserURL, BrowserURLResponse{
		SuccessBase:  success(TypeBrowserURL),
		Success:      true,
		BrowserURL:   viewURL(hostedOrigin(subdomain, "browser", d.domain, d.urlPort)+"/vnc.html?autoconnect=1&resize=remote", ticket),
		Provisioning: false,
		PublicAccess: route.Public,
	})
}

// decodeBrowserRequest reads the optional body. An absent body is the default
// request; a present one must be a JSON object whose chromeProfileDir, when
// given, is a string and whose publicAccess is a boolean.
func decodeBrowserRequest(r *http.Request) (BrowserRequest, *apierr.Error) {
	raw, present, err := coreReadCreateBody(r)
	if err != nil {
		return BrowserRequest{}, coreInvalidJSON("request body is too large")
	}
	if !present {
		return BrowserRequest{}, nil
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return BrowserRequest{}, apiErr
	}
	if !coreJSONObject(raw) {
		return BrowserRequest{}, coreInvalidJSON("request body must be a JSON object")
	}
	var syntax struct {
		ChromeProfileDir jsontext.Value `json:"chromeProfileDir,omitempty"`
		PublicAccess     jsontext.Value `json:"publicAccess,omitzero"`
	}
	if err := json.Unmarshal(raw, &syntax); err != nil {
		return BrowserRequest{}, coreInvalidJSON("request body is not valid JSON")
	}
	if !coreJSONAbsent(syntax.ChromeProfileDir) && !coreJSONString(syntax.ChromeProfileDir) {
		return BrowserRequest{}, invalidChromeProfileDir("chromeProfileDir must be a string")
	}
	if !coreJSONAbsent(syntax.PublicAccess) && !coreJSONBool(syntax.PublicAccess) {
		return BrowserRequest{}, coreInvalidJSON("publicAccess must be a boolean")
	}
	var request BrowserRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		return BrowserRequest{}, coreInvalidJSON("request body must be a JSON object")
	}
	return request, nil
}

// browserNodeError maps an EnsureDesktop failure of the browser view: the
// node's own INVALID_ARGUMENT is the profile directory, which the server
// already checked, so it is the same 400; the rest is the desktop's mapping.
func browserNodeError(err error) *apierr.Error {
	if status.Code(err) == codes.InvalidArgument {
		return invalidChromeProfileDir("chromeProfileDir is not accepted by the sandbox")
	}
	return desktopNodeError(err)
}

// invalidChromeProfileDir is the 400 for a profile directory the view
// refuses. The message names the field.
func invalidChromeProfileDir(reason string) *apierr.Error {
	return apierr.New(http.StatusBadRequest, apierr.CodeInvalidChromeProfileDir, reason).
		WithDetail("field", "chromeProfileDir")
}
