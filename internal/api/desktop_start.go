package api

// Starting a desktop without an edge:
// POST /api/bbraft/sandboxes/{sandboxId}/desktop/start starts the desktop or
// the browser-only view and answers the port it listens on inside the sandbox.
// It hosts nothing, issues no ticket and needs no edge domain: the caller
// reaches the port through SSH (`bbraft desktop ID --forward`), whose own key
// and permission guard it. The owner and state gates, the node's feature check
// and the profile directory rules are those of the two hosted endpoints.

import (
	"cmp"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"

	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/authz"
	"github.com/nathabonfim59/bamboo-raft/internal/desktopview"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// PathSandboxDesktopStart is the route that starts a view without hosting it.
// The server must register it with the POST method.
const PathSandboxDesktopStart = "/api/bbraft/sandboxes/{sandboxId}/desktop/start"

// TypeDesktopStarted is the 200 answer of a view that listens on its port.
// While it starts the answer is [TypeDesktopProvisioning].
const TypeDesktopStarted = "desktop.started"

// The views of a [DesktopStartRequest].
const (
	// DesktopViewDesktop is the full desktop, the default.
	DesktopViewDesktop = "desktop"
	// DesktopViewBrowser is the browser-only view.
	DesktopViewBrowser = "browser"
)

// DesktopStartRequest is the optional body of
// POST /sandboxes/{sandboxId}/desktop/start. Unknown members are allowed.
type DesktopStartRequest struct {
	// View is DesktopViewDesktop or DesktopViewBrowser; empty is the desktop.
	View string `json:"view,omitempty"`
	// ChromeProfileDir is the absolute path in the sandbox of Chromium's
	// profile, for the browser-only view.
	ChromeProfileDir string `json:"chromeProfileDir,omitempty"`
}

// DesktopStartedResponse is the 200 envelope of a view that is up.
type DesktopStartedResponse struct {
	SuccessBase
	View string `json:"view"`
	// Port is the noVNC port on the sandbox's loopback.
	Port         int  `json:"port"`
	Provisioning bool `json:"provisioning"`
}

// DesktopStart serves POST /api/bbraft/sandboxes/{sandboxId}/desktop/start. It
// is built on the desktop handler's store and node clients.
type DesktopStart struct{ d *Desktop }

// NewDesktopStart returns the handler that shares d's dependencies.
func NewDesktopStart(d *Desktop) *DesktopStart { return &DesktopStart{d: d} }

// RegisterDesktopStart adds the route to mux. The route needs a bearer
// identity.
func RegisterDesktopStart(mux authz.Mux, s *DesktopStart) {
	mux.HandleFunc("POST "+PathSandboxDesktopStart, s.serveHTTP)
}

func (s *DesktopStart) serveHTTP(w http.ResponseWriter, r *http.Request) {
	d := s.d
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
	request, apiErr := decodeDesktopStartRequest(r)
	if apiErr != nil {
		apierr.WriteError(w, r, apiErr)
		return
	}
	sandboxID := r.PathValue(ParamSandboxID)
	nodeRequest := &nodev1.EnsureDesktopRequest{SandboxId: sandboxID, ChromeProfileDir: request.ChromeProfileDir}
	browser := request.View == DesktopViewBrowser
	if browser {
		nodeRequest.View = nodev1.DesktopView_DESKTOP_VIEW_BROWSER
	}
	if err := desktopview.Validate(nodeRequest.GetView(), nodeRequest.GetChromeProfileDir()); err != nil {
		apierr.WriteError(w, r, invalidChromeProfileDir(status.Convert(err).Message()))
		return
	}
	row, err := d.store.Sandbox(ctx, owner, sandboxID)
	if err != nil {
		d.fail(w, r, "desktop start sandbox", err)
		return
	}
	if apiErr := desktopReady(row, owner, sandboxID); apiErr != nil {
		apierr.WriteError(w, r, apiErr)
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
	if apiErr := d.checkFeature(ctx, client, browser); apiErr != nil {
		if ctx.Err() == nil {
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	if ctx.Err() != nil {
		return
	}
	view, err := client.EnsureDesktop(ctx, nodeRequest)
	if err != nil {
		if ctx.Err() == nil {
			d.logger.WarnContext(ctx, "api: desktop start failed",
				"sandbox_id", sandboxID, "view", request.View, "error", desktopErrorName(err))
			apiErr := desktopNodeError(err)
			if browser {
				apiErr = browserNodeError(err)
			}
			apierr.WriteError(w, r, apiErr)
		}
		return
	}
	switch {
	case view == nil, view.GetReady() && (view.GetPort() < 1 || view.GetPort() > 65535):
		d.logger.ErrorContext(ctx, "api: desktop start returned no usable port", "sandbox_id", sandboxID)
		apierr.WriteError(w, r, desktopInternal())
	case !view.GetReady():
		apierr.Write(w, http.StatusOK, TypeDesktopProvisioning, DesktopProvisioningResponse{
			SuccessBase:  success(TypeDesktopProvisioning),
			Provisioning: true,
			Message:      view.GetMessage(),
		})
	default:
		apierr.Write(w, http.StatusOK, TypeDesktopStarted, DesktopStartedResponse{
			SuccessBase: success(TypeDesktopStarted),
			View:        request.View,
			Port:        int(view.GetPort()),
		})
	}
}

// decodeDesktopStartRequest reads the optional body and fills in the default
// view. A present body must be a JSON object whose view, when given, names a
// view and whose chromeProfileDir is a string.
func decodeDesktopStartRequest(r *http.Request) (DesktopStartRequest, *apierr.Error) {
	defaults := DesktopStartRequest{View: DesktopViewDesktop}
	raw, present, err := coreReadCreateBody(r)
	if err != nil {
		return DesktopStartRequest{}, coreInvalidJSON("request body is too large")
	}
	if !present {
		return defaults, nil
	}
	if apiErr := coreRequireJSONMedia(r); apiErr != nil {
		return DesktopStartRequest{}, apiErr
	}
	if !coreJSONObject(raw) {
		return DesktopStartRequest{}, coreInvalidJSON("request body must be a JSON object")
	}
	var syntax struct {
		View             jsontext.Value `json:"view,omitzero"`
		ChromeProfileDir jsontext.Value `json:"chromeProfileDir,omitzero"`
	}
	if err := json.Unmarshal(raw, &syntax); err != nil {
		return DesktopStartRequest{}, coreInvalidJSON("request body is not valid JSON")
	}
	if !coreJSONAbsent(syntax.ChromeProfileDir) && !coreJSONString(syntax.ChromeProfileDir) {
		return DesktopStartRequest{}, invalidChromeProfileDir("chromeProfileDir must be a string")
	}
	const badView = "view must be desktop or browser"
	if !coreJSONAbsent(syntax.View) && !coreJSONString(syntax.View) {
		return DesktopStartRequest{}, coreInvalidJSON(badView)
	}
	var request DesktopStartRequest
	if err := json.Unmarshal(raw, &request); err != nil {
		return DesktopStartRequest{}, coreInvalidJSON("request body must be a JSON object")
	}
	request.View = cmp.Or(request.View, DesktopViewDesktop)
	if request.View != DesktopViewDesktop && request.View != DesktopViewBrowser {
		return DesktopStartRequest{}, coreInvalidJSON(badView)
	}
	return request, nil
}
