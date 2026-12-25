package cli

// `bbraft desktop --forward` and `bbraft browser --forward`: the view opened
// through an SSH tunnel to this machine, for a server without an edge domain.
// The server only starts the view; nothing is hosted and no ticket exists. The
// tunnel is the one of `bbraft forward`, with its redials.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// viewDialInterval is how often --open looks whether the tunnel accepts
// connections yet.
const viewDialInterval = 200 * time.Millisecond

// DesktopStartResponse is the CLI decode of the two answers of
// POST /desktop/start: a view that is up (api.TypeDesktopStarted) and one that
// is starting (api.TypeDesktopProvisioning).
type DesktopStartResponse struct {
	api.SuccessBase
	View         string `json:"view,omitzero"`
	Port         int    `json:"port,omitzero"`
	Provisioning bool   `json:"provisioning"`
	Message      string `json:"message,omitzero"`
}

// StartDesktop implements APIClient: it starts a view without hosting it.
func (c *Client) StartDesktop(ctx context.Context, id string, req api.DesktopStartRequest) (DesktopStartResponse, error) {
	var out DesktopStartResponse
	err := c.do(ctx, http.MethodPost, hostingExtPath(id)+"/desktop/start", nil, nil, req, &out,
		api.TypeDesktopStarted, api.TypeDesktopProvisioning)
	return out, err
}

// viewForwardFlags are the flags that desktop and browser share for opening
// the view through SSH.
type viewForwardFlags struct {
	forward bool
	local   int
}

// add registers the flags on cmd.
func (f *viewForwardFlags) add(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&f.forward, "forward", false, "open the view on this machine through SSH (needs no edge domain) until interrupted")
	cmd.Flags().IntVar(&f.local, "local", 0, "with --forward, this machine's `PORT` (default: the view's own, 6080 or 6081)")
}

// check validates the flags of the command called name for sandbox id.
func (f *viewForwardFlags) check(cmd *cobra.Command, id string) error {
	name := cmd.Name()
	if !f.forward {
		if cmd.Flags().Changed("local") {
			return &UsageError{Err: fmt.Errorf("%s: --local needs --forward", name)}
		}
		return nil
	}
	switch {
	case cmd.Flags().Changed("public"):
		return &UsageError{Err: fmt.Errorf("%s: --public is about the hosted URL; --forward has none", name)}
	case cmd.Flags().Changed("local") && (f.local < 1 || f.local > 65535):
		return &UsageError{Err: fmt.Errorf("%s: --local %d: want a port number from 1 to 65535", name, f.local)}
	case !ids.ValidSandbox(id):
		return &UsageError{Err: fmt.Errorf("%s: invalid sandbox id %q", name, id)}
	}
	return nil
}

// viewForwardEvent names the address of a forwarded view, before the tunnel's
// own events.
type viewForwardEvent struct {
	Event string `json:"event"`
	ID    string `json:"id"`
	View  string `json:"view"`
	URL   string `json:"url"`
}

// forwardView starts the view request names, waiting for it up to wait, and
// forwards its port to this machine until the tunnel ends. With open the
// system browser gets the address once the tunnel accepts connections.
func (a *App) forwardView(ctx context.Context, client APIClient, id string, request api.DesktopStartRequest,
	local int, open bool, wait time.Duration, timing forwardTiming,
) error {
	started, err := a.waitViewStart(ctx, client, id, request, wait)
	if err != nil {
		return err
	}
	plan := forwardPlan{bind: forwardDefaultBind, local: cmp.Or(local, started.Port), remote: started.Port}
	// Before the address is printed: a port in use must not look like success.
	if err := forwardCheckLocal(plan, timing.probe); err != nil {
		return err
	}
	url := "http://" + net.JoinHostPort(plan.bind, strconv.Itoa(plan.local)) + "/vnc.html?autoconnect=1&resize=remote"
	if err := a.out.Event(viewForwardEvent{Event: "view", ID: id, View: request.View, URL: url}, "%s", url); err != nil {
		return err
	}
	if !open {
		return a.runForward(ctx, id, plan, timing)
	}
	openCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() {
		if timing.waitListen(openCtx, plan.listen()) != nil {
			return // the tunnel ended first, and says why
		}
		// The tunnel works without the browser, so a failure is only reported.
		if err := a.openDesktopURL(openCtx, url); err != nil && openCtx.Err() == nil {
			_, _ = fmt.Fprintf(a.opts.Stderr, "bbraft: warning: %v; open the address yourself\n", err)
		}
	})
	return a.runForward(ctx, id, plan, timing)
}

// waitViewStart asks for the view until it is up. The errors are those of
// waitDesktop and waitBrowser.
func (a *App) waitViewStart(ctx context.Context, client APIClient, id string, request api.DesktopStartRequest, wait time.Duration) (DesktopStartResponse, error) {
	cause, convert := errDesktopStarting, a.desktopWaitError
	if request.View == api.DesktopViewBrowser {
		cause, convert = errBrowserStarting, a.browserWaitError
	}
	waitCtx, cancel := context.WithTimeoutCause(ctx, wait, cause)
	defer cancel()
	for {
		response, err := client.StartDesktop(waitCtx, id, request)
		if err != nil {
			return DesktopStartResponse{}, convert(waitCtx, err)
		}
		if response.Type == api.TypeDesktopStarted {
			if response.Port < 1 || response.Port > 65535 {
				return DesktopStartResponse{}, &CLIError{
					Code:    "invalid_response",
					Message: "desktop start response carried no port",
				}
			}
			return response, nil
		}
		if err := sleepCtx(waitCtx, a.opts.PollInterval); err != nil {
			return DesktopStartResponse{}, convert(waitCtx, err)
		}
	}
}

// forwardWaitListen returns nil once address accepts a connection, or the
// context's error.
func forwardWaitListen(ctx context.Context, address string) error {
	var dialer net.Dialer
	for {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err == nil {
			return conn.Close()
		}
		if err := sleepCtx(ctx, viewDialInterval); err != nil {
			return err
		}
	}
}

// viewHostingHint adds the way out to the error of a server without an edge
// domain: the view still opens through SSH.
func viewHostingHint(command, id string, err error) error {
	apiErr, ok := errors.AsType[*APIError](err)
	if !ok || apiErr.Code != apierr.CodeHostingDisabled {
		return err
	}
	hinted := *apiErr
	hinted.Message = fmt.Sprintf("%s; `bbraft %s %s --forward` opens it through SSH instead", apiErr.Message, command, id)
	return &hinted
}
