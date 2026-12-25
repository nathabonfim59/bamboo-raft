package cli

import (
	"context"
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// errBrowserStarting is the cancellation cause of the browser wait bound.
var errBrowserStarting = errors.New("browser view still starting")

// newBrowserCommand builds `bbraft browser ID`.
func newBrowserCommand(a *App) *cobra.Command { return browserCommand(a, realForwardTiming()) }

// browserCommand builds the browser command around the clock and network that
// --forward uses.
func browserCommand(a *App, timing forwardTiming) *cobra.Command {
	var (
		profile string
		public  bool
		open    bool
		wait    time.Duration
		forward viewForwardFlags
	)
	cmd := &cobra.Command{
		Use:   "browser ID",
		Short: "Print the URL of a sandbox's browser-only view",
		Long: "Print the URL of the browser-only view of a sandbox: a second screen\n" +
			"that shows only Chromium, without the desktop or a clipboard,\n" +
			"waiting for it to start. The URL carries an access\n" +
			"ticket in its fragment (open it within 10 minutes): --open hands it\n" +
			"to the system browser, so treat the printed URL like a password.\n" +
			"--public serves the view without the ticket. --profile names\n" +
			"Chromium's profile directory inside the sandbox (an absolute path,\n" +
			"not under a system directory).\n\n" +
			"The URL needs a server with an edge domain. --forward needs none: it\n" +
			"opens the view on this machine through SSH, like bbraft forward, and\n" +
			"runs until interrupted. The address answers this machine only.",
		Example: "  bbraft browser bx_23456789\n" +
			"  bbraft browser bx_23456789 --profile /home/user/chrome-profile --open\n" +
			"  bbraft browser bx_23456789 --forward --open\n" +
			"  bbraft browser bx_23456789 --json",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
	}
	cmd.RunE = a.runE(func(ctx context.Context, args []string) error {
		if wait <= 0 {
			return &UsageError{Err: errors.New("browser: --wait must be a positive duration")}
		}
		if err := forward.check(cmd, args[0]); err != nil {
			return err
		}
		client, err := a.apiClient(ctx)
		if err != nil {
			return err
		}
		if forward.forward {
			return a.forwardView(ctx, client, args[0],
				api.DesktopStartRequest{View: api.DesktopViewBrowser, ChromeProfileDir: profile}, forward.local, open, wait, timing)
		}
		response, err := a.waitBrowser(ctx, client, args[0],
			api.BrowserRequest{ChromeProfileDir: profile, PublicAccess: public}, wait)
		if err != nil {
			return viewHostingHint("browser", args[0], err)
		}
		if a.out.JSON {
			if err := a.out.JSONLine(response); err != nil {
				return err
			}
		} else if err := a.out.Humanf("%s", response.BrowserURL); err != nil {
			return err
		}
		if !open {
			return nil
		}
		return a.openDesktopURL(ctx, response.BrowserURL)
	})
	forward.add(cmd)
	cmd.Flags().StringVar(&profile, "profile", "", "Chromium's profile directory in the sandbox (absolute path)")
	cmd.Flags().BoolVar(&public, "public", false, "make the URL work without an access ticket")
	cmd.Flags().BoolVar(&open, "open", false, "open the URL in the system browser")
	cmd.Flags().DurationVar(&wait, "wait", desktopDefaultWait, "how long to wait for a starting browser view")
	return cmd
}

// waitBrowser asks for the browser view URL, polling while the view starts.
func (a *App) waitBrowser(ctx context.Context, client APIClient, id string, req api.BrowserRequest, wait time.Duration) (BrowserResponse, error) {
	waitCtx, cancel := context.WithTimeoutCause(ctx, wait, errBrowserStarting)
	defer cancel()
	for {
		response, err := client.SandboxBrowser(waitCtx, id, req)
		if err != nil {
			return BrowserResponse{}, a.browserWaitError(waitCtx, err)
		}
		if response.Type == api.TypeBrowserURL {
			if response.BrowserURL == "" {
				return BrowserResponse{}, &CLIError{
					Code:    "invalid_response",
					Message: "browser response carried no URL",
				}
			}
			return response, nil
		}
		if err := sleepCtx(waitCtx, a.opts.PollInterval); err != nil {
			return BrowserResponse{}, a.browserWaitError(waitCtx, err)
		}
	}
}

// browserWaitError converts a bounded-wait failure into a stable CLI error.
func (a *App) browserWaitError(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errBrowserStarting) {
		return &CLIError{Code: "browser_not_ready", Message: "browser view still starting"}
	}
	if errors.Is(err, context.Canceled) {
		return &CLIError{Code: "cancelled", Message: "wait for the browser view cancelled"}
	}
	return err
}
