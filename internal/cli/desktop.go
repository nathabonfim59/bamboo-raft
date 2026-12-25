package cli

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// desktopDefaultWait is how long `bbraft desktop` waits for a starting
// desktop before it gives up.
const desktopDefaultWait = 2 * time.Minute

// errDesktopStarting is the cancellation cause of the desktop wait bound, so
// an elapsed --wait is told apart from a caller cancellation.
var errDesktopStarting = errors.New("desktop still starting")

// newDesktopCommand builds `bbraft desktop ID`.
func newDesktopCommand(a *App) *cobra.Command { return desktopCommand(a, realForwardTiming()) }

// desktopCommand builds the desktop command around the clock and network that
// --forward uses.
func desktopCommand(a *App, timing forwardTiming) *cobra.Command {
	var (
		public  bool
		open    bool
		wait    time.Duration
		forward viewForwardFlags
	)
	cmd := &cobra.Command{
		Use:   "desktop ID",
		Short: "Print the noVNC desktop URL of a sandbox",
		Long: "Print the noVNC desktop URL of a sandbox, waiting for the desktop\n" +
			"to start. The URL carries an access token: --open hands it to the\n" +
			"system browser, so treat the printed URL like a password. --public\n" +
			"serves the desktop without the token.\n\n" +
			"The URL needs a server with an edge domain. --forward needs none: it\n" +
			"opens the desktop on this machine through SSH, like bbraft forward,\n" +
			"and runs until interrupted. The address answers this machine only.",
		Example: "  bbraft desktop bx_23456789\n" +
			"  bbraft desktop bx_23456789 --open\n" +
			"  bbraft desktop bx_23456789 --wait 5m\n" +
			"  bbraft desktop bx_23456789 --forward --open",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
	}
	cmd.RunE = a.runE(func(ctx context.Context, args []string) error {
		if wait <= 0 {
			return &UsageError{Err: errors.New("desktop: --wait must be a positive duration")}
		}
		if err := forward.check(cmd, args[0]); err != nil {
			return err
		}
		client, err := a.apiClient(ctx)
		if err != nil {
			return err
		}
		if forward.forward {
			return a.forwardView(ctx, client, args[0], api.DesktopStartRequest{View: api.DesktopViewDesktop}, forward.local, open, wait, timing)
		}
		response, err := a.waitDesktop(ctx, client, args[0], public, wait)
		if err != nil {
			return viewHostingHint("desktop", args[0], err)
		}
		if a.out.JSON {
			if err := a.out.JSONLine(response); err != nil {
				return err
			}
		} else if err := a.out.Humanf("%s", response.DesktopURL); err != nil {
			return err
		}
		if !open {
			return nil
		}
		return a.openDesktopURL(ctx, response.DesktopURL)
	})
	forward.add(cmd)
	cmd.Flags().BoolVar(&public, "public", false, "make the desktop URL work without an access token")
	cmd.Flags().BoolVar(&open, "open", false, "open the desktop URL in the system browser")
	cmd.Flags().DurationVar(&wait, "wait", desktopDefaultWait, "how long to wait for a starting desktop")
	return cmd
}

// waitDesktop asks for the desktop URL, polling while the desktop starts.
// The wait bound is a caused timeout so its expiry becomes the "desktop still
// starting" failure while a caller cancellation stays a cancellation.
func (a *App) waitDesktop(ctx context.Context, client APIClient, id string, public bool, wait time.Duration) (DesktopResponse, error) {
	waitCtx, cancel := context.WithTimeoutCause(ctx, wait, errDesktopStarting)
	defer cancel()
	for {
		response, err := client.SandboxDesktop(waitCtx, id, api.DesktopRequest{PublicAccess: public})
		if err != nil {
			return DesktopResponse{}, a.desktopWaitError(waitCtx, err)
		}
		switch response.Type {
		case api.TypeDesktopURL:
			if response.DesktopURL == "" {
				return DesktopResponse{}, &CLIError{
					Code:    "invalid_response",
					Message: "desktop response carried no URL",
				}
			}
			return response, nil
		default:
			if err := sleepCtx(waitCtx, a.opts.PollInterval); err != nil {
				return DesktopResponse{}, a.desktopWaitError(waitCtx, err)
			}
		}
	}
}

// desktopWaitError converts a bounded-wait failure into a stable CLI error.
func (a *App) desktopWaitError(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errDesktopStarting) {
		return &CLIError{Code: "desktop_not_ready", Message: "desktop still starting"}
	}
	if errors.Is(err, context.Canceled) {
		return &CLIError{Code: "cancelled", Message: "wait for the desktop cancelled"}
	}
	return err
}

// openDesktopURL hands the desktop URL to the system browser opener. The URL
// is the only argument, so the token is never reassembled or logged.
func (a *App) openDesktopURL(ctx context.Context, url string) error {
	var tool string
	switch runtime.GOOS {
	case "linux":
		tool = "xdg-open"
	case "darwin":
		tool = "open"
	default:
		return &CLIError{
			Code:    "open_unsupported",
			Message: fmt.Sprintf("desktop --open is not supported on %s", runtime.GOOS),
		}
	}
	code, err := a.opts.RunProcess(ctx, ProcessCommand{Path: tool, Args: []string{url}})
	if err != nil {
		return fmt.Errorf("open desktop url: %w", err)
	}
	if code != 0 {
		return &CLIError{Code: "open_failed", Message: fmt.Sprintf("%s exited with status %d", tool, code)}
	}
	return nil
}
