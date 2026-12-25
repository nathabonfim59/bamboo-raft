package cli

import (
	"context"
	"net/http"
	"net/url"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newShareCommand builds `bbraft share ID [--wipe]`.
func newShareCommand(a *App) *cobra.Command {
	var wipe bool
	cmd := &cobra.Command{
		Use:   "share ID",
		Short: "Let every member of the organization use a sandbox",
		Args:  cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.ShareSandbox(ctx, args[0], wipe)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("%s", response.Message)
		}),
	}
	cmd.Flags().BoolVar(&wipe, "wipe", false, "wipe the logins in the usual places at the next start, also those typed in by hand")
	return cmd
}

// newUnshareCommand builds `bbraft unshare ID`.
func newUnshareCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "unshare ID",
		Short: "Make a shared sandbox private to its creator again",
		Args:  cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.UnshareSandbox(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("%s", response.Message)
		}),
	}
}

// ShareSandbox implements APIClient. The v1 share has no place for wipe, so that
// one is the extension route; the answer is the same.
func (c *Client) ShareSandbox(ctx context.Context, id string, wipe bool) (api.ShareResponse, error) {
	var out api.ShareResponse
	path := "/api/v1/sandboxes/" + url.PathEscape(id) + "/share"
	var body any
	if wipe {
		path = "/api/bbraft/sandboxes/" + url.PathEscape(id) + "/share"
		body = api.ShareOptionsRequest{Wipe: true}
	}
	err := c.do(ctx, http.MethodPost, path, nil, nil, body, &out, api.TypeSandboxShared)
	return out, err
}

// UnshareSandbox implements APIClient.
func (c *Client) UnshareSandbox(ctx context.Context, id string) (api.UnshareResponse, error) {
	var out api.UnshareResponse
	path := "/api/v1/sandboxes/" + url.PathEscape(id) + "/unshare"
	err := c.do(ctx, http.MethodPost, path, nil, nil, nil, &out, api.TypeSandboxUnshared)
	return out, err
}
