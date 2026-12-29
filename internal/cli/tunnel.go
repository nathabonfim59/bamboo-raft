package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TunnelClient is the quick tunnels part of [APIClient].
type TunnelClient interface {
	OpenTunnel(ctx context.Context, id string, port int) (api.TunnelResponse, error)
	Tunnels(ctx context.Context, id string) (api.TunnelListResponse, error)
	CloseTunnel(ctx context.Context, id string, port int) (api.TunnelClosedResponse, error)
}

// OpenTunnel implements APIClient.
func (c *Client) OpenTunnel(ctx context.Context, id string, port int) (api.TunnelResponse, error) {
	var out api.TunnelResponse
	err := c.do(ctx, http.MethodPost, hostingExtPath(id)+"/tunnels", nil, nil, api.TunnelRequest{Port: port}, &out, api.TypeTunnelOpened)
	return out, err
}

// Tunnels implements APIClient.
func (c *Client) Tunnels(ctx context.Context, id string) (api.TunnelListResponse, error) {
	var out api.TunnelListResponse
	err := c.do(ctx, http.MethodGet, hostingExtPath(id)+"/tunnels", nil, nil, nil, &out, api.TypeTunnelsList)
	return out, err
}

// CloseTunnel implements APIClient.
func (c *Client) CloseTunnel(ctx context.Context, id string, port int) (api.TunnelClosedResponse, error) {
	var out api.TunnelClosedResponse
	err := c.do(ctx, http.MethodDelete, hostingExtPath(id)+"/tunnels/"+strconv.Itoa(port), nil, nil, nil, &out, api.TypeTunnelClosed)
	return out, err
}

// newTunnelCommand builds `bbraft tunnel open|list|close`.
func newTunnelCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tunnel",
		Short: "Give a sandbox's port a public address with a Cloudflare quick tunnel",
		Long: "Give a port of a sandbox a public https address with a Cloudflare quick\n" +
			"tunnel, without a Cloudflare account. Everybody who has the address reaches\n" +
			"the port. For tests and demos: Cloudflare gives no guarantee, and its terms\n" +
			"apply.",
		Example: "  bbraft tunnel open bx_23456789 3000\n" +
			"  bbraft tunnel list bx_23456789\n" +
			"  bbraft tunnel close bx_23456789 3000",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("tunnel needs a subcommand: open, list or close")}
		},
	}
	cmd.AddCommand(
		&cobra.Command{
			Use:   "open ID PORT",
			Short: "Open a quick tunnel and print its address",
			Long: "Open a quick tunnel to a port of a running sandbox and print its address,\n" +
				"which can take some seconds to work. The first tunnel of a sandbox downloads\n" +
				"cloudflared into it. The tunnel ends with the sandbox's stop.",
			Args: cobra.ExactArgs(2), ValidArgsFunction: a.completeSandboxIDs,
			RunE: a.runE(func(ctx context.Context, args []string) error {
				port, err := hostingPortArg(args[1])
				if err != nil {
					return err
				}
				client, err := a.apiClient(ctx)
				if err != nil {
					return err
				}
				response, err := client.OpenTunnel(ctx, args[0], port)
				if err != nil {
					return err
				}
				if a.out.JSON {
					return a.out.JSONLine(response)
				}
				return a.out.Humanf("%s", tunnelAddress(response.Tunnel))
			}),
		},
		&cobra.Command{
			Use:   "list ID",
			Short: "List a sandbox's quick tunnels",
			Args:  cobra.ExactArgs(1), ValidArgsFunction: a.completeSandboxIDs,
			RunE: a.runE(func(ctx context.Context, args []string) error {
				client, err := a.apiClient(ctx)
				if err != nil {
					return err
				}
				response, err := client.Tunnels(ctx, args[0])
				if err != nil {
					return err
				}
				if a.out.JSON {
					return a.out.JSONLine(response)
				}
				table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
				fmt.Fprintln(table, "PORT\tADDRESS")
				for _, tunnel := range response.Tunnels {
					fmt.Fprintf(table, "%d\t%s\n", tunnel.Port, tunnelAddress(tunnel))
				}
				return table.Flush()
			}),
		},
		&cobra.Command{
			Use:   "close ID PORT",
			Short: "Close a quick tunnel",
			Args:  cobra.ExactArgs(2), ValidArgsFunction: a.completeSandboxIDs,
			RunE: a.runE(func(ctx context.Context, args []string) error {
				port, err := hostingPortArg(args[1])
				if err != nil {
					return err
				}
				client, err := a.apiClient(ctx)
				if err != nil {
					return err
				}
				response, err := client.CloseTunnel(ctx, args[0], port)
				if err != nil {
					return err
				}
				if a.out.JSON {
					return a.out.JSONLine(response)
				}
				return a.out.Humanf("closed %d", response.Port)
			}),
		},
	)
	return cmd
}

// tunnelAddress is a tunnel's address, or a dash while it does not run.
func tunnelAddress(tunnel api.Tunnel) string {
	if tunnel.URL == nil {
		return "-"
	}
	return cmp.Or(*tunnel.URL, "-")
}
