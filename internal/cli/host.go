package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newHostCommand builds `bbraft host ID PORT` plus its `list` and `hide`
// subcommands. The bare form is the default action; the subcommands cannot
// collide with it because the first argument of the bare form is always a
// sandbox id (`bx_...`).
func newHostCommand(a *App) *cobra.Command {
	var (
		title     string
		private   bool
		public    bool
		localhost bool
	)
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "host ID PORT",
		Short: "Expose a sandbox port on a public HTTPS URL",
		Long: "Open a sandbox port on a public HTTPS URL and print it. The URL\n" +
			"carries an access token unless --public is passed, so share it like\n" +
			"a password. --localhost relays to a service that listens on the\n" +
			"sandbox's loopback only.",
		Example: "  bbraft host bx_23456789 3000\n" +
			"  bbraft host bx_23456789 5173 --localhost --title vite\n" +
			"  bbraft host bx_23456789 8080 --public",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if cmd.Flags().Changed("private") && cmd.Flags().Changed("public") {
				return &UsageError{Err: errors.New("host: --private and --public are mutually exclusive")}
			}
			port, err := hostingPortArg(args[1])
			if err != nil {
				return err
			}
			request := api.HostedPortRequest{
				Port:      port,
				Public:    new(public),
				Localhost: new(localhost),
			}
			if title != "" {
				request.Title = new(title)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.HostPort(ctx, args[0], request)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("%s", response.URL)
		}),
	}
	cmd.Flags().StringVar(&title, "title", "", "display title of the hosted port")
	cmd.Flags().BoolVar(&private, "private", false, "gate the URL with an access token (default)")
	cmd.Flags().BoolVar(&public, "public", false, "serve the URL without an access token")
	cmd.Flags().BoolVar(&localhost, "localhost", false, "relay to a service that listens on localhost only")
	cmd.AddCommand(
		newHostListCommand(a),
		newHostHideCommand(a),
	)
	return cmd
}

// newHostListCommand builds `bbraft host list ID`.
func newHostListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "list ID",
		Short: "List a sandbox's hosted ports",
		Long: "List the ports a sandbox hosts. The listed URLs never carry the\n" +
			"access token: a private port still needs its token in the query,\n" +
			"which bbraft host printed when the port was opened.",
		Example:           "  bbraft host list bx_23456789",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.ListHostedPorts(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			hosts := response.Hosts
			slices.SortFunc(hosts, func(x, y api.HostedPortEntry) int {
				return cmp.Compare(x.Port, y.Port)
			})
			return a.printHostedPortRows(hosts)
		}),
	}
}

// newHostHideCommand builds `bbraft host hide ID PORT`.
func newHostHideCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "hide ID PORT",
		Short: "Stop routing a hosted port",
		Long: "Stop routing a hosted port; its URL stops answering. Hiding is\n" +
			"idempotent, but a port that was never hosted is a\n" +
			"hosted_port_not_found error.",
		Example:           "  bbraft host hide bx_23456789 3000",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			port, err := hostingPortArg(args[1])
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.HideHostedPort(ctx, args[0], port)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("hidden %d", response.Port)
		}),
	}
}

// hostingPortArg parses one positional PORT argument (1 to 65535).
func hostingPortArg(raw string) (int, error) {
	port, err := strconv.Atoi(raw)
	if err != nil || port < 1 || port > 65535 {
		return 0, &UsageError{Err: fmt.Errorf("port must be an integer from 1 to 65535, got %q", raw)}
	}
	return port, nil
}

// printHostedPortRows writes the human hosted-port table. The listing never
// carries a token, so the printed URL is the bare address.
func (a *App) printHostedPortRows(hosts []api.HostedPortEntry) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "PORT\tACCESS\tLOCALHOST\tTITLE\tURL"); err != nil {
		return err
	}
	for _, host := range hosts {
		if _, err := fmt.Fprintf(table, "%d\t%s\t%s\t%s\t%s\n",
			host.Port, hostedAccess(host.Access), hostedYesNo(host.Localhost),
			hostedTitle(host.Title), host.URL); err != nil {
			return err
		}
	}
	return table.Flush()
}

// hostedAccess renders the access column: a private port is gated by its URL
// token.
func hostedAccess(access string) string {
	if access == "private" {
		return "private (gated)"
	}
	return access
}

// hostedYesNo renders a boolean column as yes or a dash.
func hostedYesNo(value bool) string {
	if value {
		return "yes"
	}
	return "-"
}

// hostedTitle renders the nullable title column.
func hostedTitle(title *string) string {
	if title == nil {
		return "-"
	}
	return *title
}
