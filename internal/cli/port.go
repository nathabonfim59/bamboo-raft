package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newPortCommand builds `bbraft port open|list|close`. The group is not
// runnable on its own.
func newPortCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "port",
		Short: "Open raw TCP or UDP ports on a sandbox's machine address",
		Long: "Open raw TCP or UDP ports on a sandbox's machine address, for\n" +
			"services that cannot ride HTTPS like bbraft host URLs do. A raw port\n" +
			"is published only while the sandbox is running.",
		Example: "  bbraft port open bx_23456789 25565\n" +
			"  bbraft port list bx_23456789\n" +
			"  bbraft port close bx_23456789 25565",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("port needs a subcommand: open, list or close")}
		},
	}
	cmd.AddCommand(
		newPortOpenCommand(a),
		newPortListCommand(a),
		newPortCloseCommand(a),
	)
	return cmd
}

// newPortOpenCommand builds `bbraft port open ID PORT [--udp]`.
func newPortOpenCommand(a *App) *cobra.Command {
	var udp bool
	cmd := &cobra.Command{
		Use:   "open ID PORT",
		Short: "Open a raw TCP or UDP port to a sandbox",
		Long: "Open a raw TCP or UDP port to a sandbox and print its public\n" +
			"address. The port is published only while the sandbox is running;\n" +
			"opening it earlier keeps the mapping unpublished until the sandbox\n" +
			"resumes.",
		Example: "  bbraft port open bx_23456789 25565\n" +
			"  bbraft port open bx_23456789 53 --udp",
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
			protocol := rawPortProtocol(udp)
			response, err := client.OpenRawPort(ctx, args[0], port, protocol)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("%s", rawPortLine(response.Port))
		}),
	}
	cmd.Flags().BoolVar(&udp, "udp", false, "open a UDP port instead of TCP")
	return cmd
}

// newPortListCommand builds `bbraft port list ID`.
func newPortListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "list ID",
		Short: "List a sandbox's raw ports",
		Long: "List a sandbox's raw ports. The ADDRESS column is the public\n" +
			"host:port and shows a dash while the sandbox is not running, when\n" +
			"the mapping is kept but unpublished.",
		Example:           "  bbraft port list bx_23456789",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.ListRawPorts(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			ports := response.Ports
			slices.SortFunc(ports, func(x, y api.RawPort) int {
				return cmp.Or(cmp.Compare(x.Port, y.Port), cmp.Compare(x.Protocol, y.Protocol))
			})
			return a.printRawPortRows(ports)
		}),
	}
}

// newPortCloseCommand builds `bbraft port close ID PORT [--udp]`.
func newPortCloseCommand(a *App) *cobra.Command {
	var udp bool
	cmd := &cobra.Command{
		Use:   "close ID PORT",
		Short: "Close a raw port of a sandbox",
		Long: "Close a raw port of a sandbox. Closing is idempotent and works\n" +
			"in every sandbox state, including while the sandbox is stopped.",
		Example: "  bbraft port close bx_23456789 25565\n" +
			"  bbraft port close bx_23456789 53 --udp",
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
			protocol := rawPortProtocol(udp)
			response, err := client.CloseRawPort(ctx, args[0], protocol, port)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("closed %s %d", response.Protocol, response.Port)
		}),
	}
	cmd.Flags().BoolVar(&udp, "udp", false, "close a UDP port instead of TCP")
	return cmd
}

// rawPortProtocol maps the --udp flag to the wire protocol value.
func rawPortProtocol(udp bool) string {
	if udp {
		return "udp"
	}
	return "tcp"
}

// rawPortPublishedAddress returns the host:hostPort address of a published
// port, or false while it is not published.
func rawPortPublishedAddress(port api.RawPort) (string, bool) {
	if !port.Published || port.Host == nil || port.HostPort == nil {
		return "", false
	}
	return fmt.Sprintf("%s:%d", *port.Host, *port.HostPort), true
}

// rawPortLine renders one opened port: its public address when published, or
// a note while the sandbox is not running.
func rawPortLine(port api.RawPort) string {
	if address, ok := rawPortPublishedAddress(port); ok {
		return fmt.Sprintf("%s %d -> %s", port.Protocol, port.Port, address)
	}
	return fmt.Sprintf("%s %d (not published: sandbox not running)", port.Protocol, port.Port)
}

// rawPortAddress renders the ADDRESS column of the raw-port table.
func rawPortAddress(port api.RawPort) string {
	if address, ok := rawPortPublishedAddress(port); ok {
		return address
	}
	return "-"
}

// printRawPortRows writes the human raw-port table.
func (a *App) printRawPortRows(ports []api.RawPort) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "PROTO\tPORT\tADDRESS"); err != nil {
		return err
	}
	for _, port := range ports {
		if _, err := fmt.Fprintf(table, "%s\t%d\t%s\n",
			port.Protocol, port.Port, rawPortAddress(port)); err != nil {
			return err
		}
	}
	return table.Flush()
}
