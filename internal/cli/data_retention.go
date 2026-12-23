package cli

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// maxRetentionPages stops `data-retention operations --all` on a server that
// never ends its pages.
const maxRetentionPages = 1000

// newDataRetentionCommand builds `bbraft data-retention`: the account's zero
// data retention, snapshots-off and monitoring-off settings. Without a
// subcommand it shows them.
func newDataRetentionCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "data-retention",
		Short: "Show or change the account's data retention settings",
		Long: "The account's data retention settings. Without a subcommand they are shown.\n\n" +
			"  zero data retention  a sandbox that stops is deleted with everything it held,\n" +
			"                       saving snapshots is refused, and enabling it deletes every\n" +
			"                       archived sandbox and saved snapshot of the account now.\n" +
			"  snapshots off        sandboxes created from then on have snapshots off\n" +
			"  monitoring off       sandboxes created from then on have monitoring off\n\n" +
			"Deletions that were accepted cannot be cancelled, by turning a setting off or by\n" +
			"any other means. A key used from inside a sandbox cannot use these commands.",
		Example: "  bbraft data-retention\n" +
			"  bbraft data-retention enable\n" +
			"  bbraft data-retention snapshots-off on\n" +
			"  bbraft data-retention operations --all",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error { return a.showDataRetention(ctx) }),
	}
	cmd.AddCommand(
		&cobra.Command{
			Use:   "show",
			Short: "Show the settings",
			Args:  cobra.NoArgs,
			RunE:  a.runE(func(ctx context.Context, _ []string) error { return a.showDataRetention(ctx) }),
		},
		newDataRetentionEnableCommand(a),
		newDataRetentionDisableCommand(a),
		newDataRetentionSwitchCommand(a, "snapshots-off", "snapshots", "snapshots off"),
		newDataRetentionSwitchCommand(a, "monitoring-off", "monitoring", "monitoring off"),
		newDataRetentionOperationsCommand(a),
	)
	return cmd
}

// showDataRetention prints the settings.
func (a *App) showDataRetention(ctx context.Context) error {
	client, err := a.apiClient(ctx)
	if err != nil {
		return err
	}
	resp, err := client.DataRetention(ctx)
	if err != nil {
		return err
	}
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	return a.printDataRetention(resp)
}

// printDataRetention writes the three settings as `name: state` lines.
func (a *App) printDataRetention(r api.DataRetentionResponse) error {
	lines := [][2]string{
		{"zero data retention", onSince(r.Enabled, r.EnabledAt)},
		{"snapshots off", onSince(r.SnapshotsOff, r.SnapshotsOffAt)},
		{"monitoring off", onSince(r.MonitoringOff, r.MonitoringOffAt)},
	}
	for _, l := range lines {
		if err := a.out.Humanf("%s: %s", l[0], l[1]); err != nil {
			return err
		}
	}
	return nil
}

// onSince renders a setting: off, or on with the time it was turned on.
func onSince(on bool, at *time.Time) string {
	switch {
	case !on:
		return "off"
	case at == nil:
		return "on"
	default:
		return "on (since " + at.UTC().Format(time.RFC3339) + ")"
	}
}

func newDataRetentionEnableCommand(a *App) *cobra.Command {
	var confirm string
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "enable [--confirm PHRASE]",
		Short: "Turn on zero data retention (deletes data)",
		Long: "Turn on zero data retention. This deletes every archived sandbox and every saved\n" +
			"snapshot of the account now, and every sandbox from then on when it stops. It\n" +
			"cannot be undone, and the deletions it accepts stay accepted if you turn it off.\n\n" +
			"The command first prints how many archived sandboxes and saved snapshots it\n" +
			"would delete, then needs the phrase\n\n" +
			"  " + api.DataRetentionConfirmation + "\n\n" +
			"typed exactly (a terminal asks for it) or given with --confirm. Nothing is sent\n" +
			"when the phrase is not that, byte for byte: no spaces added, no change of case.",
		Example: "  bbraft data-retention enable\n" +
			"  bbraft data-retention enable --confirm \"" + api.DataRetentionConfirmation + "\"",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			given := cmd.Flags().Changed("confirm")
			if given && confirm != api.DataRetentionConfirmation {
				return &UsageError{Err: errors.New("--confirm must be exactly the confirmation phrase of `bbraft data-retention enable --help`; nothing was sent")}
			}
			if !given && (!a.out.IsTTY || a.out.ExplicitJSON) {
				return &UsageError{Err: errors.New("enabling zero data retention needs --confirm PHRASE when not attached to a terminal; nothing was sent")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			impact, err := client.DataRetentionImpact(ctx)
			if err != nil {
				return err
			}
			a.promptf("Enabling zero data retention deletes %d archived sandbox(es) and %d saved snapshot(s) of this account now,\n"+
				"and every sandbox that stops from now on. It cannot be undone, and the deletions it accepts\n"+
				"stay accepted if you turn it off again.\n", impact.ArchivedSandboxes, impact.SavedSnapshots)
			phrase := confirm
			if !given {
				typed, err := a.readPhrase(ctx)
				if err != nil {
					return err
				}
				if typed != api.DataRetentionConfirmation {
					return &CLIError{Code: "aborted", Message: "the phrase did not match; zero data retention was not enabled"}
				}
				phrase = typed
			}
			resp, err := a.updateDataRetention(ctx, client, dataRetentionRequest{Enabled: new(true), Confirmation: phrase})
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			line := "zero data retention is on (since " + sinceOrNow(resp.EnabledAt) + ")"
			if resp.QueuedSandboxes != nil {
				line += fmt.Sprintf("; %d sandbox(es) queued for deletion", *resp.QueuedSandboxes)
			}
			if err := a.out.Humanf("%s", line); err != nil {
				return err
			}
			a.promptf("the deletions accepted cannot be cancelled; follow them with: bbraft data-retention operations\n")
			return nil
		}),
	}
	cmd.Flags().StringVar(&confirm, "confirm", "", "the confirmation phrase (without it, a terminal asks you to type it)")
	return cmd
}

// sinceOrNow renders the time zero data retention was enabled.
func sinceOrNow(at *time.Time) string {
	if at == nil {
		return "now"
	}
	return at.UTC().Format(time.RFC3339)
}

// readPhrase reads one line from standard input after a prompt on standard
// error. Only the end of the line is cut: the phrase is compared as typed.
func (a *App) readPhrase(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if _, err := fmt.Fprintf(a.opts.Stderr, "Type the phrase %q to go on: ", api.DataRetentionConfirmation); err != nil {
		return "", errors.New("write prompt failed")
	}
	line := ""
	err := readWithContext(ctx, a.opts.Stdin, func(r io.Reader) error {
		var readErr error
		line, readErr = bufio.NewReader(r).ReadString('\n')
		return readErr
	})
	if err != nil && !errors.Is(err, io.EOF) {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errors.New("read the phrase failed")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if t, ok := strings.CutSuffix(line, "\n"); ok {
		line = t
		line = strings.TrimSuffix(line, "\r")
	}
	return line, nil
}

// updateDataRetention sends one PATCH, repeated only while the server is busy.
func (a *App) updateDataRetention(ctx context.Context, client APIClient, req dataRetentionRequest) (api.DataRetentionResponse, error) {
	wait, cancel := a.waitContext(ctx)
	defer cancel()
	resp, err := retryWhenBusy(wait, a.opts.BusyRetryUnit, func(c context.Context) (api.DataRetentionResponse, error) {
		return client.UpdateDataRetention(c, req)
	})
	if err != nil {
		return resp, a.waitFailure(wait, "the data retention settings", err)
	}
	return resp, nil
}

func newDataRetentionDisableCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "disable",
		Short: "Turn off zero data retention",
		Long: "Turn off zero data retention. Sandboxes that stop from now on are kept again. The\n" +
			"deletions already accepted are not cancelled, and what they deleted is gone.",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := a.updateDataRetention(ctx, client, dataRetentionRequest{Enabled: new(false)})
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("zero data retention is off; the deletions already accepted continue")
		}),
	}
}

// newDataRetentionSwitchCommand builds `snapshots-off on|off` and
// `monitoring-off on|off`. The setting is the name of the command without its
// dash; noun is what the sandboxes created from then on have off.
func newDataRetentionSwitchCommand(a *App, use, noun, label string) *cobra.Command {
	return &cobra.Command{
		Use:   use + " on|off",
		Short: "Create sandboxes with " + label + " (on) or as asked (off)",
		Long: "With on, every sandbox created or forked from now on has " + noun + " off, and a create that\n" +
			"passes " + noun + " true is refused. Sandboxes that exist keep their setting.",
		Args:      cobra.ExactArgs(1),
		ValidArgs: []string{"on", "off"},
		RunE: a.runE(func(ctx context.Context, args []string) error {
			var on bool
			switch args[0] {
			case "on":
				on = true
			case "off":
			default:
				return &UsageError{Err: fmt.Errorf("%s takes on or off, not %q", use, escapeControl(cutRunes(args[0], 40), false))}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			req := dataRetentionRequest{}
			if noun == "snapshots" {
				req.SnapshotsOff = &on
			} else {
				req.MonitoringOff = &on
			}
			resp, err := a.updateDataRetention(ctx, client, req)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			if on {
				return a.out.Humanf("new sandboxes are created with %s", label)
			}
			return a.out.Humanf("new sandboxes are created as asked: %s is off", label)
		}),
	}
}

func newDataRetentionOperationsCommand(a *App) *cobra.Command {
	var (
		limit  int
		cursor string
		all    bool
	)
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "operations [--limit N] [--cursor C] [--all]",
		Short: "List the deletions zero data retention accepted",
		Long: "List the account's deletions with reason zdr, newest first: the archived\n" +
			"sandboxes that enabling deleted, and each sandbox deleted when it stopped. A page\n" +
			fmt.Sprintf("is --limit operations (1 to %d, default %d); a line on standard error gives the\n", api.DataRetentionOperationsMaxLimit, api.DataRetentionOperationsDefaultLimit) +
			"--cursor of the next page, and --all follows the pages to the last. Show one with\n" +
			"`bbraft deletion status OPERATION`.",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			query := url.Values{}
			if cmd.Flags().Changed("limit") {
				if limit < 1 || limit > api.DataRetentionOperationsMaxLimit {
					return &UsageError{Err: fmt.Errorf("--limit must be between 1 and %d", api.DataRetentionOperationsMaxLimit)}
				}
				query.Set("limit", strconv.Itoa(limit))
			}
			if cursor != "" {
				query.Set("cursor", cursor)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.DataRetentionOperations(ctx, query)
			if err != nil {
				return err
			}
			if all {
				resp, err = followRetentionPages(ctx, client, query, resp)
				if err != nil {
					return err
				}
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			if err := a.printRetentionOperations(resp.Operations); err != nil {
				return err
			}
			if resp.NextCursor != nil {
				a.promptf("more: --cursor %s\n", escapeControl(*resp.NextCursor, false))
			}
			return nil
		}),
	}
	cmd.Flags().IntVar(&limit, "limit", 0, fmt.Sprintf("operations per page, 1 to %d (default %d)", api.DataRetentionOperationsMaxLimit, api.DataRetentionOperationsDefaultLimit))
	cmd.Flags().StringVar(&cursor, "cursor", "", "the cursor of the next page, as the previous page gave it")
	cmd.Flags().BoolVar(&all, "all", false, "follow the pages to the last")
	return cmd
}

// followRetentionPages reads the pages after first and returns one answer
// holding every operation and no next cursor.
func followRetentionPages(ctx context.Context, client APIClient, query url.Values, first api.DataRetentionOperationsResponse) (api.DataRetentionOperationsResponse, error) {
	resp := first
	seen := map[string]bool{}
	for page := 1; resp.NextCursor != nil; page++ {
		cursor := *resp.NextCursor
		if page >= maxRetentionPages || cursor == "" || seen[cursor] {
			return resp, &CLIError{Code: "invalid_response", Message: "the list of deletions does not end"}
		}
		seen[cursor] = true
		next := maps.Clone(query)
		next.Set("cursor", cursor)
		got, err := client.DataRetentionOperations(ctx, next)
		if err != nil {
			return resp, err
		}
		got.Operations = append(resp.Operations, got.Operations...)
		resp = got
	}
	return resp, nil
}

// printRetentionOperations writes the operations as a table.
func (a *App) printRetentionOperations(ops []api.DataRetentionOperation) error {
	if len(ops) == 0 {
		return a.out.Humanf("no deletions")
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "OPERATION\tTARGET\tKIND\tSTATUS\tSTAGE\tREQUESTED\tCOMPLETED"); err != nil {
		return err
	}
	for _, op := range ops {
		stage := "-"
		if op.Stage != nil {
			stage = escapeControl(string(*op.Stage), false)
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			escapeControl(op.ID, false), escapeControl(op.TargetID, false), escapeControl(string(op.Kind), false),
			escapeControl(string(op.Status), false), stage, op.RequestedAt.UTC().Format(time.RFC3339), timeOrDash(op.CompletedAt)); err != nil {
			return err
		}
	}
	return table.Flush()
}

// timeOrDash renders an optional time.
func timeOrDash(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}
