package cli

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
)

// newTelemetryCommand builds `bbraft telemetry show|set|delete`.
func newTelemetryCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "telemetry",
		Short: "Send sandbox metrics and events to your OpenTelemetry receiver",
		Long: "The account's OpenTelemetry destination: an OTLP/HTTP receiver of yours that\n" +
			"gets the sandboxes' resource gauges every minute and their lifecycle events.\n" +
			"There is one destination per account. Command output is never sent.\n\n" +
			"The headers of the destination (a vendor API key, for instance) are secret.\n" +
			"They are read from a file or a prompt, never from an argument or a flag, and\n" +
			"the server never returns them: `show` lists their names only.",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("telemetry needs a subcommand: show, set or delete")}
		},
	}
	cmd.AddCommand(newTelemetryShowCommand(a), newTelemetrySetCommand(a), newTelemetryDeleteCommand(a))
	return cmd
}

func newTelemetryShowCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "show",
		Short: "Show the telemetry destination",
		Long: "Show the destination, the names of its headers (never their values), the time\n" +
			"of the last export the receiver accepted and the last failure.",
		Example: "  bbraft telemetry show",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.Telemetry(ctx)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.printTelemetry(resp.Telemetry)
		}),
	}
}

// printTelemetry writes a destination as `key: value` lines.
func (a *App) printTelemetry(t *api.TelemetryConfig) error {
	if t == nil {
		return a.out.Humanf("no telemetry destination is set")
	}
	lines := [][2]string{
		{"endpoint", escapeControl(t.Endpoint, false)},
		{"headers", telemetryHeaderNames(t.Headers)},
	}
	if t.LastExportAt != nil {
		lines = append(lines, [2]string{"last export", t.LastExportAt.UTC().Format(time.RFC3339)})
	} else {
		lines = append(lines, [2]string{"last export", "never"})
	}
	if e := t.LastError; e != nil {
		text := escapeControl(cutRunes(e.Message, 200), false)
		if e.Status != nil {
			text += " (HTTP " + strconv.Itoa(*e.Status) + ")"
		}
		lines = append(lines, [2]string{"last error", text + " at " + e.At.UTC().Format(time.RFC3339)})
	}
	lines = append(lines, [2]string{"created", t.CreatedAt.UTC().Format(time.RFC3339)})
	for _, l := range lines {
		if err := a.out.Humanf("%s: %s", l[0], l[1]); err != nil {
			return err
		}
	}
	return nil
}

// telemetryHeaderNames lists header names for a person, "none" when there are none.
func telemetryHeaderNames(names []string) string {
	if len(names) == 0 {
		return "none"
	}
	escaped := make([]string, len(names))
	for i, n := range names {
		escaped[i] = escapeControl(cutRunes(n, telemetry.MaxHeaderName), false)
	}
	return strings.Join(escaped, ", ")
}

func newTelemetrySetCommand(a *App) *cobra.Command {
	var (
		files     []string
		prompts   []string
		noHeaders bool
	)
	cmd := &cobra.Command{
		Use:   "set ENDPOINT [--header-file PATH]... [--header NAME]... [--no-headers]",
		Short: "Set the telemetry destination and test it",
		Long: "Set the account's destination, replacing the one it has, and test it: the server\n" +
			"saves the destination, makes one real metrics export with the headers it just\n" +
			"received, and the result is printed. ENDPOINT is the receiver's base URL (https,\n" +
			"port 443 or 4318); /v1/metrics and /v1/logs are added.\n\n" +
			"A failed test does not undo the save: the destination is saved, the command\n" +
			"prints the failure and exits 1 with the code test_failed. Fix the receiver and\n" +
			"run the same command again.\n\n" +
			"The headers are replaced as a whole, and the server never gives their values\n" +
			"back, so every header the destination should have is given each time:\n" +
			"  --header-file PATH  a file of `Name: value` lines (- is standard input); blank\n" +
			"                      lines and lines that start with # are ignored; can be repeated\n" +
			"  --header NAME       asks for the value on the terminal, without echo\n" +
			"  --no-headers        send none\n" +
			"There is no flag that takes a value. When none of the three is given and the\n" +
			"destination has headers, the command refuses instead of dropping them; it finds\n" +
			"that out with one read first, so a change made by someone else in between is not seen.",
		Example: "  printf 'x-api-key: %s\\n' \"$KEY\" | bbraft telemetry set https://otlp.example.com --header-file -\n" +
			"  bbraft telemetry set https://otlp.example.com --header x-api-key\n" +
			"  bbraft telemetry set https://otlp.example.com --no-headers",
		Args: cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if err := checkTelemetryEndpoint(args[0]); err != nil {
				return err
			}
			given := len(files) + len(prompts)
			if noHeaders && given > 0 {
				return &UsageError{Err: errors.New("--no-headers cannot be used with --header-file or --header")}
			}
			headers, err := a.newSecretReader().telemetryHeaders(ctx, files, prompts)
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			if given == 0 && !noHeaders {
				if err := refuseToDropHeaders(ctx, client); err != nil {
					return err
				}
			}
			wait, cancel := a.waitContext(ctx)
			defer cancel()
			resp, err := retryWhenBusy(wait, a.opts.BusyRetryUnit, func(c context.Context) (api.TelemetrySetResponse, error) {
				return client.SetTelemetry(c, telemetryRequest{Endpoint: args[0], Headers: headers})
			})
			if err != nil {
				return a.waitFailure(wait, "the telemetry destination", err)
			}
			return a.printTelemetrySet(resp)
		}),
	}
	cmd.Flags().StringArrayVar(&files, "header-file", nil, "file of `Name: value` header lines (- for standard input); can be repeated")
	cmd.Flags().StringArrayVar(&prompts, "header", nil, "name of a header whose value is asked for on the terminal, without echo; can be repeated")
	cmd.Flags().BoolVar(&noHeaders, "no-headers", false, "set the destination without headers")
	return cmd
}

// checkTelemetryEndpoint refuses, before anything is sent, what every server
// refuses: the server's own rules for an endpoint with private targets allowed,
// because the CLI cannot know whether this server allows them. The server applies
// the rest. The error never repeats the URL, which may hold a key in its path.
func checkTelemetryEndpoint(raw string) error {
	if _, err := telemetry.NormalizeEndpoint(raw, true); err != nil {
		return &UsageError{Err: fmt.Errorf("ENDPOINT is not acceptable: %w", err)}
	}
	return nil
}

// refuseToDropHeaders reads the destination and refuses when it has headers: a
// set without header options would drop them, and their values cannot be read
// back to send again.
func refuseToDropHeaders(ctx context.Context, client APIClient) error {
	current, err := client.Telemetry(ctx)
	if err != nil {
		return err
	}
	if current.Telemetry == nil || len(current.Telemetry.Headers) == 0 {
		return nil
	}
	return &UsageError{Err: fmt.Errorf("the destination has headers (%s) and setting it replaces them: give them again with --header-file or --header, or pass --no-headers to drop them",
		telemetryHeaderNames(current.Telemetry.Headers))}
}

// printTelemetrySet prints the saved destination and the result of its test,
// and fails with test_failed when the test did not pass.
func (a *App) printTelemetrySet(resp api.TelemetrySetResponse) error {
	if resp.Telemetry == nil {
		return &CLIError{Code: "invalid_response", Message: "the answer has no destination"}
	}
	if a.out.JSON {
		if err := a.out.JSONLine(resp); err != nil {
			return err
		}
	} else {
		if err := a.out.Humanf("saved %s", escapeControl(resp.Telemetry.Endpoint, false)); err != nil {
			return err
		}
		if err := a.out.Humanf("headers: %s", telemetryHeaderNames(resp.Telemetry.Headers)); err != nil {
			return err
		}
		if err := a.out.Humanf("test: %s", telemetryTestText(resp.Test)); err != nil {
			return err
		}
	}
	if resp.Test.OK {
		return nil
	}
	return &CLIError{Code: "test_failed", Message: "the destination is saved, but the test export failed (" + telemetryTestReason(resp.Test) + "); fix the receiver and set it again"}
}

// telemetryTestText renders the test result.
func telemetryTestText(t api.TelemetryTestResult) string {
	status := ""
	if t.Status != nil {
		status = " (HTTP " + strconv.Itoa(*t.Status) + ")"
	}
	if t.OK {
		if t.Message != nil && *t.Message != "" {
			return "ok" + status + ": " + escapeControl(cutRunes(*t.Message, 200), false)
		}
		return "ok" + status
	}
	return "FAILED" + status + ": " + telemetryTestMessage(t)
}

// telemetryTestReason is the failure for the error message.
func telemetryTestReason(t api.TelemetryTestResult) string {
	reason := telemetryTestMessage(t)
	if t.Status != nil {
		reason += ", HTTP " + strconv.Itoa(*t.Status)
	}
	return reason
}

// telemetryTestMessage is the server's fixed text of a failed test.
func telemetryTestMessage(t api.TelemetryTestResult) string {
	if t.Message == nil || *t.Message == "" {
		return "the receiver did not accept the export"
	}
	return escapeControl(cutRunes(*t.Message, 200), false)
}

func newTelemetryDeleteCommand(a *App) *cobra.Command {
	var yes bool
	cmd := &cobra.Command{
		Use:   "delete [--yes]",
		Short: "Remove the telemetry destination",
		Long: "Remove the destination and its queued events. A request that is already on its\n" +
			"way is still delivered. It fails with not_found when none is set. A terminal is\n" +
			"asked to confirm; without one, --yes is needed.",
		Example: "  bbraft telemetry delete --yes",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			if !yes {
				if !a.out.IsTTY || a.out.ExplicitJSON {
					return &UsageError{Err: errors.New("refusing to remove the telemetry destination without --yes when not attached to a terminal")}
				}
				confirmed, err := a.confirmYes(ctx, "Remove the telemetry destination?")
				if err != nil {
					return err
				}
				if !confirmed {
					return &CLIError{Code: "aborted", Message: "delete cancelled"}
				}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			wait, cancel := a.waitContext(ctx)
			defer cancel()
			resp, err := retryWhenBusy(wait, a.opts.BusyRetryUnit, func(c context.Context) (api.TelemetryResponse, error) {
				return client.DeleteTelemetry(c)
			})
			if err != nil {
				return a.waitFailure(wait, "the telemetry destination", err)
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf("removed the telemetry destination")
		}),
	}
	cmd.Flags().BoolVarP(&yes, "yes", "y", false, "do not ask for confirmation")
	return cmd
}
