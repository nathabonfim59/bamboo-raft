package cli

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// Limits of the CLI itself; the list's own limits are the server's (api.HistoryMaxLimit and the rest).
const (
	// maxHistoryPages stops --all on a server that never ends its pages.
	maxHistoryPages = 1000
	// historyCommandWidth is how much of a command line the table shows.
	historyCommandWidth = 80
)

// historyModes are the values the server's mode filter takes.
var historyModes = []string{"sync", "stream", "detached", "process", "commands"}

// newHistoryCommand builds `bbraft history`. The group holds list, show and
// output.
func newHistoryCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "history",
		Short: "Read the commands a sandbox ran and what they printed",
		Long: "The command history of a sandbox: every command and process it ran, newest\n" +
			"first, with its status and the output it printed. It is readable while the\n" +
			"sandbox is stopped, and not at all when the sandbox was made with monitoring off.",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("history needs a subcommand: list, show or output")}
		},
	}
	cmd.AddCommand(newHistoryListCommand(a), newHistoryShowCommand(a), newHistoryOutputCommand(a))
	return cmd
}

func newHistoryListCommand(a *App) *cobra.Command {
	var (
		modes  []string
		query  string
		limit  int
		cursor string
		all    bool
	)
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "list SANDBOX [--mode MODE] [-q TEXT] [--limit N] [--cursor C] [--all]",
		Short: "List the commands of a sandbox, newest first",
		Long: "List the commands and processes of a sandbox, newest first, one page at a time\n" +
			fmt.Sprintf("(--limit, default %d, at most %d; a line on standard error gives the --cursor\n", api.HistoryDefaultLimit, api.HistoryMaxLimit) +
			"of the next page; --all follows the pages to the last).\n\n" +
			"--mode keeps the given modes: sync, stream, detached, process, or commands for\n" +
			"the first three. -q keeps the commands whose command line contains the text, in\n" +
			"any case (at most " + strconv.Itoa(api.HistoryMaxQuery) + " characters). The table shows the first line of each command; `history show` has\n" +
			"the whole command and `history output` what it printed.",
		Example: "  bbraft history list bx_abc123\n" +
			"  bbraft history list bx_abc123 --mode commands -q make --limit 50\n" +
			"  bbraft history list bx_abc123 --all --json",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			values, err := historyListQuery(historyListArgs{modes: modes, query: query, limit: limit, limitSet: cmd.Flags().Changed("limit"), cursor: cursor})
			if err != nil {
				return err
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.CommandHistory(ctx, args[0], values)
			if err != nil {
				return err
			}
			if all {
				resp, err = followHistoryPages(ctx, client, args[0], values, resp)
				if err != nil {
					return err
				}
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			if err := a.printHistoryTable(resp.Commands); err != nil {
				return err
			}
			if resp.NextCursor != nil {
				a.promptf("more: --cursor %s\n", *resp.NextCursor)
			}
			return nil
		}),
	}
	cmd.Flags().StringSliceVar(&modes, "mode", nil, "only these modes: sync, stream, detached, process or commands (comma-separated or repeated)")
	cmd.Flags().StringVarP(&query, "query", "q", "", fmt.Sprintf("only commands whose command line contains this text (any case, at most %d characters)", api.HistoryMaxQuery))
	cmd.Flags().IntVar(&limit, "limit", 0, fmt.Sprintf("commands per page, 1 to %d (default %d)", api.HistoryMaxLimit, api.HistoryDefaultLimit))
	cmd.Flags().StringVar(&cursor, "cursor", "", "the cursor of the next page, as the previous page gave it")
	cmd.Flags().BoolVar(&all, "all", false, "follow the pages to the last")
	return cmd
}

// historyListArgs are the options of a list, as the command line gave them.
type historyListArgs struct {
	modes []string
	query string
	limit int
	// limitSet is whether --limit was given: 0 is then an error, not "default".
	limitSet bool
	cursor   string
}

// historyListQuery checks the options of a list as the server would and returns
// the query string. Nothing is sent when one is refused.
func historyListQuery(in historyListArgs) (url.Values, error) {
	values := url.Values{}
	if len(in.modes) > 0 {
		for _, mode := range in.modes {
			if !slices.Contains(historyModes, mode) {
				return nil, &UsageError{Err: fmt.Errorf("--mode: %q is not one of %s", escapeControl(cutRunes(mode, 40), false), strings.Join(historyModes, ", "))}
			}
		}
		values.Set("mode", strings.Join(in.modes, ","))
	}
	if in.query != "" {
		if utf8.RuneCountInString(in.query) > api.HistoryMaxQuery || !utf8.ValidString(in.query) || strings.ContainsRune(in.query, 0) {
			return nil, &UsageError{Err: fmt.Errorf("-q must be valid text of at most %d characters", api.HistoryMaxQuery)}
		}
		values.Set("q", in.query)
	}
	if in.limitSet {
		if in.limit < 1 || in.limit > api.HistoryMaxLimit {
			return nil, &UsageError{Err: fmt.Errorf("--limit must be between 1 and %d", api.HistoryMaxLimit)}
		}
		values.Set("limit", strconv.Itoa(in.limit))
	}
	if in.cursor != "" {
		values.Set("cursor", in.cursor)
	}
	return values, nil
}

// followHistoryPages reads the pages after first and returns one answer holding
// every command and no next cursor.
func followHistoryPages(ctx context.Context, client APIClient, sandboxID string, values url.Values, first api.CommandListResponse) (api.CommandListResponse, error) {
	resp := first
	seen := map[string]bool{}
	for page := 1; resp.NextCursor != nil; page++ {
		cursor := *resp.NextCursor
		if page >= maxHistoryPages || cursor == "" || seen[cursor] {
			return resp, &CLIError{Code: "invalid_response", Message: "the command history does not end"}
		}
		seen[cursor] = true
		next := maps.Clone(values)
		next.Set("cursor", cursor)
		got, err := client.CommandHistory(ctx, sandboxID, next)
		if err != nil {
			return resp, err
		}
		got.Commands = append(resp.Commands, got.Commands...)
		resp = got
	}
	return resp, nil
}

// printHistoryTable writes the commands as a table.
func (a *App) printHistoryTable(commands []api.CommandRecord) error {
	if len(commands) == 0 {
		return a.out.Humanf("no commands")
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "ID\tMODE\tSTATUS\tEXIT\tSTARTED\tDURATION\tOUT\tCOMMAND"); err != nil {
		return err
	}
	for _, c := range commands {
		line, more := firstLine(c.Command)
		text := escapeControl(cutRunes(line, historyCommandWidth), false)
		if more && !strings.HasSuffix(text, "…") {
			text += "…"
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			escapeControl(c.CommandID, false), escapeControl(c.Mode, false), escapeControl(c.Status, false),
			historyExit(c), c.StartedAt.UTC().Format(time.RFC3339), historyDuration(c), historyOut(c), text); err != nil {
			return err
		}
	}
	return table.Flush()
}

// historyExit is the exit code of a record, or its signal, or a dash.
func historyExit(c api.CommandRecord) string {
	switch {
	case c.ExitCode != nil:
		return strconv.Itoa(*c.ExitCode)
	case c.Signal != nil:
		return escapeControl(cutRunes(*c.Signal, 20), false)
	default:
		return "-"
	}
}

// historyDuration is how long a finished record ran.
func historyDuration(c api.CommandRecord) string {
	if c.FinishedAt == nil {
		return "-"
	}
	d := c.FinishedAt.Sub(c.StartedAt)
	if d < 0 {
		return "-"
	}
	if d < 10*time.Second {
		return d.Round(time.Millisecond).String()
	}
	return d.Round(time.Second).String()
}

// historyOut is the size of the two streams, with a plus when output was lost.
func historyOut(c api.CommandRecord) string {
	s := fmt.Sprintf("%d/%d", c.StdoutBytes, c.StderrBytes)
	if c.OutputTruncated {
		s += "+"
	}
	return s
}

func newHistoryShowCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "show SANDBOX COMMAND",
		Short: "Show one command of the history",
		Long: "Show one record of the history: its whole command line, status, exit code or\n" +
			"signal, times and the size of its output. A `+` after the output sizes in\n" +
			"`history list`, and `output truncated: yes` here, mean that part of the output\n" +
			"was not kept.",
		Example:           "  bbraft history show bx_abc123 cmd_abcdefghjkmn",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.CommandHistoryItem(ctx, args[0], args[1])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.printHistoryRecord(resp.Command)
		}),
	}
}

// printHistoryRecord writes one record as `key: value` lines.
func (a *App) printHistoryRecord(c api.CommandRecord) error {
	lines := [][2]string{
		{"id", escapeControl(c.CommandID, false)},
		{"sandbox", escapeControl(c.SandboxID, false)},
		{"mode", escapeControl(c.Mode, false)},
		{"status", escapeControl(c.Status, false)},
	}
	if c.ExitCode != nil {
		lines = append(lines, [2]string{"exit code", strconv.Itoa(*c.ExitCode)})
	}
	if c.Signal != nil {
		lines = append(lines, [2]string{"signal", escapeControl(cutRunes(*c.Signal, 40), false)})
	}
	if c.ProcessID != nil {
		lines = append(lines, [2]string{"process id", strconv.FormatUint(uint64(*c.ProcessID), 10)})
	}
	if c.Cwd != nil {
		lines = append(lines, [2]string{"cwd", escapeControl(*c.Cwd, false)})
	}
	lines = append(lines, [2]string{"started", c.StartedAt.UTC().Format(time.RFC3339)})
	if c.FinishedAt != nil {
		lines = append(lines, [2]string{"finished", c.FinishedAt.UTC().Format(time.RFC3339)})
	}
	lines = append(lines,
		[2]string{"stdout bytes", strconv.FormatInt(c.StdoutBytes, 10)},
		[2]string{"stderr bytes", strconv.FormatInt(c.StderrBytes, 10)})
	if c.OutputTruncated {
		lines = append(lines, [2]string{"output truncated", "yes"})
	}
	for _, l := range lines {
		if err := a.out.Humanf("%s: %s", l[0], l[1]); err != nil {
			return err
		}
	}
	command := escapeControl(c.Command, true)
	if strings.Contains(command, "\n") {
		return a.out.Humanf("command:\n%s", command)
	}
	return a.out.Humanf("command: %s", command)
}
