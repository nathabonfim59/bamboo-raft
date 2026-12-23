package cli

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// evidenceWidth is how much of a step's evidence the table shows.
const evidenceWidth = 200

// newDeletionCommand builds `bbraft deletion status OPERATION`.
func newDeletionCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "deletion",
		Short: "Look at deletions that were accepted",
		Args:  cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: fmt.Errorf("deletion needs a subcommand: status")}
		},
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "status OPERATION",
		Short: "Show a deletion with its steps and what each proved",
		Long: "Show a deletion operation (the id `delete`, `snapshot delete` and\n" +
			"`data-retention operations` print) with each of its steps: what it covers, whether\n" +
			"it is done, why it waits when it is not, how often it was tried, and the evidence it\n" +
			"proved (counts, times and kinds, never a name or a file). The operation is completed\n" +
			"when every step is done. A step on a node that is away waits until the node returns\n" +
			"or an operator forgets it.",
		Example: "  bbraft deletion status bdop_0123456789abcdef0123456789abcdef",
		Args:    cobra.ExactArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !api.ValidDeletionOperationID(args[0]) {
				return &UsageError{Err: fmt.Errorf("%q is not a deletion operation id (bdop_ and 32 hex digits)", escapeControl(cutRunes(args[0], 80), false))}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			resp, err := client.DeletionSteps(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.printDeletionSteps(resp)
		}),
	})
	return cmd
}

// printDeletionSteps writes the operation as `key: value` lines and its steps as
// a table.
func (a *App) printDeletionSteps(r api.DeletionStepsResponse) error {
	op := r.Operation
	status := escapeControl(string(op.Status), false)
	if op.Stage != nil {
		status += " (" + escapeControl(string(*op.Stage), false) + ")"
	}
	completed := "not yet"
	if op.CompletedAt != nil {
		completed = op.CompletedAt.UTC().Format(time.RFC3339)
	}
	lines := [][2]string{
		{"operation", escapeControl(op.ID, false)},
		{"target", escapeControl(string(op.Kind), false) + " " + escapeControl(op.TargetID, false)},
		{"reason", escapeControl(string(op.Reason), false)},
		{"status", status},
		{"requested", op.RequestedAt.UTC().Format(time.RFC3339)},
		{"expected by", timeOrDash(op.ExpectedBy)},
		{"completed", completed},
		{"attempts", fmt.Sprint(op.AttemptCount)},
	}
	for _, l := range lines {
		if err := a.out.Humanf("%s: %s", l[0], l[1]); err != nil {
			return err
		}
	}
	if len(r.Steps) == 0 {
		return a.out.Humanf("steps: none recorded")
	}
	if err := a.out.Humanf("steps:"); err != nil {
		return err
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "STEP\tTARGET\tSTATUS\tWAITING\tATTEMPTS\tDONE\tEVIDENCE"); err != nil {
		return err
	}
	for _, s := range r.Steps {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%d\t%s\t%s\n",
			escapeControl(s.Step, false), dashIfEmpty(escapeControl(s.Target, false)), escapeControl(s.Status, false),
			dashIfEmpty(escapeControl(s.Wait, false)), s.Attempts, timeOrDash(s.DoneAt), evidenceText(s.Evidence)); err != nil {
			return err
		}
	}
	return table.Flush()
}

// dashIfEmpty renders an empty cell.
func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// evidenceText renders what a step proved as sorted key=value pairs: text and
// numbers as they are, anything nested as compact JSON. The evidence holds
// counts, times and kinds, but it is the server's text, so it is escaped and cut
// like every other.
func evidenceText(v jsontext.Value) string {
	if len(v) == 0 || string(v) == "null" {
		return "-"
	}
	var members map[string]jsontext.Value
	if err := json.Unmarshal(v, &members); err != nil {
		return escapeControl(cutRunes(string(v), evidenceWidth), false)
	}
	if len(members) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(members))
	for _, key := range slices.Sorted(maps.Keys(members)) {
		value := members[key]
		var text string
		if err := json.Unmarshal(value, &text); err != nil {
			compact := value.Clone()
			if err := compact.Compact(); err != nil {
				compact = value
			}
			text = string(compact)
		}
		parts = append(parts, key+"="+text)
	}
	return escapeControl(cutRunes(strings.Join(parts, " "), evidenceWidth), false)
}
