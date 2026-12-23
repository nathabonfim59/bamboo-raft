package cli

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newLimitsCommand builds `bbraft limits`.
func newLimitsCommand(a *App) *cobra.Command {
	var all bool
	cmd := &cobra.Command{
		Use:   "limits",
		Short: "Show your account's sandbox and start limits",
		Long: "Show what the account may run: active sandboxes, the starts left\n" +
			"in each sliding window, allowed machine types and the TTL and saved\n" +
			"snapshot caps of its quota profile. A refused start does not count\n" +
			"against the windows; --all prints every member of the response.",
		Example: "  bbraft limits\n" +
			"  bbraft limits --all\n" +
			"  bbraft limits --json",
		Args: cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.Limits(ctx)
			if err != nil {
				return err
			}
			switch {
			case a.out.ExplicitJSON:
				return a.out.JSONLine(response)
			case all:
				return a.printLimitsAll(response)
			case a.out.JSON:
				return a.out.JSONLine(response)
			default:
				return a.printLimitsTable(response)
			}
		}),
	}
	cmd.Flags().BoolVar(&all, "all", false, "print every member of the response as key: value lines")
	return cmd
}

// printLimitsTable writes the human limits table: one row of the caps that
// matter day to day, and one note when a start is currently blocked.
func (a *App) printLimitsTable(l api.LimitsResponse) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "ACTIVE SANDBOXES\tSTARTS LEFT MINUTE\tSTARTS LEFT HOUR\tSTARTS LEFT DAY\tMACHINE TYPES\tMAX TTL\tMAX SNAPSHOTS"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
		limitsActive(l), limitsStartsLeft(l.Starts.Minute), limitsStartsLeft(l.Starts.Hour),
		limitsStartsLeft(l.Starts.Day), limitsMachineTypes(l), limitsTTL(l.MaxTTLSeconds),
		limitsCount(l.MaxSnapshots)); err != nil {
		return err
	}
	if err := table.Flush(); err != nil {
		return err
	}
	if !l.CanStart && l.StartBlockedReason != nil {
		return a.out.Humanf("starts blocked: %s", *l.StartBlockedReason)
	}
	return nil
}

// limitsActive renders used/max, or used/unlimited on an account without a cap.
func limitsActive(l api.LimitsResponse) string {
	if l.Unlimited || l.MaxActiveSandboxes == api.NoLimit {
		return fmt.Sprintf("%d/unlimited", l.ActiveSandboxes)
	}
	return fmt.Sprintf("%d/%d", l.ActiveSandboxes, l.MaxActiveSandboxes)
}

// limitsStartsLeft renders what is left of one sliding start window; a window
// that is not limited is a dash.
func limitsStartsLeft(w *api.StartWindow) string {
	if w == nil {
		return "-"
	}
	return strconv.Itoa(w.Remaining)
}

// limitsMachineTypes lists the machine types the account may start, "all" when
// unrestricted.
func limitsMachineTypes(l api.LimitsResponse) string {
	available := make([]string, 0, len(l.MachineTypes))
	for _, m := range l.MachineTypes {
		if m.Available {
			available = append(available, m.Type)
		}
	}
	if l.Unlimited || (len(available) > 0 && len(available) == len(l.MachineTypes)) {
		return "all"
	}
	if len(available) == 0 {
		return "none"
	}
	return strings.Join(available, ",")
}

// limitsTTL renders the TTL cap as a compact duration; null is a dash.
func limitsTTL(seconds *int) string {
	if seconds == nil {
		return "-"
	}
	return limitsDuration(*seconds)
}

// limitsCount renders an optional integer cap; null is a dash.
func limitsCount(cap *int) string {
	if cap == nil {
		return "-"
	}
	return strconv.Itoa(*cap)
}

// limitsDuration renders seconds compactly: whole hours and minutes stay
// round (2h, 30m) and mixed values lose the empty seconds (1h30m).
func limitsDuration(seconds int) string {
	switch {
	case seconds%3600 == 0:
		return fmt.Sprintf("%dh", seconds/3600)
	case seconds%60 == 0:
		return fmt.Sprintf("%dm", seconds/60)
	case seconds < 60:
		return fmt.Sprintf("%ds", seconds)
	default:
		return strings.TrimSuffix((time.Duration(seconds) * time.Second).String(), "0s")
	}
}

// printLimitsAll writes every member of the response as `key: value` lines for
// scripts that want the whole answer without JSON: nested members are dotted,
// array members indexed and keys sorted.
func (a *App) printLimitsAll(l api.LimitsResponse) error {
	raw, err := json.Marshal(l)
	if err != nil {
		return fmt.Errorf("limits: encode response: %w", err)
	}
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return fmt.Errorf("limits: decode response: %w", err)
	}
	var lines []string
	limitsAllWalk("", value, &lines)
	for _, line := range lines {
		if err := a.out.Humanf("%s", line); err != nil {
			return err
		}
	}
	return nil
}

// limitsAllWalk collects `path: value` lines for every leaf of a decoded JSON
// value. Objects descend with dotted keys, arrays with numbered keys.
func limitsAllWalk(path string, value any, lines *[]string) {
	child := func(key string) string {
		if path == "" {
			return key
		}
		return path + "." + key
	}
	switch v := value.(type) {
	case map[string]any:
		for _, key := range slices.Sorted(maps.Keys(v)) {
			limitsAllWalk(child(key), v[key], lines)
		}
	case []any:
		for i, item := range v {
			limitsAllWalk(child(strconv.Itoa(i)), item, lines)
		}
	case string:
		*lines = append(*lines, path+": "+v)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			raw = []byte("null")
		}
		*lines = append(*lines, path+": "+string(raw))
	}
}
