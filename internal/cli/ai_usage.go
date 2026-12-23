package cli

// The AI credentials proxy commands: `bbraft ai proxy`, `ai usage`, `ai block`
// and `ai unblock` (api/bbraft-v1.yaml: getAiProxy, updateAiProxy, getAiUsage,
// getSandboxAiUsage, setSandboxAiAccess). They print counts, never a key or a
// placeholder.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// aiUsageDefaultDays and aiUsageMaxDays are the window of `ai usage`: the API's
// default and its longest.
const (
	aiUsageDefaultDays = 30
	aiUsageMaxDays     = 365
)

func newAIProxyCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "proxy [on|off]",
		Short: "Show the AI credentials proxy, or turn it on or off",
		Long: "With the proxy on, sandboxes that pass agent credentials get placeholder keys\n" +
			"and the proxy's URL instead of your real keys; the proxy swaps the real key in\n" +
			"on each request, so a key never enters a sandbox. Running sandboxes switch at\n" +
			"their next start. Without on or off, show the state, the price and the URL.",
		Example: "  bbraft ai proxy\n  bbraft ai proxy on",
		Args:    cobra.MaximumNArgs(1),
		ValidArgsFunction: func(_ *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
			if len(args) > 0 {
				return nil, cobra.ShellCompDirectiveNoFileComp
			}
			return []string{"on\tturn the proxy on", "off\tturn the proxy off"}, cobra.ShellCompDirectiveNoFileComp
		},
		RunE: a.runE(func(ctx context.Context, args []string) error {
			method, body := http.MethodGet, any(nil)
			if len(args) == 1 {
				switch args[0] {
				case "on":
					body = map[string]bool{"enabled": true}
				case "off":
					body = map[string]bool{"enabled": false}
				default:
					return &UsageError{Err: fmt.Errorf("ai proxy: %q is not on or off", args[0])}
				}
				method = http.MethodPut
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var resp api.AIProxyResponse
			if err := agentCall(ctx, client, method, api.PathAIProxy, nil, body, &resp, api.TypeAIProxyInfo, api.TypeAIProxyUpdated); err != nil {
				return aiUsageFail(err)
			}
			return a.printAIProxy(resp, method == http.MethodPut)
		}),
	}
}

// printAIProxy prints the switch as lines, or the API's answer.
func (a *App) printAIProxy(resp api.AIProxyResponse, changed bool) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	state := "off"
	if resp.Enabled {
		state = "on"
		if resp.EnabledAt != nil {
			state += " since " + resp.EnabledAt.UTC().Format(time.DateTime) + " UTC"
		}
	}
	proxyURL := resp.ProxyURL
	if proxyURL == "" {
		proxyURL = "(none: the server's proxy mode is off, so sandboxes get no AI keys from it)"
	}
	if err := a.out.Humanf("AI credentials proxy: %s\nprice: $%g per day, $%g per 1,000 requests\nproxy URL: %s",
		state, resp.Pricing.DailyDollars, resp.Pricing.DollarsPer1000Requests, proxyURL); err != nil {
		return err
	}
	if changed {
		return a.out.Humanf("running sandboxes switch at their next start")
	}
	return nil
}

func newAIUsageCommand(a *App) *cobra.Command {
	var days int
	var profile string
	cmd := &cobra.Command{
		Use:   "usage [ID]",
		Short: "Show proxied AI usage: per sandbox, or per day and model for one",
		Long: "Without ID, the usage charged to your account in the last --days days (30 by\n" +
			"default, at most 365): one line per sandbox, with the sandboxes that were\n" +
			"deleted on one line. With ID, one sandbox's usage per UTC day, credential and\n" +
			"model, and whether it is blocked. --profile counts the requests made with one\n" +
			"credential profile's keys instead. Token counts are what the providers report.",
		Example: "  bbraft ai usage\n  bbraft ai usage bx_23456789 --days 7\n  bbraft ai usage --profile work",
		Args:    cobra.MaximumNArgs(1),
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if days < 1 || days > aiUsageMaxDays {
				return &UsageError{Err: fmt.Errorf("--days must be from 1 to %d", aiUsageMaxDays)}
			}
			query := url.Values{"days": {strconv.Itoa(days)}}
			if len(args) == 1 {
				if profile != "" {
					return &UsageError{Err: errors.New("--profile counts an account's usage: leave out the sandbox ID")}
				}
				if !ids.ValidSandbox(args[0]) {
					return &UsageError{Err: fmt.Errorf("ai usage: invalid sandbox id %q", args[0])}
				}
				client, err := a.apiClient(ctx)
				if err != nil {
					return err
				}
				var resp api.SandboxAIUsageResponse
				if err := agentCall(ctx, client, http.MethodGet, "/api/v1/sandboxes/"+url.PathEscape(args[0])+"/ai-usage", query, nil, &resp, api.TypeSandboxAIUsage); err != nil {
					return aiUsageFail(err)
				}
				return a.printSandboxAIUsage(resp, days)
			}
			if profile != "" {
				query.Set("profile", profile)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var resp api.AccountAIUsageResponse
			if err := agentCall(ctx, client, http.MethodGet, api.PathAIUsage, query, nil, &resp, api.TypeAIUsage); err != nil {
				return aiUsageFail(err)
			}
			return a.printAccountAIUsage(resp, days)
		}),
	}
	cmd.Flags().IntVar(&days, "days", aiUsageDefaultDays, "days of history, today included (1 to 365)")
	cmd.Flags().StringVar(&profile, "profile", "", "count the requests made with this credential profile (id or name) instead of your account's")
	_ = cmd.RegisterFlagCompletionFunc("profile", a.completeAIProfileFlag)
	return cmd
}

func newAIBlockCommand(a *App, block bool) *cobra.Command {
	name, use, short, long, done := "block", "block ID", "Refuse a sandbox's AI placeholders",
		"Block the sandbox's AI placeholders, running or stopped: the proxy answers its\n"+
			"requests with 403 within a few seconds. It has no effect on a sandbox that\n"+
			"holds real keys.", "blocked AI access of %s"
	if !block {
		name, use, short, long, done = "unblock", "unblock ID", "Accept a sandbox's AI placeholders again",
			"Let the proxy accept the sandbox's AI placeholders again.", "unblocked AI access of %s"
	}
	return &cobra.Command{
		Use:               use,
		Short:             short,
		Long:              long,
		Example:           "  bbraft ai " + name + " bx_23456789",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !ids.ValidSandbox(args[0]) {
				return &UsageError{Err: fmt.Errorf("invalid sandbox id %q", args[0])}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var resp api.SandboxAIAccessResponse
			path := "/api/v1/sandboxes/" + url.PathEscape(args[0]) + "/ai-access"
			if err := agentCall(ctx, client, http.MethodPut, path, nil, map[string]bool{"blocked": block}, &resp, api.TypeSandboxAIAccessDone); err != nil {
				return aiUsageFail(err)
			}
			if a.out.JSON {
				return a.out.JSONLine(resp)
			}
			return a.out.Humanf(done, resp.SandboxID)
		}),
	}
}

// aiUsageFail says what to do about the refusals of these routes; the status
// and code stay the API's.
func aiUsageFail(err error) error {
	apiErr, ok := errors.AsType[*APIError](err)
	if !ok {
		return err
	}
	out := *apiErr
	switch {
	case apiErr.Code == apierr.CodeCredentialProfileNotFound:
		out.Message = "no such credential profile: see bbraft ai profiles"
	case apiErr.Status == http.StatusNotFound:
		out.Message = "no such sandbox: see bbraft list"
	}
	return &out
}

// aiTotalsRow is the six counters as table cells.
func aiTotalsCells(t api.AIUsageTotals) []any {
	return []any{t.Requests, t.Errors, t.InputTokens, t.OutputTokens, t.CacheReadTokens, t.CacheWriteTokens}
}

const aiUsageCountFormat = "%d\t%d\t%d\t%d\t%d\t%d"

func (a *App) printAccountAIUsage(resp api.AccountAIUsageResponse, days int) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	if len(resp.Sandboxes) == 0 {
		return a.out.Humanf("no proxied AI usage since %s (%d days)", resp.Since, days)
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "SANDBOX\tNAME\tREQUESTS\tERRORS\tINPUT\tOUTPUT\tCACHE READ\tCACHE WRITE\tBLOCKED"); err != nil {
		return err
	}
	for _, s := range resp.Sandboxes {
		id, name := "(deleted)", ""
		if s.SandboxID != nil {
			id = *s.SandboxID
		}
		if s.Name != nil {
			name = *s.Name
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t"+aiUsageCountFormat+"\t%s\n", append([]any{id, name}, append(aiTotalsCells(s.Totals), aiYes(s.Blocked))...)...); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(table, "TOTAL\t\t"+aiUsageCountFormat+"\t\n", aiTotalsCells(resp.Totals)...); err != nil {
		return err
	}
	if err := table.Flush(); err != nil {
		return err
	}
	return a.out.Humanf("since %s (UTC)", resp.Since)
}

func aiYes(b bool) string {
	if b {
		return "yes"
	}
	return ""
}

func (a *App) printSandboxAIUsage(resp api.SandboxAIUsageResponse, days int) error {
	if a.out.JSON {
		return a.out.JSONLine(resp)
	}
	mode := "real keys"
	if resp.Proxied {
		mode = "placeholders (proxied)"
	}
	profile := "default"
	if resp.CredentialProfileID != nil {
		profile = *resp.CredentialProfileID
	}
	if err := a.out.Humanf("%s: %s, profile %s, AI access %s", resp.SandboxID, mode, profile,
		map[bool]string{true: "blocked", false: "allowed"}[resp.Blocked]); err != nil {
		return err
	}
	if len(resp.Usage) == 0 {
		return a.out.Humanf("no proxied AI usage since %s (%d days)", resp.Since, days)
	}
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "DAY\tCREDENTIAL\tMODEL\tREQUESTS\tERRORS\tINPUT\tOUTPUT\tCACHE READ\tCACHE WRITE"); err != nil {
		return err
	}
	for _, r := range resp.Usage {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t"+aiUsageCountFormat+"\n",
			append([]any{r.Day, r.Credential, aiDash(r.Model)}, aiTotalsCells(r.AIUsageTotals)...)...); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintf(table, "TOTAL\t\t\t"+aiUsageCountFormat+"\n", aiTotalsCells(resp.Totals)...); err != nil {
		return err
	}
	return table.Flush()
}

func aiDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
