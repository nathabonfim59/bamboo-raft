package cli

import (
	"context"
	"net/url"
	"strconv"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// completionTimeout bounds the API request a completion makes; a slow server
// must not hang the shell.
const completionTimeout = 10 * time.Second

// completionContext returns a bounded context for a completion call. The
// command context can be nil when the function is invoked outside Execute.
func completionContext(cmd *cobra.Command) (context.Context, context.CancelFunc) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, completionTimeout)
}

// completeSandboxIDs completes the first positional argument of a command that
// takes a sandbox id, offering each id with its state and name. Later
// arguments and every failure complete nothing, without file fallback.
func (a *App) completeSandboxIDs(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	ctx, cancel := completionContext(cmd)
	defer cancel()
	client, err := a.apiClient(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	response, err := client.ListSandboxes(ctx, url.Values{"limit": {strconv.Itoa(api.MaxListLimit)}})
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	out := make([]string, 0, len(response.Sandboxes))
	for _, sandbox := range response.Sandboxes {
		out = append(out, sandbox.ID+"\t"+string(sandbox.State)+" "+sandbox.Name)
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

// completeWebhookIDs completes the first positional argument of a command that
// takes a webhook id, offering each id with its URL.
func (a *App) completeWebhookIDs(cmd *cobra.Command, args []string, _ string) ([]string, cobra.ShellCompDirective) {
	if len(args) > 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	ctx, cancel := completionContext(cmd)
	defer cancel()
	client, err := a.apiClient(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	response, err := client.ListWebhooks(ctx)
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	out := make([]string, 0, len(response.Webhooks))
	for _, hook := range response.Webhooks {
		out = append(out, hook.ID+"\t"+hook.URL)
	}
	return out, cobra.ShellCompDirectiveNoFileComp
}

// completeEventTypes completes --event values with the event types a webhook
// can subscribe to.
func completeEventTypes(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
	return webhooks.EventTypes(), cobra.ShellCompDirectiveNoFileComp
}
