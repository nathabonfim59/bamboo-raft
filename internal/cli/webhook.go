package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// newWebhookCommand builds `bbraft webhook create|list|rotate|remove`. The
// group is not runnable on its own.
func newWebhookCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "webhook",
		Short: "Send sandbox lifecycle events to an HTTPS endpoint",
		Long: "Register HTTPS endpoints that receive sandbox lifecycle events\n" +
			"such as sandbox.ready and sandbox.error. Deliveries are signed with\n" +
			"a per-webhook secret that create and rotate print exactly once.",
		Example: "  bbraft webhook create https://example.com/hooks --event sandbox.ready\n" +
			"  bbraft webhook list",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("webhook needs a subcommand: create, list, rotate or remove")}
		},
	}
	cmd.AddCommand(
		newWebhookCreateCommand(a),
		newWebhookListCommand(a),
		newWebhookRotateCommand(a),
		newWebhookRemoveCommand(a),
	)
	return cmd
}

// newWebhookCreateCommand builds `bbraft webhook create URL --event E`.
func newWebhookCreateCommand(a *App) *cobra.Command {
	var (
		events []string
		name   string
	)
	cmd := &cobra.Command{
		Use:   "create URL --event EVENT [--event EVENT ...]",
		Short: "Register a webhook and print its signing secret",
		Long: "Register a webhook for the given event types and print its\n" +
			"signing secret. The secret is shown once and cannot be read back:\n" +
			"store it now or rotate it later. --event repeats and requires at\n" +
			"least one type.",
		Example: "  bbraft webhook create https://example.com/hooks --event sandbox.ready\n" +
			"  bbraft webhook create https://example.com/hooks --name prod --event sandbox.ready --event sandbox.error",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if len(events) == 0 {
				return &UsageError{Err: errors.New("webhook create: at least one --event is required")}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.CreateWebhook(ctx, WebhookCreateRequest{Name: name, URL: args[0], Events: events})
			if err != nil {
				return err
			}
			return a.printWebhookSecret("created", response)
		}),
	}
	cmd.Flags().StringArrayVar(&events, "event", nil, "event type to send, such as sandbox.ready (repeatable)")
	cmd.Flags().StringVar(&name, "name", "", "display name of the webhook")
	_ = cmd.RegisterFlagCompletionFunc("event", completeEventTypes)
	return cmd
}

// newWebhookListCommand builds `bbraft webhook list`.
func newWebhookListCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "list",
		Short: "List webhooks",
		Long: "List the account's webhooks with their event types and URLs.\n" +
			"The signing secret is never listed: rotate it when it was lost.",
		Example: "  bbraft webhook list",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.ListWebhooks(ctx)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.printWebhookRows(response.Webhooks)
		}),
	}
}

// newWebhookRotateCommand builds `bbraft webhook rotate ID`.
func newWebhookRotateCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "rotate ID",
		Short: "Replace a webhook's signing secret and print the new one",
		Long: "Replace a webhook's signing secret and print the new one. The old\n" +
			"secret stops verifying deliveries immediately, and the new one is\n" +
			"shown exactly once.",
		Example:           "  bbraft webhook rotate wh_0123456789abcdef01234567",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeWebhookIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.RotateWebhookSecret(ctx, args[0])
			if err != nil {
				return err
			}
			return a.printWebhookSecret("rotated", response)
		}),
	}
}

// newWebhookRemoveCommand builds `bbraft webhook remove ID`.
func newWebhookRemoveCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "remove ID",
		Short: "Delete a webhook",
		Long: "Delete a webhook; deliveries stop at once. Removing an id that\n" +
			"does not exist is a not-found error, not a success.",
		Example:           "  bbraft webhook remove wh_0123456789abcdef01234567",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeWebhookIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := client.DeleteWebhook(ctx, args[0])
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return a.out.Humanf("removed %s", response.ID)
		}),
	}
}

// printWebhookSecret writes the answer of create or rotate, the one time the
// signing secret is shown.
func (a *App) printWebhookSecret(verb string, response api.WebhookSecretResponse) error {
	if a.out.JSON {
		return a.out.JSONLine(response)
	}
	return a.out.Humanf("%s %s\nsecret: %s\nStore the secret now: it is not shown again.",
		verb, response.Webhook.ID, response.Secret)
}

// printWebhookRows writes the human webhook table.
func (a *App) printWebhookRows(hooks []api.Webhook) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "ID\tNAME\tEVENTS\tURL"); err != nil {
		return err
	}
	for _, hook := range hooks {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\n",
			hook.ID, hostedTitle(hook.Name), strings.Join(hook.Events, ","), hook.URL); err != nil {
			return err
		}
	}
	return table.Flush()
}
