package cli

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

// addConvoFlag adds --convo (and its hidden alias --conversation) to cmd.
func addConvoFlag(cmd *cobra.Command, target *string, usage string) {
	cmd.Flags().StringVar(target, "convo", "", usage)
	cmd.Flags().StringVar(target, "conversation", "", usage)
	_ = cmd.Flags().MarkHidden("conversation")
}

// newConversationsCommand builds `bbraft conversations SANDBOX`.
func newConversationsCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:     "conversations SANDBOX",
		Aliases: []string{"convos"},
		Short:   "List the agent conversations of a sandbox",
		Long: "List the conversations of a sandbox, the most recently prompted first, with\n" +
			"their id, last prompt time, number of prompts, whether a turn runs, the\n" +
			"last harness and model, and a preview of the last prompt. Markers after the\n" +
			"preview: sandbox current (the server's choice for a prompt without flags)\n" +
			"and remembered (the one this user's bbraft prompt continues).\n\n" +
			"Use an id with bbraft prompt --resume, steer --convo, interrupt --convo\n" +
			"or events --convo.",
		Example:           "  bbraft conversations bx_23456789\n  bbraft convos bx_23456789 --json",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var list agentConversationsResponse
			path := hostingSandboxPath(args[0]) + "/conversations"
			if err := agentCall(ctx, client, http.MethodGet, path, nil, nil, &list, agentTypeConversations); err != nil {
				return err
			}
			if a.out.JSON {
				for _, c := range list.Conversations {
					if err := a.out.JSONLine(c); err != nil {
						return err
					}
				}
				return nil
			}
			return a.printConversations(ctx, args[0], list.Conversations)
		}),
	}
}

// printConversations prints the table of conversations.
func (a *App) printConversations(ctx context.Context, sandbox string, conversations []agentConversation) error {
	if len(conversations) == 0 {
		return a.out.Humanf("no conversations")
	}
	remembered := a.rememberedConversation(ctx, sandbox)
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := table.Write([]byte("ID\tWHEN\tPROMPTS\tRUNNING\tHARNESS/MODEL\tLAST PROMPT\n")); err != nil {
		return err
	}
	for _, c := range conversations {
		var markers []string
		if c.Current {
			markers = append(markers, "sandbox current")
		}
		if remembered != "" && c.ID == remembered {
			markers = append(markers, "remembered")
		}
		preview := eventText(derefString(c.LastPromptPreview))
		if len(markers) > 0 {
			preview += "  [" + strings.Join(markers, ", ") + "]"
		}
		running := "no"
		if c.Running {
			running = "yes"
		}
		row := []string{eventText(c.ID), agentWhen(c.LastPromptAt), strconv.Itoa(c.Prompts), running, agentHarness(c), preview}
		if _, err := table.Write([]byte(strings.Join(row, "\t") + "\n")); err != nil {
			return err
		}
	}
	return table.Flush()
}

// derefString returns *s, or "" for nil.
func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// agentWhen formats a timestamp the API sent as RFC 3339, "-" when absent.
func agentWhen(s *string) string {
	if s == nil || *s == "" {
		return "-"
	}
	t, err := time.Parse(time.RFC3339, *s)
	if err != nil {
		return eventText(*s)
	}
	return t.UTC().Format("2006-01-02 15:04")
}

// agentHarness is "harness/model" with what is known.
func agentHarness(c agentConversation) string {
	harness, model := eventText(derefString(c.LastHarness)), eventText(derefString(c.LastModel))
	switch {
	case harness != "" && model != "":
		return harness + "/" + model
	case harness != "":
		return harness
	case model != "":
		return model
	}
	return "-"
}

// newSteerCommand builds `bbraft steer SANDBOX TEXT|-`.
func newSteerCommand(a *App) *cobra.Command {
	var convo string
	cmd := &cobra.Command{
		Use:   "steer SANDBOX TEXT|-",
		Short: "Add a message to the turn an agent is running",
		Long: "Send a message into a turn that is already running, without stopping it.\n" +
			"Without --convo the conversation this shell prompted last on the sandbox is\n" +
			"steered (without the shell setup of bbraft shell-init, the one this user\n" +
			"prompted last; the server's most recent one when none is remembered); --convo\n" +
			"current is the remembered one. A sandbox with no running turn refuses the\n" +
			"steer: use bbraft prompt then. TEXT - reads the message from standard input.",
		Example:           "  bbraft steer bx_23456789 \"Skip the integration tests\"\n  bbraft steer bx_23456789 --convo current \"Stop after the first failure\"",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			sandbox := args[0]
			text, err := a.readAgentText(ctx, args[1], "message")
			if err != nil {
				return err
			}
			conversation := a.rememberedConversation(ctx, sandbox)
			if convo != "" {
				if conversation, err = a.resolveConversation(ctx, sandbox, convo); err != nil {
					return err
				}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var steered agentSteerResponse
			path := hostingSandboxPath(sandbox) + "/steer"
			body := agentSteerRequest{Message: text, Conversation: conversation}
			if err := agentCall(ctx, client, http.MethodPost, path, nil, body, &steered, agentTypePromptSteered); err != nil {
				return steerRefusal(err)
			}
			if a.out.JSON {
				return a.out.JSONLine(map[string]any{
					"event": "steered", "conversationId": steered.ConversationID, "promptId": steered.PromptID,
					"native": steered.Native, "mode": steered.Mode,
				})
			}
			mode := steered.Mode
			if mode == "" {
				mode = "native"
				if !steered.Native {
					mode = "fallback"
				}
			}
			return a.out.Humanf("steered conversation %s: %s (native: %t)", steered.ConversationID, eventText(mode), steered.Native)
		}),
	}
	addConvoFlag(cmd, &convo, "conversation to steer (an id, or current for the remembered one)")
	return cmd
}

// steerRefusal puts the reason of a 409 no_running_turn in words. Any other
// error passes through unchanged.
func steerRefusal(err error) error {
	apiErr, ok := errors.AsType[*agentAPIError](err)
	if !ok || apiErr.Status != http.StatusConflict || apiErr.Code != "no_running_turn" {
		return err
	}
	var message string
	switch apiErr.Reason {
	case "turn_ended":
		message = "the turn already ended"
		if apiErr.LastTurnStatus != "" {
			message += " (" + eventText(apiErr.LastTurnStatus) + ")"
		}
		message += "; send a new prompt instead"
	case "turn_not_started":
		message = "the prompt is queued but its turn has not started; try again in a moment"
	case "no_turn":
		message = "no turn is running in that conversation; send a prompt instead"
	case "not_running":
		message = "the sandbox is not running"
	case "delivery_failed":
		message = "the sandbox did not take the message in time; it was not delivered and will not be"
	default:
		message = "no turn is running"
	}
	return &CLIError{Code: "no_running_turn", Message: "cannot steer: " + message}
}

// newInterruptCommand builds `bbraft interrupt SANDBOX`.
func newInterruptCommand(a *App) *cobra.Command {
	var convo string
	var all bool
	cmd := &cobra.Command{
		Use:   "interrupt SANDBOX",
		Short: "Interrupt the work of the agents in a sandbox",
		Long: "Interrupt the running turns of every conversation of the sandbox, or only\n" +
			"of --convo (an id, or current for the remembered one). Queued prompts stay\n" +
			"queued. --all names the default explicitly.",
		Example:           "  bbraft interrupt bx_23456789\n  bbraft interrupt bx_23456789 --convo current",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			sandbox := args[0]
			if all && convo != "" {
				return &UsageError{Err: errors.New("--all and --convo cannot be used together")}
			}
			query := url.Values{}
			if convo != "" {
				id, err := a.resolveConversation(ctx, sandbox, convo)
				if err != nil {
					return err
				}
				query.Set("conversation", id)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var answer agentInterruptResponse
			path := hostingSandboxPath(sandbox) + "/interrupt"
			if err := agentCall(ctx, client, http.MethodPost, path, query, nil, &answer, agentTypeInterrupted); err != nil {
				return err
			}
			scope := "all conversations"
			if id := query.Get("conversation"); id != "" {
				scope = "conversation " + id
			}
			if a.out.JSON {
				return a.out.JSONLine(map[string]any{"event": "interrupt", "conversationId": query.Get("conversation"), "status": answer.Status})
			}
			return a.out.Humanf("interrupt requested for %s", scope)
		}),
	}
	addConvoFlag(cmd, &convo, "interrupt only this conversation (an id, or current for the remembered one)")
	cmd.Flags().BoolVar(&all, "all", false, "interrupt every conversation (the default)")
	return cmd
}
