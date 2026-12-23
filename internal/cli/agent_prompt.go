package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
)

// promptOptions are the flags of `bbraft prompt`.
type promptOptions struct {
	provider        string
	model           string
	reasoningEffort string
	fast            bool
	ultrafast       bool
	speed           string
	newConversation bool
	resume          string
	detach          bool
	attach          []string
	image           []string
}

// newPromptCommand builds `bbraft prompt SANDBOX TEXT|-`.
func newPromptCommand(a *App) *cobra.Command {
	var opts promptOptions
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "prompt SANDBOX TEXT|-",
		Short: "Send a prompt to an agent in a sandbox and follow its work",
		Long: "Queue a prompt for an agent harness inside the sandbox, then print its\n" +
			"response and tool calls as they appear. The command ends when the prompt\n" +
			"does: status 0 when it finished, 1 when it failed or was interrupted.\n" +
			"TEXT - reads the prompt from standard input.\n\n" +
			"Without --new and --resume, the prompt continues this shell's conversation\n" +
			"on the sandbox (set the shell up with bbraft shell-init); without that\n" +
			"setup, the one remembered per user and sandbox in agent-state.json; with\n" +
			"none remembered, the sandbox's most recently prompted one. --new replaces\n" +
			"it; steer, interrupt and events take it with --convo current. SANDBOX may\n" +
			"be current: the sandbox last created or forked in this shell.\n\n" +
			"--attach FILE (repeatable, alias --image) uploads each file to\n" +
			"/home/user/attachments on the sandbox (as the sandbox user, under a name\n" +
			"with a time and random part so it cannot collide) and lists the paths\n" +
			"at the end of the prompt text. The upload is the one bbraft push makes,\n" +
			"with its limits. An image reaches a vision model only when the harness\n" +
			"reads the file; the prompt just tells the agent where it is.\n\n" +
			"Ctrl-C stops following only: the agent keeps working. Follow it again with\n" +
			"bbraft events SANDBOX --follow, or stop it with bbraft interrupt.",
		Example: "  bbraft prompt bx_23456789 \"Fix the failing tests\"\n" +
			"  bbraft prompt bx_23456789 --provider codex --model gpt-5.4-mini --new \"Refactor auth\"\n" +
			"  bbraft prompt bx_23456789 --provider codex --model gpt-6.1-sol --ultrafast \"Fix the tests\"\n" +
			"  bbraft prompt bx_23456789 --detach - < task.txt\n" +
			"  bbraft prompt bx_23456789 --attach screenshot.png \"Why does this page look broken?\"\n" +
			"  bbraft prompt current --resume current \"Now add tests\"",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			return a.runPrompt(ctx, cmd.Flags().Changed("fast"), args[0], args[1], opts)
		}),
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.provider, "provider", "", "agent harness (default: the account's default harness)")
	flags.StringVar(&opts.model, "model", "", "model the harness uses")
	flags.StringVar(&opts.reasoningEffort, "reasoning-effort", "", "reasoning effort the harness uses")
	flags.BoolVar(&opts.fast, "fast", false, "run this prompt in fast mode (--fast=false turns it off)")
	flags.BoolVar(&opts.ultrafast, "ultrafast", false, "run this prompt in ultrafast mode (same as --speed ultrafast)")
	flags.StringVar(&opts.speed, "speed", "", "speed tier: standard, fast or ultrafast (see bbraft models)")
	flags.BoolVar(&opts.newConversation, "new", false, "start a new conversation")
	flags.StringVar(&opts.resume, "resume", "", "continue this conversation (an id, or current for the remembered one)")
	flags.StringArrayVar(&opts.attach, "attach", nil, "upload this file to ~/attachments on the sandbox and name it in the prompt (repeatable)")
	flags.StringArrayVar(&opts.image, "image", nil, "same as --attach")
	flags.BoolVar(&opts.detach, "detach", false, "print the prompt id and exit without following")
	return cmd
}

// readAgentText returns the text of a prompt or steer: the argument, or
// standard input for "-". The text is never put in an error message.
func (a *App) readAgentText(ctx context.Context, arg, what string) (string, error) {
	text := arg
	if arg == "-" {
		var raw []byte
		err := readWithContext(ctx, a.opts.Stdin, func(r io.Reader) error {
			var err error
			raw, err = io.ReadAll(io.LimitReader(r, agentMaxPromptBytes+1))
			return err
		})
		if err != nil {
			if ctx.Err() != nil {
				return "", ctx.Err()
			}
			return "", fmt.Errorf("read %s from standard input failed", what)
		}
		if len(raw) > agentMaxPromptBytes {
			return "", &UsageError{Err: fmt.Errorf("%s is larger than %d bytes", what, agentMaxPromptBytes)}
		}
		text = strings.TrimRight(string(raw), "\r\n")
	}
	if strings.TrimSpace(text) == "" {
		return "", &UsageError{Err: fmt.Errorf("%s is empty", what)}
	}
	return text, nil
}

// runPrompt queues the prompt and, unless detached, follows it to its end.
func (a *App) runPrompt(ctx context.Context, fastChanged bool, sandbox, textArg string, opts promptOptions) error {
	if opts.newConversation && opts.resume != "" {
		return &UsageError{Err: errors.New("--new and --resume cannot be used together")}
	}
	text, err := a.readAgentText(ctx, textArg, "prompt")
	if err != nil {
		return err
	}
	client, err := a.apiClient(ctx)
	if err != nil {
		return err
	}
	request := agentPromptRequest{
		Provider:        opts.provider,
		Model:           opts.model,
		ReasoningEffort: opts.reasoningEffort,
		New:             opts.newConversation,
		Prompt:          text,
	}
	if fastChanged {
		request.Fast = new(opts.fast)
	}
	switch {
	case opts.ultrafast && opts.speed != "":
		return &UsageError{Err: errors.New("--ultrafast and --speed cannot be used together")}
	case opts.ultrafast:
		request.Speed = "ultrafast"
	default:
		request.Speed = opts.speed
	}
	if opts.resume != "" {
		if request.ConversationID, err = a.resolveConversation(ctx, sandbox, opts.resume); err != nil {
			return err
		}
	}
	// No flag continues the conversation remembered for this sandbox, if any.
	usedRemembered := false
	if opts.resume == "" && !opts.newConversation {
		request.ConversationID = a.rememberedConversation(ctx, sandbox)
		usedRemembered = request.ConversationID != ""
	}
	if files := append(slices.Clone(opts.attach), opts.image...); len(files) > 0 {
		plan, err := planAttachments(files, time.Now())
		if err != nil {
			return err
		}
		request.Prompt = promptWithAttachments(text, plan)
		if len(request.Prompt) > agentMaxPromptBytes {
			return &UsageError{Err: fmt.Errorf("prompt is larger than %d bytes", agentMaxPromptBytes)}
		}
		if err := a.uploadAttachments(ctx, client, sandbox, plan); err != nil {
			return err
		}
	}
	// The position before the prompt: what the follower prints starts after it.
	cursor := ""
	if !opts.detach {
		if cursor, err = agentLatestCursor(ctx, client, sandbox); err != nil {
			return err
		}
	}

	var queued agentPromptResponse
	err = agentCall(ctx, client, http.MethodPost, hostingSandboxPath(sandbox)+"/prompt", nil, request, &queued, agentTypePromptQueued)
	if err != nil {
		if apiErr, ok := errors.AsType[*APIError](err); ok && usedRemembered && apiErr.Status == http.StatusNotFound {
			return &CLIError{
				Code: "conversation_not_found",
				Message: "not found: the remembered conversation " + eventText(request.ConversationID) +
					" may be gone (deleted, or this sandbox is a copy); use --new to start a new conversation",
			}
		}
		return err
	}
	if queued.PromptID == "" {
		return &CLIError{Code: "invalid_response", Message: "prompt response has no promptId"}
	}
	if queued.ConversationID != "" {
		if err := a.rememberConversation(ctx, sandbox, queued.ConversationID); err != nil {
			fmt.Fprintf(a.out.Stderr, "bbraft: could not remember the conversation: %v\n", err)
		}
	}
	if err := a.printQueued(queued, opts.newConversation); err != nil {
		return err
	}
	if opts.detach {
		return nil
	}

	var conversations []string
	if queued.ConversationID != "" {
		conversations = []string{queued.ConversationID}
	}
	follower := newAgentFollower(a, client, sandbox, queued.PromptID, cursor, conversations)
	status, err := follower.run(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return a.stoppedFollowing(sandbox, queued.ConversationID)
		}
		return err
	}
	switch status {
	case "finished":
		return nil
	case "failed":
		message := "prompt failed"
		if reason := follower.failureReason(ctx); reason != "" {
			message += ": " + reason
		}
		return &CLIError{Code: "prompt_failed", Message: message}
	case "interrupted":
		return &CLIError{Code: "prompt_interrupted", Message: "prompt was interrupted"}
	}
	return &CLIError{Code: "invalid_response", Message: "prompt ended with status " + eventText(status)}
}

// printQueued prints the answer of a prompt: "queued: <promptId>" and the
// conversation, with "(new)" when --new made it.
func (a *App) printQueued(queued agentPromptResponse, isNew bool) error {
	if a.out.JSON {
		return a.out.JSONLine(map[string]any{
			"event":          "queued",
			"promptId":       queued.PromptID,
			"conversationId": queued.ConversationID,
			"provider":       queued.Provider,
			"model":          queued.Model,
			"new":            isNew,
		})
	}
	if err := a.out.Humanf("queued: %s", queued.PromptID); err != nil {
		return err
	}
	if queued.ConversationID == "" {
		return nil
	}
	suffix := ""
	if isNew {
		suffix = " (new)"
	}
	return a.out.Humanf("conversation: %s%s", queued.ConversationID, suffix)
}

// stoppedFollowing tells the user, after Ctrl-C, that the agent still works
// and how to follow or stop it. The status is the conventional 130.
func (a *App) stoppedFollowing(sandbox, conversation string) error {
	follow := "bbraft events " + sandbox + " --follow"
	stop := "bbraft interrupt " + sandbox
	if conversation != "" {
		follow += " --convo " + conversation
		stop += " --convo " + conversation
	}
	fmt.Fprintf(a.out.Stderr, "bbraft: stopped following; the agent keeps working (it was not interrupted)\n"+
		"  follow it again: %s\n  stop it: %s\n", follow, stop)
	return &ExitError{Code: 130}
}
