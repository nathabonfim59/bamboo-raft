package cli

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// eventTextLimit is the most characters of an event's text one line shows.
const eventTextLimit = 120

// newEventsCommand builds `bbraft events ID [--follow]`.
func newEventsCommand(a *App) *cobra.Command {
	var follow bool
	var convos []string
	var since string
	var prompt string
	cmd := &cobra.Command{
		Use:   "events ID",
		Short: "Show what agents did on a sandbox",
		Long: "Show the newest events of an agent's work on a sandbox (prompts,\n" +
			"responses), oldest first; --follow keeps printing new events until\n" +
			"interrupted, as the server streams them. --convo limits it to one\n" +
			"conversation (an id, or current for the one bbraft prompt remembers;\n" +
			"repeat it for several) and --since starts after a cursor. --follow\n" +
			"--prompt ID prints one prompt's events from its start and exits when\n" +
			"it ends.\n" +
			"Lifecycle changes are delivered through webhooks instead: see bbraft\n" +
			"webhook and docs/webhooks.md. For the output of a running command,\n" +
			"use exec --attach.",
		Example: "  bbraft events bx_23456789\n" +
			"  bbraft events bx_23456789 --follow\n" +
			"  bbraft events bx_23456789 --follow --convo current\n" +
			"  bbraft events bx_23456789 --follow --prompt 0190c3a4-1b2c-7d3e-8f40-000000000001",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if prompt != "" && (!follow || since != "") {
				return &CLIError{Code: "invalid_request", Message: "--prompt needs --follow and takes no --since"}
			}
			var conversations []string
			for _, value := range convos {
				id, err := a.resolveConversation(ctx, args[0], value)
				if err != nil {
					return err
				}
				conversations = append(conversations, id)
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			if prompt != "" {
				return a.followPromptEvents(ctx, client, args[0], prompt, conversations)
			}
			return a.printEvents(ctx, client, args[0], follow, conversations, since)
		}),
	}
	cmd.Flags().BoolVarP(&follow, "follow", "f", false, "keep printing new events until interrupted")
	cmd.Flags().StringArrayVar(&convos, "convo", nil, "only this conversation (an id, or current for the remembered one); repeat for several")
	cmd.Flags().StringArrayVar(&convos, "conversation", nil, "alias of --convo")
	_ = cmd.Flags().MarkHidden("conversation")
	cmd.Flags().StringVar(&since, "since", "", "start after this cursor (base64url of <timestamp>:<id>)")
	cmd.Flags().StringVar(&prompt, "prompt", "", "with --follow: only this prompt's events, from its start, until it ends")
	return cmd
}

// printEvents prints a sandbox's newest events, oldest first, one line each
// (one JSON object each with --json). With follow it then prints new events
// from the event stream, or by polling against a server without it, until ctx
// ends, which is the normal way out.
//
// conversations limits the events to those conversations. A non-empty since
// first prints every event after that cursor, oldest first, whatever their
// number; without follow that is all it prints.
func (a *App) printEvents(ctx context.Context, client APIClient, id string, follow bool, conversations []string, since string) error {
	// The newest page: a follower must see what was just added however long
	// the history is.
	query := url.Values{
		"sort":  {string(api.SortDescending)},
		"limit": {strconv.Itoa(api.MaxListLimit)},
	}
	for _, conversation := range conversations {
		query.Add("conversation", conversation)
	}
	etag := ""
	// The events of the last page read, all of them printed.
	printed := map[string]bool{}
	if since != "" {
		events, err := agentReadEventsFrom(ctx, client, id, since, conversations)
		if err != nil {
			if follow && ctx.Err() != nil {
				return nil
			}
			return err
		}
		for _, event := range events {
			printed[decodeEvent(event.raw).key] = true
			if a.out.JSON {
				err = a.out.JSONLine(event.raw)
			} else {
				err = a.out.Humanf("%s", decodeEvent(event.raw).line)
			}
			if err != nil {
				return err
			}
		}
		if !follow {
			if len(events) == 0 && !a.out.JSON {
				fmt.Fprintln(a.out.Stderr, "no events")
			}
			return nil
		}
	}
	streamed := false
	for {
		page, err := client.SandboxEvents(ctx, id, query, etag)
		if err != nil {
			if follow && ctx.Err() != nil {
				return nil
			}
			return err
		}
		if !page.NotModified {
			etag = page.ETag
			current := make(map[string]bool, len(page.Events))
			for _, raw := range slices.Backward(page.Events) {
				event := decodeEvent(raw)
				current[event.key] = true
				if printed[event.key] {
					continue
				}
				if a.out.JSON {
					err = a.out.JSONLine(raw)
				} else {
					err = a.out.Humanf("%s", event.line)
				}
				if err != nil {
					return err
				}
			}
			printed = current
		}
		if !follow {
			if len(printed) == 0 && !a.out.JSON {
				fmt.Fprintln(a.out.Stderr, "no events")
			}
			return nil
		}
		if !streamed {
			// The stream goes on after the newest event printed; it
			// prints each event once.
			streamed = true
			cursor := since
			if len(page.Events) > 0 {
				cursor = parseAgentEvent(page.Events[0]).cursor()
			}
			// A reply still being written may end before the stream opens:
			// start before it, so that its final form comes.
			for _, raw := range page.Events {
				event := parseAgentEvent(raw)
				if streaming, _ := event.data["is_streaming"].(bool); streaming && event.typ == "response" && event.timestamp > 0 {
					cursor = api.EncodeEventCursor(event.timestamp-1, "0")
				}
			}
			if cursor == "" {
				// Before every event: nothing after the page is missed.
				cursor = api.EncodeEventCursor(0, "0")
			}
			err := a.followEventStream(ctx, client, id, eventStreamQuery{cursor: cursor, conversations: conversations}, eventStreamPrintedOf(page.Events))
			if !errors.Is(err, errNoEventStream) {
				return err
			}
		}
		if sleepCtx(ctx, a.opts.PollInterval) != nil {
			return nil // interrupted
		}
	}
}

// printableEvent is what the command needs of one event.
type printableEvent struct {
	// key identifies the event across polls: its id, or all of it when it
	// has none.
	key string
	// line is the human form: time, type and the start of its text.
	line string
}

// decodeEvent reads one event. Members of unexpected types are left out of the
// line rather than refused: event shapes are extensible.
func decodeEvent(raw jsontext.Value) printableEvent {
	var event map[string]any
	if err := json.Unmarshal(raw, &event); err != nil {
		event = nil
	}
	id, _ := event["id"].(string)
	typ, _ := event["type"].(string)
	when := "-"
	if ms, ok := event["timestamp"].(float64); ok {
		when = time.UnixMilli(int64(ms)).UTC().Format(time.RFC3339)
	}
	line := when + "  " + eventText(typ)
	data, _ := event["data"].(map[string]any)
	for _, member := range []string{"prompt", "content", "message", "status"} {
		if text, _ := data[member].(string); text != "" {
			line += "  " + eventText(text)
			break
		}
	}
	key := id
	if key == "" {
		key = string(raw)
	}
	return printableEvent{key: key, line: line}
}

// eventText makes server text safe for one terminal line: runs of space and
// unprintable characters (newlines, escape sequences) become one space, and
// long text is cut.
func eventText(s string) string {
	words := strings.FieldsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || !unicode.IsPrint(r) })
	runes := []rune(strings.Join(words, " "))
	if len(runes) > eventTextLimit {
		return string(runes[:eventTextLimit]) + "..."
	}
	return string(runes)
}

// followPromptEvents prints one prompt's events from its start until it ends:
// from the event stream, or by polling the prompt run and the events against a
// server without it.
func (a *App) followPromptEvents(ctx context.Context, client APIClient, id, promptID string, conversations []string) error {
	err := a.followEventStream(ctx, client, id, eventStreamQuery{promptID: promptID, conversations: conversations}, newEventStreamPrinted())
	if !errors.Is(err, errNoEventStream) {
		return err
	}
	printed := newEventStreamPrinted()
	cursor := ""
	runPath := hostingSandboxPath(id) + "/prompts/" + url.PathEscape(promptID)
	for {
		// The run first: every event it wrote before it ended is then in the
		// read that follows.
		var run agentPromptRunResponse
		if err := agentCall(ctx, client, http.MethodGet, runPath, nil, nil, &run, agentTypePromptRun); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		events, err := agentReadEventsFrom(ctx, client, id, cursor, conversations)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		for _, event := range events {
			cursor = event.cursor()
			if event.taskID != promptID {
				continue
			}
			if err := a.printStreamEvent(event.raw, printed); err != nil {
				return err
			}
		}
		if run.PromptRun.Done {
			return nil
		}
		if sleepCtx(ctx, a.opts.PollInterval) != nil {
			return nil
		}
	}
}
