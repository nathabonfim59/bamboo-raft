package cli

// `bbraft events ID --follow` reads GET /sandboxes/{id}/events/stream: one
// frame per line, printed as the events listing prints events. A reconnect
// frame (after 10 minutes, or when the client fell behind) and a stream that
// ends without a last frame are opened again from the last cursor; done ends
// the command. Too many open streams (429) waits for the server's
// Retry-After, and a failed dial or a server error is retried with backoff.
// A server without the route (404 or 405 to the stream while the sandbox
// exists) is followed by polling instead.

import (
	"bufio"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// eventStreamMaxLine bounds one frame: an event is at most 900 KiB as JSON and
// a text delta at most 1 MiB of text, escaped.
const eventStreamMaxLine = 8 << 20

// eventStreamRetry is the pause before a stream that ended without a last
// frame is opened again, and the first pause after a failure; the pause
// doubles with each failure in a row up to eventStreamRetryMax.
const (
	eventStreamRetry    = time.Second
	eventStreamRetryMax = 30 * time.Second
	// eventStreamRetryAfterMax caps a Retry-After the server asks for.
	eventStreamRetryAfterMax = time.Minute
)

// errNoEventStream says the server has no event stream: follow by polling.
var errNoEventStream = errors.New("cli: the server has no event stream")

// eventStreamFrame is what the command reads of one frame. Event is kept as
// the server sent it, for --json.
type eventStreamFrame struct {
	Type    string         `json:"type"`
	Event   jsontext.Value `json:"event"`
	Cursor  *string        `json:"cursor"`
	Error   string         `json:"error"`
	Message string         `json:"message"`
}

// eventStreamQuery is where a stream starts and what it sends.
type eventStreamQuery struct {
	cursor        string
	promptID      string
	conversations []string
}

// eventStreamPrintedMax bounds the events [eventStreamPrinted] remembers.
const eventStreamPrintedMax = 10_000

// eventStreamPrinted holds the keys of the events printed, so that each event
// is printed once, as the listing without the stream does: the stream sends an
// event again when it is replaced, or when its cursor was held before it, and
// neither is printed again. It remembers the eventStreamPrintedMax events
// printed last: a replacement of an event printed before those is printed.
type eventStreamPrinted struct {
	seen  map[string]struct{}
	order []string
}

func newEventStreamPrinted() *eventStreamPrinted {
	return &eventStreamPrinted{seen: map[string]struct{}{}}
}

// has reports whether the event of key was printed.
func (p *eventStreamPrinted) has(key string) bool {
	_, ok := p.seen[key]
	return ok
}

// add records that the event of key was printed, forgetting the oldest one
// past the bound.
func (p *eventStreamPrinted) add(key string) {
	if p.has(key) {
		return
	}
	p.seen[key] = struct{}{}
	p.order = append(p.order, key)
	if len(p.order) > eventStreamPrintedMax {
		delete(p.seen, p.order[0])
		p.order = p.order[1:]
	}
}

// eventStreamPrintedOf is what the first page printed, for the stream that
// goes on after it: an event still streaming is left out, so its final form
// is printed when the stream sends it.
func eventStreamPrintedOf(events []jsontext.Value) *eventStreamPrinted {
	printed := newEventStreamPrinted()
	for _, raw := range events {
		event := parseAgentEvent(raw)
		if streaming, _ := event.data["is_streaming"].(bool); streaming && event.typ == "response" {
			continue
		}
		printed.add(decodeEvent(raw).key)
	}
	return printed
}

// eventStreamResult is how one stream ended.
type eventStreamResult struct {
	// done: a done frame came; the prompt ended.
	done bool
	// failed: the stream could not be opened (a dial error or a server
	// error); retry with backoff.
	failed bool
	// wait is the server's Retry-After of a 429.
	wait time.Duration
}

// followEventStream prints the events of the stream until ctx ends (nil), a
// prompt it follows ended (nil), or it fails. printed holds the events printed
// already: each event is printed once.
// errNoEventStream means the server has no stream route.
func (a *App) followEventStream(ctx context.Context, client APIClient, id string, q eventStreamQuery, printed *eventStreamPrinted) error {
	first := eventStreamRetry
	if a.opts.PollInterval > 0 {
		first = min(eventStreamRetry, a.opts.PollInterval)
	}
	limit := first * (eventStreamRetryMax / eventStreamRetry)
	backoff := first
	for {
		res, err := a.readEventStream(ctx, client, id, &q, printed)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil || res.done {
			return err
		}
		pause := first
		switch {
		case res.wait > 0:
			pause = res.wait
		case res.failed:
			pause = backoff
			backoff = min(2*backoff, limit)
		default:
			backoff = first
		}
		if sleepCtx(ctx, pause) != nil {
			return nil
		}
	}
}

// readEventStream reads one stream from q.cursor and moves the cursor on.
func (a *App) readEventStream(ctx context.Context, client APIClient, id string, q *eventStreamQuery, printed *eventStreamPrinted) (eventStreamResult, error) {
	path := hostingSandboxPath(id) + "/events/stream"
	req, err := client.NewRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return eventStreamResult{}, err
	}
	query := url.Values{}
	if q.cursor != "" {
		query.Set("cursor", q.cursor)
	}
	if q.promptID != "" {
		query.Set("promptId", q.promptID)
	}
	for _, c := range q.conversations {
		query.Add("conversation", c)
	}
	req.URL.RawQuery = query.Encode()
	req.Header.Set("Accept", "application/x-ndjson")
	resp, err := client.Do(req)
	if err != nil {
		// The server is not reachable now: retry.
		return eventStreamResult{failed: true}, nil
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed:
		if q.promptID != "" && resp.StatusCode == http.StatusNotFound {
			// An unknown prompt is a 404 too: the prompt's own route tells.
			var run agentPromptRunResponse
			runPath := hostingSandboxPath(id) + "/prompts/" + url.PathEscape(q.promptID)
			if err := agentCall(ctx, client, http.MethodGet, runPath, nil, nil, &run, agentTypePromptRun); err != nil {
				return eventStreamResult{}, err
			}
		}
		return eventStreamResult{}, errNoEventStream
	case resp.StatusCode == http.StatusTooManyRequests:
		// Too many open streams: wait as the server asks.
		wait := eventStreamRetry
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds >= 0 {
			wait = min(time.Duration(seconds)*time.Second, eventStreamRetryAfterMax)
		}
		return eventStreamResult{wait: max(wait, time.Millisecond)}, nil
	case resp.StatusCode >= 500:
		return eventStreamResult{failed: true}, nil
	default:
		raw, readErr := readBounded(resp.Body)
		if readErr != nil {
			return eventStreamResult{}, fmt.Errorf("GET %s: read response: %w", path, readErr)
		}
		return eventStreamResult{}, decodeAPIError(resp.StatusCode, raw)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), eventStreamMaxLine)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var f eventStreamFrame
		if err := json.Unmarshal(line, &f); err != nil {
			return eventStreamResult{}, &CLIError{Code: "invalid_response", Message: fmt.Sprintf("GET %s: invalid stream line", path)}
		}
		switch f.Type {
		case api.EventFrameEvent:
			if err := a.printStreamEvent(f.Event, printed); err != nil {
				return eventStreamResult{}, err
			}
			if f.Cursor != nil {
				q.cursor = *f.Cursor
			}
		case api.EventFrameReconnect:
			if f.Cursor != nil {
				q.cursor = *f.Cursor
			}
			return eventStreamResult{}, nil
		case api.EventFrameDone:
			return eventStreamResult{done: true}, nil
		case api.EventFrameError:
			return eventStreamResult{}, &CLIError{Code: f.Error, Message: f.Message}
		default:
			// text_delta and heartbeat: the listing prints whole events.
		}
	}
	if errors.Is(scanner.Err(), bufio.ErrTooLong) {
		return eventStreamResult{}, &CLIError{Code: "invalid_response", Message: fmt.Sprintf("GET %s: a stream line is too long", path)}
	}
	// The stream ended without a last frame, or the connection was cut:
	// open it again from the cursor.
	return eventStreamResult{}, nil
}

// printStreamEvent prints one event unless it was printed already.
func (a *App) printStreamEvent(raw jsontext.Value, printed *eventStreamPrinted) error {
	if len(raw) == 0 {
		return nil
	}
	event := decodeEvent(raw)
	if printed.has(event.key) {
		return nil
	}
	printed.add(event.key)
	if a.out.JSON {
		return a.out.JSONLine(raw)
	}
	return a.out.Humanf("%s", event.line)
}
