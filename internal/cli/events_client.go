package cli

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/url"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// EventsPage is one read of a sandbox's events. The events are kept as the
// server sent them: their shapes are extensible, and --json passes them on
// unchanged.
type EventsPage struct {
	api.SuccessBase
	ID       string           `json:"id"`
	Events   []jsontext.Value `json:"events"`
	PageInfo api.PageInfo     `json:"pageInfo,omitzero"`
	// ETag is the page's tag, to send with the next read.
	ETag string `json:"-"`
	// NotModified reports a 304: the page still is the one the sent tag
	// named, and Events is empty.
	NotModified bool `json:"-"`
}

// SandboxEvents implements APIClient. A non-empty etag is sent as
// If-None-Match, and an unchanged page comes back with NotModified set.
func (c *Client) SandboxEvents(ctx context.Context, id string, query url.Values, etag string) (EventsPage, error) {
	if c.jsonTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.jsonTimeout)
		defer cancel()
	}
	path := hostingSandboxPath(id) + "/events"
	req, err := c.NewRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return EventsPage{}, err
	}
	req.URL.RawQuery = query.Encode()
	if etag != "" {
		req.Header.Set("If-None-Match", etag)
	}
	resp, err := c.Do(req)
	if err != nil {
		return EventsPage{}, fmt.Errorf("GET %s: request failed: %w", path, err)
	}
	defer resp.Body.Close()
	// A 304 answers a tag we sent; without one it is an error like any
	// other status.
	if resp.StatusCode == http.StatusNotModified && etag != "" {
		return EventsPage{ETag: etag, NotModified: true}, nil
	}
	raw, err := readBounded(resp.Body)
	if err != nil {
		return EventsPage{}, fmt.Errorf("GET %s: read response: %w", path, err)
	}
	if resp.StatusCode != http.StatusOK {
		return EventsPage{}, decodeAPIError(resp.StatusCode, raw)
	}
	var page EventsPage
	if err := json.Unmarshal(raw, &page); err != nil {
		return EventsPage{}, fmt.Errorf("GET %s: invalid response", path)
	}
	if !page.OK || page.Type != api.TypeEventsList {
		return EventsPage{}, &CLIError{
			Code:    "invalid_response",
			Message: fmt.Sprintf("GET %s: unexpected response envelope", path),
		}
	}
	page.ETag = resp.Header.Get("ETag")
	return page, nil
}
