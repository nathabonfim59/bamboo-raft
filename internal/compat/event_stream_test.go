package compat

import (
	"net/http"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// TestEventStreamFrames checks the event stream's frames against the
// EventStreamFrame schema: every frame type of the fixture validates, and a
// frame outside the schema does not. The api package validates the frames a
// real stream writes the same way (events_stream tests).
func TestEventStreamFrames(t *testing.T) {
	validator := Load(t)
	if !validator.HasOperation(http.MethodGet, api.PathSandboxEventsStream) {
		t.Fatalf("GET %s is registered but absent from api/bbraft-v1.yaml", api.PathSandboxEventsStream)
	}
	if err := validator.NDJSON("eventsStream", http.StatusOK, mediaType(ndjsonMediaType), fixture(t, "event-stream.ndjson")); err != nil {
		t.Fatalf("event stream fixture does not validate: %v", err)
	}
	seen := map[string]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(fixture(t, "event-stream.ndjson"))), "\n") {
		for _, typ := range []string{"text_delta", "event", "heartbeat", "done", "reconnect", "error"} {
			if strings.Contains(line, `"type":"`+typ+`"`) {
				seen[typ] = true
			}
		}
	}
	if len(seen) != 6 {
		t.Errorf("the fixture covers %d frame types, want 6: %v", len(seen), seen)
	}
	for _, bad := range []string{
		`{"type":"bogus"}`,
		`{"type":"text_delta","offset":-1}`,
		`{"type":"text_delta","offset":"1"}`,
		`{"type":"event","event":{"id":"x"}}`,
		`{"type":"done","promptRun":{"id":"p"}}`,
		`{"text":"no type"}`,
	} {
		if err := validator.NDJSON("eventsStream", http.StatusOK, mediaType(ndjsonMediaType), []byte(bad+"\n")); err == nil {
			t.Errorf("frame %s validated", bad)
		}
	}
}

// TestEventStreamErrors checks the stream's error answers: 429 rate_limited
// with Retry-After (the limit of open streams, documented for the operation),
// 400 invalid_query, 404 and 500 http_500; an undocumented status is refused.
func TestEventStreamErrors(t *testing.T) {
	validator := Load(t)
	cases := []struct {
		status int
		code   string
		ok     bool
	}{
		{http.StatusTooManyRequests, "rate_limited", true},
		{http.StatusBadRequest, "invalid_query", true},
		{http.StatusInternalServerError, "http_500", true},
		{http.StatusNotFound, "not_found", true},
		{http.StatusConflict, "conflict", false},
	}
	for _, tc := range cases {
		t.Run(tc.code, func(t *testing.T) {
			header := mediaType(jsonMediaType)
			if tc.status == http.StatusTooManyRequests {
				header.Set("Retry-After", "5")
			}
			err := validator.Response("eventsStream", tc.status, header, errorEnvelopeBody(t, tc.status, tc.code, nil))
			if tc.ok && err != nil {
				t.Errorf("%d %s did not validate: %v", tc.status, tc.code, err)
			}
			if !tc.ok && err == nil {
				t.Errorf("%d %s validated", tc.status, tc.code)
			}
		})
	}
}
