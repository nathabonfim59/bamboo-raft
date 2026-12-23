package computeruse

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strings"
	"testing"
)

// cuSession runs Serve over the given input lines and returns every answer,
// by id (the raw JSON id), plus the answers with a null id in order.
func cuSession(t *testing.T, r *cuRig, lines ...string) (byID map[string]rpcResponse, nullID []rpcResponse) {
	t.Helper()
	var out bytes.Buffer
	in := strings.NewReader(strings.Join(lines, "\n") + "\n")
	if err := r.srv.Serve(t.Context(), in, &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	byID = map[string]rpcResponse{}
	for line := range strings.Lines(out.String()) {
		var resp rpcResponse
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("answer %q: %v", line, err)
		}
		if resp.JSONRPC != "2.0" {
			t.Fatalf("answer without jsonrpc 2.0: %q", line)
		}
		if (resp.Error == nil) == (len(resp.Result) == 0) {
			t.Fatalf("answer must have exactly one of result and error: %q", line)
		}
		if string(resp.ID) == "null" {
			nullID = append(nullID, resp)
			continue
		}
		if _, dup := byID[string(resp.ID)]; dup {
			t.Fatalf("two answers for id %s", resp.ID)
		}
		byID[string(resp.ID)] = resp
	}
	return byID, nullID
}

// TestMCPFraming: the JSON-RPC and MCP basics over newline-delimited stdio.
func TestMCPFraming(t *testing.T) {
	r := newCURig(t, true)
	byID, nullID := cuSession(t, r,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":"two","method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"resources/list"}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nope","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_screen_size"}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"click","arguments":{"x":-5,"y":0}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"initialize","params":{"protocolVersion":"1999-01-01"}}`,
		`{"jsonrpc":"1.0","id":9,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":10}`,
		`{"jsonrpc":"2.0","method":"notifications/whatever","params":{"a":1}}`,
		`{"jsonrpc":"2.0","method":"unknown/notification"}`,
		``,
		`not json`,
		`[{"jsonrpc":"2.0","id":11,"method":"ping"}]`,
		`{"jsonrpc":"2.0","id":null,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":{"a":1},"method":"ping"}`,
	)
	wantIDs := []string{"1", `"two"`, "3", "4", "5", "6", "7", "8", "9", "10"}
	var got []string
	for id := range byID {
		got = append(got, id)
	}
	slices.Sort(got)
	slices.Sort(wantIDs)
	if !slices.Equal(got, wantIDs) {
		t.Fatalf("answered ids %q, want %q (notifications are never answered)", got, wantIDs)
	}

	var ini struct {
		ProtocolVersion string `json:"protocolVersion"`
		Capabilities    struct {
			Tools jsontext.Value `json:"tools"`
		} `json:"capabilities"`
		ServerInfo struct {
			Name string `json:"name"`
		} `json:"serverInfo"`
	}
	if err := json.Unmarshal(byID["1"].Result, &ini); err != nil || ini.ProtocolVersion != "2025-03-26" ||
		ini.ServerInfo.Name != "computer" || len(ini.Capabilities.Tools) == 0 {
		t.Fatalf("initialize: %s (%v)", byID["1"].Result, err)
	}
	if err := json.Unmarshal(byID["8"].Result, &ini); err != nil || ini.ProtocolVersion != latestProtocol {
		t.Fatalf("initialize with an unknown version: %s", byID["8"].Result)
	}
	if string(byID[`"two"`].Result) != "{}" {
		t.Fatalf("ping: %s", byID[`"two"`].Result)
	}
	var list struct {
		Tools []toolInfo `json:"tools"`
	}
	if err := json.Unmarshal(byID["3"].Result, &list); err != nil || len(list.Tools) != len(tools) {
		t.Fatalf("tools/list: %v", err)
	}
	for id, code := range map[string]int{"4": rpcMethodNotFound, "5": rpcInvalidParams, "9": rpcInvalidRequest, "10": rpcInvalidRequest} {
		if e := byID[id].Error; e == nil || e.Code != code {
			t.Errorf("id %s: error %+v, want code %d", id, e, code)
		}
	}
	var call toolResult
	if err := json.Unmarshal(byID["6"].Result, &call); err != nil || call.IsError || len(call.Content) != 1 ||
		call.Content[0].Text != `{"height":882,"screen_height":1080,"screen_width":1920,"width":1568}` {
		t.Fatalf("get_screen_size: %s", byID["6"].Result)
	}
	if err := json.Unmarshal(byID["7"].Result, &call); err != nil || !call.IsError {
		t.Fatalf("a bad click is a tool error, not a protocol error: %s", byID["7"].Result)
	}

	// not json: parse error; the batch, the null id and the object id:
	// invalid requests; all with a null id.
	var codes []int
	for _, resp := range nullID {
		codes = append(codes, resp.Error.Code)
	}
	slices.Sort(codes)
	if want := []int{rpcParseError, rpcInvalidRequest, rpcInvalidRequest, rpcInvalidRequest}; !slices.Equal(codes, want) {
		t.Fatalf("null-id answers %v, want %v", codes, want)
	}
}

// TestMCPLongLine: a message over the limit is answered with a parse error
// and the session goes on.
func TestMCPLongLine(t *testing.T) {
	r := newCURig(t, true)
	long := `{"jsonrpc":"2.0","id":1,"method":"ping","params":{"pad":"` + strings.Repeat("x", maxLine) + `"}}`
	byID, nullID := cuSession(t, r, long, `{"jsonrpc":"2.0","id":2,"method":"ping"}`)
	if len(nullID) != 1 || nullID[0].Error.Code != rpcParseError {
		t.Fatalf("null-id answers %+v", nullID)
	}
	if _, ok := byID["1"]; ok {
		t.Fatal("the long message was handled")
	}
	if string(byID["2"].Result) != "{}" {
		t.Fatalf("the next message: %+v", byID["2"])
	}
}

// TestMCPNoDisplay: without the display and without a guest agent to start
// it, a tool that needs it is a tool error naming the display.
func TestMCPNoDisplay(t *testing.T) {
	r := newCURig(t, false)
	if got := r.fails("get_screen_size", `{}`); !strings.Contains(got, "display :0 is not running") {
		t.Fatalf("error %q", got)
	}
	if got := r.actions(); len(got) != 0 {
		t.Fatalf("calls %q", got)
	}
}
