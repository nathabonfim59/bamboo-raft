package agentwire

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// TestGolden decodes every file in testdata into its type, validates it
// (when the type has rules), encodes it again and compares the two JSON
// documents by value. A member the type does not know would be lost by the
// round trip and fail the comparison.
func TestGolden(t *testing.T) {
	t.Parallel()
	tests := []struct {
		file string
		new  func() any
	}{
		{"command_prompt.json", func() any { return new(Command) }},
		{"command_steer.json", func() any { return new(Command) }},
		{"command_interrupt.json", func() any { return new(Command) }},
		{"command_install.json", func() any { return new(Command) }},
		{"command_accepted.json", func() any { return new(CommandAccepted) }},
		{"steer_result.json", func() any { return new(SteerResult) }},
		{"steer_refused.json", func() any { return new(SteerRefused) }},
		{"interrupt_result.json", func() any { return new(InterruptResult) }},
		{"health.json", func() any { return new(Health) }},
		{"hello_request.json", func() any { return new(HelloRequest) }},
		{"hello_response.json", func() any { return new(HelloResponse) }},
		{"events_request.json", func() any { return new(EventsRequest) }},
		{"events_response.json", func() any { return new(EventsResponse) }},
		{"sandbox_event.json", func() any { return new(SandboxEvent) }},
	}
	seen := map[string]bool{}
	for _, tt := range tests {
		seen[tt.file] = true
		t.Run(tt.file, func(t *testing.T) {
			t.Parallel()
			data, err := os.ReadFile(filepath.Join("testdata", tt.file))
			if err != nil {
				t.Fatal(err)
			}
			v := tt.new()
			if err := json.Unmarshal(data, v); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if x, ok := v.(interface{ Validate() error }); ok {
				if err := x.Validate(); err != nil {
					t.Fatalf("validate: %v", err)
				}
			}
			out, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			var want, got any
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Errorf("round trip changed the document\n got: %s\nwant: %s", out, data)
			}
		})
	}
	// Every golden file must be listed, so that a new one is not forgotten.
	files, err := filepath.Glob(filepath.Join("testdata", "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if !seen[filepath.Base(f)] {
			t.Errorf("testdata/%s is not in the golden table", filepath.Base(f))
		}
	}
}

// TestEventsGoldenCoversEveryItemKind keeps the batch example honest: it must
// carry one item of every kind.
func TestEventsGoldenCoversEveryItemKind(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("testdata", "events_request.json"))
	if err != nil {
		t.Fatal(err)
	}
	var r EventsRequest
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	kinds := map[ItemKind]bool{}
	for _, it := range r.Items {
		kinds[it.Kind] = true
	}
	for _, k := range ItemKinds() {
		if !kinds[k] {
			t.Errorf("events_request.json has no %q item", k)
		}
	}
}

// TestSandboxEventJSON pins the encoding of the event: the members of the v1
// API's event, optional ones left out, an empty data object kept.
func TestSandboxEventJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ev   SandboxEvent
		want string
	}{
		{
			"required members only",
			SandboxEvent{ID: "e1", Type: EventPrompt, Timestamp: 5},
			`{"id":"e1","type":"prompt","timestamp":5}`,
		},
		{
			"all members",
			SandboxEvent{
				ID: "e1", Type: EventResponse, Timestamp: 5, TaskID: "p1",
				ConversationID: "0192f5a0-7c1e-7a3b-9d4e-1b2c3d4e5f61", Data: jsontext.Value(`{"a":1}`),
			},
			`{"id":"e1","type":"response","timestamp":5,"taskId":"p1","conversationId":"0192f5a0-7c1e-7a3b-9d4e-1b2c3d4e5f61","data":{"a":1}}`,
		},
		{
			"empty data object is kept",
			SandboxEvent{ID: "e1", Type: EventSteer, Timestamp: 5, Data: jsontext.Value(`{}`)},
			`{"id":"e1","type":"steer","timestamp":5,"data":{}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(&tt.ev)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Errorf("encoded %s, want %s", got, tt.want)
			}
			var back SandboxEvent
			if err := json.Unmarshal(got, &back); err != nil {
				t.Fatal(err)
			}
			if err := back.Validate(); err != nil {
				t.Errorf("decoded event does not validate: %v", err)
			}
			n, err := tt.ev.EncodedSize()
			if err != nil || n != len(tt.want) {
				t.Errorf("EncodedSize = %d, %v; want %d", n, err, len(tt.want))
			}
		})
	}
}

// TestOptionalMembersOmitted pins which members of the other types are left
// out when empty, so the wire stays what the docs and the spec say.
func TestOptionalMembersOmitted(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		v    any
		want string
	}{
		{
			"interrupt of all conversations",
			&Command{ID: "c1", Kind: CommandInterrupt, Interrupt: &InterruptCommand{}},
			`{"id":"c1","kind":"interrupt","interrupt":{}}`,
		},
		{
			"empty interrupt result is an empty array",
			&InterruptResult{},
			`{"conversations":[]}`,
		},
		{
			"steer result of the http answer has no conversation",
			&SteerResult{ID: "s1", Mode: SteerLate, Native: false},
			`{"id":"s1","mode":"late","native":false}`,
		},
		{
			"hello with nothing found",
			&HelloRequest{BootID: "b", Version: "v", Port: 7999, Token: "t"},
			`{"bootId":"b","version":"v","port":7999,"token":"t","harnesses":[],"conversations":[],"outbox":{"firstSeq":0,"lastSeq":0}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(tt.v)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Errorf("encoded %s, want %s", got, tt.want)
			}
		})
	}
}
