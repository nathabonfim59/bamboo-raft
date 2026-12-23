package agentwire

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// secretToken is a valid runner token that no output may show.
const secretToken = "SECRET-token-0123456789abcdefghijklmnop"

func helloWithSecret(t *testing.T) HelloRequest {
	t.Helper()
	h := validHello(t)()
	h.Token = secretToken
	if err := h.Validate(); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestHelloRequestNeverPrintsToken(t *testing.T) {
	t.Parallel()
	h := helloWithSecret(t)
	holder := struct{ Hello HelloRequest }{h}
	outputs := []struct{ name, out string }{
		{"%v value", fmt.Sprintf("%v", h)},
		{"%+v value", fmt.Sprintf("%+v", h)},
		{"%#v value", fmt.Sprintf("%#v", h)},
		{"Sprint value", fmt.Sprint(h)},
		{"%v pointer", fmt.Sprintf("%v", &h)},
		{"%+v pointer", fmt.Sprintf("%+v", &h)},
		{"%#v pointer", fmt.Sprintf("%#v", &h)},
		{"%v slice", fmt.Sprintf("%v", []HelloRequest{h})},
		{"%+v slice of pointers", fmt.Sprintf("%+v", []*HelloRequest{&h})},
		{"%+v struct field", fmt.Sprintf("%+v", holder)},
		{"String", h.String()},
		{"GoString", h.GoString()},
	}
	for _, o := range outputs {
		name, out := o.name, o.out
		if strings.Contains(out, secretToken) || strings.Contains(out, "SECRET") {
			t.Errorf("%s shows the token: %s", name, out)
		}
		if !strings.Contains(out, redacted) {
			t.Errorf("%s has no placeholder: %s", name, out)
		}
		if !strings.Contains(out, h.BootID) {
			t.Errorf("%s dropped the boot id: %s", name, out)
		}
	}
}

func TestHelloRequestNeverLogsToken(t *testing.T) {
	t.Parallel()
	h := helloWithSecret(t)
	handlers := map[string]func(*bytes.Buffer) slog.Handler{
		"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
		"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
	}
	for name, newHandler := range handlers {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(newHandler(&buf))
			logger.Info("hello", "hello", h)
			logger.Info("hello pointer", "hello", &h)
			logger.Info("hello attr", slog.Any("hello", h))
			out := buf.String()
			if strings.Contains(out, secretToken) || strings.Contains(out, "SECRET") {
				t.Errorf("log shows the token: %s", out)
			}
			if !strings.Contains(out, redacted) || !strings.Contains(out, h.BootID) {
				t.Errorf("log lost the placeholder or the boot id: %s", out)
			}
		})
	}
}

// TestHelloRequestLogValueFields pins what the logged group holds, so a
// field added to the hello is a decision about whether it may be logged.
func TestHelloRequestLogValueFields(t *testing.T) {
	t.Parallel()
	h := helloWithSecret(t)
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey || a.Key == slog.LevelKey || a.Key == slog.MessageKey {
				return slog.Attr{}
			}
			return a
		},
	})).Info("x", "hello", h)
	want := `{"hello":{"bootId":"boot-1","version":"0.6.0","port":7999,"token":"[REDACTED]","harnesses":2,"conversations":1,"outboxFirstSeq":41,"outboxLastSeq":57}}` + "\n"
	if buf.String() != want {
		t.Errorf("logged %q, want %q", buf.String(), want)
	}
}

// TestRedactionDoesNotChangeJSON: the wire still carries the token, which the
// control plane needs to store.
func TestRedactionDoesNotChangeJSON(t *testing.T) {
	t.Parallel()
	h := helloWithSecret(t)
	b, err := json.Marshal(&h)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"token":"`+secretToken+`"`) {
		t.Errorf("the encoding lost the token: %s", b)
	}
	var back HelloRequest
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.Token != secretToken {
		t.Error("the token did not survive the round trip")
	}
}
