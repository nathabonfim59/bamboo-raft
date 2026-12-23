package computeruse

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// content is one item of a tool result.
type content struct {
	Type     string `json:"type"`
	Text     string `json:"text,omitempty"`
	Data     string `json:"data,omitempty"`
	MimeType string `json:"mimeType,omitempty"`
}

// MarshalJSON writes the members of the item's type only: a text item
// always has its text, even an empty one.
func (c content) MarshalJSON() ([]byte, error) {
	if c.Type == "image" {
		return json.Marshal(struct {
			Type     string `json:"type"`
			Data     string `json:"data"`
			MimeType string `json:"mimeType"`
		}{c.Type, c.Data, c.MimeType})
	}
	return json.Marshal(struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}{c.Type, c.Text})
}

// toolResult is the result of tools/call.
type toolResult struct {
	Content []content `json:"content"`
	IsError bool      `json:"isError,omitzero"`
}

// toolFunc runs a tool on its raw arguments.
type toolFunc func(ctx context.Context, s *Server, args jsontext.Value) ([]content, error)

// tool is one tool of the server.
type tool struct {
	name    string
	desc    string
	schema  string // the input JSON schema
	display bool   // needs the X display (started on demand)
	run     toolFunc
}

// toolInfo is a tool as tools/list describes it.
type toolInfo struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema jsontext.Value `json:"inputSchema"`
}

func toolList() []toolInfo {
	out := make([]toolInfo, 0, len(tools))
	for _, t := range tools {
		out = append(out, toolInfo{t.name, t.desc, jsontext.Value(t.schema)})
	}
	return out
}

func toolByName(name string) (tool, bool) {
	for _, t := range tools {
		if t.name == name {
			return t, true
		}
	}
	return tool{}, false
}

// toolError is a failure the model should see as is: a bad argument, a
// missing window. Other errors are shown with the tool's name.
type toolError struct{ msg string }

func (e *toolError) Error() string { return e.msg }

func badArg(format string, a ...any) error { return &toolError{fmt.Sprintf(format, a...)} }

// callTool runs t; every failure becomes an MCP tool error (isError with a
// text), never a protocol error or a crash.
func (s *Server) callTool(ctx context.Context, t tool, args jsontext.Value) (res *toolResult) {
	defer func() {
		if r := recover(); r != nil {
			s.log.Error("computer: a tool panicked", "tool", t.name, "panic", fmt.Sprint(r))
			res = &toolResult{Content: []content{{Type: "text", Text: t.name + ": internal error"}}, IsError: true}
		}
	}()
	s.toolMu.Lock()
	defer s.toolMu.Unlock()
	if ctx.Err() != nil {
		return &toolResult{Content: []content{{Type: "text", Text: t.name + ": canceled"}}, IsError: true}
	}
	if t.display {
		if err := s.ensureDisplay(ctx); err != nil {
			return &toolResult{Content: []content{{Type: "text", Text: t.name + ": " + err.Error()}}, IsError: true}
		}
	}
	out, err := t.run(ctx, s, args)
	if err != nil {
		s.log.Info("computer: tool failed", "tool", t.name)
		return &toolResult{Content: []content{{Type: "text", Text: t.name + ": " + err.Error()}}, IsError: true}
	}
	return &toolResult{Content: out}
}

// decodeArgs decodes a tool's arguments strictly: unknown members are
// refused. Absent arguments are an empty object.
func decodeArgs[T any](raw jsontext.Value) (T, error) {
	var v T
	if len(raw) == 0 || string(raw) == "null" {
		raw = jsontext.Value("{}")
	}
	if raw.Kind() != '{' {
		return v, badArg("arguments must be a JSON object")
	}
	if err := json.Unmarshal(raw, &v, json.RejectUnknownMembers(true)); err != nil {
		return v, badArg("invalid arguments: %s", truncate(err.Error(), 200))
	}
	return v, nil
}

func textJSON(v any) []content {
	b, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return []content{{Type: "text", Text: "{}"}}
	}
	return []content{{Type: "text", Text: string(b)}}
}

func imageContent(png []byte) content {
	return content{Type: "image", Data: base64.StdEncoding.EncodeToString(png), MimeType: "image/png"}
}

// Limits on what the model sends.
const (
	maxTypeText  = 8 << 10 // type_text, in bytes
	maxClipboard = 1 << 20 // clipboard_write, in bytes
	maxArgs      = 32      // launch_app arguments
	maxArgLen    = 4 << 10 // one launch_app argument
	maxKeys      = 6       // keys of one hotkey
	maxScroll    = 50      // scroll amount
)

// checkText refuses text that cannot travel as one argv string: invalid
// UTF-8, a NUL, or over limit bytes.
func checkText(name, text string, limit int) error {
	switch {
	case len(text) > limit:
		return badArg("%s is over %d bytes", name, limit)
	case !utf8.ValidString(text):
		return badArg("%s is not valid UTF-8", name)
	case strings.ContainsRune(text, 0):
		return badArg("%s holds a NUL character", name)
	}
	return nil
}

var (
	windowIDRe = regexp.MustCompile(`^0x[0-9a-fA-F]{1,8}$`)
	keyNameRe  = regexp.MustCompile(`^[A-Za-z0-9_]{1,32}$`)
	appNameRe  = regexp.MustCompile(`^[A-Za-z0-9._+-]{1,64}$`)
)

func checkWindowID(id *string) (string, error) {
	if id == nil {
		return "", badArg("window_id is required")
	}
	if !windowIDRe.MatchString(*id) {
		return "", badArg("window_id must be a hexadecimal X window id such as 0x01e00003 (see list_windows)")
	}
	return strings.ToLower(*id), nil
}

// keyAliases maps friendly key names to X keysyms.
var keyAliases = map[string]string{
	"cmd": "super", "command": "super", "meta": "super", "win": "super", "windows": "super",
	"control": "ctrl", "option": "alt", "opt": "alt",
	"enter": "Return", "return": "Return", "esc": "Escape", "escape": "Escape",
	"tab": "Tab", "space": "space", "backspace": "BackSpace", "delete": "Delete", "del": "Delete",
	"up": "Up", "down": "Down", "left": "Left", "right": "Right",
	"home": "Home", "end": "End", "pageup": "Page_Up", "pagedown": "Page_Down", "insert": "Insert",
}

// keysym normalizes one key name.
func keysym(k string) (string, error) {
	if !keyNameRe.MatchString(k) {
		return "", badArg("key %q is not a key name (letters, digits and _ only, such as Return, ctrl, F5)", truncate(k, 40))
	}
	if a, ok := keyAliases[strings.ToLower(k)]; ok {
		return a, nil
	}
	return k, nil
}

// keyCombo checks "ctrl+shift+t" style text and returns it with aliases
// applied.
func keyCombo(spec string) (string, error) {
	parts := strings.Split(spec, "+")
	if len(parts) > maxKeys {
		return "", badArg("at most %d keys at once", maxKeys)
	}
	for i, p := range parts {
		k, err := keysym(p)
		if err != nil {
			return "", err
		}
		parts[i] = k
	}
	return strings.Join(parts, "+"), nil
}

// The schemas below are plain JSON Schema objects: no combinators at the
// top level, which some model APIs refuse.
const (
	schemaNone   = `{"type":"object","properties":{},"additionalProperties":false}`
	schemaXY     = `{"type":"object","properties":{"x":{"type":"integer","description":"x in screenshot space"},"y":{"type":"integer","description":"y in screenshot space"}},"required":["x","y"],"additionalProperties":false}`
	schemaWindow = `{"type":"object","properties":{"window_id":{"type":"string","description":"X window id from list_windows, such as 0x01e00003"}},"required":["window_id"],"additionalProperties":false}`
)

// tools is every tool, in the order tools/list gives them.
var tools = []tool{
	// Look.
	{name: "get_screen_size", display: true, run: toolScreenSize, schema: schemaNone,
		desc: "Size of the screenshot space every coordinate uses (width, height), and the real screen size."},
	{name: "get_desktop_state", display: true, run: toolDesktopState, schema: schemaNone,
		desc: "Screenshot of the whole desktop (PNG, long side at most 1568 px) and the list of windows, in screenshot coordinates."},
	{name: "get_window_state", display: true, run: toolWindowState, schema: schemaWindow,
		desc: "Screenshot of one window (cropped from the screen at the desktop screenshot's scale) and its title and frame in screenshot coordinates."},
	{name: "list_windows", display: true, run: toolListWindows, schema: schemaNone,
		desc: "Windows on the desktop: id, title, process id and frame in screenshot coordinates."},
	{name: "list_apps", display: true, run: toolListApps, schema: schemaNone,
		desc: "Running apps that have windows: process id, name and their window ids."},
	// Point and type.
	{name: "click", display: true, run: toolClick, desc: "Click at (x, y) in screenshot space.",
		schema: `{"type":"object","properties":{"x":{"type":"integer","description":"x in screenshot space"},"y":{"type":"integer","description":"y in screenshot space"},"button":{"type":"string","enum":["left","middle","right"],"description":"default left"}},"required":["x","y"],"additionalProperties":false}`},
	{name: "double_click", display: true, run: toolDoubleClick, schema: schemaXY,
		desc: "Double-click with the left button at (x, y) in screenshot space."},
	{name: "right_click", display: true, run: toolRightClick, schema: schemaXY,
		desc: "Click with the right button at (x, y) in screenshot space."},
	{name: "drag", display: true, run: toolDrag, desc: "Press the left button at (from_x, from_y), move to (to_x, to_y) and release, in screenshot space.",
		schema: `{"type":"object","properties":{"from_x":{"type":"integer"},"from_y":{"type":"integer"},"to_x":{"type":"integer"},"to_y":{"type":"integer"}},"required":["from_x","from_y","to_x","to_y"],"additionalProperties":false}`},
	{name: "scroll", display: true, run: toolScroll, desc: "Scroll at (x, y) in screenshot space.",
		schema: `{"type":"object","properties":{"x":{"type":"integer"},"y":{"type":"integer"},"direction":{"type":"string","enum":["up","down","left","right"]},"amount":{"type":"integer","minimum":1,"maximum":50,"description":"wheel steps, default 3"}},"required":["x","y","direction"],"additionalProperties":false}`},
	{name: "move_cursor", display: true, run: toolMoveCursor, schema: schemaXY,
		desc: "Move the pointer to (x, y) in screenshot space."},
	{name: "type_text", display: true, run: toolTypeText, desc: "Type text into the focused window, as keystrokes (at most 8 KiB).",
		schema: `{"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}`},
	{name: "press_key", display: true, run: toolPressKey, desc: "Press a key or a combination written with +, such as Return, Escape, F5 or ctrl+l.",
		schema: `{"type":"object","properties":{"key":{"type":"string"},"repeat":{"type":"integer","minimum":1,"maximum":50,"description":"default 1"}},"required":["key"],"additionalProperties":false}`},
	{name: "hotkey", display: true, run: toolHotkey, desc: "Press keys together, such as [\"ctrl\", \"shift\", \"t\"].",
		schema: `{"type":"object","properties":{"keys":{"type":"array","items":{"type":"string"},"minItems":1,"maxItems":6}},"required":["keys"],"additionalProperties":false}`},
	// Apps and windows.
	{name: "launch_app", display: true, run: toolLaunchApp, desc: "Start a program on the desktop (a command name on PATH or an absolute path, with arguments; no shell). Returns its process id.",
		schema: `{"type":"object","properties":{"app":{"type":"string","description":"such as chromium, xterm"},"args":{"type":"array","items":{"type":"string"},"maxItems":32}},"required":["app"],"additionalProperties":false}`},
	{name: "kill_app", display: false, run: toolKillApp, desc: "End a program of this user by process id or by exact process name (SIGTERM).",
		schema: `{"type":"object","properties":{"pid":{"type":"integer"},"name":{"type":"string"}},"additionalProperties":false}`},
	{name: "bring_to_front", display: true, run: toolBringToFront, schema: schemaWindow,
		desc: "Raise and focus a window."},
	{name: "set_window_frame", display: true, run: toolSetWindowFrame, desc: "Move and resize a window, in screenshot coordinates.",
		schema: `{"type":"object","properties":{"window_id":{"type":"string"},"x":{"type":"integer"},"y":{"type":"integer"},"width":{"type":"integer","minimum":1},"height":{"type":"integer","minimum":1}},"required":["window_id","x","y","width","height"],"additionalProperties":false}`},
	// Browser over CDP.
	{name: "browser_navigate", run: toolBrowserNavigate, desc: "Open a URL (http, https or about:blank) in Chromium's current tab, starting Chromium if needed, and wait for the page to load.",
		schema: `{"type":"object","properties":{"url":{"type":"string"}},"required":["url"],"additionalProperties":false}`},
	{name: "browser_click", run: toolBrowserClick, desc: "Click the first element that matches a CSS selector in Chromium's current tab.",
		schema: `{"type":"object","properties":{"selector":{"type":"string"}},"required":["selector"],"additionalProperties":false}`},
	{name: "browser_type", run: toolBrowserType, desc: "Focus the element that matches a CSS selector and type text into it; clear empties it first, submit presses Enter after.",
		schema: `{"type":"object","properties":{"selector":{"type":"string"},"text":{"type":"string"},"clear":{"type":"boolean"},"submit":{"type":"boolean"}},"required":["selector","text"],"additionalProperties":false}`},
	{name: "get_browser_state", run: toolBrowserState, schema: schemaNone,
		desc: "Chromium's current tab (URL, title, load state, visible text up to 20000 characters) and its open tabs."},
	// Clipboard.
	{name: "clipboard_read", display: true, run: toolClipboardRead, schema: schemaNone,
		desc: "Text on the desktop's clipboard."},
	{name: "clipboard_write", display: true, run: toolClipboardWrite, desc: "Put text on the desktop's clipboard (at most 1 MiB).",
		schema: `{"type":"object","properties":{"text":{"type":"string"}},"required":["text"],"additionalProperties":false}`},
}
