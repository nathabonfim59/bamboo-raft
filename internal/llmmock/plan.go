package llmmock

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"slices"
	"strings"
	"time"
)

// obj is a JSON object under construction. Encoding sorts its keys, so the
// output is stable.
type obj = map[string]any

// marshal encodes v as JSON with stable key order. The values built here
// are maps, slices, strings and numbers, so encoding cannot fail; on the
// impossible error it answers null.
func marshal(v any) []byte {
	b, err := json.Marshal(v, json.Deterministic(true))
	if err != nil {
		return []byte("null")
	}
	return b
}

// parsed is what the mock needs from a request, whatever its wire format.
type parsed struct {
	model        string
	stream       bool
	includeUsage bool
	tools        []offered
	toolResults  int
	lastUser     string
	// userTexts are the texts of every user message, oldest first.
	userTexts []string
}

// offered is a tool a request offers.
type offered struct {
	name string
	// kind is the Responses tool type; "" and "function" can be called.
	kind string
	// namespace is the Responses namespace tool (an MCP server) that holds
	// the function, or "".
	namespace string
	schema    map[string]any
}

// recorded is the tool's name in the record: a namespaced function is
// "namespace.name".
func (o offered) recorded() string {
	if o.namespace == "" {
		return o.name
	}
	return o.namespace + "." + o.name
}

// callable reports whether a step may call the tool.
func (o offered) callable() bool {
	return o.name != "" && (o.kind == "" || o.kind == "function")
}

// toolNames lists the names of the offered tools for the recorder.
func (p parsed) toolNames() []string {
	var names []string
	for _, t := range p.tools {
		if t.name != "" {
			names = append(names, t.recorded())
		}
	}
	return names
}

// reply is the answer chosen for a request.
type reply struct {
	step int
	// status is an HTTP error status to answer, or 0. text is then the
	// message.
	status int
	// text is the answer text when toolName is empty.
	text string
	// toolName and toolArgs (a JSON object) are the tool call to answer.
	toolName   string
	toolArgs   string
	chunks     int
	chunkDelay time.Duration
	sleep      time.Duration
	usage      tokens
	// toolNamespace is the namespace the called function is in (Responses), or "".
	toolNamespace string
}

// plan chooses the answer for a request: the step is the number of tool
// results it already carries.
func (s *Server) plan(p parsed) reply {
	i, st := stepAt(s.script.stepsFor(p.lastUser, p.userTexts), p.toolResults)
	rp := reply{
		step:       i,
		chunks:     max(st.Chunks, 1),
		chunkDelay: time.Duration(st.ChunkDelayMs) * time.Millisecond,
		sleep:      time.Duration(st.SleepMs) * time.Millisecond,
		usage:      defaultTokens().over(s.script.Usage).over(st.Usage),
	}
	switch {
	case st.Status != 0:
		rp.status = st.Status
		rp.text = st.Text
	case st.Tool != "" || st.Computer != "":
		name, args, ok := pickTool(p.tools, st)
		if ok {
			rp.toolName, rp.toolArgs = name, args
			rp.toolNamespace = namespaceOf(p.tools, name, st)
		} else {
			rp.text = cmp.Or(st.FallbackText, "no shell tool offered")
		}
	default:
		rp.text = st.Text
	}
	return rp
}

// shellNames are the tool names a "shell" step recognizes, compared without
// regard to case.
func shellNames() []string {
	return []string{"bash", "shell", "exec_command", "execute", "run_command", "terminal"}
}

// pickTool returns the tool a tool step calls and its arguments as a JSON
// object, or false when the request does not offer it.
func pickTool(tools []offered, st Step) (name, args string, ok bool) {
	if st.Computer != "" {
		for _, t := range tools {
			if t.callable() && t.isComputer(st.Computer) {
				return t.name, encodeObject(st.Input), true
			}
		}
		return "", "", false
	}
	if !strings.EqualFold(st.Tool, "shell") {
		for _, t := range tools {
			if t.callable() && t.name == st.Tool {
				return t.name, encodeObject(st.Input), true
			}
		}
		return "", "", false
	}
	names := shellNames()
	for _, t := range tools {
		if !t.callable() || !slices.ContainsFunc(names, func(n string) bool { return strings.EqualFold(n, t.name) }) {
			continue
		}
		if st.Input != nil {
			return t.name, encodeObject(st.Input), true
		}
		return t.name, encodeObject(shellInput(t.schema, st.Command)), true
	}
	return "", "", false
}

// isComputer reports whether the tool is the computer server's tool of that
// short name: by its own name, or, inside a namespace, by the namespace and
// the name joined with a dot or as they are.
func (o offered) isComputer(tool string) bool {
	if o.namespace == "" {
		return isComputerTool(o.name, tool)
	}
	return isComputerTool(o.namespace+"."+o.name, tool) || isComputerTool(o.namespace+o.name, tool)
}

// namespaceOf is the namespace of the offered function that pickTool chose for
// the step, or "".
func namespaceOf(tools []offered, name string, st Step) string {
	if st.Computer == "" {
		return ""
	}
	for _, t := range tools {
		if t.callable() && t.name == name && t.isComputer(st.Computer) {
			return t.namespace
		}
	}
	return ""
}

// isComputerTool reports whether name is tool of the computer MCP server as a
// harness spells it: "computer", a separator of one or two characters from
// "_", "/", ".", ":" and "-", and the tool's short name, optionally behind a
// prefix such as "mcp__". Case is ignored.
func isComputerTool(name, tool string) bool {
	rest, ok := strings.CutSuffix(strings.ToLower(name), strings.ToLower(tool))
	if !ok {
		return false
	}
	for _, n := range []int{2, 1} {
		if len(rest) < n+len("computer") {
			continue
		}
		sep := rest[len(rest)-n:]
		if strings.Trim(sep, "_/.:-") == "" && strings.HasSuffix(rest[:len(rest)-n], "computer") {
			return true
		}
	}
	return false
}

// shellInput builds the arguments that run command: the schema's command (or
// cmd) property gets it as a string, or as ["bash","-lc",command] when the
// property is an array. Without either property the argument is a string
// named command.
func shellInput(schema map[string]any, command string) obj {
	props, _ := schema["properties"].(map[string]any)
	for _, key := range []string{"command", "cmd"} {
		prop, present := props[key]
		if !present {
			continue
		}
		pm, _ := prop.(map[string]any)
		if schemaHasType(pm, "array") && !schemaHasType(pm, "string") {
			return obj{key: []any{"bash", "-lc", command}}
		}
		return obj{key: command}
	}
	return obj{"command": command}
}

// schemaHasType reports whether a JSON schema's type is, or lists, want.
func schemaHasType(schema map[string]any, want string) bool {
	switch typ := schema["type"].(type) {
	case string:
		return typ == want
	case []any:
		return slices.ContainsFunc(typ, func(v any) bool {
			s, _ := v.(string)
			return s == want
		})
	}
	return false
}

// encodeObject encodes tool arguments; nil is the empty object.
func encodeObject(m map[string]any) string {
	if m == nil {
		return "{}"
	}
	return string(marshal(m))
}

// split cuts s into n pieces on rune boundaries, the earlier ones one rune
// longer when it does not divide. It returns fewer pieces when s is short and
// none for an empty s.
func split(s string, n int) []string {
	runes := []rune(s)
	if len(runes) == 0 {
		return nil
	}
	n = max(1, min(n, len(runes)))
	size, extra := len(runes)/n, len(runes)%n
	out := make([]string, 0, n)
	pos := 0
	for i := range n {
		end := pos + size
		if i < extra {
			end++
		}
		out = append(out, string(runes[pos:end]))
		pos = end
	}
	return out
}

// sleepCtx waits d or until ctx ends, and reports whether the wait completed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// pacer spaces stream deltas: no wait before the first.
type pacer struct {
	ctx   context.Context
	delay time.Duration
	n     int
}

// wait blocks before the next delta and reports false when the request ended.
func (p *pacer) wait() bool {
	p.n++
	if p.n == 1 {
		return p.ctx.Err() == nil
	}
	return sleepCtx(p.ctx, p.delay)
}

// textOf joins the text of a message's content: a string as is, or the text
// members of an array of parts.
func textOf(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, part := range c {
			m, _ := part.(map[string]any)
			if text, ok := m["text"].(string); ok && text != "" {
				parts = append(parts, text)
			}
		}
		return strings.Join(parts, "\n")
	}
	return ""
}

// typeOf is the "type" member of a decoded JSON object, or "".
func typeOf(v any) string {
	m, _ := v.(map[string]any)
	s, _ := m["type"].(string)
	return s
}
