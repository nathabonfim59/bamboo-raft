package llmmock

import (
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// Script says what the mock answers. See the package documentation.
type Script struct {
	// Steps answer when no entry of Scripts applies.
	Steps []Step `json:"steps,omitempty"`
	// Scripts are alternatives chosen by the last user message.
	Scripts []Variant `json:"scripts,omitempty"`
	// Usage sets token counts for every step that does not set its own.
	Usage *Usage `json:"usage,omitempty"`
	// MatchAnyUser lets a Match also hit an earlier user message when the
	// last one holds no entry's Match: for a harness that adds a user message
	// of its own after the prompt. The latest message with a hit wins.
	MatchAnyUser bool `json:"matchAnyUser,omitempty"`
}

// Variant is one entry of [Script.Scripts].
type Variant struct {
	// Match is a substring of the last user message's text. An entry
	// without Match is the default.
	Match string `json:"match,omitempty"`
	// Steps answer, chosen by the number of tool results in the request.
	Steps []Step `json:"steps"`
}

// Step is one answer. A step is a tool call when Tool is set, an error when
// Status is set, and text otherwise.
type Step struct {
	// Text is the answer text (or an error's message when Status is set).
	Text string `json:"text,omitempty"`
	// Chunks is how many stream deltas the text, or a tool call's
	// arguments, are split into; 0 means 1.
	Chunks int `json:"chunks,omitempty"`
	// ChunkDelayMs is the wait between stream deltas.
	ChunkDelayMs int `json:"chunkDelayMs,omitempty"`
	// Tool is "shell" or the exact name of an offered tool.
	Tool string `json:"tool,omitempty"`
	// Computer is the short name of a tool of the "computer" MCP server
	// (get_screen_size, type_text, ...): the step calls the first offered tool
	// whose name is that, after "computer" and a one or two character
	// separator (mcp__computer__x, computer__x, computer_x, computer/x).
	// Input holds its arguments. It excludes Tool.
	Computer string `json:"computer,omitempty"`
	// Command is what a "shell" step runs.
	Command string `json:"command,omitempty"`
	// Input is the arguments of an exact-name tool step, used as is.
	Input map[string]any `json:"input,omitempty"`
	// FallbackText answers when the tool is not offered.
	FallbackText string `json:"fallbackText,omitempty"`
	// SleepMs delays the start of the answer.
	SleepMs int `json:"sleepMs,omitempty"`
	// Status answers this HTTP error status instead (400 to 599).
	Status int `json:"status,omitempty"`
	// Usage overrides the script's token counts for this step.
	Usage *Usage `json:"usage,omitempty"`
}

// Usage sets token counts. A field left out keeps the value of the level
// above (script, then the defaults: input 100, output 20, cache 0).
type Usage struct {
	// Input is the non-cached input tokens.
	Input *int `json:"input,omitempty"`
	// Output is the output tokens.
	Output *int `json:"output,omitempty"`
	// CacheRead is the input tokens read from a cache.
	CacheRead *int `json:"cacheRead,omitempty"`
	// CacheWrite is the input tokens written to a cache.
	CacheWrite *int `json:"cacheWrite,omitempty"`
}

// tokens is a resolved [Usage].
type tokens struct {
	input, output, cacheRead, cacheWrite int
}

// defaultTokens are the counts when a script says nothing.
func defaultTokens() tokens {
	return tokens{input: 100, output: 20}
}

// over applies u on top of t.
func (t tokens) over(u *Usage) tokens {
	if u == nil {
		return t
	}
	if u.Input != nil {
		t.input = *u.Input
	}
	if u.Output != nil {
		t.output = *u.Output
	}
	if u.CacheRead != nil {
		t.cacheRead = *u.CacheRead
	}
	if u.CacheWrite != nil {
		t.cacheWrite = *u.CacheWrite
	}
	return t
}

// ParseScript decodes and validates a script. Unknown members are an error,
// so a typo does not silently change a test.
func ParseScript(data []byte) (Script, error) {
	var sc Script
	if err := json.Unmarshal(data, &sc, json.RejectUnknownMembers(true)); err != nil {
		return Script{}, fmt.Errorf("llmmock: parse script: %w", err)
	}
	if err := sc.Validate(); err != nil {
		return Script{}, err
	}
	return sc, nil
}

// LoadScript reads a script file with [ParseScript].
func LoadScript(path string) (Script, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Script{}, fmt.Errorf("llmmock: read script: %w", err)
	}
	return ParseScript(data)
}

// Validate reports the first thing wrong with the script: a negative count
// or delay, a status that is not an error, or a step that is both text and a
// tool call.
func (sc Script) Validate() error {
	if err := sc.Usage.validate(); err != nil {
		return fmt.Errorf("llmmock: script usage: %w", err)
	}
	if err := validateSteps("steps", sc.Steps); err != nil {
		return err
	}
	for i, v := range sc.Scripts {
		if err := validateSteps(fmt.Sprintf("scripts[%d].steps", i), v.Steps); err != nil {
			return err
		}
	}
	return nil
}

func validateSteps(where string, steps []Step) error {
	for i, st := range steps {
		if err := st.validate(); err != nil {
			return fmt.Errorf("llmmock: %s[%d]: %w", where, i, err)
		}
	}
	return nil
}

func (st Step) validate() error {
	switch {
	case st.Chunks < 0 || st.ChunkDelayMs < 0 || st.SleepMs < 0:
		return errors.New("negative chunks or delay")
	case st.Status != 0 && (st.Status < 400 || st.Status > 599):
		return fmt.Errorf("status %d is not an error status", st.Status)
	case st.Status != 0 && st.Tool != "":
		return errors.New("a step is either an error or a tool call")
	case st.Tool != "" && st.Computer != "":
		return errors.New("a step names a tool or a computer tool, not both")
	case (st.Tool != "" || st.Computer != "") && st.Text != "":
		return errors.New("a step is either text or a tool call (use fallbackText)")
	case st.Status != 0 && st.Computer != "":
		return errors.New("a step is either an error or a tool call")
	}
	if err := st.Usage.validate(); err != nil {
		return fmt.Errorf("usage: %w", err)
	}
	return nil
}

func (u *Usage) validate() error {
	if u == nil {
		return nil
	}
	for _, n := range []*int{u.Input, u.Output, u.CacheRead, u.CacheWrite} {
		if n != nil && *n < 0 {
			return errors.New("negative token count")
		}
	}
	return nil
}

// steps picks the step list for a request whose last user message says
// lastUser.
func (sc Script) steps(lastUser string) []Step {
	return sc.stepsFor(lastUser, nil)
}

// stepsFor is steps with the texts of every user message, oldest first, for
// [Script.MatchAnyUser].
func (sc Script) stepsFor(lastUser string, users []string) []Step {
	if v, ok := sc.matching(lastUser); ok {
		return v.Steps
	}
	if sc.MatchAnyUser {
		for _, text := range slices.Backward(users) {
			if v, ok := sc.matching(text); ok {
				return v.Steps
			}
		}
	}
	for _, v := range sc.Scripts {
		if v.Match == "" {
			return v.Steps
		}
	}
	return sc.Steps
}

// matching returns the first entry whose Match occurs in text.
func (sc Script) matching(text string) (Variant, bool) {
	for _, v := range sc.Scripts {
		if v.Match != "" && strings.Contains(text, v.Match) {
			return v, true
		}
	}
	return Variant{}, false
}

// stepAt returns the step for a conversation with n tool results and its
// index. An empty list answers a plain "ok".
func stepAt(steps []Step, n int) (int, Step) {
	if len(steps) == 0 {
		return 0, Step{Text: "ok"}
	}
	i := min(max(n, 0), len(steps)-1)
	return i, steps[i]
}
