package environments

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// The reasons of a [ParseError]. They are fixed texts: a reason never carries a
// piece of the line.
const (
	ReasonInvalidName    = "invalid variable name"
	ReasonMissingEquals  = "missing ="
	ReasonUnterminated   = "unterminated quoted value"
	ReasonTextAfterQuote = "text after the closing quote"
	ReasonUnknownEscape  = "unknown escape sequence"
)

// ParseError is a dotenv text that does not parse.
type ParseError struct {
	// Line is the 1-based line of the problem: where the statement starts, or,
	// for an unknown escape or text after a closing quote, where that is.
	Line int
	// Reason is one of the Reason constants.
	Reason string
}

// Error returns the line and the reason.
func (e *ParseError) Error() string {
	return fmt.Sprintf("environments: dotenv line %d: %s", e.Line, e.Reason)
}

// Errors of the edits.
var (
	// ErrVarNotFound means [RemoveVar] found no assignment of the name.
	ErrVarNotFound = errors.New("environments: variable not found")
	// ErrInvalidVarName means a name outside [A-Za-z_][A-Za-z0-9_]*.
	ErrInvalidVarName = errors.New("environments: invalid variable name")
	// ErrInvalidVarValue means a value with a NUL byte or bytes that are not
	// UTF-8.
	ErrInvalidVarValue = errors.New("environments: invalid variable value")
)

const bom = "\uFEFF"

// assignment is one statement of a dotenv text and where it lies.
type assignment struct {
	name, value string
	// start is the first byte of the statement's first line, content the end of
	// its last line without the line end, end the first byte of the next line.
	start, content, end int
}

// isBlank reports a space or a tab.
func isBlank(c byte) bool { return c == ' ' || c == '\t' }

func isNameStart(c byte) bool {
	return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

func isNameByte(c byte) bool { return isNameStart(c) || c >= '0' && c <= '9' }

// ValidVarName reports whether name matches [A-Za-z_][A-Za-z0-9_]*.
func ValidVarName(name string) bool {
	if name == "" || !isNameStart(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		if !isNameByte(name[i]) {
			return false
		}
	}
	return true
}

// lineBounds returns where the line that starts at pos ends: content is the end
// of its text without the line end (LF or CRLF), next the start of the next
// line.
func lineBounds(text string, pos int) (content, next int) {
	i := strings.IndexByte(text[pos:], '\n')
	if i < 0 {
		// The last line may end with a CR alone; appending an LF to it must not
		// change what it says.
		if strings.HasSuffix(text, "\r") && len(text) > pos {
			return len(text) - 1, len(text)
		}
		return len(text), len(text)
	}
	e := pos + i
	content = e
	if e > pos && text[e-1] == '\r' {
		content = e - 1
	}
	return content, e + 1
}

// scan reads the statements of text in order.
func scan(text string) ([]assignment, error) {
	var out []assignment
	pos := 0
	if strings.HasPrefix(text, bom) {
		pos = len(bom)
	}
	line := 1
	for pos < len(text) {
		ce, next := lineBounds(text, pos)
		i := pos
		for i < ce && isBlank(text[i]) {
			i++
		}
		if i == ce || text[i] == '#' {
			pos = next
			line++
			continue
		}
		// "export" is a keyword only when blanks and a name follow it.
		if rest := text[i:ce]; strings.HasPrefix(rest, "export") && len(rest) > len("export") && isBlank(rest[len("export")]) {
			j := i + len("export")
			for j < ce && isBlank(text[j]) {
				j++
			}
			if j < ce && isNameStart(text[j]) {
				i = j
			}
		}
		nameStart := i
		for i < ce && isNameByte(text[i]) {
			i++
		}
		name := text[nameStart:i]
		if name == "" || !isNameStart(name[0]) {
			return nil, &ParseError{Line: line, Reason: ReasonInvalidName}
		}
		for i < ce && isBlank(text[i]) {
			i++
		}
		if i >= ce || text[i] != '=' {
			if strings.IndexByte(text[pos:ce], '=') >= 0 {
				return nil, &ParseError{Line: line, Reason: ReasonInvalidName}
			}
			return nil, &ParseError{Line: line, Reason: ReasonMissingEquals}
		}
		afterEq := i + 1
		k := afterEq
		for k < ce && isBlank(text[k]) {
			k++
		}

		a := assignment{name: name, start: pos}
		switch {
		case k < ce && text[k] == '\'':
			closing := strings.IndexByte(text[k+1:], '\'')
			if closing < 0 {
				return nil, &ParseError{Line: line, Reason: ReasonUnterminated}
			}
			a.value = text[k+1 : k+1+closing]
			if err := finishQuoted(text, k+1+closing+1, &a, line+strings.Count(text[pos:k+1+closing+1], "\n")); err != nil {
				return nil, err
			}
		case k < ce && text[k] == '"':
			value, after, escLine, reason := parseDoubleQuoted(text, k+1, line)
			if reason != "" {
				return nil, &ParseError{Line: escLine, Reason: reason}
			}
			a.value = value
			if err := finishQuoted(text, after, &a, line+strings.Count(text[pos:after], "\n")); err != nil {
				return nil, err
			}
		default:
			rest := text[afterEq:ce]
			for j := 0; j+1 < len(rest); j++ {
				if isBlank(rest[j]) && rest[j+1] == '#' {
					rest = rest[:j]
					break
				}
			}
			a.value = strings.Trim(rest, " \t")
			a.content, a.end = ce, next
		}
		line += strings.Count(text[pos:a.end], "\n")
		out = append(out, a)
		pos = a.end
	}
	return out, nil
}

// finishQuoted checks what follows a closing quote (at text[after], on line
// line) and sets the end of the statement.
func finishQuoted(text string, after int, a *assignment, line int) error {
	ce, next := lineBounds(text, after)
	tail := text[after:ce]
	trimmed := strings.TrimLeft(tail, " \t")
	if trimmed != "" && (trimmed[0] != '#' || len(trimmed) == len(tail)) {
		return &ParseError{Line: line, Reason: ReasonTextAfterQuote}
	}
	a.content, a.end = ce, next
	return nil
}

// parseDoubleQuoted reads a double-quoted value that starts at text[from]. It
// returns the value and the index after the closing quote, or a reason and the
// line it applies to.
func parseDoubleQuoted(text string, from, line int) (value string, after, errLine int, reason string) {
	var b strings.Builder
	for i := from; i < len(text); i++ {
		switch c := text[i]; c {
		case '"':
			return b.String(), i + 1, 0, ""
		case '\\':
			if i+1 >= len(text) {
				return "", 0, line, ReasonUnterminated
			}
			i++
			switch text[i] {
			case 'n':
				b.WriteByte('\n')
			case 'r':
				b.WriteByte('\r')
			case 't':
				b.WriteByte('\t')
			case '"', '\\', '$':
				b.WriteByte(text[i])
			default:
				return "", 0, line + strings.Count(text[from:i], "\n"), ReasonUnknownEscape
			}
		default:
			b.WriteByte(c)
		}
	}
	return "", 0, line, ReasonUnterminated
}

// Parse reads the variables of a dotenv text; the package comment has the rules.
// The result holds each name once, with the value of its last assignment. The
// error is a *[ParseError].
func Parse(text string) (map[string]string, error) {
	as, err := scan(text)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(as))
	for _, a := range as {
		out[a.name] = a.value
	}
	return out, nil
}

// checkVarValue refuses what no variable of a sandbox can hold.
func checkVarValue(value string) error {
	if strings.IndexByte(value, 0) >= 0 || !utf8.ValidString(value) {
		return ErrInvalidVarValue
	}
	return nil
}

// needsQuotes reports whether value cannot be written unquoted.
func needsQuotes(value string) bool {
	if value == "" {
		return false
	}
	if isBlank(value[0]) || isBlank(value[len(value)-1]) || value[0] == '\'' || value[0] == '"' {
		return true
	}
	for i := 0; i < len(value); i++ {
		switch c := value[i]; {
		case c == '\n' || c == '\r':
			return true
		case isBlank(c) && i+1 < len(value) && value[i+1] == '#':
			return true
		}
	}
	return false
}

// encodeValue writes value so that [Parse] reads it back unchanged.
func encodeValue(value string) string {
	if !needsQuotes(value) {
		return value
	}
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(value); i++ {
		switch c := value[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// lineEnding is the line end the text uses at its end: CRLF or LF.
func lineEnding(text string) string {
	if i := strings.LastIndexByte(text, '\n'); i > 0 && text[i-1] == '\r' {
		return "\r\n"
	}
	return "\n"
}

// SetVar returns text with name set to value and nothing else changed: it
// replaces the last assignment of the name with NAME=VALUE (keeping the line
// end) and deletes the earlier ones, or appends a line. Parsing the result gives
// value for name and the same values as before for every other name. The error
// is [ErrInvalidVarName], [ErrInvalidVarValue] or the *[ParseError] of a text
// that does not parse.
func SetVar(text, name, value string) (string, error) {
	if !ValidVarName(name) {
		return "", ErrInvalidVarName
	}
	if err := checkVarValue(value); err != nil {
		return "", err
	}
	as, err := scan(text)
	if err != nil {
		return "", err
	}
	statement := name + "=" + encodeValue(value)

	last := -1
	for i, a := range as {
		if a.name == name {
			last = i
		}
	}
	if last < 0 {
		eol := lineEnding(text)
		switch {
		case strings.HasSuffix(text, "\r"):
			text += "\n"
		case len(text) > 0 && text != bom && !strings.HasSuffix(text, "\n"):
			text += eol
		}
		return text + statement + eol, nil
	}
	var b strings.Builder
	pos := 0
	for i, a := range as {
		if a.name != name {
			continue
		}
		b.WriteString(text[pos:a.start])
		if i == last {
			b.WriteString(statement)
			pos = a.content
		} else {
			pos = a.end
		}
	}
	b.WriteString(text[pos:])
	return b.String(), nil
}

// RemoveVar returns text without any assignment of name, every other byte as it
// was. It returns [ErrVarNotFound] when there is none, and the *[ParseError] of
// a text that does not parse.
func RemoveVar(text, name string) (string, error) {
	as, err := scan(text)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	pos, found := 0, false
	for _, a := range as {
		if a.name != name {
			continue
		}
		found = true
		b.WriteString(text[pos:a.start])
		pos = a.end
	}
	if !found {
		return "", ErrVarNotFound
	}
	b.WriteString(text[pos:])
	return b.String(), nil
}
