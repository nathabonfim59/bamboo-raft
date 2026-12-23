package cli

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// escapeControl returns s fit to print on a terminal. A command line, a working
// directory or a process name is the sandbox user's data and may hold terminal
// escape sequences that move the cursor, retitle the window or hide text, so
// every control character is written as an escape: \n \r \t for the common ones,
// \xNN for the other C0 controls, DEL and bytes that are not UTF-8, and \u{N}
// for C1 controls, line and paragraph separators and the bidirectional
// overrides. keepNewlines leaves "\n" as it is, for a block of text that is
// printed on lines of its own.
func escapeControl(s string, keepNewlines bool) string {
	clean := true
	for _, r := range s {
		if r == utf8.RuneError || mustEscape(r, keepNewlines) {
			clean = false
			break
		}
	}
	if clean {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size <= 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case r == '\n' && keepNewlines:
			b.WriteByte('\n')
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case mustEscape(r, keepNewlines):
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\x%02x`, r)
			} else {
				fmt.Fprintf(&b, `\u{%x}`, r)
			}
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// mustEscape reports whether r is not printed as it is.
func mustEscape(r rune, keepNewlines bool) bool {
	switch {
	case r == '\n':
		return !keepNewlines
	case r == ' ', r == ' ':
		return true
	case r >= 0x202a && r <= 0x202e, r >= 0x2066 && r <= 0x2069:
		// Bidirectional embeddings, overrides and isolates reorder what follows.
		return true
	}
	return unicode.IsControl(r)
}

// cutRunes returns s cut to at most n runes, with an ellipsis when it was cut.
func cutRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	runes := []rune(s)
	return string(runes[:n]) + "…"
}

// firstLine returns the text before the first newline, and whether there was more.
func firstLine(s string) (string, bool) {
	line, _, more := strings.Cut(s, "\n")
	return line, more
}
