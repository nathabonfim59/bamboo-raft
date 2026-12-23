package lifecycle

// The error text of a setup script is the end of its output. It is shown to the
// account and stored, so what is a secret goes first. git's output is only read
// for a reason (cloneReason) and never kept.

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// setupTailBytes is how much of the end of an output is looked at, and
	// setupErrorBytes how much of it is kept after the cleaning.
	setupTailBytes  = 16 << 10
	setupErrorBytes = 2 << 10
	// minSecretBytes is the shortest value that is cut out: shorter ones are in
	// every text.
	minSecretBytes = 8
	removedSecret  = "[removed]"
)

// bashQuote matches a line in which bash quotes a line of the script, as after a
// syntax error: "bash: eval: line 3: `if then'".
var bashQuote = regexp.MustCompile("^[^\n]*: line [0-9]+: `")

// githubToken matches GitHub's tokens by their prefix.
var githubToken = regexp.MustCompile(`(?:gh[opsur]_|github_pat_)[A-Za-z0-9_.-]+`)

// userInfo matches the user info of a URL.
var userInfo = regexp.MustCompile(`([A-Za-z][A-Za-z0-9+.-]*://)[^\s/@]*@`)

// outputTail keeps the end of an output.
type outputTail struct {
	buf []byte
	cut bool
}

func (t *outputTail) add(p []byte) {
	t.buf = append(t.buf, p...)
	if over := len(t.buf) - setupTailBytes; over > 0 {
		t.buf, t.cut = slices.Delete(t.buf, 0, over), true
	}
}

// clean returns the end of the output without secrets, at most setupErrorBytes
// of valid UTF-8. values are those of the sandbox's variables and the script. No
// stored token is looked up for it: GitHub's are known by their shape. Lines that
// hold an authorization header, or in which bash quotes the script, go as a
// whole.
func (t *outputTail) clean(values []string) string {
	text := plainText(string(t.buf))
	if t.cut {
		// The start of the first line is gone, and half a secret matches nothing.
		_, text, _ = strings.Cut(text, "\n")
	}
	var kept []string
	for line := range strings.Lines(text) {
		if !strings.Contains(strings.ToLower(line), "authorization:") && !bashQuote.MatchString(line) {
			kept = append(kept, line)
		}
	}
	text = strings.Join(kept, "")
	for _, s := range secretForms(values) {
		text = strings.ReplaceAll(text, s, removedSecret)
	}
	text = githubToken.ReplaceAllString(text, removedSecret)
	text = strings.TrimSpace(userInfo.ReplaceAllString(text, "$1"))
	if over := len(text) - setupErrorBytes; over > 0 {
		for !utf8.RuneStart(text[over]) {
			over++
		}
		text = text[over:]
	}
	return text
}

// plainText makes s valid UTF-8 without control characters. A carriage return
// ends a line too, as in a progress display.
func plainText(s string) string {
	s = strings.ReplaceAll(strings.ReplaceAll(s, "\r\n", "\n"), "\r", "\n")
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, "\uFFFD"))
}

// secretForms are the values to cut out, the longest first, and each line of those
// that have several.
func secretForms(values []string) []string {
	var out []string
	for _, v := range values {
		v = plainText(v)
		for _, s := range append(strings.Split(v, "\n"), v) {
			if len(s) >= minSecretBytes {
				out = append(out, s)
			}
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(b), len(a)), strings.Compare(a, b))
	})
	return slices.Compact(out)
}
