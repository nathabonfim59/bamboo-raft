package environments_test

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// planted is a value no error of the package may contain.
const planted = "PLANTED-dotenv-VALUE-7f3a"

func TestParse(t *testing.T) {
	cases := []struct {
		name string
		text string
		want map[string]string
	}{
		{"empty", "", map[string]string{}},
		{"simple", "A=1\nB=2", map[string]string{"A": "1", "B": "2"}},
		{"export", "export A=1\nexport  B = 2\n", map[string]string{"A": "1", "B": "2"}},
		{"export as a name", "export=1\n", map[string]string{"export": "1"}},
		{"export as a name with blanks", "export = 1\n", map[string]string{"export": "1"}},
		{"export tab", "export\tA=1\n", map[string]string{"A": "1"}},
		{"blank lines and comments", "\n# c\n  # c2\n\t\nA=1\n   \n", map[string]string{"A": "1"}},
		{"crlf", "A=1\r\nB=2\r\n\r\n# c\r\n", map[string]string{"A": "1", "B": "2"}},
		{"bom", "\xEF\xBB\xBFA=1\n", map[string]string{"A": "1"}},
		{"bom crlf", "\xEF\xBB\xBFA=1\r\nB=2", map[string]string{"A": "1", "B": "2"}},
		{"trimmed", "A=  hi there \t\n", map[string]string{"A": "hi there"}},
		{"comment after blank", "A=b # c\nB=c\t# d\n", map[string]string{"A": "b", "B": "c"}},
		{"hash without blank", "A=b#c\nB=#x\n", map[string]string{"A": "b#c", "B": "#x"}},
		{"empty with comment", "A= # c\nB=\nC=   \n", map[string]string{"A": "", "B": "", "C": ""}},
		{"quotes in the middle", "A=it's \"fine\"\nB=a\\nb\n", map[string]string{"A": `it's "fine"`, "B": `a\nb`}},
		{"single quotes are literal", `A='a\nb $X "q" \'` + "\n", map[string]string{"A": `a\nb $X "q" \`}},
		{"single quotes span lines", "A='l1\nl2 # not a comment'\nB=1\n", map[string]string{"A": "l1\nl2 # not a comment", "B": "1"}},
		{"single quotes keep crlf", "A='l1\r\nl2'\r\nB=1\r\n", map[string]string{"A": "l1\r\nl2", "B": "1"}},
		{"double quotes escapes", `A="a\nb\tc\rd\"e\\f\$g"` + "\n", map[string]string{"A": "a\nb\tc\rd\"e\\f$g"}},
		{"double quotes span lines", "A=\"l1\nl2\"\nB=1\n", map[string]string{"A": "l1\nl2", "B": "1"}},
		{"double quotes hold a hash", "A=\"x # y\"\n", map[string]string{"A": "x # y"}},
		{"quoted after blanks", "A=   'x'\nB=\t\"y\"\n", map[string]string{"A": "x", "B": "y"}},
		{"comment after a quote", "A=\"x\" # c\nB='y'   \nC='z'\t# c\n", map[string]string{"A": "x", "B": "y", "C": "z"}},
		{"no expansion", "A=$B\nB=${A}x\nC=\"$A\"\n", map[string]string{"A": "$B", "B": "${A}x", "C": "$A"}},
		{"last wins", "A=1\nB=2\nA=3\n", map[string]string{"A": "3", "B": "2"}},
		{"blank before name", "  \tA=1\n", map[string]string{"A": "1"}},
		{"cr alone ends the last line", "A=b\r", map[string]string{"A": "b"}},
		{"lone cr is a character", "A=b\rc\n", map[string]string{"A": "b\rc"}},
		{"nonascii", "A=héllo ✓\n", map[string]string{"A": "héllo ✓"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := environments.Parse(tc.text)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Fatalf("Parse = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	cases := []struct {
		name   string
		text   string
		line   int
		reason string
	}{
		{"digit first", "1A=x\n", 1, environments.ReasonInvalidName},
		{"dash in name", "A-B=" + planted + "\n", 1, environments.ReasonInvalidName},
		{"dot in name", "A.B=" + planted + "\n", 1, environments.ReasonInvalidName},
		{"no name", "=" + planted + "\n", 1, environments.ReasonInvalidName},
		{"only a name", "\n\nA\n", 3, environments.ReasonMissingEquals},
		{"export without equals", "export FOO\n", 1, environments.ReasonMissingEquals},
		{"line number counts quoted lines", "A='1\n2\n3'\nB\n", 4, environments.ReasonMissingEquals},
		{"unterminated single", "A=" + "'" + planted + "\n", 1, environments.ReasonUnterminated},
		{"unterminated double", "\nA=\"" + planted + "\nB=1\n", 2, environments.ReasonUnterminated},
		{"backslash at the end", "A=\"" + planted + `\`, 1, environments.ReasonUnterminated},
		{"unknown escape", `A="` + planted + `\q"`, 1, environments.ReasonUnknownEscape},
		{"unknown escape on a later line", "A=\"x\n" + planted + `\x"`, 2, environments.ReasonUnknownEscape},
		{"text after double quote", `A="x"` + planted + "\n", 1, environments.ReasonTextAfterQuote},
		{"text after single quote", "A='x' " + planted + "\n", 1, environments.ReasonTextAfterQuote},
		{"hash right after the quote", "A='x'#c\n", 1, environments.ReasonTextAfterQuote},
		{"text after a multi-line quote", "A='x\ny'" + planted + "\n", 2, environments.ReasonTextAfterQuote},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := environments.Parse(tc.text)
			pe, ok := errors.AsType[*environments.ParseError](err)
			if !ok {
				t.Fatalf("Parse error = %v, want a *ParseError", err)
			}
			if pe.Line != tc.line || pe.Reason != tc.reason {
				t.Fatalf("Parse error = line %d %q, want line %d %q", pe.Line, pe.Reason, tc.line, tc.reason)
			}
			if strings.Contains(err.Error(), planted) {
				t.Fatalf("the error quotes the text: %v", err)
			}
		})
	}
}

func TestSetVar(t *testing.T) {
	cases := []struct {
		name        string
		text        string
		key, value  string
		want        string
		wantInvalid bool
	}{
		{"append to empty", "", "A", "1", "A=1\n", false},
		{"append", "X=1\n", "A", "2", "X=1\nA=2\n", false},
		{"append after a missing line end", "X=1", "A", "2", "X=1\nA=2\n", false},
		{"append keeps crlf", "X=1\r\n# c\r\n", "A", "2", "X=1\r\n# c\r\nA=2\r\n", false},
		{"append after a missing crlf line end", "X=1\r\nY=2", "A", "3", "X=1\r\nY=2\r\nA=3\r\n", false},
		{"append after a lone cr at the end", "A=\r", "B", "0", "A=\r\nB=0\n", false},
		{"append after a lone cr at the end of crlf lines", "X=1\r\nA=\r", "B", "0", "X=1\r\nA=\r\nB=0\r\n", false},
		{"append after a bom only", "\xEF\xBB\xBF", "A", "1", "\xEF\xBB\xBFA=1\n", false},
		{"replace keeps the rest", "# top\nA=1\n\n# end\nB=2\n", "A", "9", "# top\nA=9\n\n# end\nB=2\n", false},
		{"replace keeps crlf", "A=1\r\nB=2\r\n", "A", "9", "A=9\r\nB=2\r\n", false},
		{"replace the last line without an end", "B=2\nA=1", "A", "9", "B=2\nA=9", false},
		{"replace drops a trailing comment and export", "export A=1 # old\nB=2\n", "A", "9", "A=9\nB=2\n", false},
		{"replace the last of two, remove the first", "A=1\nB=2\nA=3\nC=4\n", "A", "9", "B=2\nA=9\nC=4\n", false},
		{"replace a multi-line value", "A='1\n2'\nB=3\n", "A", "x", "A=x\nB=3\n", false},
		{"remove a multi-line earlier one", "A=\"1\n2\"\nB=3\nA=4\n", "A", "x", "B=3\nA=x\n", false},
		{"bom stays", "\xEF\xBB\xBFA=1\n", "A", "2", "\xEF\xBB\xBFA=2\n", false},
		{"a name that is a prefix of another", "AB=1\nA=2\n", "A", "3", "AB=1\nA=3\n", false},
		{"empty value", "A=1\n", "A", "", "A=\n", false},
		{"value with a blank inside", "", "A", "a b", "A=a b\n", false},
		{"value with a leading blank", "", "A", " a", "A=\" a\"\n", false},
		{"value with a trailing blank", "", "A", "a\t", "A=\"a\\t\"\n", false},
		{"value with a comment", "", "A", "x #y", "A=\"x #y\"\n", false},
		{"value that starts with a hash", "", "A", "#y", "A=#y\n", false},
		{"value with a newline", "", "A", "l1\nl2\r", "A=\"l1\\nl2\\r\"\n", false},
		{"value that starts with a quote", "", "A", `"q"`, "A=\"\\\"q\\\"\"\n", false},
		{"value that starts with a single quote", "", "A", `'q'`, "A=\"'q'\"\n", false},
		{"value with a backslash and a dollar", "", "A", `a\b$c`, "A=a\\b$c\n", false},
		{"invalid name", "", "A-B", "1", "", true},
		{"empty name", "", "", "1", "", true},
		{"name with a digit first", "", "1A", "1", "", true},
		{"value with NUL", "", "A", "x\x00y", "", true},
		{"value that is not UTF-8", "", "A", "x\xffy", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := environments.SetVar(tc.text, tc.key, tc.value)
			if tc.wantInvalid {
				if err == nil {
					t.Fatalf("SetVar succeeded: %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("SetVar: %v", err)
			}
			if got != tc.want {
				t.Fatalf("SetVar = %q, want %q", got, tc.want)
			}
			vars, err := environments.Parse(got)
			if err != nil || vars[tc.key] != tc.value {
				t.Fatalf("the result does not read back: %q %v", vars[tc.key], err)
			}
		})
	}
}

func TestSetVarErrors(t *testing.T) {
	if _, err := environments.SetVar("A=1\nB='"+planted+"\n", "C", "1"); err == nil {
		t.Fatal("SetVar of a text that does not parse succeeded")
	} else {
		if _, ok := errors.AsType[*environments.ParseError](err); !ok {
			t.Fatalf("error = %v, want a *ParseError", err)
		}
		if strings.Contains(err.Error(), planted) {
			t.Fatalf("the error quotes the text: %v", err)
		}
	}
	if _, err := environments.SetVar("A=1\n", "A-B", planted); !errors.Is(err, environments.ErrInvalidVarName) || strings.Contains(err.Error(), planted) {
		t.Fatalf("invalid name: %v", err)
	}
	if _, err := environments.SetVar("A=1\n", "A", "x\x00"+planted); !errors.Is(err, environments.ErrInvalidVarValue) || strings.Contains(err.Error(), planted) {
		t.Fatalf("invalid value: %v", err)
	}
}

func TestRemoveVar(t *testing.T) {
	cases := []struct {
		name string
		text string
		key  string
		want string
	}{
		{"one", "# c\nA=1\nB=2\n", "A", "# c\nB=2\n"},
		{"every assignment", "A=1\nB=2\nA=3\n# end\n", "A", "B=2\n# end\n"},
		{"crlf", "A=1\r\nB=2\r\n", "A", "B=2\r\n"},
		{"the last line without an end", "A=1\nB=2", "B", "A=1\n"},
		{"the only line", "A=1", "A", ""},
		{"a multi-line value", "A=\"1\n2\"\nB=3\n", "A", "B=3\n"},
		{"export", "export A=1 # c\nB=2\n", "A", "B=2\n"},
		{"bom stays", "\xEF\xBB\xBFA=1\nB=2\n", "A", "\xEF\xBB\xBFB=2\n"},
		{"a prefix of a name", "AB=1\nA=2\n", "A", "AB=1\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := environments.RemoveVar(tc.text, tc.key)
			if err != nil || got != tc.want {
				t.Fatalf("RemoveVar = %q %v, want %q", got, err, tc.want)
			}
		})
	}
	if _, err := environments.RemoveVar("A=1\n", "B"); !errors.Is(err, environments.ErrVarNotFound) {
		t.Fatalf("remove of a missing name: %v, want ErrVarNotFound", err)
	}
	if _, err := environments.RemoveVar("", "B"); !errors.Is(err, environments.ErrVarNotFound) {
		t.Fatalf("remove from an empty text: %v, want ErrVarNotFound", err)
	}
	if _, err := environments.RemoveVar("B='"+planted, "B"); err == nil || strings.Contains(err.Error(), planted) {
		t.Fatalf("remove from a text that does not parse: %v", err)
	} else if _, ok := errors.AsType[*environments.ParseError](err); !ok {
		t.Fatalf("error = %v, want a *ParseError", err)
	}
}

// FuzzSetVar checks the contract of the edits for any text, name and value:
// an edit of a text that does not parse is an error; otherwise setting a valid
// name and value gives a text that parses to exactly that value and every other
// variable as before (and the old text as a prefix when the name was new), and
// removing it again leaves every other variable alone.
func FuzzSetVar(f *testing.F) {
	for _, seed := range [][3]string{
		{"", "A", "1"},
		{"A=1\nB=2\nA=3\n", "A", "x y"},
		{"# c\r\nexport A='1\r\n2' # d\r\nB=\"x\\ny\"", "B", "l1\nl2"},
		{"\xEF\xBB\xBFA=1", "A", " \"quoted\" #"},
		{"A=\"1\n2\"\nA='3'\nB", "A", "\\$x"},
		{"A=1\n", "B", "\x00"},
		{"A='x'y\n", "A", "1"},
		{"A=b # c\nC=d#e\n", "C", "'"},
		{"A=1\r", "A", "\r\n"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}
	f.Fuzz(func(t *testing.T, text, name, value string) {
		vars, parseErr := environments.Parse(text)
		out, err := environments.SetVar(text, name, value)
		if parseErr != nil {
			if err == nil {
				t.Fatalf("SetVar of a text that does not parse succeeded: %q", text)
			}
			if _, rerr := environments.RemoveVar(text, name); rerr == nil {
				t.Fatalf("RemoveVar of a text that does not parse succeeded: %q", text)
			}
			return
		}
		if !environments.ValidVarName(name) || strings.IndexByte(value, 0) >= 0 || !utf8.ValidString(value) {
			if err == nil {
				t.Fatalf("SetVar(%q, %q) succeeded", name, value)
			}
			return
		}
		if err != nil {
			t.Fatalf("SetVar(%q, %q, %q): %v", text, name, value, err)
		}
		got, err := environments.Parse(out)
		if err != nil {
			t.Fatalf("the edited text does not parse: %q: %v", out, err)
		}
		want := maps.Clone(vars)
		want[name] = value
		if !maps.Equal(got, want) {
			t.Fatalf("SetVar(%q, %q, %q) = %q: parses to %q, want %q", text, name, value, out, got, want)
		}
		if _, had := vars[name]; !had && !strings.HasPrefix(out, text) {
			t.Fatalf("a new variable changed the old text: %q -> %q", text, out)
		}
		removed, err := environments.RemoveVar(out, name)
		if err != nil {
			t.Fatalf("RemoveVar of what was just set: %v", err)
		}
		after, err := environments.Parse(removed)
		if err != nil {
			t.Fatalf("the text after RemoveVar does not parse: %q: %v", removed, err)
		}
		delete(want, name)
		if !maps.Equal(after, want) {
			t.Fatalf("RemoveVar left %q, want %q", after, want)
		}
		if _, err := environments.RemoveVar(removed, name); !errors.Is(err, environments.ErrVarNotFound) {
			t.Fatalf("second RemoveVar: %v, want ErrVarNotFound", err)
		}
	})
}

// largeText is 1024 variables of about 1 KiB each: 1 MiB of dotenv text.
func largeText() string {
	var b strings.Builder
	for i := range 1024 {
		fmt.Fprintf(&b, "VARIABLE_%04d=%s\n", i, strings.Repeat("x", 1024-len("VARIABLE_0000=\n")))
	}
	return b.String()
}

// BenchmarkSetVarAndValidate is what one change of a variable costs in this
// package for an environment with 1 MiB of variables: the edit, and the
// validation of the result.
func BenchmarkSetVarAndValidate(b *testing.B) {
	text := largeText()
	for b.Loop() {
		out, err := environments.SetVar(text, "VARIABLE_0500", "changed")
		if err != nil {
			b.Fatal(err)
		}
		if err := environments.ValidateConfig(environments.Config{EnvContents: out}); err != nil {
			b.Fatal(err)
		}
	}
}
