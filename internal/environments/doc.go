// Package environments holds the pure rules of sandbox environments: what an
// environment's configuration is, the dotenv text its variables are written in,
// the limits it is validated against, and what a sandbox gets from it. It has no
// database and no HTTP, and it does not import internal/db; the store seals and
// stores what this package defines (see docs/environments.md).
//
// # Secrets
//
// The contents of a [Config] (variables, secret files, setup scripts) are
// secrets. Nothing in this package prints them: [Config], [SecretFile] and
// [Repository] write counts and sizes for every fmt verb (%v, %+v, %#v, %s, %q,
// %d), give a counts-only value to log/slog, and refuse to be marshaled to JSON
// (MarshalJSON returns [ErrNotMarshalable]), so that code that marshals one by
// mistake fails instead of storing or answering something that is not the
// contents. Code that has to write the contents (the store, the API) copies the
// fields into a type of its own. A struct that holds a [Config] in an exported
// field prints it redacted too; fmt cannot call methods on unexported fields,
// so never keep a Config in one.
//
// Errors of this package name the field and the rule that was broken, for a
// variable also its name, and never a value or a piece of contents.
//
// # The dotenv text
//
// [Config.EnvContents] is the text of a .env file, kept byte for byte as it was
// given. [Parse] reads it with these rules:
//
//   - One assignment per statement: NAME=VALUE, with optional blanks (spaces and
//     tabs) before the name, around the equal sign and after the value. An
//     optional "export" followed by blanks may come before the name. NAME
//     matches [A-Za-z_][A-Za-z0-9_]*.
//   - Blank lines and lines whose first character after the blanks is # are
//     skipped. A line ends with LF or CRLF. A leading byte order mark is
//     ignored.
//   - An unquoted value ends at the end of the line or at the first blank
//     followed by #, and is trimmed of blanks. It may contain quotes and
//     backslashes, which are plain characters. "A=b#c" is the value "b#c".
//   - A single-quoted value is literal up to the next single quote and may span
//     lines. A double-quoted value knows the escapes \n \r \t \" \\ \$ (any
//     other backslash sequence is an error) and may span lines. Line ends inside
//     quotes are kept as they are. After the closing quote only blanks and a
//     comment (a # after at least one blank) may follow.
//   - There is no expansion: $X and ${X} are plain text.
//   - When a name occurs twice, the last assignment wins.
//
// A [ParseError] carries the line number and one of a fixed set of reasons,
// never a piece of the line.
//
// [SetVar] and [RemoveVar] edit the text and change nothing else: comments,
// order and line ends of the other lines stay as they are. SetVar replaces the
// last assignment of the name (dropping a trailing comment and an "export" of
// that line) and removes the earlier ones, or appends a line at the end; the
// value is written unquoted when that reads back the same and double-quoted
// otherwise. Both fail on a text that does not parse: they never guess.
package environments
