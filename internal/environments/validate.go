package environments

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"

	"uuid"
)

// Limits of a configuration. The variable and file limits are those of the
// node's ApplyEnvironment (proto/bbraft/node/v1/node.proto), so that a start
// cannot fail on them; the others are this package's.
const (
	// MaxVariables is the number of distinct variable names.
	MaxVariables = 1024
	// MaxVariableBytes bounds name plus value of one variable (one execve
	// string with its '=' and NUL).
	MaxVariableBytes = 128<<10 - 2
	// MaxVariablesBytes bounds all names and values together.
	MaxVariablesBytes = 1 << 20
	// MaxEnvContentsBytes bounds the dotenv text itself.
	MaxEnvContentsBytes = 1 << 20
	// MaxSecretFiles is the number of secret files.
	MaxSecretFiles = 128
	// MaxSecretFilesBytes bounds the contents of all files together.
	MaxSecretFilesBytes = 2 << 20
	// MaxSecretPathBytes bounds one path.
	MaxSecretPathBytes = 1024
	// MaxSecretNameBytes bounds one component of a path: no file system of a guest
	// takes a longer name.
	MaxSecretNameBytes = 255
	// MaxRepositories is the number of repositories of one environment.
	MaxRepositories = 20
	// MaxSetupScriptBytes bounds one setup script.
	MaxSetupScriptBytes = 64 << 10
	// MaxNameLength bounds the name of an environment.
	MaxNameLength = 64
	// MaxBranchBytes bounds a base branch.
	MaxBranchBytes = 255
)

// ValidationError says which field broke which rule. Neither carries a value or
// contents; for a variable the name is given, since a name is not a secret.
type ValidationError struct {
	// Field is the API field, with an index where there are several:
	// "envContents", "secretFiles[2].path", "repositories[0].baseBranch".
	Field string
	// Variable is the name of the variable the rule is about, if any.
	Variable string
	// Rule is a fixed text.
	Rule string
}

// Error returns the field, the variable and the rule.
func (e *ValidationError) Error() string {
	if e.Variable != "" {
		return fmt.Sprintf("environments: %s: variable %s: %s", e.Field, e.Variable, e.Rule)
	}
	return fmt.Sprintf("environments: %s: %s", e.Field, e.Rule)
}

func invalid(field, rule string) *ValidationError { return &ValidationError{Field: field, Rule: rule} }

// ValidateConfig checks everything a start relies on, with the node's limits:
// the dotenv text (size, syntax, 1024 variables, NUL-free values, 128 KiB - 2
// bytes of name plus value, 1 MiB for all), the secret files (128, 2 MiB
// together, the path rules of the node contract, no path twice after cleaning),
// and the repositories (20, none twice, a branch git accepts that cannot be read
// as an option, a setup script of at most 64 KiB). It checks the text as it is,
// whatever the pass flags are: a start cannot fail on it later. The error is a
// *[ValidationError].
func ValidateConfig(c Config) error {
	if err := validateEnvContents(c.EnvContents); err != nil {
		return err
	}
	if err := validateSecretFiles(c.SecretFiles); err != nil {
		return err
	}
	return validateRepositories(c.Repositories)
}

func validateEnvContents(text string) error {
	const field = "envContents"
	if len(text) > MaxEnvContentsBytes {
		return invalid(field, "larger than 1 MiB")
	}
	if !utf8.ValidString(text) {
		return invalid(field, "not valid UTF-8")
	}
	vars, err := Parse(text)
	if err != nil {
		if pe, ok := errors.AsType[*ParseError](err); ok {
			return invalid(field, fmt.Sprintf("line %d: %s", pe.Line, pe.Reason))
		}
		return invalid(field, "does not parse")
	}
	if len(vars) > MaxVariables {
		return invalid(field, fmt.Sprintf("more than %d variables", MaxVariables))
	}
	total := 0
	for name, value := range vars {
		if strings.IndexByte(value, 0) >= 0 {
			return &ValidationError{Field: field, Variable: name, Rule: "value contains NUL"}
		}
		n := len(name) + len(value)
		if n > MaxVariableBytes {
			return &ValidationError{Field: field, Variable: name, Rule: fmt.Sprintf("name and value larger than %d bytes", MaxVariableBytes)}
		}
		total += n
	}
	if total > MaxVariablesBytes {
		return invalid(field, "variables larger than 1 MiB together")
	}
	return nil
}

// SecretPathRule returns why a secret file path cannot be used, or "" when it
// can. The rules are those of the node contract (SecretFile.path).
func SecretPathRule(p string) string {
	c := path.Clean(p)
	switch {
	case p == "":
		return "empty"
	case len(p) > MaxSecretPathBytes:
		return "longer than 1024 bytes"
	case strings.IndexByte(p, 0) >= 0:
		return "contains NUL"
	case !utf8.ValidString(p):
		return "not valid UTF-8"
	case c == ".":
		return "names /home/user itself"
	case path.IsAbs(p):
		return "is absolute; paths are relative to /home/user"
	case c == ".." || strings.HasPrefix(c, "../"):
		return "leaves /home/user"
	}
	for name := range strings.SplitSeq(c, "/") {
		if len(name) > MaxSecretNameBytes {
			return "has a name longer than 255 bytes"
		}
	}
	return ""
}

// ValidateSecretFileCount refuses more than [MaxSecretFiles] files. It is the
// first check of [ValidateConfig], exported so that a caller can refuse a list
// before it works on every item, with the same error.
func ValidateSecretFileCount(n int) error {
	if n > MaxSecretFiles {
		return invalid("secretFiles", fmt.Sprintf("more than %d files", MaxSecretFiles))
	}
	return nil
}

// ValidateRepositoryCount refuses more than [MaxRepositories] repositories, as
// [ValidateSecretFileCount] does for files.
func ValidateRepositoryCount(n int) error {
	if n > MaxRepositories {
		return invalid("repositories", fmt.Sprintf("more than %d repositories", MaxRepositories))
	}
	return nil
}

func validateSecretFiles(files []SecretFile) error {
	if err := ValidateSecretFileCount(len(files)); err != nil {
		return err
	}
	// seen maps the cleaned path of each file so far to its index; dirs maps
	// each directory one of them needs to the index of the first that needs it.
	// The node writes a file and makes the directories above it, so a path that
	// is a file and also a directory (a and a/b) can never be created.
	seen := make(map[string]int, len(files))
	dirs := make(map[string]int, len(files))
	total := 0
	for i, f := range files {
		field := fmt.Sprintf("secretFiles[%d]", i)
		if rule := SecretPathRule(f.Path); rule != "" {
			return invalid(field+".path", rule)
		}
		clean := path.Clean(f.Path)
		if j, ok := seen[clean]; ok {
			return invalid(field+".path", fmt.Sprintf("same file as secretFiles[%d] after cleaning", j))
		}
		if j, ok := dirs[clean]; ok {
			return invalid(field+".path", fmt.Sprintf("parent of secretFiles[%d]; a file cannot be a directory", j))
		}
		for dir := path.Dir(clean); dir != "."; dir = path.Dir(dir) {
			if j, ok := seen[dir]; ok {
				return invalid(field+".path", fmt.Sprintf("inside secretFiles[%d], which is a file", j))
			}
			if _, ok := dirs[dir]; !ok {
				dirs[dir] = i
			}
		}
		seen[clean] = i
		if !utf8.ValidString(f.Contents) {
			return invalid(field+".contents", "not valid UTF-8")
		}
		total += len(f.Contents)
	}
	if total > MaxSecretFilesBytes {
		return invalid("secretFiles", "contents larger than 2 MiB together")
	}
	return nil
}

func validateRepositories(repos []Repository) error {
	if err := ValidateRepositoryCount(len(repos)); err != nil {
		return err
	}
	seen := make(map[uuid.UUID]int, len(repos))
	for i, r := range repos {
		field := fmt.Sprintf("repositories[%d]", i)
		if r.RepositoryID == (uuid.UUID{}) {
			return invalid(field+".repositoryId", "empty")
		}
		if j, ok := seen[r.RepositoryID]; ok {
			return invalid(field+".repositoryId", fmt.Sprintf("same repository as repositories[%d]", j))
		}
		seen[r.RepositoryID] = i
		if rule := BranchRule(r.BaseBranch); rule != "" {
			return invalid(field+".baseBranch", rule)
		}
		if len(r.SetupScript) > MaxSetupScriptBytes {
			return invalid(field+".setupScript", "larger than 64 KiB")
		}
		if !utf8.ValidString(r.SetupScript) || strings.IndexByte(r.SetupScript, 0) >= 0 {
			return invalid(field+".setupScript", "not valid UTF-8 text without NUL")
		}
	}
	return nil
}

// BranchRule returns why name is not a base branch, or "" when it is. It is git's
// check-ref-format for a branch name, plus: not longer than 255 bytes, no
// leading '-' (so it can never be read as an option), and valid UTF-8. The empty
// name is refused; [Config.Normalize] turns it into "main" first.
func BranchRule(name string) string {
	switch {
	case name == "":
		return "empty"
	case len(name) > MaxBranchBytes:
		return "longer than 255 bytes"
	case !utf8.ValidString(name):
		return "not valid UTF-8"
	case name[0] == '-':
		return "starts with -"
	case name == "@":
		return "is @"
	case strings.Contains(name, ".."):
		return "contains .."
	case strings.Contains(name, "@{"):
		return "contains @{"
	case strings.Contains(name, "//"):
		return "contains //"
	case strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/"):
		return "starts or ends with /"
	case strings.HasSuffix(name, "."):
		return "ends with ."
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c < ' ' || c == 0x7f:
			return "contains a control character"
		case strings.IndexByte(" ~^:?*[\\", c) >= 0:
			return "contains a character git does not allow"
		}
	}
	for part := range strings.SplitSeq(name, "/") {
		if strings.HasPrefix(part, ".") {
			return "a component starts with ."
		}
		if strings.HasSuffix(part, ".lock") {
			return "a component ends with .lock"
		}
	}
	return ""
}

var environmentNamePattern = regexp.MustCompile(`^[a-zA-Z0-9._-]+$`)

// ValidateName checks the name of an environment: 1 to 64 characters of letters,
// digits, dot, hyphen and underscore. The error is a *[ValidationError] on the
// field "name".
func ValidateName(name string) error {
	switch {
	case name == "":
		return invalid("name", "empty")
	case len(name) > MaxNameLength:
		return invalid("name", "longer than 64 characters")
	case !environmentNamePattern.MatchString(name):
		return invalid("name", "only letters, digits, dot, hyphen and underscore")
	}
	return nil
}
