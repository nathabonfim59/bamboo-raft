package cli

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// The limits of what the CLI reads for a secret are the server's own, so that a
// value the server would refuse is refused here before anything is sent. They
// are named here only to document which constant stands for which value; a test
// compares them with the server's.
const (
	// maxVariableValueBytes bounds a variable's name and value together on the
	// server, so a value alone is at most that.
	maxVariableValueBytes = environments.MaxVariableBytes
	// maxEnvFileBytes bounds the dotenv text.
	maxEnvFileBytes = environments.MaxEnvContentsBytes
	// maxSecretFileBytes bounds the contents of all secret files together, so
	// one file is at most that.
	maxSecretFileBytes = environments.MaxSecretFilesBytes
	// maxGitTokenBytes bounds a git token.
	maxGitTokenBytes = environments.MaxGitTokenBytes
	// maxSetupScriptBytes bounds a setup script.
	maxSetupScriptBytes = api.MaxSetupScriptBytes
)

// stdinName is the path that stands for standard input.
const stdinName = "-"

// secretReader reads secret values for one command. Standard input can be read
// once; a second use is a usage error, not a silent empty value.
type secretReader struct {
	a         *App
	stdinUsed bool
}

// newSecretReader returns the reader of one command.
func (a *App) newSecretReader() *secretReader { return &secretReader{a: a} }

// readFile reads at most limit bytes from path, or from standard input when path
// is "-". flag names the option in the errors, which never carry the contents
// and never wrap the operating system's message.
func (r *secretReader) readFile(ctx context.Context, flag, path string, limit int) ([]byte, error) {
	if path == "" {
		return nil, &UsageError{Err: fmt.Errorf("%s needs a file path, or - for standard input", flag)}
	}
	var src io.Reader
	if path == stdinName {
		if r.stdinUsed {
			return nil, &UsageError{Err: fmt.Errorf("%s: standard input is already used by another option", flag)}
		}
		r.stdinUsed = true
		src = r.a.opts.Stdin
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, &UsageError{Err: fmt.Errorf("%s: cannot open the file", flag)}
		}
		defer f.Close()
		src = f
	}
	var data []byte
	err := readWithContext(ctx, src, func(in io.Reader) error {
		var readErr error
		data, readErr = io.ReadAll(io.LimitReader(in, int64(limit)+1))
		return readErr
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &UsageError{Err: fmt.Errorf("%s: cannot read the file", flag)}
	}
	if len(data) > limit {
		return nil, &UsageError{Err: fmt.Errorf("%s: more than %d bytes", flag, limit)}
	}
	return data, nil
}

// readText is readFile that also refuses what is not UTF-8 text, which no secret
// file or dotenv text can be.
func (r *secretReader) readText(ctx context.Context, flag, path string, limit int) ([]byte, error) {
	data, err := r.readFile(ctx, flag, path, limit)
	if err != nil {
		return nil, err
	}
	if !utf8.Valid(data) {
		return nil, &UsageError{Err: fmt.Errorf("%s: the contents are not UTF-8 text", flag)}
	}
	return data, nil
}

// prompt asks for one line without echo on the terminal. label names what is
// asked for. Without a terminal it is a usage error naming the file option.
func (r *secretReader) prompt(ctx context.Context, label, fileFlag string, limit int) (string, error) {
	term := r.a.opts.Terminal
	if term == nil {
		return "", &UsageError{Err: fmt.Errorf("no terminal to ask for the %s: use %s (- for standard input)", label, fileFlag)}
	}
	r.a.promptf("%s (not shown): ", label)
	line, err := term.ReadSecret(ctx)
	r.a.promptf("\n")
	if err != nil {
		return "", promptReadError(ctx, label)
	}
	if len(line) > limit {
		return "", &UsageError{Err: fmt.Errorf("the %s is longer than %d bytes", label, limit)}
	}
	return line, nil
}

// variableValue returns the value of a variable from the file at path, or from
// the prompt when path is empty. One trailing line ending of a file is not part
// of the value, as `echo value | bbraft env var set` would otherwise store it.
func (r *secretReader) variableValue(ctx context.Context, flag, path string) (string, error) {
	var value string
	if path == "" {
		line, err := r.prompt(ctx, "value", flag, maxVariableValueBytes)
		if err != nil {
			return "", err
		}
		value = line
	} else {
		data, err := r.readText(ctx, flag, path, maxVariableValueBytes)
		if err != nil {
			return "", err
		}
		value = cutOneLineEnd(string(data))
	}
	if strings.ContainsRune(value, 0) {
		return "", &UsageError{Err: errors.New("a variable value cannot contain a NUL byte")}
	}
	return value, nil
}

// gitToken returns a git token from the file at path, or from the prompt when
// path is empty. Every trailing line ending is cut and the token must be one the
// server accepts; the error never holds a part of it.
func (r *secretReader) gitToken(ctx context.Context, flag, path string) (string, error) {
	var token string
	if path == "" {
		line, err := r.prompt(ctx, "token", flag, maxGitTokenBytes)
		if err != nil {
			return "", err
		}
		token = line
	} else {
		data, err := r.readFile(ctx, flag, path, maxGitTokenBytes+2)
		if err != nil {
			return "", err
		}
		token = string(data)
	}
	token = strings.TrimRight(token, "\r\n")
	if err := environments.ValidateGitToken(token); err != nil {
		return "", &UsageError{Err: fmt.Errorf("the git token is not acceptable: 1 to %d printable ASCII characters without spaces", maxGitTokenBytes)}
	}
	return token, nil
}

// setupScript returns a setup script from the file at path.
func (r *secretReader) setupScript(ctx context.Context, flag, path string) (string, error) {
	data, err := r.readText(ctx, flag, path, maxSetupScriptBytes)
	if err != nil {
		return "", err
	}
	if bytes.IndexByte(data, 0) >= 0 {
		return "", &UsageError{Err: fmt.Errorf("%s: a setup script cannot contain a NUL byte", flag)}
	}
	return string(data), nil
}

// cutOneLineEnd removes one trailing "\n" or "\r\n".
func cutOneLineEnd(s string) string {
	if t, ok := strings.CutSuffix(s, "\n"); ok {
		s = t
		if t, ok := strings.CutSuffix(s, "\r"); ok {
			s = t
		}
	}
	return s
}

// confirmYes asks a yes/no question on stderr and reads the answer from
// standard input. Only y or yes confirms.
func (a *App) confirmYes(ctx context.Context, question string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if _, err := fmt.Fprintf(a.opts.Stderr, "%s [y/N] ", question); err != nil {
		return false, errors.New("write confirmation prompt failed")
	}
	line := ""
	err := readWithContext(ctx, a.opts.Stdin, func(r io.Reader) error {
		var readErr error
		line, readErr = bufio.NewReader(r).ReadString('\n')
		return readErr
	})
	if err != nil && !errors.Is(err, io.EOF) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, errors.New("read confirmation failed")
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
}
