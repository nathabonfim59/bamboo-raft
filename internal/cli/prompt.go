package cli

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"strings"

	"golang.org/x/term"
)

// Terminal is the interactive input of `bbraft login` without --key-stdin.
// ReadLine reads one echoed line; ReadSecret reads one line without echo.
// Both return the line without its newline and honour ctx.
type Terminal interface {
	ReadLine(ctx context.Context) (string, error)
	ReadSecret(ctx context.Context) (string, error)
}

// stdinTerminal is the Terminal of a real terminal on standard input.
type stdinTerminal struct {
	f *os.File
	r *bufio.Reader
}

// terminalFor returns the Terminal for r, or nil when r is not a terminal:
// then login only takes the key from a pipe with --key-stdin.
func terminalFor(r io.Reader) Terminal {
	f, ok := r.(*os.File)
	if !ok || !isTerminalFile(f) {
		return nil
	}
	return &stdinTerminal{f: f, r: bufio.NewReader(f)}
}

// ReadLine implements Terminal.
func (t *stdinTerminal) ReadLine(ctx context.Context) (string, error) {
	return readLineContext(ctx, func() (string, error) {
		line, err := t.r.ReadString('\n')
		if err != nil && !(errors.Is(err, io.EOF) && line != "") {
			return "", err
		}
		return strings.TrimRight(line, "\r\n"), nil
	})
}

// ReadSecret implements Terminal. The terminal's echo is restored on every
// return, also when ctx ends while the read is still blocked (Ctrl-C).
func (t *stdinTerminal) ReadSecret(ctx context.Context) (string, error) {
	fd := int(t.f.Fd())
	state, err := term.GetState(fd)
	if err != nil {
		return "", errors.New("read terminal state failed")
	}
	defer term.Restore(fd, state)
	return readLineContext(ctx, func() (string, error) {
		b, err := term.ReadPassword(fd)
		return string(b), err
	})
}

// readLineContext runs read and returns early when ctx ends. A terminal read
// cannot be interrupted; the abandoned goroutine ends with the process.
func readLineContext(ctx context.Context, read func() (string, error)) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	type result struct {
		line string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		line, err := read()
		done <- result{line, err}
	}()
	select {
	case r := <-done:
		return r.line, r.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}
