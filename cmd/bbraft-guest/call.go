package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// callTimeout bounds one `call`; the agent itself gives up after 35 s.
const callTimeout = time.Minute

// callAnswer is what `call` prints for an answer from the platform. A call
// that failed before the platform answered prints a guestcall.Failure.
type callAnswer struct {
	Status      int    `json:"status"`
	ContentType string `json:"contentType"`
	Body        []byte `json:"body"` // base64
}

// callMain implements the hidden subcommand
//
//	bbraft-guest call METHOD PATH [-body-file FILE|-] [-sandbox-id ID] [-socket PATH]
//
// It sends one guest call to the running agent and prints one JSON object on
// stdout. It exits 0 whenever the call got an answer, successful or not, and 1
// for local errors (bad arguments, no agent on the socket).
func callMain(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if err := runCall(args, stdin, stdout); err != nil {
		fmt.Fprintln(stderr, "bbraft-guest call:", err)
		return 1
	}
	return 0
}

func runCall(args []string, stdin io.Reader, stdout io.Writer) error {
	fs := flag.NewFlagSet("bbraft-guest call", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // the returned error is the one diagnostic
	bodyFile := fs.String("body-file", "", "file holding the request body; - reads stdin")
	socket := fs.String("socket", guestcall.DefaultSocket, "the agent's socket")
	// Accepted and ignored: the node stamps the sandbox id on every call from
	// the connection it came in on, so the agent never forwards one.
	fs.String("sandbox-id", "", "ignored")

	// Flags may come before, between or after METHOD and PATH.
	var operands []string
	for {
		if err := fs.Parse(args); err != nil {
			return err
		}
		if fs.NArg() == 0 {
			break
		}
		operands = append(operands, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(operands) != 2 {
		return errors.New("usage: bbraft-guest call METHOD PATH [-body-file FILE|-] [-sandbox-id ID] [-socket PATH]")
	}
	method, path := operands[0], operands[1]
	if !strings.HasPrefix(path, "/") {
		return errors.New("PATH must start with /")
	}
	body, err := readCallBody(*bodyFile, stdin)
	if err != nil {
		return fmt.Errorf("read the body: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), callTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, guestcall.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := guestcall.NewClient(*socket).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, guestcall.MaxBody+1))
	if err != nil {
		return fmt.Errorf("read the response: %w", err)
	}
	if len(data) > guestcall.MaxBody {
		return errors.New("response body is over 1 MiB")
	}

	var out any = callAnswer{Status: resp.StatusCode, ContentType: resp.Header.Get("Content-Type"), Body: data}
	if code := resp.Header.Get(guestcall.CodeHeader); code != "" {
		var failure guestcall.Failure
		if err := json.Unmarshal(data, &failure); err != nil {
			return fmt.Errorf("decode the agent's %s failure: %w", code, err)
		}
		failure.Code = code
		out = failure
	}
	line, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = stdout.Write(append(line, '\n'))
	return err
}

// readCallBody reads the request body from file ("" none, "-" stdin). It stops
// one byte past the limit, which is enough for the agent to refuse the call.
func readCallBody(file string, stdin io.Reader) ([]byte, error) {
	var r io.Reader
	switch file {
	case "":
		return nil, nil
	case "-":
		r = stdin
	default:
		f, err := os.Open(file)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		r = f
	}
	return io.ReadAll(io.LimitReader(r, guestcall.MaxBody+1))
}
