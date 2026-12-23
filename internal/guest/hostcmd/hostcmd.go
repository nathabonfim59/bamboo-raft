// Package hostcmd implements the in-VM `host` command. The bbraft-guest
// binary is installed inside every sandbox VM also as /usr/local/bin/host;
// invoked under that name it runs this CLI instead of the agent. The command
// talks to the running agent's unix socket (package guestcall), which turns
// each request into a platform API call scoped to this sandbox — every path
// therefore uses the literal sandbox id "self".
package hostcmd

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

const (
	// socketEnv overrides the agent socket path; empty falls back to
	// guestcall.DefaultSocket.
	socketEnv = "BBRAFT_GUEST_SOCKET"

	hostPath  = "/api/v1/sandboxes/self/host"
	hostsPath = "/api/bbraft/sandboxes/self/hosts"

	urlRetryInterval = time.Second
	urlRetryWindow   = time.Minute

	// requestTimeout bounds one socket call; the agent answers within 35 s
	// by contract, so 45 s distinguishes a hung agent from a slow one.
	requestTimeout = 45 * time.Second
)

const usage = `Usage: host <port> [--title T] [--private | --public] [--localhost] [--json]
       host url <port> [--private | --public] [--localhost] [--json]
       host list [--json]
       host hide <port> [--json]

Host a local port of this sandbox on the edge.

Commands:
  <port>  host the port and print its URL
  url     host the port, retrying until the edge answers (up to 60 s)
  list    list this sandbox's hosted ports
  hide    stop routing a hosted port

Flags:
  --public     anyone with the URL can reach the port
  --private    the URL requires its access token (default)
  --localhost  the port serves a localhost-only service
  --title T    display title for the hosted port
  --json       print the raw API response
`

// deps lets tests replace waiting for the `host url` retry loop and shorten
// the per-request timeout.
type deps struct {
	now     func() time.Time
	sleep   func(time.Duration)
	timeout time.Duration
}

// Main is the `host` entry point; it returns the process exit code
// (0 success, 1 API/agent/socket failure, 2 usage error).
func Main(args []string, stdout, stderr io.Writer, env func(string) string) int {
	return run(args, stdout, stderr, env, deps{now: time.Now, sleep: time.Sleep, timeout: requestTimeout})
}

// IsHostInvocation reports whether argv0 is the `host` alias of bbraft-guest.
func IsHostInvocation(argv0 string) bool {
	return filepath.Base(argv0) == "host"
}

func run(args []string, stdout, stderr io.Writer, env func(string) string, d deps) int {
	if len(args) == 0 {
		fmt.Fprint(stdout, usage)
		return 0
	}
	sock := env(socketEnv)
	if sock == "" {
		sock = guestcall.DefaultSocket
	}
	if d.timeout == 0 {
		d.timeout = requestTimeout
	}
	h := &hostCLI{client: guestcall.NewClient(sock), sock: sock, out: stdout, errOut: stderr, d: d}
	switch args[0] {
	case "list":
		return h.list(args[1:])
	case "url":
		return h.url(args[1:])
	case "hide":
		return h.hide(args[1:])
	default:
		return h.host(args)
	}
}

// hostCLI carries the per-invocation dependencies of the command.
type hostCLI struct {
	client *http.Client
	sock   string
	out    io.Writer
	errOut io.Writer
	d      deps
}

// host is `host <port>`: POST the port and print the returned URL.
func (h *hostCLI) host(args []string) int {
	fs := newFlagSet("host")
	public := fs.Bool("public", false, "anyone with the URL can reach the port")
	private := fs.Bool("private", false, "the URL requires its access token (default)")
	localhost := fs.Bool("localhost", false, "the port serves a localhost-only service")
	title := fs.String("title", "", "display title for the hosted port")
	js := fs.Bool("json", false, "print the raw API response")
	pos, code := h.parse(fs, args)
	if code >= 0 {
		return code
	}
	port, ok := singlePort(pos)
	if !ok {
		return h.usageErr(fmt.Errorf("want exactly one port (1-65535), got %v", pos))
	}
	if *public && *private {
		return h.usageErr(errors.New("--private and --public cannot be used together"))
	}
	return h.postPort(hostRequest{Port: port, Public: *public, Localhost: *localhost, Title: *title}, *js)
}

// url is `host url <port>`: the same POST as `host <port>`, retried while
// the edge answers 503/409 or the agent answers UNAVAILABLE — the URL is not
// ready yet — every second for up to a minute.
func (h *hostCLI) url(args []string) int {
	fs := newFlagSet("url")
	public := fs.Bool("public", false, "anyone with the URL can reach the port")
	private := fs.Bool("private", false, "the URL requires its access token (default)")
	localhost := fs.Bool("localhost", false, "the port serves a localhost-only service")
	js := fs.Bool("json", false, "print the raw API response")
	pos, code := h.parse(fs, args)
	if code >= 0 {
		return code
	}
	port, ok := singlePort(pos)
	if !ok {
		return h.usageErr(fmt.Errorf("want exactly one port (1-65535), got %v", pos))
	}
	if *public && *private {
		return h.usageErr(errors.New("--private and --public cannot be used together"))
	}
	payload := hostRequest{Port: port, Public: *public, Localhost: *localhost}
	deadline := h.d.now().Add(urlRetryWindow)
	var status int
	var hdr http.Header
	var raw []byte
	var err error
	for h.d.now().Before(deadline) {
		status, hdr, raw, err = h.call("POST", hostPath, payload)
		if err == nil && status >= 200 && status < 300 {
			return h.printHosted(raw, *js)
		}
		retryable := err == nil && (status == http.StatusServiceUnavailable ||
			status == http.StatusConflict ||
			hdr.Get(guestcall.CodeHeader) == "UNAVAILABLE")
		if !retryable {
			break
		}
		h.d.sleep(urlRetryInterval)
	}
	return h.reportFailure(status, hdr, raw, err)
}

// list is `host list`: print one line per hosted port, or the raw body.
func (h *hostCLI) list(args []string) int {
	fs := newFlagSet("list")
	js := fs.Bool("json", false, "print the raw API response")
	pos, code := h.parse(fs, args)
	if code >= 0 {
		return code
	}
	if len(pos) != 0 {
		return h.usageErr(fmt.Errorf("unexpected argument %q", pos[0]))
	}
	status, hdr, raw, err := h.call("GET", hostsPath, nil)
	if err != nil || status < 200 || status >= 300 {
		return h.reportFailure(status, hdr, raw, err)
	}
	if *js {
		return h.raw(raw)
	}
	var res hostsListBody
	if err := json.Unmarshal(raw, &res); err != nil {
		return h.fail(err)
	}
	if len(res.Hosts) == 0 {
		fmt.Fprintln(h.out, "No hosted ports.")
		return 0
	}
	for _, p := range res.Hosts {
		title := "-"
		if p.Title != nil && *p.Title != "" {
			title = *p.Title
		}
		line := fmt.Sprintf("%d  %s  %s", p.Port, p.URL, title)
		if p.IsProtected {
			line += " (gated)"
		}
		if p.Localhost {
			line += " (localhost)"
		}
		fmt.Fprintln(h.out, line)
	}
	return 0
}

// hide is `host hide <port>`: DELETE the hosted port.
func (h *hostCLI) hide(args []string) int {
	fs := newFlagSet("hide")
	js := fs.Bool("json", false, "print the raw API response")
	pos, code := h.parse(fs, args)
	if code >= 0 {
		return code
	}
	port, ok := singlePort(pos)
	if !ok {
		return h.usageErr(fmt.Errorf("want exactly one port (1-65535), got %v", pos))
	}
	status, hdr, raw, err := h.call("DELETE", hostsPath+"/"+strconv.Itoa(port), nil)
	if err != nil || status < 200 || status >= 300 {
		return h.reportFailure(status, hdr, raw, err)
	}
	if *js {
		return h.raw(raw)
	}
	fmt.Fprintf(h.out, "Port %d hidden.\n", port)
	return 0
}

// postPort issues the host-POST once and prints the result.
func (h *hostCLI) postPort(payload hostRequest, js bool) int {
	status, hdr, raw, err := h.call("POST", hostPath, payload)
	if err != nil || status < 200 || status >= 300 {
		return h.reportFailure(status, hdr, raw, err)
	}
	return h.printHosted(raw, js)
}

// printHosted prints a successful port.hosted response: the raw body for
// --json, the URL otherwise.
func (h *hostCLI) printHosted(raw []byte, js bool) int {
	if js {
		return h.raw(raw)
	}
	var res hostedResponse
	if err := json.Unmarshal(raw, &res); err != nil || res.URL == "" {
		return h.fail(errors.New("invalid response"))
	}
	fmt.Fprintln(h.out, res.URL)
	return 0
}

// call sends one request through the agent socket and returns the response
// status, headers and raw body.
func (h *hostCLI) call(method, path string, payload any) (int, http.Header, []byte, error) {
	var body io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, nil, err
		}
		body = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), h.d.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, guestcall.BaseURL+path, body)
	if err != nil {
		return 0, nil, nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, guestcall.MaxBody+1))
	return resp.StatusCode, resp.Header, raw, err
}

// reportFailure prints the one-line failure for a transport error, an
// agent-made failure (CodeHeader) or a non-2xx platform answer.
func (h *hostCLI) reportFailure(status int, hdr http.Header, raw []byte, callErr error) int {
	if callErr != nil {
		if errors.Is(callErr, context.DeadlineExceeded) {
			fmt.Fprintf(h.errOut, "host: guest agent socket %s: request timed out\n", h.sock)
		} else {
			fmt.Fprintf(h.errOut, "host: guest agent socket %s: %v\n", h.sock, socketErr(callErr))
		}
		return 1
	}
	if hdr.Get(guestcall.CodeHeader) != "" {
		var f guestcall.Failure
		if err := json.Unmarshal(raw, &f); err == nil && f.Code != "" {
			return h.fail(fmt.Errorf("%s: %s", f.Code, f.Message))
		}
		return h.fail(fmt.Errorf("%s: %s", hdr.Get(guestcall.CodeHeader), strings.TrimSpace(string(raw))))
	}
	var e apiErrorBody
	if err := json.Unmarshal(raw, &e); err == nil && (e.Code != "" || e.Message != "") {
		return h.fail(fmt.Errorf("%s: %s", e.Code, e.Message))
	}
	return h.fail(fmt.Errorf("HTTP %d", status))
}

// socketErr unwraps a transport error to the dial cause, so the socket
// error line carries neither the request URL nor its query.
func socketErr(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Err != nil {
		return oe.Err
	}
	return err
}

func (h *hostCLI) raw(b []byte) int {
	if _, err := h.out.Write(b); err != nil {
		return h.fail(err)
	}
	fmt.Fprintln(h.out)
	return 0
}

func (h *hostCLI) fail(err error) int {
	fmt.Fprintf(h.errOut, "host: %v\n", err)
	return 1
}

func (h *hostCLI) usageErr(err error) int {
	fmt.Fprintf(h.errOut, "host: %v\n", err)
	io.WriteString(h.errOut, usage)
	return 2
}

// newFlagSet makes a FlagSet whose own diagnostics are discarded — all
// errors are rendered by the caller.
func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

// parse splits interspersed flags and positionals: the flag package stops
// at the first non-flag argument, so parsing resumes on the remainder until
// nothing is left. It returns the positionals in order; a negative code
// means the caller should validate them. Returns code 0 after printing usage
// on -h/--help, and a usage error (code 2) on malformed flags.
func (h *hostCLI) parse(fs *flag.FlagSet, args []string) ([]string, int) {
	var pos []string
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fmt.Fprint(h.out, usage)
				return nil, 0
			}
			return nil, h.usageErr(err)
		}
		if fs.NArg() == 0 {
			return pos, -1
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
}

// singlePort validates that the positionals are exactly one TCP port.
func singlePort(pos []string) (int, bool) {
	if len(pos) != 1 {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSpace(pos[0]))
	return n, err == nil && n >= 1 && n <= 65535
}

// hostRequest is the JSON body of POST /api/v1/sandboxes/self/host; title is
// omitted when not given.
type hostRequest struct {
	Port      int    `json:"port"`
	Public    bool   `json:"public"`
	Localhost bool   `json:"localhost"`
	Title     string `json:"title,omitempty"`
}

// hostedResponse is the port.hosted success body (only the fields the
// command prints).
type hostedResponse struct {
	URL string `json:"url"`
}

// apiErrorBody is the sandbox.error envelope the platform answers with.
type apiErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// hostedPort is one entry of the hosts.list response.
type hostedPort struct {
	Port        int     `json:"port"`
	Title       *string `json:"title"`
	IsProtected bool    `json:"isProtected"`
	Localhost   bool    `json:"localhost"`
	URL         string  `json:"url"`
}

// hostsListBody is the hosts.list success body.
type hostsListBody struct {
	Hosts []hostedPort `json:"hosts"`
}
