// Package quicktunnel runs Cloudflare quick tunnels in sandboxes: cloudflared, as
// the sandbox's user, which gives a port of the sandbox's loopback a public
// https://….trycloudflare.com address without an account.
//
// The node knows nothing of it. Each call runs one script in the guest with
// nodev1.Node's Exec. cloudflared is fetched on first use, one pinned release that
// is checked against its SHA-256 before every start, and goes on after the script
// has ended. The scripts find it by its command line, so there is no state that
// could say something else than the processes do.
//
// Somebody with a shell in the sandbox can stop a tunnel, or run one that nobody
// here knows of.
package quicktunnel

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The bounds of one call. A start may have to fetch cloudflared (40 MB) first.
const (
	StartTimeout = 100 * time.Second
	StopTimeout  = 40 * time.Second
)

// maxOutput bounds what is kept of a script's output: a list of ports or one URL.
const maxOutput = 4 << 10

var (
	// ErrDownload means that the sandbox could not fetch cloudflared, or got
	// something else than the pinned release.
	ErrDownload = errors.New("quicktunnel: cloudflared could not be fetched")
	// ErrNoTunnel means that cloudflared ended, or did not connect in time.
	ErrNoTunnel = errors.New("quicktunnel: cloudflared did not get a tunnel")
	// errScript is any other end of a script.
	errScript = errors.New("quicktunnel: the script failed")
)

// Release is one cloudflared binary for Linux on x86-64.
type Release struct {
	Version string
	URL     string
	SHA256  string
}

// Pinned is the release that sandboxes run.
var Pinned = Release{
	Version: "2026.12.2",
	URL:     "https://github.com/cloudflare/cloudflared/releases/download/2026.12.2/cloudflared-linux-amd64",
	SHA256:  "758796d8fdea3c095a6899865e50a7a80b99d12d63a6e0e881ac14dcb1da51c2",
}

// Execer is the part of a node client that runs the scripts.
type Execer interface {
	Exec(ctx context.Context, in *nodev1.ExecRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[nodev1.ExecEvent], error)
}

//go:embed tunnel.sh
var script string

// The login shell that starts the script reads the user's profile; the script
// itself runs without it.
const command = `exec /bin/bash --noprofile --norc -c "$BBRAFT_SCRIPT" bbraft-tunnel`

var address = regexp.MustCompile(`^https://[a-z0-9-]+\.trycloudflare\.com$`)

// Start opens a tunnel to a port of the sandbox and returns its address. A tunnel
// that is there already stays as it is. After an error one can be left; Stop it.
func (r Release) Start(ctx context.Context, node Execer, sandboxID string, port int) (string, error) {
	out, err := run(ctx, node, sandboxID, StartTimeout, map[string]string{
		"BBRAFT_TUNNEL_ACTION":  "start",
		"BBRAFT_TUNNEL_PORTS":   strconv.Itoa(port),
		"BBRAFT_TUNNEL_VERSION": r.Version,
		"BBRAFT_TUNNEL_URL":     r.URL,
		"BBRAFT_TUNNEL_SHA256":  r.SHA256,
	})
	if err != nil {
		return "", err
	}
	// The guest is not trusted: its word becomes a link that people open.
	if !address.MatchString(out) {
		return "", fmt.Errorf("%w: no address", ErrNoTunnel)
	}
	return out, nil
}

// Stop ends the tunnels to these ports. One that does not run is not an error.
func Stop(ctx context.Context, node Execer, sandboxID string, ports ...int) error {
	_, err := run(ctx, node, sandboxID, StopTimeout, map[string]string{
		"BBRAFT_TUNNEL_ACTION": "stop",
		"BBRAFT_TUNNEL_PORTS":  portList(ports),
	})
	return err
}

// Running returns which of these ports have a tunnel that runs.
func Running(ctx context.Context, node Execer, sandboxID string, ports ...int) (map[int]bool, error) {
	out, err := run(ctx, node, sandboxID, StopTimeout, map[string]string{
		"BBRAFT_TUNNEL_ACTION": "list",
		"BBRAFT_TUNNEL_PORTS":  portList(ports),
	})
	if err != nil {
		return nil, err
	}
	running := map[int]bool{}
	for field := range strings.FieldsSeq(out) {
		if port, err := strconv.Atoi(field); err == nil {
			running[port] = true
		}
	}
	return running, nil
}

func portList(ports []int) string {
	var list strings.Builder
	for _, port := range ports {
		fmt.Fprintf(&list, "%d ", port)
	}
	return list.String()
}

// run runs the script and returns the last line of its output. Its errors never
// hold what the guest said.
func run(ctx context.Context, node Execer, sandboxID string, timeout time.Duration, env map[string]string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	env["BBRAFT_SCRIPT"] = script
	stream, err := node.Exec(ctx, &nodev1.ExecRequest{
		SandboxId: sandboxID, Command: command, Env: env, TimeoutSeconds: uint32(timeout.Seconds()),
	})
	if err != nil {
		return "", err
	}
	var out []byte
	for {
		event, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return "", fmt.Errorf("%w: no exit status", errScript)
		}
		if err != nil {
			return "", err
		}
		out = append(out, event.GetStdout()...)
		out = out[max(0, len(out)-maxOutput):]
		exit := event.GetExit()
		if exit == nil {
			continue
		}
		switch {
		case exit.ExitCode == nil:
			return "", fmt.Errorf("%w: killed", errScript)
		case exit.GetExitCode() == 0:
			text := strings.TrimSpace(string(out))
			return text[strings.LastIndexByte(text, '\n')+1:], nil
		case exit.GetExitCode() == 94:
			return "", ErrDownload
		case exit.GetExitCode() == 95:
			return "", ErrNoTunnel
		}
		return "", fmt.Errorf("%w: exit status %d", errScript, exit.GetExitCode())
	}
}
