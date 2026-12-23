// Package guestcall is the in-VM side of guest calls: the protocol that local
// tools (the `host` command, `bbraft-guest call`) speak to the guest agent
// over its unix socket, and a client for it.
//
// The socket speaks plain HTTP/1.1. The agent turns each request into one
// nodev1.GuestCall (method, path with its query, body) and sends it to the
// node over the Calls stream; the node stamps the sandbox id and forwards
// it to the platform. The platform's answer comes back as the HTTP
// response: its status, Content-Type and body, unchanged.
//
// A call that fails before the platform answers (no channel to the node,
// the channel lost mid-call, a timeout, a local limit) is answered by the
// agent itself with [StatusFor] of the gRPC code, the header [CodeHeader]
// naming the code (for example "UNAVAILABLE") and a JSON [Failure] body.
// A response without [CodeHeader] always comes from the platform, except on
// the local routes below.
//
// Local routes: every path under /local/ is answered by the agent itself and
// never forwarded to the node. Only root and the sandbox user may call them
// (the peer's credentials on the socket; others get 403 PERMISSION_DENIED);
// an unknown local path is 404 NOT_FOUND and a wrong method 405. POST
// [LocalDesktopPath] starts the full desktop when it is not running, as the
// platform's desktop route does, and answers 200 with a JSON [Desktop]; an
// image without the desktop gets 501 UNIMPLEMENTED.
//
// Every process inside the VM may use the socket: the whole VM is the
// sandbox, and the platform scopes each call to this sandbox only.
package guestcall

import (
	"context"
	"net"
	"net/http"

	"google.golang.org/grpc/codes"
)

const (
	// DefaultSocket is where the guest agent listens.
	DefaultSocket = "/run/bbraft/guest.sock"
	// CodeHeader is set on a response the agent made itself because the
	// call failed before the platform answered; its value is the gRPC code
	// in upper snake case ([CodeName]: "UNAVAILABLE", "DEADLINE_EXCEEDED",
	// "RESOURCE_EXHAUSTED", "INVALID_ARGUMENT", "INTERNAL"; the local routes
	// also "PERMISSION_DENIED", "NOT_FOUND", "UNIMPLEMENTED": [LocalCodeName]).
	CodeHeader = "Bbraft-Call-Code"
	// MaxBody is the largest request or response body, as nodev1 allows.
	MaxBody = 1 << 20
	// BaseURL is the URL prefix clients use; the host part is ignored.
	BaseURL = "http://guest"
	// LocalPrefix starts every path the agent answers itself.
	LocalPrefix = "/local/"
	// LocalDesktopPath starts the full desktop (POST).
	LocalDesktopPath = "/local/desktop"
)

// Desktop is the answer of POST [LocalDesktopPath]: whether the desktop's
// screen already answers, and what the agent is doing about it otherwise.
type Desktop struct {
	Ready   bool   `json:"ready"`
	Message string `json:"message,omitempty"`
}

// Failure is the JSON body of a response carrying [CodeHeader].
type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// codeNames maps the codes a guest call can fail with to their header
// spelling, and back.
var codeNames = map[codes.Code]string{
	codes.Unavailable:       "UNAVAILABLE",
	codes.DeadlineExceeded:  "DEADLINE_EXCEEDED",
	codes.ResourceExhausted: "RESOURCE_EXHAUSTED",
	codes.InvalidArgument:   "INVALID_ARGUMENT",
	codes.Internal:          "INTERNAL",
}

// localCodeNames are the codes only the local routes answer with. A guest
// call never does: a node failing a call with one of them is INTERNAL (502),
// as any code a guest call cannot fail with.
var localCodeNames = map[codes.Code]string{
	codes.PermissionDenied: "PERMISSION_DENIED",
	codes.NotFound:         "NOT_FOUND",
	codes.Unimplemented:    "UNIMPLEMENTED",
}

// LocalCodeName is [CodeName] for an answer of a local route: it also
// names PERMISSION_DENIED, NOT_FOUND and UNIMPLEMENTED.
func LocalCodeName(c codes.Code) string {
	if n, ok := localCodeNames[c]; ok {
		return n
	}
	return CodeName(c)
}

// LocalStatusFor is [StatusFor] for an answer of a local route: also
// 403 PERMISSION_DENIED, 404 NOT_FOUND and 501 UNIMPLEMENTED.
func LocalStatusFor(c codes.Code) int {
	switch c {
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.Unimplemented:
		return http.StatusNotImplemented
	}
	return StatusFor(c)
}

// CodeName returns the [CodeHeader] spelling of c; codes a guest call never
// fails with are reported as "INTERNAL".
func CodeName(c codes.Code) string {
	if n, ok := codeNames[c]; ok {
		return n
	}
	return codeNames[codes.Internal]
}

// ParseCode is the inverse of [CodeName]; ok is false for an unknown name.
func ParseCode(name string) (c codes.Code, ok bool) {
	for c, n := range codeNames {
		if n == name {
			return c, true
		}
	}
	return codes.Unknown, false
}

// StatusFor is the HTTP status of an agent-made failure response with code c:
// 503 UNAVAILABLE, 504 DEADLINE_EXCEEDED, 429 RESOURCE_EXHAUSTED,
// 400 INVALID_ARGUMENT (413 is used instead for an oversized body), and
// 502 for INTERNAL and anything else.
func StatusFor(c codes.Code) int {
	switch c {
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.InvalidArgument:
		return http.StatusBadRequest
	default:
		return http.StatusBadGateway
	}
}

// NewClient returns an HTTP client that sends every request to the agent's
// unix socket at path (DefaultSocket when empty), whatever the URL's host.
// Requests should use [BaseURL] + the API path.
func NewClient(path string) *http.Client {
	if path == "" {
		path = DefaultSocket
	}
	var d net.Dialer
	return &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return d.DialContext(ctx, "unix", path)
			},
			DisableCompression: true,
		},
		// The platform never redirects a guest call; a redirect would be a bug.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}
