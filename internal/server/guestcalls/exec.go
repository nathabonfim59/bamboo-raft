package guestcalls

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// GuestCallKeyID is the auth.Identity.KeyID of a guest call. Guest calls
// authenticate with no API key: the identity is the stamped sandbox's
// owner.
const GuestCallKeyID = "guest-call"

// Error codes the pump answers with itself.
const (
	// CodeTooLarge: a request body (413) or response body (502) over 1 MiB.
	CodeTooLarge = "guest_call_too_large"
	// CodeBusy: the stream already runs MaxInFlight calls (503).
	CodeBusy = "guest_calls_busy"
	// codeMethodNotAllowed matches the api role's own 405 answer.
	codeMethodNotAllowed = "method_not_allowed"
)

// Audit reasons for answers the pump gives without running the handler.
// Fixed strings: nothing from the call goes into them.
const (
	reasonRoute     = "not allowlisted"
	reasonMethod    = "method not allowed"
	reasonBodySize  = "request body too large"
	reasonTarget    = "sandbox not found"
	reasonWrongNode = "sandbox not on this node"
	reasonResponse  = "response too large"
	reasonPanic     = "handler panicked"
	reasonBuild     = "request build failed"
	reasonBusy      = "too many calls in flight"
	reasonAbandoned = "call abandoned"
)

// outcome is one call's answer plus what the audit line needs.
type outcome struct {
	status      int
	contentType string
	body        []byte
	pattern     string // allowlist pattern, "" when none matched
	requestID   string
	reason      string // why the pump answered itself, "" when the handler did
}

// busy answers a call the stream has no room for.
func (p *Pump) busy(context.Context, string, *nodev1.GuestCall) outcome {
	out := errorOutcome(apierr.New(http.StatusServiceUnavailable, CodeBusy, "too many guest calls in flight").Retryable(true))
	out.reason = reasonBusy
	return out
}

// serve checks one call against the allowlist, the database and the body
// limit, then runs it on the handler as the stamped sandbox's owner.
func (p *Pump) serve(ctx context.Context, nodeID string, call *nodev1.GuestCall) outcome {
	stamped := call.GetSandboxId()
	m := match(stamped, call.GetMethod(), call.GetPath())
	switch m.status {
	case 0:
	case http.StatusMethodNotAllowed:
		out := errorOutcome(apierr.New(http.StatusMethodNotAllowed, codeMethodNotAllowed, "method not allowed"))
		out.pattern, out.reason = m.pattern, reasonMethod
		return out
	default:
		out := errorOutcome(notFound())
		out.reason = reasonRoute
		return out
	}
	reject := func(e *apierr.Error, reason string) outcome {
		out := errorOutcome(e)
		out.pattern, out.reason = m.pattern, reason
		return out
	}
	if len(call.GetBody()) > MaxBody {
		return reject(apierr.New(http.StatusRequestEntityTooLarge, CodeTooLarge, "guest call body over 1 MiB"), reasonBodySize)
	}
	owner, onNode, err := p.owner(ctx, stamped)
	if err != nil || owner == "" {
		return reject(notFound(), reasonTarget)
	}
	if onNode == "" || onNode != nodeID {
		return reject(notFound(), reasonWrongNode)
	}

	ctx = auth.WithIdentity(ctx, auth.Identity{Owner: owner, KeyID: GuestCallKeyID})
	var body io.Reader = http.NoBody
	if len(call.GetBody()) > 0 {
		body = bytes.NewReader(call.GetBody())
	}
	req, err := http.NewRequestWithContext(ctx, call.GetMethod(), m.path, body)
	if err != nil {
		// match accepted method and path, so this is not the guest's doing.
		return reject(apierr.New(http.StatusInternalServerError, apierr.CodeInternal, "internal server error"), reasonBuild)
	}
	req.RequestURI = m.path
	if len(call.GetBody()) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}

	rec := &recorder{header: http.Header{}}
	if panicked := p.run(ctx, rec, req); panicked {
		return reject(apierr.New(http.StatusInternalServerError, apierr.CodeInternal, "internal server error"), reasonPanic)
	}
	requestID := rec.header.Get("X-Request-Id")
	if rec.overflow {
		out := reject(apierr.New(http.StatusBadGateway, CodeTooLarge, "guest call response over 1 MiB"), reasonResponse)
		out.requestID = cmp.Or(requestID, out.requestID)
		return out
	}
	return outcome{
		status:      cmp.Or(rec.status, http.StatusOK),
		contentType: rec.header.Get("Content-Type"),
		body:        rec.body.Bytes(),
		pattern:     m.pattern,
		requestID:   requestID,
	}
}

// run serves req into rec and reports whether the handler panicked. An
// http.Server would recover a handler's panic for its connection; here the
// panic would take down the api role, so it is recovered and logged
// without its value (it may carry request data).
func (p *Pump) run(ctx context.Context, rec *recorder, req *http.Request) (panicked bool) {
	defer func() {
		if v := recover(); v != nil {
			panicked = true
			if v != http.ErrAbortHandler {
				p.log.ErrorContext(ctx, "guest call: handler panicked", "panic_type", typeName(v))
			}
		}
	}()
	p.handler.ServeHTTP(rec, req)
	return false
}

func typeName(v any) string {
	if _, ok := v.(error); ok {
		return "error"
	}
	if _, ok := v.(string); ok {
		return "string"
	}
	return "other"
}

func notFound() *apierr.Error {
	return apierr.New(http.StatusNotFound, apierr.CodeNotFound, "not found")
}

// errorOutcome renders e as the api's error envelope.
func errorOutcome(e *apierr.Error) outcome {
	rec := &recorder{header: http.Header{}}
	apierr.WriteError(rec, nil, e)
	return outcome{
		status:      e.Status,
		contentType: rec.header.Get("Content-Type"),
		body:        rec.body.Bytes(),
		requestID:   rec.header.Get("X-Request-Id"),
	}
}

// errTooLarge stops a handler that writes more than MaxBody.
var errTooLarge = errors.New("guestcalls: response over 1 MiB")

// recorder is an http.ResponseWriter that keeps at most MaxBody bytes and
// remembers when a handler tried to write more.
type recorder struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	overflow bool
}

// Header implements http.ResponseWriter.
func (r *recorder) Header() http.Header { return r.header }

// WriteHeader implements http.ResponseWriter; only the first final status
// counts.
func (r *recorder) WriteHeader(code int) {
	if r.status != 0 || code < 200 {
		return
	}
	r.status = code
}

// Write implements http.ResponseWriter. Past MaxBody it keeps nothing more
// and fails, so the call answers 502 instead of a truncated body.
func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	if r.overflow || r.body.Len()+len(b) > MaxBody {
		r.overflow = true
		return 0, errTooLarge
	}
	return r.body.Write(b)
}
