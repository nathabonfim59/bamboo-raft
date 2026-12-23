package telemetry

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// Class says what became of a request, finely enough to act on. Nothing the
// receiver wrote is kept: the text of a result is fixed by its class.
type Class string

// The classes of a request's outcome.
const (
	// ClassOK: the receiver answered 2xx.
	ClassOK Class = "ok"
	// ClassRejected: 2xx, and the answer said that N records were rejected.
	ClassRejected Class = "rejected"
	// ClassDNS: the name did not resolve.
	ClassDNS Class = "dns"
	// ClassConnection: no connection (refused, reset, closed early).
	ClassConnection Class = "connection"
	// ClassTLS: the TLS handshake or the certificate failed.
	ClassTLS Class = "tls"
	// ClassTimeout: no answer in time (also HTTP 408).
	ClassTimeout Class = "timeout"
	// ClassAddress: the address is not allowed (not public).
	ClassAddress Class = "address"
	// ClassPort: the port is not allowed.
	ClassPort Class = "port"
	// ClassAuth: HTTP 401 or 403.
	ClassAuth Class = "auth"
	// ClassClient: another 4xx.
	ClassClient Class = "client"
	// ClassRateLimited: HTTP 429.
	ClassRateLimited Class = "rate_limited"
	// ClassServer: HTTP 502, 503 or 504: the receiver is not able now.
	ClassServer Class = "server"
	// ClassServerError: another 5xx.
	ClassServerError Class = "server_error"
	// ClassRedirect: a 3xx answer; redirects are not followed.
	ClassRedirect Class = "redirect"
	// ClassBadAnswer: an answer that is none of the above.
	ClassBadAnswer Class = "bad_answer"
	// ClassCanceled: the caller's context ended; nothing is known.
	ClassCanceled Class = "canceled"
	// ClassBusy: a test export that did not start because others run.
	ClassBusy Class = "busy"
	// ClassInternal: the server could not build the export (no request was made).
	ClassInternal Class = "internal"
)

// The texts of the classes. They are fixed: they hold nothing of the receiver's
// answer and nothing of the request.
var classText = map[Class]string{
	ClassDNS:         "the receiver's name did not resolve",
	ClassConnection:  "the connection to the receiver failed",
	ClassTLS:         "the TLS handshake with the receiver failed",
	ClassTimeout:     "the receiver did not answer in time",
	ClassAddress:     "the receiver's address is not allowed",
	ClassPort:        "the receiver's port is not allowed",
	ClassAuth:        "the receiver refused the credentials",
	ClassClient:      "the receiver refused the request",
	ClassRateLimited: "the receiver asked to slow down",
	ClassServer:      "the receiver is not able to take requests now",
	ClassServerError: "the receiver failed to process the request",
	ClassRedirect:    "the receiver answered with a redirect",
	ClassBadAnswer:   "the receiver's answer was not understood",
	ClassBusy:        "another test export is running; try again in a moment",
	ClassInternal:    "an internal error stopped the export",
}

// Result is the outcome of one request.
type Result struct {
	Class Class
	// Status is the HTTP status, 0 when there was no answer.
	Status int
	// Rejected is the number of records a 2xx answer said were rejected.
	Rejected int
	// RetryAfter is the receiver's Retry-After, capped at [RetryCap]; zero when
	// there was none.
	RetryAfter time.Duration
}

// Accepted reports whether the receiver took the request (2xx).
func (r Result) Accepted() bool { return r.Class == ClassOK || r.Class == ClassRejected }

// Retry reports whether the same request may work later: a receiver that is not
// able now (429, 502, 503, 504, 408), a network failure and a timeout. A refusal
// that will not change (credentials, a malformed request, a redirect, an address
// or port that is not allowed, a TLS failure) is not retried.
func (r Result) Retry() bool {
	switch r.Class {
	case ClassConnection, ClassTimeout, ClassRateLimited, ClassServer, ClassDNS:
		return true
	}
	return false
}

// Message is the fixed text of the result, "" when the receiver took the
// request without rejecting records.
func (r Result) Message() string {
	switch r.Class {
	case ClassOK:
		return ""
	case ClassRejected:
		return fmt.Sprintf("the receiver rejected %d records", r.Rejected)
	}
	return classText[r.Class]
}

// Failure is the record of a result that did not work, nil when it did.
func (r Result) Failure() *db.TelemetryFailure {
	if r.Accepted() {
		return nil
	}
	f := &db.TelemetryFailure{Message: r.Message()}
	if r.Status != 0 {
		f.Status = &r.Status
	}
	return f
}

// Poster makes one export request; [*Exporter] is the real one.
type Poster interface {
	// Post sends body to endpoint+path with the account's headers.
	Post(ctx context.Context, endpoint, path string, auth db.TelemetryAuth, body []byte) Result
}

// The request paths below an endpoint.
const (
	PathMetrics = "/v1/metrics"
	PathLogs    = "/v1/logs"
)

// ExporterOptions configures an [Exporter].
type ExporterOptions struct {
	// AllowPrivate lets requests go to non-public addresses and any port (tests
	// and private networks only).
	AllowPrivate bool
	// RootCAs verifies receivers' certificates; nil means the system roots.
	RootCAs *x509.CertPool
	// Timeout bounds one request; zero means [RequestTimeout].
	Timeout time.Duration
	// Lookup resolves a host name; nil means the system resolver. Every address
	// is checked again when it is dialed.
	Lookup func(ctx context.Context, host string) ([]netip.Addr, error)
}

// Rules are the destinations that may be requested: public addresses on port 443
// or 4318. The URL check of the API and the dial check of the exporter read the
// same rules.
func Rules(allowPrivate bool) outbound.Rules {
	return outbound.Rules{Ports: []uint16{443, 4318}, AllowPrivate: allowPrivate}
}

// Exporter posts export requests through [outbound]'s client: no proxy, no
// redirects, TLS 1.2 or later, and each address is checked as it is dialed.
type Exporter struct {
	client *http.Client
}

// NewExporter returns an Exporter with its own connection pool.
func NewExporter(o ExporterOptions) *Exporter {
	timeout := o.Timeout
	if timeout == 0 {
		timeout = RequestTimeout
	}
	return &Exporter{client: outbound.NewClient(outbound.Options{
		Rules: Rules(o.AllowPrivate), RootCAs: o.RootCAs, Timeout: timeout, Lookup: o.Lookup,
	})}
}

var _ Poster = (*Exporter)(nil)

// Post implements [Poster]. It reads at most [ResponseLimit] bytes of the answer
// and keeps none of them but a number of rejected records.
func (e *Exporter) Post(ctx context.Context, endpoint, path string, auth db.TelemetryAuth, body []byte) Result {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+path, bytes.NewReader(body))
	if err != nil {
		// Our own fault (a URL that was checked when it was saved), not the receiver's.
		return Result{Class: ClassInternal}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "bbraft-telemetry")
	auth.Each(func(name, value string) { req.Header.Set(name, value) })
	resp, err := e.client.Do(req)
	if err != nil {
		return Result{Class: classify(ctx, err)}
	}
	defer resp.Body.Close()
	answer, readErr := io.ReadAll(io.LimitReader(resp.Body, ResponseLimit))
	res := Result{Status: resp.StatusCode}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		res.Class = ClassOK
		if rejected := rejectedRecords(answer); readErr == nil && rejected > 0 {
			res.Class, res.Rejected = ClassRejected, rejected
		}
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		res.Class = ClassRedirect
	case resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusForbidden:
		res.Class = ClassAuth
	case resp.StatusCode == http.StatusRequestTimeout:
		res.Class = ClassTimeout
	case resp.StatusCode == http.StatusTooManyRequests:
		res.Class = ClassRateLimited
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		res.Class = ClassClient
	case resp.StatusCode == http.StatusBadGateway, resp.StatusCode == http.StatusServiceUnavailable,
		resp.StatusCode == http.StatusGatewayTimeout:
		res.Class = ClassServer
	case resp.StatusCode >= 500:
		res.Class = ClassServerError
	default:
		res.Class = ClassBadAnswer
	}
	if res.Class == ClassRateLimited || res.Class == ClassServer {
		res.RetryAfter = retryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	return res
}

// classify turns a transport error into a class. The error text is dropped: it
// can hold the host.
func classify(ctx context.Context, err error) Class {
	var (
		dnsErr   *net.DNSError
		certErr  *tls.CertificateVerificationError
		recErr   tls.RecordHeaderError
		unknown  x509.UnknownAuthorityError
		hostname x509.HostnameError
		invalid  x509.CertificateInvalidError
		alert    tls.AlertError
		netErr   net.Error
	)
	switch {
	case errors.Is(err, outbound.ErrAddressNotAllowed):
		return ClassAddress
	case errors.Is(err, outbound.ErrPortNotAllowed):
		return ClassPort
	case errors.Is(err, outbound.ErrLookup), errors.As(err, &dnsErr):
		return ClassDNS
	case ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded):
		return ClassCanceled
	case errors.As(err, &certErr), errors.As(err, &recErr), errors.As(err, &unknown),
		errors.As(err, &hostname), errors.As(err, &invalid), errors.As(err, &alert):
		return ClassTLS
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &netErr) && netErr.Timeout():
		return ClassTimeout
	}
	return ClassConnection
}

// rejectedRecords reads the number of rejected records from the answer of an
// OTLP export (partialSuccess.rejectedLogRecords or rejectedDataPoints, a number
// or a decimal string, as protobuf JSON writes an int64). Anything that is not
// that reads as zero: the text of an answer is never used.
func rejectedRecords(answer []byte) int {
	if len(bytes.TrimSpace(answer)) == 0 {
		return 0
	}
	var out struct {
		PartialSuccess struct {
			Logs   jsontext.Value `json:"rejectedLogRecords"`
			Points jsontext.Value `json:"rejectedDataPoints"`
		} `json:"partialSuccess"`
	}
	if err := json.Unmarshal(answer, &out, json.RejectUnknownMembers(false)); err != nil {
		return 0
	}
	n := max(count(out.PartialSuccess.Logs), count(out.PartialSuccess.Points))
	return min(n, 1<<30)
}

// count reads a JSON number or numeric string as a count, 0 when it is neither.
func count(v jsontext.Value) int {
	text := strings.Trim(string(v), `"`)
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return int(min(n, 1<<30))
}

// retryAfter reads a Retry-After header (seconds or an HTTP date) as a wait,
// capped at [RetryCap]; zero when it is absent or does not parse.
func retryAfter(header string, now time.Time) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(header, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return min(time.Duration(min(secs, int64(RetryCap/time.Second)))*time.Second, RetryCap)
	}
	if at, err := http.ParseTime(header); err == nil {
		if d := at.Sub(now); d > 0 {
			return min(d, RetryCap)
		}
	}
	return 0
}
