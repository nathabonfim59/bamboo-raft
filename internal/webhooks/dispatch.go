package webhooks

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

const (
	// SendTimeout bounds one delivery attempt: connecting, sending, the
	// response headers and the bounded read of its body. A receiver
	// acknowledges by answering 2xx within it.
	SendTimeout = 5 * time.Second
	// UserAgent is the User-Agent of every delivery request.
	UserAgent = "bbraft-webhooks"
	// maxResponseRead is how much of a response body is read before the
	// connection is closed. The body is never stored.
	maxResponseRead = 4 << 10
)

// The delivery headers. Each is sent twice, under the X-Ascii- and the
// X-Bbraft- prefix, with the same value.
const (
	headerEvent     = "Event"
	headerDelivery  = "Delivery"
	headerTimestamp = "Timestamp"
	headerSignature = "Signature"
	headerAttempt   = "Attempt"
)

// HeaderPrefixes are the two families every delivery header is sent under.
var HeaderPrefixes = [...]string{"X-Ascii-", "X-Bbraft-"}

// The short categories an attempt's error is recorded as. None of them
// carries the URL, the response body or the cause's text.
const (
	OutcomeTimeout           = "timeout"
	OutcomeConnectRefused    = "connect refused"
	OutcomeTLS               = "tls"
	OutcomeDNS               = "dns"
	OutcomeAddressNotAllowed = "address not allowed"
	OutcomePortNotAllowed    = "port not allowed"
	OutcomeInvalidURL        = "invalid url"
	OutcomeConnection        = "connection error"
	OutcomeSecretUnavailable = "secret unavailable"
)

// SenderOptions configures a [Sender].
type SenderOptions struct {
	// AllowPrivateTargets lets the sender connect to non-public addresses
	// and to ports other than 443 (-webhooks.allow-private-targets). It is
	// for tests and private networks only.
	AllowPrivateTargets bool
	// RootCAs verifies receivers' certificates; nil means the system roots.
	RootCAs *x509.CertPool
	// Timeout bounds one attempt; zero means [SendTimeout].
	Timeout time.Duration
	// Lookup resolves a host name to the addresses to dial; nil means the
	// system resolver. Every address it returns is checked again when it is
	// dialed.
	Lookup func(ctx context.Context, host string) ([]netip.Addr, error)
}

// Sender posts delivery attempts. It never follows redirects, never uses a
// proxy, and refuses at connect time any address that is not public or any
// port other than 443, unless private targets are allowed: the check runs on
// the address being dialed, so a name that resolves to a public address
// first and a private one later is still refused.
type Sender struct {
	client *http.Client
}

// Attempt is one request a [Sender] makes.
type Attempt struct {
	DeliveryID string
	EventType  string
	// Attempt is the attempt number, from 1.
	Attempt int
	URL     string
	Secret  string
	Body    []byte
	// Time is the attempt's timestamp; it is signed.
	Time time.Time
}

// Outcome is what one attempt got back.
type Outcome struct {
	// Delivered is set when the receiver answered 2xx.
	Delivered bool
	// HTTPStatus is the response status; zero when there was no response.
	HTTPStatus int
	// Error is the failure category (an Outcome* constant or "status N");
	// empty when delivered.
	Error string
}

// NewSender returns a Sender with its own connection pool.
func NewSender(o SenderOptions) *Sender {
	return &Sender{client: outbound.NewClient(outbound.Options{
		Rules:   outbound.Rules{AllowPrivate: o.AllowPrivateTargets},
		RootCAs: o.RootCAs,
		Timeout: cmp.Or(o.Timeout, SendTimeout),
		Lookup:  o.Lookup,
	})}
}

// Send makes one attempt. It returns when the receiver answered or the
// attempt's timeout passed, whichever is first; ctx can end it sooner.
func (s *Sender) Send(ctx context.Context, a Attempt) Outcome {
	u, err := url.Parse(a.URL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return Outcome{Error: OutcomeInvalidURL}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(a.Body))
	if err != nil {
		return Outcome{Error: OutcomeInvalidURL}
	}
	ts := a.Time.Unix()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", UserAgent)
	values := [...][2]string{
		{headerEvent, a.EventType},
		{headerDelivery, a.DeliveryID},
		{headerTimestamp, strconv.FormatInt(ts, 10)},
		{headerSignature, Sign(a.Secret, a.DeliveryID, ts, a.Body)},
		{headerAttempt, strconv.Itoa(a.Attempt)},
	}
	for _, prefix := range HeaderPrefixes {
		for _, kv := range values {
			req.Header.Set(prefix+kv[0], kv[1])
		}
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return Outcome{Error: classify(err)}
	}
	// The body is read only so far, and only to let the connection be
	// reused; its content is never looked at.
	_, _ = io.CopyN(io.Discard, resp.Body, maxResponseRead)
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode <= 299 {
		return Outcome{Delivered: true, HTTPStatus: resp.StatusCode}
	}
	return Outcome{HTTPStatus: resp.StatusCode, Error: "status " + strconv.Itoa(resp.StatusCode)}
}

// classify turns a request error into its category without its text, which
// names the URL.
func classify(err error) string {
	switch {
	case errors.Is(err, outbound.ErrAddressNotAllowed):
		return OutcomeAddressNotAllowed
	case errors.Is(err, outbound.ErrPortNotAllowed):
		return OutcomePortNotAllowed
	case errors.Is(err, outbound.ErrLookup), is[*net.DNSError](err):
		return OutcomeDNS
	case errors.Is(err, context.DeadlineExceeded), isTimeout(err):
		return OutcomeTimeout
	case errors.Is(err, syscall.ECONNREFUSED):
		return OutcomeConnectRefused
	case is[*tls.CertificateVerificationError](err), is[tls.RecordHeaderError](err), is[tls.AlertError](err),
		is[x509.UnknownAuthorityError](err), is[x509.HostnameError](err), is[x509.CertificateInvalidError](err):
		return OutcomeTLS
	default:
		return OutcomeConnection
	}
}

// is reports whether err's chain holds a T.
func is[T error](err error) bool {
	_, ok := errors.AsType[T](err)
	return ok
}

// isTimeout reports whether err says it is a timeout.
func isTimeout(err error) bool {
	t, ok := errors.AsType[interface {
		error
		Timeout() bool
	}](err)
	return ok && t.Timeout()
}

// LoadRootCAs returns the system roots plus the PEM certificates in path
// (-webhooks.ca-file); an empty path returns nil, the system roots alone. A
// file that cannot be read or holds no certificate is an error.
func LoadRootCAs(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("webhooks: read ca file: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errors.New("webhooks: ca file holds no PEM certificate")
	}
	return pool, nil
}

// RetryDelay is how long a delivery waits after its failed attempt n (from 1)
// before attempt n+1: 10 s × 4^(n-1), at most one hour.
func RetryDelay(n int) time.Duration {
	const (
		first = 10 * time.Second
		limit = time.Hour
	)
	d := first
	for i := 1; i < n && d < limit; i++ {
		d *= 4
	}
	return min(d, limit)
}

const (
	// DefaultConcurrency is how many attempts one dispatcher runs at once.
	DefaultConcurrency = 16
	// DefaultPerWebhook is how many of them may go to one webhook.
	DefaultPerWebhook = 2
	// dispatchInterval is how often the dispatcher looks for due deliveries
	// when nothing woke it.
	dispatchInterval = time.Second
	// maintenanceInterval is how often stranded and old deliveries are
	// cleaned up.
	maintenanceInterval = time.Minute
	// deliveryLease is how long a claim holds a delivery; it is far longer
	// than an attempt can take.
	deliveryLease = time.Minute
	// finishTimeout bounds recording an attempt's outcome.
	finishTimeout = 10 * time.Second
	// DeliveryRetention is how long delivered and failed deliveries are kept.
	DeliveryRetention = 7 * 24 * time.Hour
	// pruneBatch is how many old deliveries one statement deletes.
	pruneBatch = 500
)

// DispatchStore is what the dispatcher needs from the database.
type DispatchStore interface {
	ClaimWebhookDeliveries(ctx context.Context, p db.ClaimWebhookDeliveriesParams) ([]db.WebhookDelivery, error)
	FinishWebhookDelivery(ctx context.Context, r db.WebhookDeliveryResult) error
	FailStrandedWebhookDeliveries(ctx context.Context) (int64, error)
	PruneWebhookDeliveries(ctx context.Context, age time.Duration, limit int) (int64, error)
}

// AttemptSender makes one delivery attempt; [*Sender] is the real one.
type AttemptSender interface {
	Send(ctx context.Context, a Attempt) Outcome
}

// Dispatcher sends queued deliveries: it claims due ones under a lease, posts
// each attempt, and records the outcome (delivered, retried after
// [RetryDelay], or failed after [db.WebhookMaxAttempts]). Any number of
// dispatchers can run against one database; the lease keeps them from
// sending one attempt twice. It also fails deliveries stranded by a crashed
// dispatcher and deletes finished ones after [DeliveryRetention].
type Dispatcher struct {
	Store  DispatchStore
	Sender AttemptSender
	Log    *slog.Logger
	// Wake, when not nil, makes the dispatcher look for due deliveries now
	// (the fan-out signals it after queueing some).
	Wake <-chan struct{}
	// LeaseOwner names this dispatcher in its claims; empty means a fresh
	// random name.
	LeaseOwner string
	// Concurrency is how many attempts run at once; zero means
	// [DefaultConcurrency].
	Concurrency int
	// PerWebhook is how many of them may go to one webhook; zero means
	// [DefaultPerWebhook]. The cap is per dispatcher: two dispatchers can
	// each have that many in flight to one webhook.
	PerWebhook int
	// Interval between polls; zero means one second.
	Interval time.Duration
	// MaintenanceInterval between clean-ups; zero means one minute.
	MaintenanceInterval time.Duration
	// Now is the clock for the signed timestamp; nil means time.Now.
	Now func() time.Time
}

// Run dispatches until ctx ends, then stops claiming, waits for the attempts
// in flight (each bounded by its timeout) and returns ctx's error.
func (d Dispatcher) Run(ctx context.Context) error {
	owner := d.LeaseOwner
	if owner == "" {
		owner = NewLeaseOwner()
	}
	concurrency := cmp.Or(d.Concurrency, DefaultConcurrency)
	perWebhook := cmp.Or(d.PerWebhook, DefaultPerWebhook)
	now := d.Now
	if now == nil {
		now = time.Now
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	done := make(chan string, concurrency)
	inFlight := map[string]int{}
	total := 0

	poll := time.NewTicker(cmp.Or(d.Interval, dispatchInterval))
	defer poll.Stop()
	maintain := time.NewTicker(cmp.Or(d.MaintenanceInterval, maintenanceInterval))
	defer maintain.Stop()
	d.maintain(ctx)

	for {
		if free := concurrency - total; free > 0 && ctx.Err() == nil {
			claimed, err := d.Store.ClaimWebhookDeliveries(ctx, db.ClaimWebhookDeliveriesParams{
				LeaseOwner: owner,
				Limit:      free,
				Lease:      deliveryLease,
				PerWebhook: perWebhook,
				InFlight:   inFlight,
			})
			if err != nil && ctx.Err() == nil {
				d.Log.Warn("webhook dispatcher: claim failed", "error", err)
			}
			for _, del := range claimed {
				inFlight[del.WebhookID]++
				total++
				wg.Go(func() {
					d.attempt(ctx, del, now)
					done <- del.WebhookID
				})
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case id := <-done:
			if inFlight[id]--; inFlight[id] <= 0 {
				delete(inFlight, id)
			}
			total--
		case <-d.Wake:
		case <-poll.C:
		case <-maintain.C:
			d.maintain(ctx)
		}
	}
}

// attempt sends one claimed delivery and records the outcome. Neither is cut
// short by ctx: the send is bounded by its own timeout.
func (d Dispatcher) attempt(ctx context.Context, del db.WebhookDelivery, now func() time.Time) {
	ctx = context.WithoutCancel(ctx)
	var out Outcome
	if del.SecretErr != nil {
		out = Outcome{Error: OutcomeSecretUnavailable}
	} else {
		out = d.Sender.Send(ctx, Attempt{
			DeliveryID: del.ID,
			EventType:  del.EventType,
			Attempt:    del.Attempt,
			URL:        del.URL,
			Secret:     del.Secret,
			Body:       del.Payload,
			Time:       now(),
		})
	}
	res := db.WebhookDeliveryResult{
		ID:         del.ID,
		LeaseOwner: del.LeaseOwner,
		Attempt:    del.Attempt,
		HTTPStatus: out.HTTPStatus,
		Error:      out.Error,
	}
	switch {
	case out.Delivered:
		res.Status = db.WebhookDeliveryDelivered
	case del.Attempt >= db.WebhookMaxAttempts:
		res.Status = db.WebhookDeliveryFailed
	default:
		res.Status = db.WebhookDeliveryPending
		res.RetryAfter = RetryDelay(del.Attempt)
	}
	finishCtx, cancel := context.WithTimeout(ctx, finishTimeout)
	defer cancel()
	err := d.Store.FinishWebhookDelivery(finishCtx, res)
	switch {
	case errors.Is(err, db.ErrWebhookDeliveryNotLeased):
		d.Log.Info("webhook delivery: attempt no longer leased; result dropped", "delivery", del)
		return
	case err != nil:
		d.Log.Warn("webhook delivery: recording the outcome failed", "delivery", del, "error", err)
		return
	}
	switch res.Status {
	case db.WebhookDeliveryDelivered:
		d.Log.Debug("webhook delivered", "delivery", del, "status", out.HTTPStatus)
	case db.WebhookDeliveryFailed:
		d.Log.Warn("webhook delivery failed for good", "delivery", del, "status", out.HTTPStatus, "error", out.Error)
	default:
		d.Log.Info("webhook delivery attempt failed; will retry", "delivery", del,
			"status", out.HTTPStatus, "error", out.Error, "retry_in", res.RetryAfter)
	}
}

// maintain fails stranded deliveries and deletes old finished ones.
func (d Dispatcher) maintain(ctx context.Context) {
	if n, err := d.Store.FailStrandedWebhookDeliveries(ctx); err != nil {
		if ctx.Err() == nil {
			d.Log.Warn("webhook dispatcher: failing stranded deliveries", "error", err)
		}
	} else if n > 0 {
		d.Log.Warn("webhook deliveries failed after their last attempt was lost", "count", n)
	}
	for ctx.Err() == nil {
		n, err := d.Store.PruneWebhookDeliveries(ctx, DeliveryRetention, pruneBatch)
		if err != nil {
			if ctx.Err() == nil {
				d.Log.Warn("webhook dispatcher: pruning old deliveries", "error", err)
			}
			return
		}
		if n < pruneBatch {
			return
		}
	}
}

// NewLeaseOwner returns a lease owner name unique to this process and call:
// host, process id and random bytes.
func NewLeaseOwner() string {
	host, _ := os.Hostname()
	var b [6]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("webhooks-%s-%d-%s", cmp.Or(host, "host"), os.Getpid(), hex.EncodeToString(b[:]))
}
