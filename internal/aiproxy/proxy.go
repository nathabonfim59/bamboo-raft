package aiproxy

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"maps"
	"mime"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outbound"
)

// Store is what the proxy reads: the placeholder lookup and the opened keys.
// *db.Store implements it.
type Store interface {
	// AIPlaceholder answers what a valid placeholder stands for:
	// [db.ErrNotFound] for an unknown or revoked one, the grant with
	// [db.ErrAIBlocked] for a blocked sandbox.
	AIPlaceholder(ctx context.Context, placeholder string) (db.AIPlaceholderGrant, error)
	// CredentialSecrets opens the active key of every credential of the
	// profile and every custom API.
	CredentialSecrets(ctx context.Context, owner, profile uuid.UUID) (db.CredentialSecrets, error)
}

// Options configures a [Proxy].
type Options struct {
	// Store is required.
	Store Store
	// Sink receives the usage of each forwarded request; nil drops it.
	Sink Sink
	// Logger gets one line per request; nil logs nothing.
	Logger *slog.Logger
	// Limits; a zero field takes its default.
	Limits Limits
	// ProviderTransport carries requests to the providers' fixed origins;
	// nil is the proxy's own transport (no proxy from the environment, no
	// compression added, TLS 1.2 at least).
	ProviderTransport http.RoundTripper
	// CustomTransport carries requests to custom APIs; nil is the transport
	// of internal/outbound, which checks every address when it dials it.
	CustomTransport http.RoundTripper
	// Origins replaces the origin of provider route prefixes (tests only).
	Origins map[string]string
	// AllowPrivateCustomAPIs is -aiproxy.allow-private-custom-apis. The proxy
	// checks it again for every request: a custom API saved as plain http (or on
	// a private address) while the flag was on is refused once it is off, with a
	// reason that says so. The dial check of CustomTransport does the rest.
	AllowPrivateCustomAPIs bool
	// Now is the clock (tests only); nil is time.Now.
	Now func() time.Time

	// splice replaces the body splice (tests only).
	splice spliceFunc
}

// spliceFunc splices a request body and returns it with the request's model.
type spliceFunc func(b []byte, rt route, w wire, sandbox string, h http.Header) ([]byte, string)

// Stats counts what the proxy did that a log line would not show.
type Stats struct {
	// SpliceSkipped counts request bodies of the three wire shapes that were
	// not one JSON object and were forwarded untouched.
	SpliceSkipped int64
	// UsageLost counts answers whose usage parser stopped.
	UsageLost int64
}

// Proxy is the aiproxy role's HTTP handler.
type Proxy struct {
	store     Store
	sink      Sink
	logger    *slog.Logger
	limits    Limits
	providerT http.RoundTripper
	customT   http.RoundTripper
	origins   map[string]string
	privateOK bool
	now       func() time.Time
	splice    spliceFunc

	lookups   *ttlCache[[sha256.Size]byte, lookupResult]
	secrets   *ttlCache[secretsKey, secretsResult]
	knownGood *ttlCache[[sha256.Size]byte, struct{}]
	limiter   *limiter

	spliceSkipped atomic.Int64
	usageLost     atomic.Int64
}

// lookupResult is a cached placeholder lookup: the grant, and nil,
// [db.ErrNotFound] or [db.ErrAIBlocked].
type lookupResult struct {
	grant db.AIPlaceholderGrant
	err   error
}

type secretsKey struct{ owner, profile uuid.UUID }

// secretsResult is a cached set of opened keys. Secret: it is never logged.
type secretsResult struct {
	keys map[string]string
	apis map[string]customAPI
}

// holds reports whether the set has the credential (an API key id, or
// custom:<NAME>).
func (s secretsResult) holds(credential string) bool {
	if name, ok := strings.CutPrefix(credential, credprofiles.CustomCredentialPrefix); ok {
		_, ok := s.apis[name]
		return ok
	}
	_, ok := s.keys[credential]
	return ok
}

// customAPI is an opened custom API.
type customAPI struct {
	value, baseURL string
}

// errNoStore is a Proxy without a store.
var errNoStore = errors.New("aiproxy: a store is required")

// New returns the proxy.
func New(o Options) (*Proxy, error) {
	if o.Store == nil {
		return nil, errNoStore
	}
	p := &Proxy{
		store:     o.Store,
		sink:      o.Sink,
		logger:    o.Logger,
		limits:    o.Limits.withDefaults(),
		providerT: o.ProviderTransport,
		customT:   o.CustomTransport,
		origins:   o.Origins,
		privateOK: o.AllowPrivateCustomAPIs,
		now:       o.Now,
		splice:    o.splice,
		lookups:   newTTLCache[[sha256.Size]byte, lookupResult](cacheTTL),
		secrets:   newTTLCache[secretsKey, secretsResult](cacheTTL),
		knownGood: newTTLCache[[sha256.Size]byte, struct{}](knownGoodTTL),
	}
	p.limiter = newLimiter(p.limits)
	if p.sink == nil {
		p.sink = DiscardSink{}
	}
	if p.logger == nil {
		p.logger = slog.New(slog.DiscardHandler)
	}
	if p.now == nil {
		p.now = time.Now
	}
	if p.providerT == nil {
		p.providerT = newProviderTransport()
	}
	if p.customT == nil {
		// Only the transport: the client's Timeout would bound the whole
		// answer, which for a stream is the conversation's turn. Its dial
		// timeout stays; RoundTrip follows no redirect.
		p.customT = outbound.NewClient(outbound.Options{Timeout: 30 * time.Second}).Transport
	}
	return p, nil
}

// Stats returns the counters so far.
func (p *Proxy) Stats() Stats {
	return Stats{SpliceSkipped: p.spliceSkipped.Load(), UsageLost: p.usageLost.Load()}
}

// newProviderTransport is the transport to the providers' fixed origins.
func newProviderTransport() *http.Transport {
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy:                  nil,
		DialContext:            dialer.DialContext,
		TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:    10 * time.Second,
		ForceAttemptHTTP2:      true,
		MaxIdleConns:           256,
		MaxIdleConnsPerHost:    64,
		IdleConnTimeout:        90 * time.Second,
		MaxResponseHeaderBytes: 1 << 20,
		// The answer reaches the client as the provider sent it, and the
		// client's Accept-Encoding goes upstream as it was.
		DisableCompression: true,
	}
}

// errIdle cancels a request that was idle for the idle timeout.
var errIdle = errors.New("aiproxy: idle timeout")

// route is a parsed request path.
type route struct {
	// name is the route for logs: a provider prefix, or "custom".
	name string
	// provider is the provider of a provider route.
	provider provider
	// custom is the custom API name of a /custom/<NAME> route, else "".
	custom string
	// rest is the escaped path after the prefix: "" or "/...".
	rest string
}

// credential is the credential id the route stands for.
func (rt route) credential() string {
	if rt.custom != "" {
		return credprofiles.CustomCredential(rt.custom)
	}
	return rt.provider.credential
}

// parseRoute splits an escaped path into the route and the rest. The rest
// may not hold a dot segment, escaped or not: on a custom API it could leave
// the registered base path.
func parseRoute(escaped string) (route, refusal, bool) {
	path, ok := strings.CutPrefix(escaped, "/")
	if !ok {
		return route{}, refuseNotFound, false
	}
	prefix, rest, hasRest := strings.Cut(path, "/")
	var rt route
	if prefix == customPrefix {
		if !hasRest {
			return route{}, refuseNotFound, false
		}
		var name string
		name, rest, hasRest = strings.Cut(rest, "/")
		if credprofiles.ValidateCustomAPIName(name) != nil {
			return route{}, refuseNotFound, false
		}
		rt = route{name: customPrefix, custom: name}
	} else {
		pr, ok := providers[prefix]
		if !ok {
			return route{}, refuseNotFound, false
		}
		rt = route{name: prefix, provider: pr}
	}
	if !hasRest {
		return rt, 0, true
	}
	for seg := range strings.SplitSeq(rest, "/") {
		s, err := url.PathUnescape(seg)
		if err != nil || s == "." || s == ".." {
			return route{}, refuseBadRequest, false
		}
	}
	rt.rest = "/" + rest
	return rt, 0, true
}

// requestState is what one request carries to its log line and usage row.
type requestState struct {
	route    string
	wire     wire
	status   int
	bytesIn  int64
	bytesOut int64
	sandbox  string
	outcome  string
}

// ServeHTTP forwards one request.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := p.now()
	st := &requestState{outcome: "ok"}
	defer func() {
		p.logger.LogAttrs(r.Context(), slog.LevelInfo, "aiproxy: request",
			slog.String("route", st.route),
			slog.String("wire", st.wire.String()),
			slog.Int("status", st.status),
			slog.Int64("bytes_in", st.bytesIn),
			slog.Int64("bytes_out", st.bytesOut),
			slog.Duration("duration", p.now().Sub(start)),
			slog.String("sandbox", st.sandbox),
			slog.String("outcome", st.outcome))
	}()

	rt, why, ok := parseRoute(r.URL.EscapedPath())
	if !ok {
		st.outcome = "route"
		st.status = writeRefusal(w, shapeOpenAI, why)
		return
	}
	st.route = rt.name
	st.wire = wireOf(r.Method, rt.rest)
	shape := shapeFor(rt.provider.shape, st.wire)
	refuse := func(outcome string, why refusal) {
		st.outcome = outcome
		st.status = writeRefusal(w, shape, why)
	}
	if cutWouldBeInvisible(r) {
		refuse("http_version", refuseHTTPVersion)
		return
	}
	if r.Method == http.MethodConnect || r.Header.Get("Upgrade") != "" {
		refuse("upgrade", refuseBadRequest)
		return
	}

	placeholder := findPlaceholder(r.Header, r.URL.RawQuery, rt.custom != "")
	if placeholder == "" {
		refuse("no_placeholder", refuseUnauthorized)
		return
	}
	hash := credprofiles.PlaceholderHash(placeholder)
	addr := remoteHost(r.RemoteAddr)
	now := p.now()
	if _, good := p.knownGood.get(hash, now); !good && !p.limiter.lookupAllowed(addr, now) {
		refuse("failure_limit", refuseLimited)
		return
	}
	grant, err := p.lookup(r.Context(), placeholder, hash)
	switch {
	case errors.Is(err, db.ErrNotFound):
		p.limiter.failed(addr, now)
		refuse("unknown_placeholder", refuseUnauthorized)
		return
	case errors.Is(err, db.ErrAIBlocked):
		st.sandbox = grant.SandboxID
		refuse("blocked", refuseBlocked)
		return
	case err != nil:
		refuse("lookup_error", refuseUnavailable)
		return
	}
	st.sandbox = grant.SandboxID
	if grant.Credential != rt.credential() {
		// A valid placeholder of another credential: unknown here.
		p.limiter.failed(addr, now)
		refuse("other_credential", refuseUnauthorized)
		return
	}
	p.knownGood.put(hash, struct{}{}, now)

	phKey := string(hash[:])
	if !p.limiter.acquire(phKey, grant.SandboxID, now) {
		refuse("limit", refuseLimited)
		return
	}
	defer p.limiter.release(phKey, grant.SandboxID)

	secrets, err := p.openSecrets(r.Context(), grant)
	if err != nil {
		refuse("secrets_error", refuseUnavailable)
		return
	}
	var (
		secret string
		origin string
	)
	if rt.custom != "" {
		api, ok := secrets.apis[rt.custom]
		if !ok {
			refuse("no_credential", refuseUnauthorized)
			return
		}
		secret, origin = api.value, strings.TrimSuffix(api.baseURL, "/")
		if !p.privateOK && strings.HasPrefix(origin, "http://") {
			// Saved while the flag was on. Counted as an error; the URL is not
			// in the answer or the log.
			p.sink.Record(Usage{SandboxID: grant.SandboxID, Owner: grant.Owner, Profile: grant.Profile,
				ProfileOwner: grant.ProfileOwner, Credential: grant.Credential, Error: true, Time: p.now()})
			refuse("private_not_allowed", refuseNeedsPrivate)
			return
		}
	} else {
		key, ok := secrets.keys[rt.provider.credential]
		if !ok {
			refuse("no_credential", refuseUnauthorized)
			return
		}
		secret, origin = key, rt.provider.origin
		if o, ok := p.origins[rt.name]; ok {
			origin = o
		}
	}

	// The body: read and spliced for the three wire shapes, streamed
	// through unread for anything else.
	var (
		body   io.Reader = r.Body
		length           = r.ContentLength
		model  string
	)
	if st.wire == wireMessages || st.wire == wireChat || st.wire == wireResponses {
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, p.limits.MaxBody))
		if err != nil {
			if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
				refuse("too_large", refuseTooLarge)
			} else {
				refuse("body_error", refuseBadRequest)
			}
			return
		}
		b, model = p.prepareBody(b, rt, st.wire, grant.SandboxID, r.Header)
		body, length = bytes.NewReader(b), int64(len(b))
	} else if r.ContentLength == 0 {
		body = http.NoBody
	}

	query := r.URL.RawQuery
	if rt.custom != "" {
		query = strings.ReplaceAll(query, placeholder, url.QueryEscape(secret))
	}
	target := origin + rt.rest
	if query != "" || r.URL.ForceQuery {
		target += "?" + query
	}

	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	idle := time.AfterFunc(p.limits.IdleTimeout, func() { cancel(errIdle) })
	defer idle.Stop()

	out, err := http.NewRequestWithContext(ctx, r.Method, target, body)
	if err != nil {
		refuse("bad_target", refuseBadRequest)
		return
	}
	out.ContentLength = length
	if length == 0 {
		out.Body, out.GetBody = http.NoBody, nil
	}
	out.Header = forwardHeaders(r.Header, true)
	if rt.custom != "" {
		replaceInHeaders(out.Header, placeholder, secret)
	} else {
		replaceAuth(out.Header, placeholder, secret)
	}
	if _, ok := out.Header["User-Agent"]; !ok {
		out.Header["User-Agent"] = []string{""} // the transport adds none
	}
	st.bytesIn = max(length, 0)

	transport := p.providerT
	if rt.custom != "" {
		transport = p.customT
	}
	usage := Usage{SandboxID: grant.SandboxID, Owner: grant.Owner, Profile: grant.Profile,
		ProfileOwner: grant.ProfileOwner, Credential: grant.Credential, Model: model}
	res, err := transport.RoundTrip(out)
	if err != nil {
		usage.Error = true
		usage.Time = p.now()
		p.sink.Record(usage)
		switch {
		case r.Context().Err() != nil:
			st.outcome, st.status = "client_gone", 499
		case errors.Is(context.Cause(ctx), errIdle):
			refuse("idle_timeout", refuseUpstream)
		case rt.custom != "" && !p.privateOK && errors.Is(err, outbound.ErrPrivateNetworkAddress):
			// Only where the flag would help: loopback, link-local, metadata and
			// the like are refused with it on too and keep the plain refusal.
			refuse("private_not_allowed", refuseNeedsPrivate)
		case errors.Is(err, outbound.ErrAddressNotAllowed), errors.Is(err, outbound.ErrPortNotAllowed):
			refuse("address_not_allowed", refuseUpstream)
		default:
			// The error is never logged: its URL may hold a custom API's
			// secret in the query.
			refuse("upstream_error", refuseUpstream)
		}
		return
	}
	defer res.Body.Close()

	h := w.Header()
	maps.Copy(h, forwardHeaders(res.Header, false))
	for k := range res.Trailer {
		h.Add("Trailer", k)
	}
	st.status = res.StatusCode
	w.WriteHeader(res.StatusCode)

	var parser *usageParser
	if res.StatusCode/100 == 2 {
		mt, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
		parser = newUsageParser(st.wire, mt == "text/event-stream", res.Header.Get("Content-Encoding"))
	}
	cut := p.copyResponse(ctx, w, res.Body, idle, parser, st)
	for k, v := range res.Trailer {
		h[http.TrailerPrefix+k] = v
	}

	usage.Error = res.StatusCode >= 400 || cut
	if c, ok := parser.result(); ok {
		usage.Model = cmp.Or(usage.Model, c.model)
		usage.Input, usage.Output, usage.CacheRead, usage.CacheWrite = c.input, c.output, c.cacheRead, c.cacheWrite
	} else if parser != nil {
		p.usageLost.Add(1)
	}
	usage.Time = p.now()
	p.sink.Record(usage)
	if cut {
		if errors.Is(context.Cause(ctx), errIdle) {
			st.outcome = "idle_timeout"
		} else {
			st.outcome = "cut"
		}
		// The client must see an incomplete answer, not a short complete
		// one: the server aborts the connection (or the HTTP/2 stream), and
		// an answer without a length is chunked, since older protocols are
		// refused. The deferred log line and releases still run.
		panic(http.ErrAbortHandler)
	}
}

// cutWouldBeInvisible reports a request whose protocol cannot show a cut
// answer. Before HTTP/1.1 there is no chunked encoding: a streamed answer
// ends where the connection closes, so an aborted one looks complete.
func cutWouldBeInvisible(r *http.Request) bool {
	return !r.ProtoAtLeast(1, 1)
}

// copyResponse copies the answer to the client as it comes: each read is
// written and flushed before the next, and a copy goes to the parser after
// the client has it. Each read and each write resets the idle timer; a write
// that the client does not take within the idle timeout fails. It reports
// whether the answer was cut (the provider's or the client's side).
//
// ctx is the upstream request's. An answer that ends after ctx was cancelled
// (the idle timeout, the server stopping, the client leaving) is cut even
// though its read saw a plain end: cancelling closes the upstream connection,
// TLS says goodbye before it closes, and a provider can finish its answer in
// between. The price: an answer that was whole, cancelled just before its last
// read returned, is cut and counted as an error too, since the two look the
// same here. With a Content-Length the client still has every byte of it.
func (p *Proxy) copyResponse(ctx context.Context, w http.ResponseWriter, body io.Reader, idle *time.Timer, parser *usageParser, st *requestState) bool {
	rc := http.NewResponseController(w)
	buf := make([]byte, 32<<10)
	for {
		n, rerr := body.Read(buf)
		// Sampled before the write: the client cannot have these bytes yet, so
		// one that leaves once it has its whole answer is not taken for a cut.
		cancelled := ctx.Err() != nil
		if n > 0 {
			idle.Reset(p.limits.IdleTimeout)
			// Real time: the deadline is the connection's.
			_ = rc.SetWriteDeadline(time.Now().Add(p.limits.IdleTimeout))
			if _, werr := w.Write(buf[:n]); werr != nil {
				return true
			}
			if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return true
			}
			st.bytesOut += int64(n)
			_, _ = parser.Write(buf[:n])
		}
		if rerr == io.EOF {
			_ = rc.SetWriteDeadline(time.Time{})
			return cancelled
		}
		if rerr != nil {
			return true
		}
	}
}

// prepareBody splices the body of a wire request and returns it with the
// request's model. A body that is not one JSON object goes as it came, and so
// does one whose splice fails in any way, a panic included: a bug in the
// splice costs the splice, never the request.
func (p *Proxy) prepareBody(b []byte, rt route, w wire, sandbox string, h http.Header) (out []byte, model string) {
	splice := p.splice
	if splice == nil {
		splice = p.spliceBody
	}
	defer func() {
		if recover() != nil {
			p.spliceSkipped.Add(1)
			p.logger.Warn("aiproxy: the splice of a request body failed; forwarded untouched",
				"route", rt.name, "wire", w.String())
			out, model = b, ""
		}
	}()
	return splice(b, rt, w, sandbox, h)
}

// spliceBody is the splice of prepareBody.
func (p *Proxy) spliceBody(b []byte, rt route, w wire, sandbox string, h http.Header) ([]byte, string) {
	o, err := scanObject(b)
	if err != nil {
		p.spliceSkipped.Add(1)
		p.logger.Debug("aiproxy: a request body is not one JSON object; forwarded untouched",
			"route", rt.name, "wire", w.String())
		return b, ""
	}
	model := requestModel(b, o)
	if rt.custom != "" {
		return b, model
	}
	var (
		edits []edit
		add   [][]byte
	)
	if w == wireChat && rt.provider.includeUsage {
		e, m := spliceIncludeUsage(b, o)
		edits = append(edits, e...)
		if m != nil {
			add = append(add, m)
		}
	}
	if (w == wireChat || w == wireResponses) && rt.provider.promptCacheKey {
		if m := splicePromptCacheKey(o, promptCacheKey(sandbox, sessionHeader(h))); m != nil {
			add = append(add, m)
		}
	}
	if len(add) > 0 {
		edits = append(edits, appendMembers(o, add))
	}
	if len(edits) == 0 {
		return b, model
	}
	return applyEdits(b, edits), model
}

// sessionHeaders are the headers clients name their session in, in the
// order they are read.
var sessionHeaders = []string{"Session-Id", "Session_id", "X-Session-Id"}

// sessionHeader returns the client's session header, or "".
func sessionHeader(h http.Header) string {
	for _, name := range sessionHeaders {
		if v := h.Get(name); v != "" {
			return v
		}
	}
	return ""
}

// lookup answers a placeholder from the cache, or from the store.
func (p *Proxy) lookup(ctx context.Context, placeholder string, hash [sha256.Size]byte) (db.AIPlaceholderGrant, error) {
	now := p.now()
	if res, ok := p.lookups.get(hash, now); ok {
		return res.grant, res.err
	}
	grant, err := p.store.AIPlaceholder(ctx, placeholder)
	switch {
	case err == nil:
	case errors.Is(err, db.ErrNotFound):
		err = db.ErrNotFound
	case errors.Is(err, db.ErrAIBlocked):
		err = db.ErrAIBlocked
	default:
		return db.AIPlaceholderGrant{}, err // not cached: the next request asks again
	}
	p.lookups.put(hash, lookupResult{grant: grant, err: err}, now)
	return grant, err
}

// openSecrets returns the opened keys of the grant's profile from the cache,
// or from the store. A profile that is gone is an empty set.
//
// A cached set is used only when it holds the grant's credential: a key or a
// custom API added to the profile after the set was cached (its placeholder
// is valid, so it was delivered) is read at once, not up to 5 seconds later.
// A credential that is gone revokes its placeholders, so this read happens
// only in that short window.
func (p *Proxy) openSecrets(ctx context.Context, g db.AIPlaceholderGrant) (secretsResult, error) {
	k := secretsKey{owner: g.ProfileOwner, profile: g.Profile}
	now := p.now()
	if res, ok := p.secrets.get(k, now); ok && res.holds(g.Credential) {
		return res, nil
	}
	cs, err := p.store.CredentialSecrets(ctx, g.ProfileOwner, g.Profile)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return secretsResult{}, err
	}
	res := secretsResult{keys: map[string]string{}, apis: map[string]customAPI{}}
	for id, v := range cs.Keys {
		res.keys[id] = v.Reveal()
	}
	for _, a := range cs.CustomAPIs {
		res.apis[a.Name] = customAPI{value: a.Value.Reveal(), baseURL: a.BaseURL}
	}
	p.secrets.put(k, res, now)
	return res, nil
}

// remoteHost is the host of a RemoteAddr.
func remoteHost(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

// findPlaceholder returns the placeholder of a request: x-api-key, else
// "Authorization: Bearer", else, for a custom API, the first one in any
// header value or the query. Anything that is not shaped like a placeholder
// is not one.
func findPlaceholder(h http.Header, rawQuery string, custom bool) string {
	for _, v := range h.Values("X-Api-Key") {
		if v = strings.TrimSpace(v); credprofiles.LooksLikePlaceholder(v) {
			return v
		}
	}
	for _, v := range h.Values("Authorization") {
		if token, ok := bearer(v); ok && credprofiles.LooksLikePlaceholder(token) {
			return token
		}
	}
	if !custom {
		return ""
	}
	for _, vs := range h {
		for _, v := range vs {
			if ph := placeholderIn(v); ph != "" {
				return ph
			}
		}
	}
	return placeholderIn(rawQuery)
}

// bearer returns the token of a Bearer authorization value.
func bearer(v string) (string, bool) {
	scheme, token, ok := strings.Cut(strings.TrimSpace(v), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	return strings.TrimSpace(token), true
}

// placeholderIn returns the first whole placeholder in s, or "".
func placeholderIn(s string) string {
	for {
		i := strings.Index(s, credprofiles.PlaceholderPrefix)
		if i < 0 {
			return ""
		}
		if i == 0 || !base64URLByte(s[i-1]) {
			end := i + len(credprofiles.PlaceholderPrefix)
			for end < len(s) && base64URLByte(s[end]) {
				end++
			}
			if credprofiles.LooksLikePlaceholder(s[i:end]) {
				return s[i:end]
			}
		}
		s = s[i+len(credprofiles.PlaceholderPrefix):]
	}
}

// base64URLByte reports a byte of the base64url alphabet.
func base64URLByte(c byte) bool {
	return 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-' || c == '_'
}

// replaceAuth puts the key in place of the placeholder in the auth headers
// that carry exactly it: x-api-key, and the token of "Authorization:
// Bearer". Nothing else changes.
func replaceAuth(h http.Header, placeholder, key string) {
	for i, v := range h["X-Api-Key"] {
		if strings.TrimSpace(v) == placeholder {
			h["X-Api-Key"][i] = key
		}
	}
	for i, v := range h["Authorization"] {
		if token, ok := bearer(v); ok && token == placeholder {
			scheme, _, _ := strings.Cut(strings.TrimSpace(v), " ")
			h["Authorization"][i] = scheme + " " + key
		}
	}
}

// replaceInHeaders puts a custom API's secret in place of its placeholder in
// every header value.
func replaceInHeaders(h http.Header, placeholder, secret string) {
	for _, vs := range h {
		for i, v := range vs {
			vs[i] = strings.ReplaceAll(v, placeholder, secret)
		}
	}
}

// hopHeaders are the hop-by-hop headers (RFC 9110 7.6.1), which a proxy
// does not forward.
var hopHeaders = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// forwardHeaders returns a copy of h without the hop-by-hop headers and
// those its Connection header names. A request also loses Expect (the proxy
// has its own connection upstream) and Content-Length (the request's own
// length is set).
func forwardHeaders(h http.Header, request bool) http.Header {
	out := h.Clone()
	if out == nil {
		out = http.Header{}
	}
	for _, v := range h["Connection"] {
		for f := range strings.SplitSeq(v, ",") {
			if f = textproto.TrimString(f); f != "" {
				out.Del(f)
			}
		}
	}
	for _, name := range hopHeaders {
		out.Del(name)
	}
	if request {
		out.Del("Expect")
		out.Del("Content-Length")
		out.Del("Host")
	}
	return out
}
