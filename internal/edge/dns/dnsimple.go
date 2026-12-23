package dns

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	dnsimpleBaseURL   = "https://api.dnsimple.com"
	dnsimpleUserAgent = "bbraft-edge"
	dnsimpleTTL       = 60
	dnsimplePerPage   = 100
	// dnsimpleMaxPages bounds the zone listing if the server's pagination
	// never ends.
	dnsimpleMaxPages    = 100
	dnsimpleMaxResponse = 1 << 20
	dnsimpleTimeout     = 30 * time.Second
)

// DNSimpleOptions configures [NewDNSimple]. Printing or logging it never shows
// the token.
type DNSimpleOptions struct {
	// Token is an account access token of the DNSimple API v2. Required.
	Token string `json:"-"`
	// BaseURL is the API's base URL; empty means https://api.dnsimple.com.
	BaseURL string
	// HTTPClient sends the requests; nil means a client with a 30 s timeout.
	// Redirects are never followed.
	HTTPClient *http.Client
	// Logger receives one debug line per record change; nil discards them.
	Logger *slog.Logger
}

// String describes the options with the token redacted.
func (o DNSimpleOptions) String() string {
	return fmt.Sprintf("DNSimpleOptions{Token:[redacted] BaseURL:%q}", o.BaseURL)
}

// Format writes String for every verb: without it, verbs such as %#v or %d
// would print the fields, token included.
func (o DNSimpleOptions) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, o.String()) }

// LogValue logs the options with the token redacted.
func (o DNSimpleOptions) LogValue() slog.Value {
	return slog.GroupValue(slog.String("token", "[redacted]"), slog.String("base_url", o.BaseURL))
}

// DNSimple is a [Provider] for zones hosted on DNSimple (API v2).
type DNSimple struct {
	// authorization returns the Authorization header. It is a function so that
	// no formatting verb or reflection-based logger can reach the token.
	authorization func() string
	baseURL       string
	client        *http.Client
	log           *slog.Logger
	// account caches the token's account id; 0 means not known yet.
	account atomic.Int64
}

var _ Provider = (*DNSimple)(nil)

// NewDNSimple returns a DNSimple provider. It does not contact the API.
func NewDNSimple(opts DNSimpleOptions) (*DNSimple, error) {
	if opts.Token == "" {
		return nil, errors.New("dnsimple: no API token")
	}
	if strings.ContainsFunc(opts.Token, func(r rune) bool { return r <= ' ' || r > '~' }) {
		return nil, errors.New("dnsimple: the API token has whitespace or non-printable characters")
	}
	base := strings.TrimRight(cmp.Or(opts.BaseURL, dnsimpleBaseURL), "/")
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, errors.New("dnsimple: the base URL must be an http or https URL")
	}

	client := &http.Client{Timeout: dnsimpleTimeout}
	if opts.HTTPClient != nil {
		client = new(*opts.HTTPClient)
	}
	// A redirect could carry the token elsewhere; the API does not use them.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

	log := opts.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	authorization := "Bearer " + opts.Token
	return &DNSimple{
		authorization: func() string { return authorization },
		baseURL:       base,
		client:        client,
		log:           log,
	}, nil
}

// String describes the provider without its token.
func (d *DNSimple) String() string { return "DNSimple(" + d.baseURL + ")" }

// Present creates the TXT record fqdn with value in the account's zone that is
// the longest suffix of fqdn. The returned cleanup deletes that record by id;
// a record that is already gone counts as deleted.
func (d *DNSimple) Present(ctx context.Context, fqdn, value string) (func(context.Context) error, error) {
	name, err := canonicalName(fqdn)
	if err != nil {
		return nil, err
	}
	account, err := d.accountID(ctx)
	if err != nil {
		return nil, err
	}
	zone, err := d.findZone(ctx, account, name)
	if err != nil {
		return nil, err
	}
	// The record name is relative to the zone; the apex is "".
	relative := strings.TrimSuffix(strings.TrimSuffix(name, zone), ".")
	records := fmt.Sprintf("/v2/%d/zones/%s/records", account, url.PathEscape(zone))

	var created struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	body := struct {
		Name    string `json:"name"`
		Type    string `json:"type"`
		Content string `json:"content"`
		TTL     int    `json:"ttl"`
	}{relative, "TXT", value, dnsimpleTTL}
	if err := d.do(ctx, "create record", http.MethodPost, records, body, &created); err != nil {
		return nil, err
	}
	id := created.Data.ID
	if id <= 0 {
		return nil, errors.New("dnsimple: create record: the response has no record id")
	}
	d.log.DebugContext(ctx, "dnsimple: created TXT record", "zone", zone, "name", relative, "record_id", id)

	return func(ctx context.Context) error {
		path := records + "/" + strconv.FormatInt(id, 10)
		err := d.do(ctx, "delete record", http.MethodDelete, path, nil, nil)
		if status, ok := errors.AsType[*dnsimpleStatusError](err); ok && status.code == http.StatusNotFound {
			err = nil
		}
		if err != nil {
			return err
		}
		d.log.DebugContext(ctx, "dnsimple: deleted TXT record", "zone", zone, "name", relative, "record_id", id)
		return nil
	}, nil
}

// accountID returns the account the token belongs to, asking the API until it
// has answered once.
func (d *DNSimple) accountID(ctx context.Context) (int64, error) {
	if id := d.account.Load(); id != 0 {
		return id, nil
	}
	var whoami struct {
		Data struct {
			Account *struct {
				ID int64 `json:"id"`
			} `json:"account"`
		} `json:"data"`
	}
	if err := d.do(ctx, "whoami", http.MethodGet, "/v2/whoami", nil, &whoami); err != nil {
		return 0, err
	}
	// A user access token has no account here.
	if whoami.Data.Account == nil || whoami.Data.Account.ID <= 0 {
		return 0, errors.New("dnsimple: whoami: no account; use an account access token, not a user token")
	}
	d.account.Store(whoami.Data.Account.ID)
	return whoami.Data.Account.ID, nil
}

// findZone returns the account's zone that is the longest suffix of name.
func (d *DNSimple) findZone(ctx context.Context, account int64, name string) (string, error) {
	// Longest candidate first; a bare top-level label is never a zone here.
	for candidate := name; strings.Contains(candidate, "."); _, candidate, _ = strings.Cut(candidate, ".") {
		found, err := d.hasZone(ctx, account, candidate)
		if err != nil {
			return "", err
		}
		if found {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("dnsimple: no zone in the account covers %s", name)
}

// hasZone reports whether the account has a zone called exactly zone. The
// name_like filter also matches longer names, so every page is searched.
func (d *DNSimple) hasZone(ctx context.Context, account int64, zone string) (bool, error) {
	for page := 1; page <= dnsimpleMaxPages; page++ {
		query := url.Values{
			"name_like": {zone},
			"page":      {strconv.Itoa(page)},
			"per_page":  {strconv.Itoa(dnsimplePerPage)},
		}
		var zones struct {
			Data []struct {
				Name string `json:"name"`
			} `json:"data"`
			Pagination struct {
				TotalPages int `json:"total_pages"`
			} `json:"pagination"`
		}
		path := fmt.Sprintf("/v2/%d/zones?%s", account, query.Encode())
		if err := d.do(ctx, "list zones", http.MethodGet, path, nil, &zones); err != nil {
			return false, err
		}
		for _, z := range zones.Data {
			if strings.EqualFold(z.Name, zone) {
				return true, nil
			}
		}
		if page >= zones.Pagination.TotalPages {
			return false, nil
		}
	}
	return false, errors.New("dnsimple: list zones: too many pages")
}

// do sends one API request, with in as the JSON body unless nil, and decodes a
// 2xx response into out unless nil. Errors never carry the token or anything
// from the response body.
func (d *DNSimple) do(ctx context.Context, op, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("dnsimple: %s: encode request: %w", op, err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.baseURL+path, body)
	if err != nil {
		return fmt.Errorf("dnsimple: %s: %w", op, err)
	}
	req.Header.Set("Authorization", d.authorization())
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", dnsimpleUserAgent)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return fmt.Errorf("dnsimple: %s: %w", op, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &dnsimpleStatusError{
			op:         op,
			code:       resp.StatusCode,
			retryAfter: retryAfter(resp.Header.Get("Retry-After")),
		}
	}
	if out == nil {
		return nil
	}
	if err := json.UnmarshalRead(io.LimitReader(resp.Body, dnsimpleMaxResponse), out); err != nil {
		// The decoder's error can quote the body, so it is dropped.
		return fmt.Errorf("dnsimple: %s: invalid response body (HTTP %d)", op, resp.StatusCode)
	}
	return nil
}

// dnsimpleStatusError is a non-2xx answer from the API.
type dnsimpleStatusError struct {
	op         string
	code       int
	retryAfter string // validated Retry-After value, or empty
}

func (e *dnsimpleStatusError) Error() string {
	switch e.code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Sprintf("dnsimple: %s: the API token was refused (HTTP %d)", e.op, e.code)
	case http.StatusTooManyRequests:
		msg := fmt.Sprintf("dnsimple: %s: rate limit exceeded (HTTP %d)", e.op, e.code)
		if e.retryAfter != "" {
			msg += ", Retry-After: " + e.retryAfter
		}
		return msg
	default:
		return fmt.Sprintf("dnsimple: %s: unexpected HTTP status %d", e.op, e.code)
	}
}

// retryAfter returns v if it is a well-formed Retry-After value (seconds or an
// HTTP date) and "" otherwise, so that errors never repeat arbitrary text.
func retryAfter(v string) string {
	if _, err := strconv.ParseUint(v, 10, 32); err == nil {
		return v
	}
	if _, err := http.ParseTime(v); err == nil {
		return v
	}
	return ""
}
