// Package githubapi is the small, careful client the repository listing uses to
// ask the GitHub API which repositories a token can see. It is built on the
// standard library only.
//
// What it guarantees, each with a test:
//
//   - The base URL is fixed to [BaseURL]; only [NewForTest] can replace it, and
//     it needs a testing handle. No redirect is ever followed: the token goes in
//     one Authorization header, to the URL the client built, and nowhere else. A
//     3xx answer is an error.
//   - Pages are asked for by number (the Link header is not read), so no answer
//     can send the client to another host.
//   - Every request has [RequestTimeout]; a whole listing has [ListTimeout]. An
//     answer body is read up to [MaxBodyBytes]; a listing stops at [MaxPages]
//     pages and [MaxRepositories] repositories (the most recently pushed ones are
//     asked for first, so what the limit cuts off is the least recent).
//   - The client never waits for a rate limit: it returns [KindRateLimited] with
//     the time GitHub says to wait.
//   - A 403 without the rate limit headers may still be GitHub's secondary rate
//     limit: at most 4 KiB of its body are read, only to look for "rate limit"
//     (whatever the case) and so choose the kind. The text is not kept, quoted
//     or logged; the wait is then [DefaultRetryAfter].
//   - An [Error] carries a kind, a status and a fixed text. It never holds or
//     quotes the token, a header or any part of an answer.
package githubapi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Fixed limits and addresses.
const (
	// BaseURL is the GitHub API.
	BaseURL = "https://api.github.com"
	// WebURL is the host repositories of a listing are cloned from.
	WebURL = "https://github.com"
	// PageSize is the repositories asked for per page (GitHub's maximum).
	PageSize = 100
	// MaxPages is the pages one listing reads.
	MaxPages = 50
	// MaxRepositories is the repositories one listing keeps: MaxPages full pages.
	MaxRepositories = MaxPages * PageSize
	// MaxBodyBytes is the largest answer body read for one page.
	MaxBodyBytes = 4 << 20
	// RequestTimeout bounds one request, its body included.
	RequestTimeout = 15 * time.Second
	// ListTimeout bounds a whole listing.
	ListTimeout = 60 * time.Second
	// DefaultRetryAfter is the wait reported for a rate limit that says none.
	DefaultRetryAfter = time.Minute
	// MaxRetryAfter caps the wait reported for a rate limit.
	MaxRetryAfter = time.Hour

	// maxForbiddenBytes is how much of a 403 body is read to tell a secondary rate
	// limit from a refused token.
	maxForbiddenBytes = 4 << 10

	maxDescriptionBytes = 1024
	maxAvatarURLBytes   = 512
	apiVersion          = "2022-11-28"
	userAgent           = "bamboo-raft"
)

// Kind says what went wrong; each has its own answer in the API.
type Kind int

const (
	// KindUnavailable: GitHub could not be reached or answered something this
	// client does not accept (timeout, 5xx, redirect, oversize or malformed body,
	// an unexpected status).
	KindUnavailable Kind = iota + 1
	// KindRejected: GitHub refused the token (401, or 403 that is not a rate
	// limit).
	KindRejected
	// KindRateLimited: GitHub's rate limit. [Error.RetryAfter] says how long.
	KindRateLimited
)

// Error is the only error a listing returns (besides the cancellation of the
// caller's context, which is returned as it is). Its text is fixed.
type Error struct {
	Kind Kind
	// Status is the HTTP status GitHub answered, 0 when there was none.
	Status int
	// RetryAfter is, for [KindRateLimited], how long GitHub says to wait: 1 s to
	// [MaxRetryAfter].
	RetryAfter time.Duration
}

// Error implements error.
func (e *Error) Error() string {
	switch e.Kind {
	case KindRejected:
		return fmt.Sprintf("github: token refused (status %d)", e.Status)
	case KindRateLimited:
		return fmt.Sprintf("github: rate limited (status %d)", e.Status)
	default:
		return fmt.Sprintf("github: unavailable (status %d)", e.Status)
	}
}

// Repository is one repository of a listing.
type Repository struct {
	// ID is GitHub's id.
	ID       int64
	Name     string
	FullName string
	// URL is the https URL the repository is cloned from.
	URL         string
	Description *string
	Private     bool
	// Permissions is the highest of admin, maintain, push, triage and pull the
	// token has on it ("" when GitHub did not say).
	Permissions string
	PushedAt    *time.Time
	// AccountLogin and AccountType ("User", "Organization") name the owner;
	// AccountAvatarURL is an https URL or "".
	AccountLogin     string
	AccountType      string
	AccountAvatarURL string
}

// Client lists repositories. It holds no token.
type Client struct {
	base string
	hc   *http.Client
	// The limits; tests of this package shorten them.
	requestTimeout, listTimeout time.Duration
}

// New returns a client for [BaseURL].
func New() *Client {
	return &Client{
		base:           BaseURL,
		hc:             &http.Client{CheckRedirect: noRedirect},
		requestTimeout: RequestTimeout,
		listTimeout:    ListTimeout,
	}
}

// NewForTest returns a client for another base URL and HTTP client (a local TLS
// server and its roots). The first argument only exists so that this cannot be
// called without a testing handle: pass the *testing.T.
func NewForTest(_ interface{ Helper() }, base string, hc *http.Client) *Client {
	copied := *hc
	copied.CheckRedirect = noRedirect
	return &Client{
		base:           strings.TrimRight(base, "/"),
		hc:             &copied,
		requestTimeout: RequestTimeout,
		listTimeout:    ListTimeout,
	}
}

// noRedirect makes the client return a 3xx answer instead of following it.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// repoJSON is the part of GitHub's repository object this client reads.
type repoJSON struct {
	ID          int64      `json:"id"`
	Name        string     `json:"name"`
	FullName    string     `json:"full_name"`
	Description *string    `json:"description"`
	Private     bool       `json:"private"`
	PushedAt    *time.Time `json:"pushed_at"`
	Permissions *struct {
		Admin    bool `json:"admin"`
		Maintain bool `json:"maintain"`
		Push     bool `json:"push"`
		Triage   bool `json:"triage"`
		Pull     bool `json:"pull"`
	} `json:"permissions"`
	Owner struct {
		Login     string `json:"login"`
		Type      string `json:"type"`
		AvatarURL string `json:"avatar_url"`
	} `json:"owner"`
}

// ListRepositories returns the repositories the token can see, most recently
// pushed first, without duplicates (a page shifts when a repository is pushed to
// during the listing, so a repository can come twice). truncated is true when
// the limits cut the listing off. Entries without an id or a full name are
// skipped. An error is an [*Error], or the error of ctx when it ended.
func (c *Client) ListRepositories(ctx context.Context, token string) (repos []Repository, truncated bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.listTimeout)
	defer cancel()
	seen := make(map[int64]bool)
	for page := 1; page <= MaxPages; page++ {
		entries, err := c.page(ctx, token, page)
		if err != nil {
			return nil, false, err
		}
		for _, e := range entries {
			if e.ID <= 0 || e.FullName == "" || e.Name == "" || seen[e.ID] {
				continue
			}
			seen[e.ID] = true
			repos = append(repos, convert(e))
		}
		if len(entries) < PageSize {
			return repos, false, nil
		}
	}
	return repos, true, nil
}

// page reads one page of the listing.
func (c *Client) page(ctx context.Context, token string, page int) ([]repoJSON, error) {
	q := url.Values{}
	q.Set("affiliation", "owner,collaborator,organization_member")
	q.Set("sort", "pushed")
	q.Set("direction", "desc")
	q.Set("per_page", strconv.Itoa(PageSize))
	q.Set("page", strconv.Itoa(page))
	rctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, c.base+"/user/repos?"+q.Encode(), nil)
	if err != nil {
		return nil, &Error{Kind: KindUnavailable}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", apiVersion)
	req.Header.Set("User-Agent", userAgent)
	resp, err := c.hc.Do(req)
	if err != nil {
		// The error of Do names the URL and the transport, not the token, but it
		// is not kept: the kind and nothing else go up.
		return nil, c.failure(ctx, 0)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
	case resp.StatusCode == http.StatusUnauthorized:
		return nil, &Error{Kind: KindRejected, Status: resp.StatusCode}
	case resp.StatusCode == http.StatusTooManyRequests, resp.StatusCode == http.StatusForbidden && rateLimitHeaders(resp.Header):
		return nil, &Error{Kind: KindRateLimited, Status: resp.StatusCode, RetryAfter: retryAfter(resp.Header, time.Now())}
	case resp.StatusCode == http.StatusForbidden:
		// A secondary rate limit may come without the headers: its text says so.
		limited, err := forbiddenSaysRateLimit(resp.Body)
		// A body that ends after the request's time limit was cut, even when
		// the read ended cleanly: the transport can hand over a last chunk the
		// server wrote while the connection was being closed.
		if err != nil || rctx.Err() != nil {
			return nil, c.failure(ctx, resp.StatusCode)
		}
		if limited {
			return nil, &Error{Kind: KindRateLimited, Status: resp.StatusCode, RetryAfter: retryAfter(resp.Header, time.Now())}
		}
		return nil, &Error{Kind: KindRejected, Status: resp.StatusCode}
	default:
		return nil, &Error{Kind: KindUnavailable, Status: resp.StatusCode}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxBodyBytes+1))
	if err != nil {
		return nil, c.failure(ctx, resp.StatusCode)
	}
	if len(body) > MaxBodyBytes {
		return nil, &Error{Kind: KindUnavailable, Status: resp.StatusCode}
	}
	var entries []repoJSON
	if err := json.Unmarshal(body, &entries); err != nil {
		return nil, &Error{Kind: KindUnavailable, Status: resp.StatusCode}
	}
	return entries, nil
}

// failure turns a transport failure into an error: the caller's own
// cancellation stays what it is, anything else is unavailable.
func (c *Client) failure(ctx context.Context, status int) error {
	if err := ctx.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return &Error{Kind: KindUnavailable, Status: status}
}

// rateLimitHeaders reports whether a 403 says it is a rate limit.
func rateLimitHeaders(h http.Header) bool {
	return h.Get("Retry-After") != "" || strings.TrimSpace(h.Get("X-RateLimit-Remaining")) == "0"
}

// forbiddenSaysRateLimit reads at most [maxForbiddenBytes] of the body of a 403
// and reports whether it says "rate limit", whatever the case. The text is used
// to choose the kind and goes nowhere else: it is not kept, quoted or logged. A
// phrase cut by the bound is not found.
func forbiddenSaysRateLimit(body io.Reader) (bool, error) {
	raw, err := io.ReadAll(io.LimitReader(body, maxForbiddenBytes))
	if err != nil {
		return false, err
	}
	return strings.Contains(strings.ToLower(string(raw)), "rate limit"), nil
}

// retryAfter reads how long GitHub says to wait: Retry-After in seconds, else
// the reset time of the window, else a default; 1 s to [MaxRetryAfter].
func retryAfter(h http.Header, now time.Time) time.Duration {
	wait := DefaultRetryAfter
	if v := strings.TrimSpace(h.Get("Retry-After")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			wait = time.Duration(min(max(n, 0), int64(MaxRetryAfter/time.Second))) * time.Second
		}
	} else if v := strings.TrimSpace(h.Get("X-RateLimit-Reset")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			wait = time.Unix(n, 0).Sub(now)
		}
	}
	return min(max(wait, time.Second), MaxRetryAfter)
}

// convert reads one repository object.
func convert(e repoJSON) Repository {
	r := Repository{
		ID:               e.ID,
		Name:             e.Name,
		FullName:         e.FullName,
		URL:              WebURL + "/" + e.FullName,
		Private:          e.Private,
		AccountLogin:     e.Owner.Login,
		AccountType:      e.Owner.Type,
		AccountAvatarURL: avatar(e.Owner.AvatarURL),
	}
	if e.Description != nil {
		// A NUL byte is valid JSON but not valid text in the database.
		r.Description = new(truncate(strings.ReplaceAll(*e.Description, "\x00", ""), maxDescriptionBytes))
	}
	if e.PushedAt != nil {
		r.PushedAt = new(e.PushedAt.UTC())
	}
	if p := e.Permissions; p != nil {
		switch {
		case p.Admin:
			r.Permissions = "admin"
		case p.Maintain:
			r.Permissions = "maintain"
		case p.Push:
			r.Permissions = "push"
		case p.Triage:
			r.Permissions = "triage"
		case p.Pull:
			r.Permissions = "pull"
		}
	}
	return r
}

// avatar keeps an https URL without user info and of sane size, else "".
func avatar(raw string) string {
	if raw == "" || len(raw) > maxAvatarURLBytes {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Host == "" {
		return ""
	}
	return raw
}

// truncate cuts s to at most n bytes, at a rune boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
