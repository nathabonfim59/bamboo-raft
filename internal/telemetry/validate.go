package telemetry

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// The bounds of a destination's headers.
const (
	MaxHeaders     = 20
	MaxHeaderValue = 8192
	// MaxHeaderName is the most characters of a header name.
	MaxHeaderName = 128
)

// ErrEndpointQuery is an endpoint with a query: the paths are appended to it.
var ErrEndpointQuery = errors.New("url must not contain a query")

// NormalizeEndpoint checks raw as a destination and returns the base to store:
// the URL rules of [Rules] (https, public, port 443 or 4318), without a query, a
// trailing /v1/metrics or /v1/logs removed and no trailing slash. The error's text
// is meant for the API caller and never repeats the URL.
func NormalizeEndpoint(raw string, allowPrivate bool) (string, error) {
	normalized, err := Rules(allowPrivate).NormalizeURL(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	u, err := url.Parse(normalized)
	if err != nil || u.RawQuery != "" || u.ForceQuery {
		return "", ErrEndpointQuery
	}
	base := strings.TrimRight(normalized, "/")
	for _, suffix := range []string{PathMetrics, PathLogs} {
		if trimmed, ok := strings.CutSuffix(base, suffix); ok {
			base = strings.TrimRight(trimmed, "/")
			break
		}
	}
	return base, nil
}

// refusedHeaders are headers the exporter sets itself or that change how a
// request is framed.
var refusedHeaders = []string{
	"host", "content-length", "content-type", "content-encoding", "transfer-encoding", "connection",
	"te", "trailer", "upgrade", "accept-encoding", "user-agent", "expect", "keep-alive",
}

// HeaderError is a refused header set. Its text names at most a header name,
// never a value.
type HeaderError struct{ Message string }

func (e HeaderError) Error() string { return e.Message }

// ValidateHeaders checks the headers of a destination and returns them in name
// order with lower-case names. At most [MaxHeaders]; a name is an HTTP token of
// at most 128 characters, not one the exporter owns (Host, Content-*, Connection
// and the like) and not given twice in other case; a value is 1 to
// [MaxHeaderValue] printable ASCII characters (no control characters, so none can
// end the header line).
func ValidateHeaders(headers map[string]string) ([]db.TelemetryHeader, error) {
	if len(headers) > MaxHeaders {
		return nil, HeaderError{fmt.Sprintf("at most %d headers", MaxHeaders)}
	}
	out := make([]db.TelemetryHeader, 0, len(headers))
	seen := map[string]bool{}
	for name, value := range headers {
		lower := strings.ToLower(name)
		switch {
		case name == "" || len(name) > MaxHeaderName || !validToken(name):
			return nil, HeaderError{fmt.Sprintf("a header name must be an HTTP token of at most %d characters", MaxHeaderName)}
		case seen[lower]:
			return nil, HeaderError{"header " + lower + " is given twice"}
		case slices.Contains(refusedHeaders, lower) || strings.HasPrefix(lower, "proxy-"):
			return nil, HeaderError{"header " + lower + " is set by the exporter and cannot be given"}
		case value == "" || len(value) > MaxHeaderValue:
			return nil, HeaderError{fmt.Sprintf("the value of header %s must be 1 to %d characters", lower, MaxHeaderValue)}
		case !validValue(value):
			return nil, HeaderError{"the value of header " + lower + " must be printable ASCII"}
		}
		seen[lower] = true
		out = append(out, db.TelemetryHeader{Name: lower, Value: value})
	}
	slices.SortFunc(out, func(a, b db.TelemetryHeader) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// validToken reports whether s is an HTTP token (RFC 9110).
func validToken(s string) bool {
	for i := range len(s) {
		c := s[i]
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}
	return true
}

// validValue reports whether s is printable ASCII, spaces and tabs included.
func validValue(s string) bool {
	for i := range len(s) {
		if c := s[i]; c != '\t' && (c < 0x20 || c > 0x7e) {
			return false
		}
	}
	return true
}
