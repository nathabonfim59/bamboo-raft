package quota

import (
	"fmt"
	"net/http"
	"strings"
	"time"
)

// The rate limit header names (IETF draft-ietf-httpapi-ratelimit-headers).
const (
	HeaderPolicy = "RateLimit-Policy"
	HeaderLimit  = "RateLimit"
)

// SetHeaders describes the account's start limits in h: RateLimit-Policy lists
// every limited window, and RateLimit names the window with the fewest starts
// left, with r the starts left and t the seconds until it takes more (the
// window length while it still takes some). Entries are appended to policies
// already in h. An account without start limits adds nothing.
func (u Usage) SetHeaders(h http.Header) {
	windows := u.Windows()
	if len(windows) == 0 {
		return
	}
	policies := make([]string, len(windows))
	var (
		tightest WindowUsage
		reset    time.Duration
	)
	for i, w := range windows {
		policies[i] = fmt.Sprintf(`"starts-%s";q=%d;w=%d`, w.Name, w.Limit, Seconds(w.Length))
		t := w.Length
		if w.Remaining() == 0 {
			t = w.wait(1)
		}
		if i == 0 || w.Remaining() < tightest.Remaining() || (w.Remaining() == tightest.Remaining() && t > reset) {
			tightest, reset = w, t
		}
	}
	appendHeader(h, HeaderPolicy, strings.Join(policies, ", "))
	appendHeader(h, HeaderLimit, fmt.Sprintf(`"starts-%s";r=%d;t=%d`, tightest.Name, tightest.Remaining(), Seconds(reset)))
}

// SetIPHeaders appends the per-IP request limit to h: RateLimit-Policy gains
// the "ip" policy and RateLimit gains what is left of it after this request —
// r requests left, t seconds until a slot frees (the window length while one
// is free). Entries are appended to policies already in h, and SetHeaders
// appends start policies the same way, so the ip policy and the start
// policies share one header value and no second code path writes them.
func SetIPHeaders(h http.Header, limit int, window time.Duration, remaining int, wait time.Duration) {
	appendHeader(h, HeaderPolicy, fmt.Sprintf(`"ip";q=%d;w=%d`, limit, Seconds(window)))
	appendHeader(h, HeaderLimit, fmt.Sprintf(`"ip";r=%d;t=%d`, remaining, Seconds(wait)))
}

// appendHeader adds one more member to a comma-separated list header.
func appendHeader(h http.Header, name, value string) {
	if have := h.Get(name); have != "" {
		value = have + ", " + value
	}
	h.Set(name, value)
}
