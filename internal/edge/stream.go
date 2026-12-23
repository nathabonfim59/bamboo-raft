package edge

import (
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
)

// StreamPort is the port of a sandbox's desktop video streamer, on the
// sandbox's loopback. Only the desktop host reaches it, and only at
// [streamPath] and [streamHealthPath]; every other path of the desktop host goes
// to [DesktopPort].
const StreamPort uint32 = 6082

const (
	// streamPath is the streamer's WebSocket.
	streamPath = "/__bbraft/stream"
	// streamHealthPath answers 200 when the streamer runs.
	streamHealthPath = "/__bbraft/stream/health"
)

// isStreamPath reports whether p is a path the streamer serves.
func isStreamPath(p string) bool { return p == streamPath || p == streamHealthPath }

// The viewer page and its parts. The page is one document with its style and
// script inline, so the Content-Security-Policy can name both by hash and allow
// nothing else.
var (
	//go:embed viewer.html
	viewerHTML string
	//go:embed viewer.js
	viewerJS string
	//go:embed viewer.css
	viewerCSS string
)

// viewer returns the viewer page and the Content-Security-Policy that allows
// exactly its script and style. It carries no per-request data.
var viewer = sync.OnceValues(func() (page, policy string) {
	hash := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return "'sha256-" + base64.StdEncoding.EncodeToString(sum[:]) + "'"
	}
	policy = "default-src 'none'; script-src " + hash(viewerJS) + "; style-src " + hash(viewerCSS) +
		"; connect-src 'self'; img-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
	page = strings.Replace(viewerHTML, "{{STYLE}}", viewerCSS, 1)
	page = strings.Replace(page, "{{SCRIPT}}", viewerJS, 1)
	return page, policy
})

// wantsViewer reports whether r asks for the desktop's default view.
//
// The viewer is served at /vnc.html (and /) on purpose: that is the path of the
// URL the API returns, so the URL stays unchanged and still carries the same
// query. Upstream's own page stays at the same path with ?vnc=1, which is also
// where the viewer sends a browser that cannot decode the stream.
func wantsViewer(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	// An upgrade is a client talking to noVNC's server, never a page load.
	if len(r.Header.Values("Upgrade")) > 0 {
		return false
	}
	if r.URL.Path != "/" && r.URL.Path != "/vnc.html" {
		return false
	}
	return !slices.Contains(r.URL.Query()["vnc"], "1")
}

// admitStreamOrigin refuses, with 403, a request for the streamer whose Origin
// is anything but the desktop host's own origin: a WebSocket to the streamer
// carries input, and browsers let any page open one. This is stricter than the
// gate's own-names rule, which admits the sandbox's other hosts too. A request
// without an Origin header is not from a browser and passes; it still needs the
// gate's cookie.
func (s *Server) admitStreamOrigin(w http.ResponseWriter, r *http.Request) bool {
	want := s.viewScheme(r) + r.Host
	for _, origin := range r.Header.Values("Origin") {
		if !strings.EqualFold(origin, want) {
			writePage(w, http.StatusForbidden, pageCrossSite)
			return false
		}
	}
	return true
}

// writeViewer writes the viewer page.
func writeViewer(w http.ResponseWriter, r *http.Request) {
	page, policy := viewer()
	h := w.Header()
	h.Set("Content-Type", "text/html; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Content-Security-Policy", policy)
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = io.WriteString(w, page)
	}
}
