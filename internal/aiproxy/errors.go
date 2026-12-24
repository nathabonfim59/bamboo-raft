package aiproxy

import (
	"net/http"
	"strconv"
)

// refusal is one of the proxy's own answers. Its texts are fixed: they never
// carry a placeholder, a key, a header or a body.
type refusal int

const (
	refuseUnauthorized refusal = iota // 401: unknown or revoked placeholder
	refuseBlocked                     // 403: the sandbox's AI access is blocked
	refuseLimited                     // 429: a limit of the proxy
	refuseNotFound                    // 404: no such route
	refuseBadRequest                  // 400: a request the proxy does not forward
	refuseTooLarge                    // 413: a body over the proxy's limit
	refuseUpstream                    // 502: the provider did not answer
	refuseUnavailable                 // 503: the proxy cannot check the placeholder now
	refuseNeedsPrivate                // 502: a custom API needs -aiproxy.allow-private-custom-apis
	refuseHTTPVersion                 // 505: a request older than HTTP/1.1
)

// refusalInfo is the status and texts of a refusal per shape.
type refusalInfo struct {
	status int
	// anthropicType is error.type in Anthropic's shape.
	anthropicType string
	// openaiType and openaiCode are error.type and error.code in OpenAI's
	// shape; an empty code is null.
	openaiType, openaiCode string
	message                string
}

var refusals = map[refusal]refusalInfo{
	refuseUnauthorized: {http.StatusUnauthorized, "authentication_error", "invalid_request_error", "invalid_api_key",
		"invalid API key: the AI credentials proxy does not know this placeholder, or it is no longer valid"},
	refuseBlocked: {http.StatusForbidden, "permission_error", "invalid_request_error", "ai_access_blocked",
		"this sandbox's AI access is blocked"},
	refuseLimited: {http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "rate_limit_exceeded",
		"too many requests to the AI credentials proxy; retry later"},
	refuseNotFound: {http.StatusNotFound, "not_found_error", "invalid_request_error", "not_found",
		"no such route on the AI credentials proxy"},
	refuseBadRequest: {http.StatusBadRequest, "invalid_request_error", "invalid_request_error", "",
		"the AI credentials proxy does not forward this request"},
	refuseTooLarge: {http.StatusRequestEntityTooLarge, "request_too_large", "invalid_request_error", "request_too_large",
		"the request body is over the AI credentials proxy's limit"},
	refuseUpstream: {http.StatusBadGateway, "api_error", "server_error", "upstream_error",
		"the provider did not answer"},
	refuseUnavailable: {http.StatusServiceUnavailable, "api_error", "server_error", "",
		"the AI credentials proxy cannot serve this request now; retry later"},
	refuseNeedsPrivate: {http.StatusBadGateway, "api_error", "server_error", "custom_api_needs_private_networks",
		"this custom API is not allowed: a plain http URL or a private network address needs -aiproxy.allow-private-custom-apis on the server"},
	refuseHTTPVersion: {http.StatusHTTPVersionNotSupported, "invalid_request_error", "invalid_request_error", "http_version_not_supported",
		"the AI credentials proxy needs HTTP/1.1 or later: over an older protocol a cut answer would look complete"},
}

// writeRefusal answers r in the shape. A 429 says when to retry.
func writeRefusal(w http.ResponseWriter, shape errorShape, r refusal) int {
	info := refusals[r]
	var body []byte
	switch shape {
	case shapeAnthropic:
		body = []byte(`{"type":"error","error":{"type":` + strconv.Quote(info.anthropicType) +
			`,"message":` + strconv.Quote(info.message) + `}}`)
	default:
		code := "null"
		if info.openaiCode != "" {
			code = strconv.Quote(info.openaiCode)
		}
		body = []byte(`{"error":{"message":` + strconv.Quote(info.message) + `,"type":` + strconv.Quote(info.openaiType) +
			`,"param":null,"code":` + code + `}}`)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	h.Set("Cache-Control", "no-store")
	if r == refuseLimited {
		h.Set("Retry-After", "1")
	}
	w.WriteHeader(info.status)
	_, _ = w.Write(body)
	return info.status
}
