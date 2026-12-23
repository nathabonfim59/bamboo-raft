package webhooks

import "github.com/nathabonfim59/bamboo-raft/internal/outbound"

// NormalizeURL checks that raw may be registered as a webhook endpoint and
// returns the form to store: scheme and host in lower case, no ":443", path and
// query as given.
//
// The URL must be https without user information or a fragment. Unless
// allowPrivate is set (tests and private networks only) its port must be 443
// and its host must not be a non-public IP address or a name reserved for
// local use. A name that resolves to a private address passes here: delivery
// checks the address it dials. A port other than 443 is kept in the result.
//
// The error's text is meant for the API caller. The rules are those of
// [outbound.Rules.NormalizeURL] with port 443 alone, the same rules the
// [Sender] dials by.
func NormalizeURL(raw string, allowPrivate bool) (string, error) {
	return outbound.Rules{AllowPrivate: allowPrivate}.NormalizeURL(raw)
}
