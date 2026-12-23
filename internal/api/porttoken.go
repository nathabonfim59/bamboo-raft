package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"fmt"
	"strings"

	"uuid"
)

// PortTokenDesktop is the port name of a sandbox's desktop token.
const PortTokenDesktop = "desktop"

// portTokenLength is the token length in base32 characters (160 bits).
const portTokenLength = 32

// PortToken derives the access token of one gated route of a sandbox. port is
// the decimal port number, or [PortTokenDesktop]. Tokens are never stored:
// the same inputs always give the same token, and a new epoch gives a new one.
//
// The token is the first 32 characters of the unpadded lowercase base32 form
// of HMAC-SHA256(key, "port-token\x00" owner "\x00" sandboxID "\x00" port
// "\x00" epoch), with owner in its canonical text form and epoch in decimal.
// It is a credential: never log it.
func PortToken(key []byte, owner uuid.UUID, sandboxID, port string, epoch uint) string {
	mac := hmac.New(sha256.New, key)
	// Writing to a hash never fails.
	_, _ = fmt.Fprintf(mac, "port-token\x00%s\x00%s\x00%s\x00%d", owner.String(), sandboxID, port, epoch)
	encoded := base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(mac.Sum(nil))
	return strings.ToLower(encoded[:portTokenLength])
}

// portTokenHash is the only form of a token that is stored.
func portTokenHash(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}
