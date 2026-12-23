package webhooks

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// SignatureVersion prefixes every signature header value.
const SignatureVersion = "v1="

// Sign returns the signature header value of one delivery attempt:
// [SignatureVersion] followed by the hex HMAC-SHA256, keyed with the whole
// secret (including its "whsec_" prefix), of the delivery id, ".", the
// timestamp in unix seconds, "." and the raw request body.
//
// A receiver recomputes it from the X-Ascii-Delivery (or X-Bbraft-Delivery)
// and X-Ascii-Timestamp headers and the body as received, and compares in
// constant time.
func Sign(secret, deliveryID string, ts int64, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(deliveryID))
	mac.Write([]byte{'.'})
	mac.Write(strconv.AppendInt(nil, ts, 10))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return SignatureVersion + hex.EncodeToString(mac.Sum(nil))
}
