package webhooks

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// SecretPrefix starts every webhook signing secret.
const SecretPrefix = "whsec_"

// NewSecret returns a new signing secret: [SecretPrefix] and 32 random bytes in
// hex.
func NewSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("webhooks: new secret: %w", err)
	}
	return SecretPrefix + hex.EncodeToString(b[:]), nil
}
