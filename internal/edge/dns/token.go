package dns

import (
	"fmt"
	"os"
	"strings"
)

// LoadToken reads a provider API token from the file at path, without the
// surrounding whitespace. An empty file is an error. Errors name the path and
// never the contents.
func LoadToken(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("dns: read token file: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("dns: token file %s is empty", path)
	}
	return token, nil
}
