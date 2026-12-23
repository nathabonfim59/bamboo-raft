package db

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
)

// MigrationsFingerprint names the exact set of embedded migrations: it changes
// when a migration is added, renamed or edited. Test support uses it to tell
// whether a migrated database it finds is still the one this code would make.
func MigrationsFingerprint() (string, error) {
	return migrationsFingerprint(migrationsFS)
}

func migrationsFingerprint(migrations fs.FS) (string, error) {
	names, err := fs.Glob(migrations, "migrations/*.sql") // sorted
	if err != nil {
		return "", fmt.Errorf("db: list migrations: %w", err)
	}
	hash := sha256.New()
	for _, name := range names {
		content, err := fs.ReadFile(migrations, name)
		if err != nil {
			return "", fmt.Errorf("db: read migration %s: %w", name, err)
		}
		// The lengths keep text from moving between a name and its content.
		fmt.Fprintf(hash, "%d %s %d\n", len(name), name, len(content))
		hash.Write(content)
	}
	return hex.EncodeToString(hash.Sum(nil))[:16], nil
}
