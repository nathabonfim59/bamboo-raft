package server

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// TestRunWebhooksRefusesABadCAFile: a -webhooks.ca-file that is missing,
// empty or holds no certificate fails the role's start before it opens a
// store.
func TestRunWebhooksRefusesABadCAFile(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty.pem")
	junk := filepath.Join(dir, "junk.pem")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(junk, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(dir, "missing.pem"), empty, junk} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			opened := false
			err := Run(t.Context(), &config.Config{
				Roles:    config.Roles{config.RoleWebhooks: true},
				Webhooks: config.Webhooks{CAFile: path},
			}, Options{
				StoreOpener: func(context.Context, config.Role) (*db.Store, error) {
					opened = true
					return nil, context.Canceled
				},
			})
			if err == nil || opened {
				t.Fatalf("Run = %v, store opened %v; want a start failure before the store", err, opened)
			}
		})
	}
}
