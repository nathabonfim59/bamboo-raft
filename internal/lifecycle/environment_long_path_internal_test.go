package lifecycle

import (
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// TestEnvironmentLongPath: a name of 300 bytes, more than a file system takes, is
// refused when the configuration is saved. One that was saved before that rule, or
// comes from another account's version as a scrub path, does not fail a start.
func TestEnvironmentLongPath(t *testing.T) {
	long := strings.Repeat("n", 300)
	for name, p := range map[string]string{"file": long, "directory": long + "/key"} {
		t.Run(name, func(t *testing.T) {
			files := []environments.SecretFile{{Path: p, Contents: "x"}, {Path: "good", Contents: "y"}}
			if err := environments.ValidateConfig(environments.Config{SecretFiles: files}); err == nil {
				t.Error("the configuration was accepted")
			}
			r := newEnvRig(t, true)
			r.store.plan.Files = files
			r.store.plan.Scrub, r.store.plan.ScrubPaths = true, []string{"other/" + p}
			if scrubbed, err := r.start(t); err != nil || !scrubbed {
				t.Fatalf("scrubbed=%v, %v", scrubbed, err)
			}
			want := []db.SetupResult{{Path: p, Reason: "invalid"}}
			if rec := r.store.records[0]; !slices.Equal(rec.Results, want) {
				t.Errorf("%d results, want the long path as invalid", len(rec.Results))
			}
			if env := r.env(t); env.IngressHeld || string(env.Files["good"].GetContents()) != "y" {
				t.Errorf("held=%v, %d files in place", env.IngressHeld, len(env.Files))
			}
		})
	}
}
