package lifecycle_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// recordingPlacer keeps what the worker asked of the scheduler behind it.
type recordingPlacer struct {
	lifecycle.Placer
	mu    sync.Mutex
	asked []scheduler.PlaceRequest
}

func (p *recordingPlacer) Place(ctx context.Context, req scheduler.PlaceRequest) ([]scheduler.Candidate, error) {
	p.mu.Lock()
	p.asked = append(p.asked, req)
	p.mu.Unlock()
	return p.Placer.Place(ctx, req)
}

// only returns the need of the single placement so far.
func (p *recordingPlacer) only(t *testing.T) bool {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.asked) != 1 {
		t.Fatalf("placements = %d, want 1", len(p.asked))
	}
	return p.asked[0].NeedEnvironment
}

// TestMovesKeepTheEnvironmentNeed: the worker looks for another node in three
// places: a refused restore of a create, a refused restore of a resume, and a
// lost node. Each asks for a node with the environment feature exactly when the
// sandbox needs one. It needs BBRAFT_TEST_DATABASE_URL.
func TestMovesKeepTheEnvironmentNeed(t *testing.T) {
	// passing gives the account's default environment a variable.
	passing := func(t *testing.T, s *db.Store, own uuid.UUID, on bool) {
		t.Helper()
		env, err := s.DefaultEnvironment(t.Context(), own)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error {
			c.PassSecrets = on
			if on {
				c.EnvContents = "FROM=default\n"
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name  string
		needs bool
	}{{"passes a variable", true}, {"passes nothing", false}} {
		t.Run("create/"+tc.name, func(t *testing.T) {
			p := newPlaceEnv(t)
			passing(t, p.store, p.own, tc.needs)
			rec := &recordingPlacer{Placer: p.sched}
			w := genWorker(t, p.lifecycleEnv, p.store, p.mem, lifecycle.Options{Placer: rec})
			gen := p.generation(t, p.b, p.boot(t, "node-b"), "note")
			p.a.setCreateHook(refuseManifests)
			p.admit(t, gen, 3, "node-a")
			if !mustProcess(t, w) {
				t.Fatal("provision job not claimed")
			}
			if got := rec.only(t); got != tc.needs {
				t.Errorf("needs the feature = %t, want %t", got, tc.needs)
			}
		})
		t.Run("resume/"+tc.name, func(t *testing.T) {
			r := newRsmEnv(t, "node-a", "node-b")
			passing(t, r.store, r.own, tc.needs)
			rec := &recordingPlacer{Placer: r.sched}
			w := genWorker(t, r.lifecycleEnv, r.store, r.mem, lifecycle.Options{Placer: rec})
			sbx := r.bootWithNote(t, "node-a", "note")
			r.stop(t, sbx.ID)
			r.fill(t, "node-a")
			r.nodes["node-b"].setCreateHook(refuseManifests)
			r.resume(t, sbx.ID)
			if !mustProcess(t, w) {
				t.Fatal("resume job not claimed")
			}
			if got := rec.only(t); got != tc.needs {
				t.Errorf("needs the feature = %t, want %t", got, tc.needs)
			}
		})
		t.Run("lost node/"+tc.name, func(t *testing.T) {
			r := newRsmEnv(t, "node-a", "node-b")
			passing(t, r.store, r.own, tc.needs)
			rec := &recordingPlacer{Placer: r.sched}
			w := genWorker(t, r.lifecycleEnv, r.store, r.mem, lifecycle.Options{Placer: rec, NodeLostAfter: nlGrace})
			time.Sleep(nlGrace + 50*time.Millisecond) // the startup guard
			nlGeneration(t, r, r.bootWithNote(t, "node-a", "note"))
			nlLoseA(t, r)
			w.ReapOnce(t.Context())
			if got := rec.only(t); got != tc.needs {
				t.Errorf("needs the feature = %t, want %t", got, tc.needs)
			}
		})
	}
}
