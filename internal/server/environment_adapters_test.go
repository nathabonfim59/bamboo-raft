package server

import (
	"context"
	"errors"
	"maps"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// envCallStore is one sandbox row with the variables its calls carry.
type envCallStore struct {
	row    db.Sandbox
	env    map[string]string
	envErr error
	reads  int
}

func (s *envCallStore) Sandbox(context.Context, uuid.UUID, string) (db.Sandbox, error) {
	return s.row, nil
}

func (s *envCallStore) SandboxCallEnv(_ context.Context, owner uuid.UUID, id string) (map[string]string, error) {
	s.reads++
	if owner != s.row.OwnerID || id != s.row.ID {
		return nil, db.ErrNotFound
	}
	return s.env, s.envErr
}

// TestCallEnvTargets: only a reachable sandbox with an old guest agent carries
// its variables on the target, and one whose variables cannot be read gets no
// target: its command would run without them.
func TestCallEnvTargets(t *testing.T) {
	env := map[string]string{"PLANTED": "value"}
	for _, tc := range []struct {
		name     string
		delivery db.EnvDelivery
		state    db.SandboxState
		err      error
		want     map[string]string
		reads    int
	}{
		{"old guest, ready", db.EnvDeliveryCall, db.StateReady, nil, env, 1},
		{"old guest, idle", db.EnvDeliveryCall, db.StateIdle, nil, env, 1},
		{"old guest, running", db.EnvDeliveryCall, db.StateRunning, nil, env, 1},
		{"old guest, starting", db.EnvDeliveryCall, db.StateProvisioned, nil, nil, 0},
		{"old guest, unreadable", db.EnvDeliveryCall, db.StateReady, errors.New("planted store text"), nil, 1},
		{"applied", db.EnvDeliveryApplied, db.StateReady, nil, nil, 0},
		{"the VM's own", db.EnvDeliveryVM, db.StateReady, nil, nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner := uuid.NewV7()
			store := &envCallStore{env: env, envErr: tc.err, row: db.Sandbox{
				ID: "bx_23456789", OwnerID: owner, State: tc.state, NodeID: new("node-a"), EnvDelivery: tc.delivery,
			}}
			got, err := callEnvTargets{store: store}.TargetLookup(t.Context(), owner.String(), "bx_23456789")
			if !errors.Is(err, tc.err) || !maps.Equal(got.Env, tc.want) || store.reads != tc.reads {
				t.Fatalf("target = %+v, %v after %d reads", got, err, store.reads)
			}
			if (got.NodeID == "node-a") == (tc.err != nil) {
				t.Fatalf("node = %q with error %v", got.NodeID, err)
			}
		})
	}
}

// TestAdmissionsCarryTheEnvironment: the create and resume adapters hand the
// choice and the setup to the scheduler.
func TestAdmissionsCarryTheEnvironment(t *testing.T) {
	choice := db.EnvironmentChoice{Name: "staging", NoEnv: true}
	setup := db.SetupInput{Script: "true", Files: []db.SetupFile{{Path: "/tmp/a", Content: []byte("x")}}}
	placer := &fakePlacer{}
	if _, err := (apiAdmission{placer: placer}).Admit(t.Context(), api.AdmissionRequest{Owner: uuid.NewV7(), SandboxID: "bx_test", Environment: choice, Setup: setup}); err != nil {
		t.Fatal(err)
	}
	if got := placer.request; got.Environment != choice || got.Setup.Script != setup.Script || len(got.Setup.Files) != 1 {
		t.Errorf("create = %+v, %+v", got.Environment, got.Setup)
	}
	resumer := &lifecycleResumeSchedulerFake{}
	if _, err := (apiResumeAdmission{scheduler: resumer}).Resume(t.Context(), api.ResumeRequest{Owner: uuid.NewV7(), SandboxID: "bx_test", Environment: choice}); err != nil {
		t.Fatal(err)
	}
	if got := resumer.calls[0].Environment; got != choice {
		t.Errorf("resume = %+v", got)
	}
}

// TestForkNeedsEnvironment: a fork asks about its source and the generation it
// restores, places by the answer, and a refused question admits nothing.
func TestForkNeedsEnvironment(t *testing.T) {
	choice := db.EnvironmentChoice{Name: "staging"}
	generation := &db.Generation{ID: uuid.NewV7(), NodeID: "node-a", Image: "img", DiskBytes: 1 << 30, ManifestKey: "m"}
	for _, tc := range []struct {
		name    string
		needs   bool
		stopped bool
		err     error
	}{
		{name: "running source"},
		{name: "running source, needs the feature", needs: true},
		{name: "stopped source", needs: true, stopped: true},
		{name: "unknown environment", err: db.ErrUnknownEnvironment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := forkTestRequest("default")
			request.Environment = choice
			if tc.stopped {
				request.Source.State, request.Latest = db.StateArchived, generation
			}
			store := &forkTestStore{needs: tc.needs, needsErr: tc.err, nodes: map[string]db.Node{"node-a": {ID: "node-a", DefaultImage: "img"}}}
			placer := &forkTestPlacer{res: []scheduler.Candidate{{Node: db.Node{ID: "node-a"}}}}
			_, err := apiForkAdmission{placer: placer, store: store}.Fork(t.Context(), request)
			if !errors.Is(err, tc.err) {
				t.Fatalf("fork = %v, want %v", err, tc.err)
			}
			if len(store.asked) != 1 || store.asked[0].SandboxID != request.SourceID || store.asked[0].Owner != request.Owner || store.asked[0].Environment != choice {
				t.Fatalf("asked = %+v", store.asked)
			}
			if got := store.asked[0].GenerationID; (got != nil) != tc.stopped || (got != nil && *got != generation.ID) {
				t.Fatalf("asked about generation %v", got)
			}
			if tc.err != nil {
				if placer.got || len(store.admits) != 0 {
					t.Fatal("a refused fork was placed")
				}
				return
			}
			if placer.req.NeedEnvironment != tc.needs || len(store.admits) != 1 || store.admits[0].Environment != choice {
				t.Fatalf("placed with %t, admitted %+v", placer.req.NeedEnvironment, store.admits)
			}
		})
	}
}
