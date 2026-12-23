package server

// The monitoring member crosses the adapters unchanged: a create's reaches the
// scheduler's request and a fork's reaches the database's admission, nil
// staying nil (on for create, the source's for fork).

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

func TestCreateMonitoringReachesTheScheduler(t *testing.T) {
	for _, in := range []*bool{nil, new(false), new(true)} {
		got := schedulerRequest(api.AdmissionRequest{SandboxID: "bx_23456789", Monitoring: in}).Monitoring
		if (got == nil) != (in == nil) || (got != nil && *got != *in) {
			t.Errorf("monitoring %v became %v", in, got)
		}
	}
}

func TestForkMonitoringReachesTheAdmission(t *testing.T) {
	for _, in := range []*bool{nil, new(false), new(true)} {
		store := &forkTestStore{nodes: map[string]db.Node{"node-a": {ID: "node-a", DefaultImage: "img"}}}
		placer := &forkTestPlacer{res: []scheduler.Candidate{{Node: db.Node{ID: "node-a"}}}}
		request := forkTestRequest("default")
		request.Monitoring = in
		if _, err := (apiForkAdmission{placer: placer, store: store}).Fork(t.Context(), request); err != nil {
			t.Fatal(err)
		}
		got := store.admits[0].Monitoring
		if (got == nil) != (in == nil) || (got != nil && *got != *in) {
			t.Errorf("monitoring %v became %v", in, got)
		}
	}
}
