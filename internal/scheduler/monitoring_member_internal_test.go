package scheduler

// The monitoring member of a create reaches the database's create unchanged
// (nil stays nil: the database stores on), for one sandbox, for a create from one saved snapshot and for a batch.

import (
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestCreateCarriesMonitoring(t *testing.T) {
	same := func(got, want *bool) bool { return (got == nil) == (want == nil) && (got == nil || *got == *want) }
	for _, in := range []*bool{nil, new(false), new(true)} {
		store, infos := envPlacement(false)
		_, err := rsmScheduler(t, store, infos, false).Admit(t.Context(), AdmitRequest{
			ID: "bx_mon", Owner: uuid.NewV7(), MachineType: "small", Monitoring: in,
			Reserve: db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1},
		})
		if err != nil || len(store.created) != 1 || !same(store.created[0].Monitoring, in) {
			t.Errorf("one: monitoring %v: %v, created %+v", in, err, store.created)
		}

		// A create from one saved snapshot (admitRestore).
		one := &roomStore{}
		rsource := db.SnapshotSource{RowID: uuid.NewV7(), NodeID: "node-1"}
		rneed := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
		r, _ := roomScheduler(t, one, envNodeInfo("node-1", true), roomRestore{source: rsource, machine: "default", need: rneed})
		_, err = r.Admit(t.Context(), AdmitRequest{ID: "bx_mon", Owner: uuid.NewV7(), From: "base", Monitoring: in})
		if err != nil || len(one.created) != 1 || !same(one.created[0].Monitoring, in) {
			t.Errorf("restore: monitoring %v: %v, created %+v", in, err, one.created)
		}

		many := &batchFromStore{}
		source := db.SnapshotSource{RowID: uuid.NewV7(), NodeID: "node-1"}
		need := db.Resources{VCPUs: 1, MemoryMiB: 512, DiskGiB: 1}
		b, _ := roomScheduler(t, many, envNodeInfo("node-1", true), &batchFromResolver{source: source, machine: "default", reserve: need})
		reqs := batchRequests(uuid.NewV7(), 2)
		for i := range reqs {
			reqs[i].Monitoring = in
		}
		if _, err := b.AdmitBatchFrom(t.Context(), reqs); err != nil || len(many.created) != 2 ||
			!same(many.created[0].Monitoring, in) || !same(many.created[1].Monitoring, in) {
			t.Errorf("batch: monitoring %v: %v, created %+v", in, err, many.created)
		}
	}
}
