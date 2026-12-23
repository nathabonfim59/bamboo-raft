package db_test

// PostgreSQL tests of the monitoring setting a create or a fork writes. They
// skip unless BBRAFT_TEST_DATABASE_URL is set.

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestCreateStoresTheMonitoringSetting: nil is on, an explicit value is kept,
// and the row read back says so.
func TestCreateStoresTheMonitoringSetting(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	for _, test := range []struct {
		name string
		in   *bool
		want bool
	}{
		{"omitted is on", nil, true},
		{"false", new(false), false},
		{"true", new(true), true},
	} {
		res := create(t, s, db.CreateSandboxParams{Owner: own, Name: test.name, Monitoring: test.in})
		if res.Sandbox.Monitoring != test.want {
			t.Errorf("%s: the created row has monitoring %v, want %v", test.name, res.Sandbox.Monitoring, test.want)
		}
		got, err := s.Sandbox(t.Context(), own, res.Sandbox.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Monitoring != test.want {
			t.Errorf("%s: the stored row has monitoring %v, want %v", test.name, got.Monitoring, test.want)
		}
	}
}

// TestForkMonitoringSetting: a fork keeps its source's setting when it says
// nothing, and an explicit value wins either way; the source is unchanged.
func TestForkMonitoringSetting(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	node(t, s, "node-a", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	source, _ := forkSourceReady(t, s, own)
	for _, test := range []struct {
		name   string
		source bool
		in     *bool
		want   bool
	}{
		{"omitted keeps on", true, nil, true},
		{"omitted keeps off", false, nil, false},
		{"false on an on source", true, new(false), false},
		{"true on an off source", false, new(true), true},
		{"true on an on source", true, new(true), true},
		{"false on an off source", false, new(false), false},
	} {
		genExec(t, s, `UPDATE sandboxes SET monitoring = $2 WHERE id = $1`, source.ID, test.source)
		p := forkAdmitParams(own, source.ID)
		p.IdempotencyKey = ""
		p.Monitoring = test.in
		out, err := s.AdmitFork(t.Context(), p)
		if err != nil {
			t.Fatalf("%s: admit fork: %v", test.name, err)
		}
		if out.Sandbox.Monitoring != test.want {
			t.Errorf("%s: the fork has monitoring %v, want %v", test.name, out.Sandbox.Monitoring, test.want)
		}
		got, err := s.Sandbox(t.Context(), own, source.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Monitoring != test.source {
			t.Errorf("%s: the fork changed its source's setting to %v", test.name, got.Monitoring)
		}
	}
}
