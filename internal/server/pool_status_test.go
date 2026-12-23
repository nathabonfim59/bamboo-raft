package server

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

type fakePoolStatusStore struct {
	rows []db.PoolStatusRow
	err  error
	age  time.Duration
	// agents is the set the status asked about.
	agents string
}

func (f *fakePoolStatusStore) PoolStatus(_ context.Context, maxAge time.Duration, agents string) ([]db.PoolStatusRow, error) {
	f.age, f.agents = maxAge, agents
	return f.rows, f.err
}

func poolStatusRows() []db.PoolStatusRow {
	return []db.PoolStatusRow{
		{NodeID: "node-a", MachineType: "default", Creating: 1, Ready: 3, Taken: 1, Deleting: 0, Stale: 2, OtherSet: 1,
			Reserved: db.Resources{VCPUs: 16, MemoryMiB: 32768, DiskGiB: 204}},
		{NodeID: "node-b", MachineType: "small", Ready: 1, Deleting: 1,
			Reserved: db.Resources{VCPUs: 4, MemoryMiB: 8192, DiskGiB: 102}},
	}
}

func poolStatusCfg(asJSON bool) *config.PoolStatus {
	return &config.PoolStatus{
		Pool: config.Pool{Size: map[string]int{"default": 4, "small": 2}, MaxAge: 6 * time.Hour, Interval: 10 * time.Second, Agents: "opencode,pi"},
		JSON: asJSON,
	}
}

// TestPoolStatusText: the text form lists every type's target and one line per
// node and type with its counts and reservation; with no rows it says so.
func TestPoolStatusText(t *testing.T) {
	store := &fakePoolStatusStore{rows: poolStatusRows()}
	var out bytes.Buffer
	if err := poolStatus(t.Context(), store, poolStatusCfg(false), &out); err != nil {
		t.Fatal(err)
	}
	if store.age != 6*time.Hour || store.agents != "opencode,pi" {
		t.Fatalf("max age and agents passed to the store = %v, %q", store.age, store.agents)
	}
	text := out.String()
	for _, want := range []string{
		"default  4", "small    2", "large    0", "max age 6h0m0s", "agents opencode,pi", "GIB  OTHERSET",
		"NODE", "node-a  default  1         3      2      1      0         16     32768  204  1",
		"node-b  small    0         1      0      0      1         4      8192   102  0",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("output lacks %q:\n%s", want, text)
		}
	}
	out.Reset()
	if err := poolStatus(t.Context(), &fakePoolStatusStore{}, poolStatusCfg(false), &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "no pool VMs") || strings.Contains(out.String(), "NODE") {
		t.Fatalf("empty output:\n%s", out.String())
	}
}

// TestPoolStatusJSON: the JSON form is one object that decodes back.
func TestPoolStatusJSON(t *testing.T) {
	var out bytes.Buffer
	if err := poolStatus(t.Context(), &fakePoolStatusStore{rows: poolStatusRows()}, poolStatusCfg(true), &out); err != nil {
		t.Fatal(err)
	}
	var got poolStatusReport
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("not JSON: %v\n%s", err, out.String())
	}
	if got.MaxAge != "6h0m0s" || got.Agents != "opencode,pi" || got.Targets["default"] != 4 || got.Targets["large"] != 0 || len(got.Pools) != 2 {
		t.Fatalf("report = %+v", got)
	}
	p := got.Pools[0]
	if p.Node != "node-a" || p.Ready != 3 || p.Stale != 2 || p.OtherSet != 1 || p.Taken != 1 || p.MemoryMiB != 32768 || p.DiskGiB != 204 || p.VCPUs != 16 {
		t.Fatalf("pool = %+v", p)
	}
	out.Reset()
	if err := poolStatus(t.Context(), &fakePoolStatusStore{}, poolStatusCfg(true), &out); err != nil || !strings.Contains(out.String(), `"pools":[]`) {
		t.Fatalf("empty JSON: %v %s", err, out.String())
	}
}

// TestPoolStatusError: a store error comes back wrapped, and nothing of the
// configuration (the database URL) is in it.
func TestPoolStatusError(t *testing.T) {
	cfg := poolStatusCfg(false)
	cfg.DatabaseURL = "postgres://planted-secret@db.example.test/bbraft"
	boom := errors.New("connection refused")
	var out bytes.Buffer
	err := poolStatus(t.Context(), &fakePoolStatusStore{err: boom}, cfg, &out)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), "planted-secret") || out.Len() != 0 {
		t.Fatalf("leak or output: %v %q", err, out.String())
	}
}
