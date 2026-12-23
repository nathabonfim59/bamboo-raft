package lifecycle_test

// Zero data retention erases a sandbox's agent rows: the stop deletes the
// sandbox (reason zdr) and the deletion's records step removes every agent
// row, the tool results the sweep has not reached yet included. Postgres test
// (skips without BBRAFT_TEST_DATABASE_URL).

import (
	"encoding/json/jsontext"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
)

// TestZDRErasesAgentRows: under zero data retention a stop leaves no agent row
// once the deletion ran.
func TestZDRErasesAgentRows(t *testing.T) {
	e, _, mem := genSetup(t, true)
	own := e.owner(t)
	w := genWorker(t, e, e.store, mem, lifecycle.Options{})
	sbx := genCreate(t, e, w, own, nil)
	aw := &agentDelWriter{e: e, own: own, sandbox: sbx.ID}
	if err := aw.hello(t); err != nil {
		t.Fatalf("hello: %v", err)
	}
	result := make([]byte, 0, 4096)
	for range 4096 {
		result = append(result, 'r')
	}
	ev := &agentwire.SandboxEvent{
		ID: "tools-1", Type: agentwire.EventResponse,
		Data: jsontext.Value(`{"content":"","tools":[{"use":{"id":"c1","type":"tool_use","name":"Bash"},` +
			`"result":{"type":"tool_result","tool_use_id":"c1","is_error":false,"content":"` + string(result) + `"}}]}`),
	}
	if err := aw.batch(t, agentwire.Item{Kind: agentwire.ItemEvent, Event: ev}); err != nil {
		t.Fatalf("event: %v", err)
	}
	if got := agentDelCounts(t, e, sbx.ID); got["agent_events"] == 0 || got["agent_runners"] == 0 {
		t.Fatalf("the fixture wrote no agent rows: %v", got)
	}

	if _, err := e.store.SetRetention(t.Context(), own, db.RetentionZDR, true); err != nil {
		t.Fatal(err)
	}
	e.acceptStop(t, own, sbx.ID, false)
	if !mustProcess(t, w) {
		t.Fatal("stop job not claimed")
	}
	var opID string
	if err := e.store.Pool().QueryRow(t.Context(),
		`SELECT id FROM deletion_operations WHERE target_id = $1 AND reason = 'zdr'`, sbx.ID).Scan(&opID); err != nil {
		t.Fatalf("zdr deletion operation: %v", err)
	}
	worker := e.worker(t, lifecycle.Options{ObjectStore: mem})
	if !mustProcess(t, worker) {
		t.Fatal("delete job not claimed")
	}
	lifeRunDeletion(t, e, worker, own, opID)
	for table, n := range agentDelCounts(t, e, sbx.ID) {
		if n != 0 {
			t.Errorf("%s has %d rows after the zero data retention deletion", table, n)
		}
	}
}
