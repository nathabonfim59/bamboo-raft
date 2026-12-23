package api

import (
	"encoding/json/v2"
	"net/http"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestDeletionStepsSink: the sink step (shipped output ageing out of the log
// sink) is listed after records, waiting for time with its not-before, and
// once done with evidence of kind aged that holds times only; the answer
// validates against api/bbraft-ext.yaml.
func TestDeletionStepsSink(t *testing.T) {
	store := delstepsFixture()
	at := store.op.RequestedAt
	aged := at.Add(5 * time.Hour)
	key := db.DeletionStepKey{OperationID: store.op.ID, Kind: db.StepSink}
	for _, tc := range []struct {
		name   string
		step   db.DeletionStep
		status string
		wait   string
	}{
		{"waiting", db.DeletionStep{DeletionStepKey: key, Wait: db.WaitTime, Attempts: 1, NotBefore: &aged, ExpectedBy: &aged},
			"pending", "time"},
		{"done", db.DeletionStep{DeletionStepKey: key, Done: true, Attempts: 2, DoneAt: new(aged.Add(time.Minute)),
			Evidence: []byte(`{"kind": "aged", "shippedUntil": "2026-12-14T10:02:00Z", "retentionSeconds": 10800, "agedAt": "2026-12-14T15:00:00Z", "at": "2026-12-14T15:01:00Z"}`)},
			"done", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := *store
			s.steps = append(append([]db.DeletionStep(nil), store.steps[:4]...), tc.step)
			rec := delstepsServe(t, &s, s.op.ID, coreTestOwner)
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body)
			}
			var got DeletionStepsResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			last := got.Steps[len(got.Steps)-1]
			if last.Step != "sink" || last.Target != "" || last.Status != tc.status || last.Wait != tc.wait {
				t.Fatalf("sink step %+v", last)
			}
			if tc.status == "done" {
				var ev map[string]any
				if err := json.Unmarshal(last.Evidence, &ev); err != nil || ev["kind"] != "aged" {
					t.Fatalf("evidence %s: %v", last.Evidence, err)
				}
			}
		})
	}
}
