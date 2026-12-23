package reader_test

import (
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/readertest"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// TestReadOffsetPastTheEnd records what docs/api.md says about an offset past the
// end: with the output complete the answer is at the end; while it is not
// complete and the node can't be asked, nothing proves where the end is, so the
// requested offset comes back, with no data.
func TestReadOffsetPastTheEnd(t *testing.T) {
	const stored, asked = 10, 1000
	for _, tc := range []struct {
		name       string
		complete   bool
		wantOffset int64
		wantDone   bool
	}{
		{"complete", true, stored, true},
		{"not complete, node not asked", false, asked, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := readertest.NewWorld(t)
			w.IndexData(db.StreamStdout, []byte("0123456789"))
			if tc.complete {
				w.End()
				if err := w.Complete(); err != nil {
					t.Fatal(err)
				}
			}
			// No Nodes in the config: the node can't be asked.
			r, err := reader.New(reader.Config{Store: w, Objects: w.Objects})
			if err != nil {
				t.Fatal(err)
			}
			res, err := r.Read(t.Context(), w.Owner, w.Sandbox, w.Command, db.StreamStdout, asked, 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Data) != 0 || res.Next() != tc.wantOffset || res.Done != tc.wantDone {
				t.Errorf("offset %d next %d data %d done %t; want next %d done %t",
					res.Offset, res.Next(), len(res.Data), res.Done, tc.wantOffset, tc.wantDone)
			}
		})
	}
}
