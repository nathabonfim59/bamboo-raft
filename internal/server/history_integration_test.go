package server

// The command history's logs through the real api role: stored output that
// lives partly in an object (a segment over 16 KiB encoded) and partly inline
// in Postgres reads back byte for byte. The api role gets the object store
// from Options.ObjectStore like the other roles; without it the object segment
// is unreadable and the read answers 500, which fails this test.
//
// Like the other server integration tests it needs BBRAFT_TEST_DATABASE_URL
// (newRunEnv skips without it) and was written, not run, by its author.

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

func TestRunHistoryLogsReadObjectAndInlineSegments(t *testing.T) {
	env := newRunEnv(t)
	v1, _ := runTestValidators(t)
	objects := memstore.New()

	// start is env.start with the object store injected.
	cfg := *env.cfg
	cfg.Roles = config.Roles{config.RoleAPI: true, config.RoleLifecycle: true, config.RoleNodeHub: true}
	options := env.options()
	options.ObjectStore = objects
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, &cfg, options) }()
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("Run = %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Error("Run did not stop")
			}
		})
	})
	env.startNode(0)
	env.waitNodeFresh()
	env.waitAPI()

	id := env.createSandbox(`{"type":"small","ttlSeconds":600,"name":"history-logs"}`)
	env.waitReady(id)

	var owner uuid.UUID
	if err := env.store.Pool().QueryRow(t.Context(), `SELECT owner_id FROM sandboxes WHERE id = $1`, id).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	rec, err := env.store.StartCommand(t.Context(), owner, db.StartCommandParams{
		SandboxID: id, Mode: db.CommandModeSync, Command: "produce", Captured: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// One object segment (incompressible, so well over 16 KiB encoded), then
	// one inline segment.
	rng := mrand.New(mrand.NewPCG(3, 4))
	big := make([]byte, 300<<10)
	for i := range big {
		big[i] = byte(rng.UintN(256))
	}
	small := bytes.Repeat([]byte("inline segment\n"), 100)
	unlimited := db.OutputLimits{HourlyBudget: -1, SpoolInstallCap: math.MaxInt64 / 4, SpoolAccountCap: math.MaxInt64 / 4}

	enc, err := outsegment.Encode(big)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) <= 16<<10 {
		t.Fatalf("the big segment encodes to %d bytes: it would be inline", len(enc))
	}
	key := fmt.Sprintf("logs/%s/%s/%s/1-0-test", owner, id, rec.CommandID)
	if err := objects.PutIfAbsent(t.Context(), key, bytes.NewReader(enc), int64(len(enc))); err != nil {
		t.Fatal(err)
	}
	if _, err := env.store.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: id, CommandID: rec.CommandID, Stream: db.StreamStdout,
		Start: 0, End: int64(len(big)), Kind: db.SegmentData,
		ObjectKey: key, EncodedBytes: int64(len(enc)), Limits: unlimited,
	}); err != nil {
		t.Fatal(err)
	}
	enc, err = outsegment.Encode(small)
	if err != nil {
		t.Fatal(err)
	}
	if len(enc) > 16<<10 {
		t.Fatalf("the small segment encodes to %d bytes", len(enc))
	}
	if _, err := env.store.AppendSegment(t.Context(), db.AppendSegmentParams{
		SandboxID: id, CommandID: rec.CommandID, Stream: db.StreamStdout,
		Start: int64(len(big)), End: int64(len(big) + len(small)), Kind: db.SegmentData,
		Inline: enc, Limits: unlimited,
	}); err != nil {
		t.Fatal(err)
	}
	total := int64(len(big) + len(small))
	zero := int32(0)
	if _, err := env.store.FinishOutput(t.Context(), db.FinishOutputParams{
		SandboxID: id, CommandID: rec.CommandID, NodeStatus: "exited",
		Observation: db.CommandObservation{Status: db.CommandExited, ExitCode: &zero, StdoutBytes: total},
	}); err != nil {
		t.Fatal(err)
	}

	// Read it all back in pages that cross the segment boundary.
	want := append(bytes.Clone(big), small...)
	var got []byte
	var offset int64
	for range 100 {
		resp := env.do(http.MethodGet, fmt.Sprintf("/api/v1/sandboxes/%s/command-history/%s/logs?encoding=base64&limit=%d&offset=%d",
			id, rec.CommandID, 100_000, offset), env.key, "", nil)
		runTestCheck(t, v1, "commandLogs", resp)
		if resp.status != http.StatusOK {
			t.Fatalf("logs at %d = %d body = %s", offset, resp.status, resp.body)
		}
		var page struct {
			Offset     int64  `json:"offset"`
			NextOffset int64  `json:"nextOffset"`
			Size       int64  `json:"size"`
			Data       string `json:"data"`
			Done       bool   `json:"done"`
		}
		if err := json.Unmarshal(resp.body, &page); err != nil {
			t.Fatalf("logs body: %v", err)
		}
		data, err := base64.StdEncoding.DecodeString(page.Data)
		if err != nil || page.Offset != offset || page.NextOffset != offset+int64(len(data)) {
			t.Fatalf("logs page at %d: offset %d next %d, %d bytes, %v", offset, page.Offset, page.NextOffset, len(data), err)
		}
		got = append(got, data...)
		offset = page.NextOffset
		if page.Done {
			if page.Size != total || offset != total {
				t.Fatalf("done at %d, size %d, want %d", offset, page.Size, total)
			}
			break
		}
	}
	if sha256.Sum256(got) != sha256.Sum256(want) {
		t.Fatalf("read %d bytes, hash differs from the %d stored", len(got), len(want))
	}

	// The record and the list answer too, and a sandbox with monitoring off
	// answers 409 for the logs.
	one := env.do(http.MethodGet, "/api/v1/sandboxes/"+id+"/command-history/"+rec.CommandID, env.key, "", nil)
	runTestCheck(t, v1, "getCommand", one)
	if one.status != http.StatusOK {
		t.Fatalf("record = %d body = %s", one.status, one.body)
	}
	list := env.do(http.MethodGet, "/api/v1/sandboxes/"+id+"/command-history?mode=commands&q=PRODUCE", env.key, "", nil)
	runTestCheck(t, v1, "commandHistory", list)
	if list.status != http.StatusOK || !bytes.Contains(list.body, []byte(rec.CommandID)) {
		t.Fatalf("list = %d body = %s", list.status, list.body)
	}
	// Paging with the real keyset SQL: rows added between two pages are newer
	// than the cursor and appear on neither the next page nor twice.
	addDone := func(n int, label string) {
		t.Helper()
		for i := range n {
			c, err := env.store.StartCommand(t.Context(), owner, db.StartCommandParams{
				SandboxID: id, Mode: db.CommandModeSync, Command: fmt.Sprintf("%s %d", label, i),
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := env.store.FinalizeCommand(t.Context(), owner, id, c.CommandID,
				db.CommandObservation{Status: db.CommandExited, ExitCode: &zero}); err != nil {
				t.Fatal(err)
			}
		}
	}
	addDone(24, "page")
	seen := map[string]bool{}
	cursor := ""
	for pages := 1; ; pages++ {
		path := "/api/v1/sandboxes/" + id + "/command-history?limit=10"
		if cursor != "" {
			path += "&cursor=" + cursor
		}
		resp := env.do(http.MethodGet, path, env.key, "", nil)
		runTestCheck(t, v1, "commandHistory", resp)
		var page struct {
			Commands []struct {
				CommandID string `json:"commandId"`
				Command   string `json:"command"`
			} `json:"commands"`
			NextCursor *string `json:"nextCursor"`
		}
		if resp.status != http.StatusOK || json.Unmarshal(resp.body, &page) != nil {
			t.Fatalf("page %d = %d body = %s", pages, resp.status, resp.body)
		}
		for _, c := range page.Commands {
			if seen[c.CommandID] || strings.HasPrefix(c.Command, "late ") {
				t.Fatalf("page %d repeats or adds a row: %s %q", pages, c.CommandID, c.Command)
			}
			seen[c.CommandID] = true
		}
		if pages == 1 {
			addDone(3, "late")
		}
		if page.NextCursor == nil {
			break
		}
		cursor = *page.NextCursor
		if pages > 10 {
			t.Fatal("too many pages")
		}
	}
	if len(seen) != 25 { // the 24 rows, and the first command
		t.Fatalf("paged %d rows, want 25", len(seen))
	}
	if _, err := env.store.Pool().Exec(t.Context(), `UPDATE sandboxes SET monitoring = false WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	off := env.do(http.MethodGet, "/api/v1/sandboxes/"+id+"/command-history/"+rec.CommandID+"/logs", env.key, "", nil)
	runTestCheck(t, v1, "commandLogs", off)
	if off.status != http.StatusConflict || !bytes.Contains(off.body, []byte("monitoring_off")) {
		t.Fatalf("monitoring off = %d body = %s", off.status, off.body)
	}
}
