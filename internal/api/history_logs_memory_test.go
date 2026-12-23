package api_test

// Memory of one logs answer. It measures the whole process, so it is gated like
// TestCommandSyncAnswerMemory: BBRAFT_TEST_MEMORY=1. It is not parallel and opens
// no database. The numbers are logged; the limit is generous.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

type logsMemoryStore struct{}

func (logsMemoryStore) SandboxMonitoring(context.Context, uuid.UUID, string) (bool, error) {
	return true, nil
}

func (logsMemoryStore) CommandHistory(context.Context, uuid.UUID, db.CommandHistoryParams) ([]db.CommandRecord, *db.HistoryCursor, error) {
	return nil, nil, nil
}

func (logsMemoryStore) CommandByID(_ context.Context, owner uuid.UUID, sandbox, command string) (db.CommandRecord, error) {
	return db.CommandRecord{CommandID: command, OwnerID: owner, SandboxID: sandbox, Mode: db.CommandModeSync, Status: db.CommandExited}, nil
}

func (logsMemoryStore) SegmentsFrom(context.Context, uuid.UUID, string, string, db.OutputStream, int64, int64, int) ([]db.OutputSegment, error) {
	return nil, nil
}

type logsMemoryOutput struct{ data []byte }

func (o logsMemoryOutput) Read(context.Context, uuid.UUID, string, string, db.OutputStream, int64, int) (reader.Result, error) {
	return reader.Result{Data: o.data, Size: int64(len(o.data)), Done: true}, nil
}

// logsMemoryPeak is envMemoryPeak with a finer sample, for a request that takes
// a few milliseconds.
func logsMemoryPeak(fn func()) (peak, allocated uint64) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	var (
		mu      sync.Mutex
		highest = before.HeapAlloc
		stop    = make(chan struct{})
		done    = make(chan struct{})
	)
	go func() {
		defer close(done)
		var m runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Microsecond):
			}
			runtime.ReadMemStats(&m)
			mu.Lock()
			highest = max(highest, m.HeapAlloc)
			mu.Unlock()
		}
	}()
	fn()
	close(stop)
	<-done
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	mu.Lock()
	defer mu.Unlock()
	return max(highest, after.HeapAlloc) - before.HeapAlloc, after.TotalAlloc - before.TotalAlloc
}

// TestHistoryLogsPageMemory: one page of 1 MiB of control characters (six bytes
// each in JSON) and one of 1 MiB of bytes that are not text (each one U+FFFD, or
// one for a run), as utf8 and as base64. BBRAFT_TEST_MEMORY=1.
func TestHistoryLogsPageMemory(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_MEMORY") != "1" {
		t.Skip("set BBRAFT_TEST_MEMORY=1 to measure the memory of a logs answer")
	}
	pattern := func(b byte) []byte {
		out := make([]byte, api.HistoryLogsMaxLimit)
		for i := range out {
			out[i] = b
		}
		return out
	}
	for _, tc := range []struct {
		name, query string
		data        []byte
	}{
		{"control characters as utf8", "", pattern(1)},
		{"control characters as base64", "&encoding=base64", pattern(1)},
		{"plain text as utf8", "", pattern('a')},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := api.NewHistoryHandlers(api.HistoryOptions{Store: logsMemoryStore{}, Output: logsMemoryOutput{data: tc.data}})
			if err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			api.RegisterHistory(mux, h)
			run := func() *discardWriter {
				w := &discardWriter{header: http.Header{}}
				request := httptest.NewRequest(http.MethodGet,
					"/api/v1/sandboxes/bx_23456789/command-history/cmd_memory00001/logs?stream=stdout"+tc.query, nil)
				request = request.WithContext(auth.WithIdentity(request.Context(), auth.Identity{Owner: commandTestOwner, KeyID: "key_test"}))
				mux.ServeHTTP(w, request)
				return w
			}
			run() // warm up
			var w *discardWriter
			peak, allocated := logsMemoryPeak(func() { w = run() })
			if w.status != http.StatusOK || w.bytes < int64(len(tc.data)) {
				t.Fatalf("status %d, %d bytes written", w.status, w.bytes)
			}
			t.Logf("one page of %d bytes (%d bytes of JSON): peak heap +%d KiB, allocated %d KiB",
				len(tc.data), w.bytes, peak>>10, allocated>>10)
			if peak > 24<<20 {
				t.Fatalf("peak heap +%d MiB, want at most 24 MiB", peak>>20)
			}
		})
	}
}
