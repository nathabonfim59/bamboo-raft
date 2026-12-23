package api_test

// How much memory the handler holds while it serves concurrent synchronous
// answers of 8 MiB per stream, through the server's memory budget for answers
// (the default, 256 MiB). It runs only when BBRAFT_TEST_MEMORY=1: it measures
// the heap of the whole process, so it must not run in parallel with other
// tests (it does not call t.Parallel, and a run that shares the process with
// other tests should leave it out). It logs one line per case and ASSERTS that
// the peak heap stays under
//
//	budget + floors + overhead
//
// where floors are the 64 KiB each stream may hold outside the budget
// (concurrent answers x 2 x 64 KiB) and overhead (memoryTestOverhead) is what
// the budget does not count: the piece buffers of the encoders (about 0.1-0.2
// MiB per answer: 16 KiB of raw bytes and its quoted form), the request, record
// and recorder structures of each handler, and the heap the garbage collector
// has not yet reclaimed when the peak is read.
//
// Every command waits at its exit event until all of them have received their
// whole output, and every writer blocks on its first write until all of them
// are writing (a slow client), so that all answers are in memory at the same
// time:
//
//	BBRAFT_TEST_MEMORY=1 go test ./internal/api/ -run TestCommandSyncAnswerMemory -v
//
// BBRAFT_TEST_MEMORY_CONCURRENCY ("1,8,32") and BBRAFT_TEST_MEMORY_KINDS
// ("ascii,escaped") select cases.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// memoryDiscard is a ResponseWriter that counts what it is given and keeps
// none of it, so the measurement is the handler's own memory.
type memoryDiscard struct {
	header http.Header
	status int
	bytes  atomic.Int64
	// onFirstWrite runs before the first byte is accepted, and may block.
	onFirstWrite func()
	first        sync.Once
}

func (w *memoryDiscard) Header() http.Header { return w.header }
func (w *memoryDiscard) WriteHeader(s int)   { w.status = s }
func (w *memoryDiscard) Write(p []byte) (int, error) {
	if w.onFirstWrite != nil {
		w.first.Do(w.onFirstWrite)
	}
	w.bytes.Add(int64(len(p)))
	return len(p), nil
}

// memoryPeak samples the heap in use until stopped and returns the largest
// reading.
func memoryPeak() (stop func() uint64) {
	var (
		peak atomic.Uint64
		done = make(chan struct{})
		wg   sync.WaitGroup
	)
	wg.Go(func() {
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			if m.HeapInuse > peak.Load() {
				peak.Store(m.HeapInuse)
			}
			select {
			case <-done:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	})
	return func() uint64 {
		close(done)
		wg.Wait()
		return peak.Load()
	}
}

// memoryTestOverhead is the allowance over budget + floors; see the doc comment
// of this file.
const memoryTestOverhead = 32 << 20

// memoryBarrier blocks every caller until n have arrived.
func memoryBarrier(n int) func() {
	var (
		count atomic.Int32
		all   = make(chan struct{})
	)
	return func() {
		if int(count.Add(1)) == n {
			close(all)
		}
		<-all
	}
}

func TestCommandSyncAnswerMemory(t *testing.T) {
	if os.Getenv("BBRAFT_TEST_MEMORY") != "1" {
		t.Skip("set BBRAFT_TEST_MEMORY=1 to measure the memory of concurrent 8 MiB answers")
	}
	concurrencies := []int{1, 8, 32}
	if v := os.Getenv("BBRAFT_TEST_MEMORY_CONCURRENCY"); v != "" {
		concurrencies = nil
		for f := range strings.SplitSeq(v, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil || n < 1 {
				t.Fatalf("BBRAFT_TEST_MEMORY_CONCURRENCY: bad value %q", f)
			}
			concurrencies = append(concurrencies, n)
		}
	}
	kinds := []string{"ascii", "escaped"}
	if v := os.Getenv("BBRAFT_TEST_MEMORY_KINDS"); v != "" {
		kinds = strings.Split(v, ",")
	}
	const mib = 1 << 20
	payload := map[string]byte{
		"ascii": 'x', // one byte of JSON per byte
		// A control byte is escaped to \u0001: six bytes of JSON per byte, the
		// largest answer 8 MiB per stream can make.
		"escaped": 0x01,
	}

	for _, kind := range kinds {
		fill, ok := payload[kind]
		if !ok {
			t.Fatalf("unknown kind %q", kind)
		}
		chunk := make([]byte, mib)
		for i := range chunk {
			chunk[i] = fill
		}
		// Eight chunks per stream, shared by every request: the input does not
		// count towards the handler's memory.
		events := []*nodev1.ExecEvent{commandTestStarted()}
		for range 8 {
			events = append(events, commandTestStdoutBytes(chunk), commandTestStderrBytes(chunk))
		}
		events = append(events, commandTestExit(new(int32(0)), "", false, false))

		for _, n := range concurrencies {
			t.Run(kind+"/"+strconv.Itoa(n), func(t *testing.T) {
				received, writing := memoryBarrier(n), memoryBarrier(n)
				client := &commandTestClient{exec: func(ctx context.Context, _ *nodev1.ExecRequest) (grpc.ServerStreamingClient[nodev1.ExecEvent], error) {
					return &commandTestStream{ctx: ctx, events: events, beforeExit: received}, nil
				}}
				budget := api.NewCommandMemoryBudget(api.DefaultCommandSyncMemoryBytes, nil)
				handler := commandRecordsHandler(t, newCommandTestRecords(), client,
					func(o *api.CommandsOptions) { o.SyncMemory = budget })
				mux := http.NewServeMux()
				mux.Handle("POST "+api.CommandsPath, handler)
				var live atomic.Uint64
				serve := func(i int) *memoryDiscard {
					request := httptest.NewRequest(http.MethodPost,
						"/api/v1/sandboxes/"+commandTestSandboxID+"/commands", strings.NewReader(`{"command":"x"}`))
					request.Header.Set("Content-Type", "application/json")
					// One account per command: the whole budget, not one account's
					// half, is what is measured.
					request = request.WithContext(auth.WithIdentity(request.Context(),
						auth.Identity{Owner: syncBudgetOwner(i + 1), KeyID: "key_test"}))
					w := &memoryDiscard{header: http.Header{}}
					w.onFirstWrite = func() {
						writing()
						if i == 0 {
							// Every answer is written or waiting, whole in memory.
							runtime.GC()
							var m runtime.MemStats
							runtime.ReadMemStats(&m)
							live.Store(m.HeapAlloc)
						}
					}
					mux.ServeHTTP(w, request)
					return w
				}
				runtime.GC()
				var before runtime.MemStats
				runtime.ReadMemStats(&before)
				stop := memoryPeak()
				start := time.Now()
				var wg sync.WaitGroup
				writers := make([]*memoryDiscard, n)
				for i := range n {
					wg.Go(func() { writers[i] = serve(i) })
				}
				wg.Wait()
				elapsed := time.Since(start)
				peak := stop()
				for i, w := range writers {
					if w.status != 0 && w.status != http.StatusOK {
						t.Fatalf("request %d: status %d", i, w.status)
					}
				}
				used := peak - min(peak, before.HeapInuse)
				t.Logf("MEMORY kind=%s concurrent=%d answer=%d MiB peak-heap=%d MiB (%d MiB per answer) live-at-barrier=%d MiB time=%s",
					kind, n, writers[0].bytes.Load()/mib, used/mib, used/mib/uint64(n),
					(live.Load()-min(live.Load(), before.HeapAlloc))/mib, elapsed.Round(time.Millisecond))
				limit := uint64(api.DefaultCommandSyncMemoryBytes) + uint64(n)*2*(64<<10) + memoryTestOverhead
				if used > limit {
					t.Errorf("peak heap %d MiB is over budget + floors + overhead = %d MiB", used/mib, limit/mib)
				}
				if got := budget.InUse(); got != 0 {
					t.Errorf("budget in use after every answer = %d", got)
				}
			})
		}
	}
}
