package api_test

// Memory of the environment routes. Both tests measure the whole process, so
// they are gated like TestCommandSyncAnswerMemory: BBRAFT_TEST_MEMORY=1. They
// are not parallel and open no database.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// envMemoryPeak runs fn and returns the highest heap in use above what was in
// use before (collected garbage not counted at the start), and the bytes
// allocated in all.
func envMemoryPeak(fn func()) (peak, allocated uint64) {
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
			case <-time.After(5 * time.Millisecond):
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

// discardWriter is a ResponseWriter that keeps nothing.
type discardWriter struct {
	header http.Header
	status int
	bytes  int64
}

func (d *discardWriter) Header() http.Header { return d.header }
func (d *discardWriter) WriteHeader(s int)   { d.status = s }
func (d *discardWriter) Write(p []byte) (int, error) {
	d.bytes += int64(len(p))
	return len(p), nil
}

func envMemoryGate(t *testing.T) {
	t.Helper()
	if os.Getenv("BBRAFT_TEST_MEMORY") != "1" {
		t.Skip("set BBRAFT_TEST_MEMORY=1 to measure the memory of the environment routes")
	}
}

// TestEnvironmentListMemory: the list of 20 environments of 3 MiB each is
// written one at a time, so the memory stays near one environment and not near
// the 60 MiB the contents come to (the answer is longer still). BBRAFT_TEST_MEMORY=1.
func TestEnvironmentListMemory(t *testing.T) {
	envMemoryGate(t)
	const count = 20
	// The contents are built once and shared: they are the store's, not the
	// handler's, and no environment keeps a copy of its own.
	envText := strings.Repeat("# a comment line to fill the text up to a mebibyte of variables.....\n", (1<<20)/68)
	envText += "A=1\n"
	fileText := strings.Repeat("secret file contents, one line of them.....................\n", (2<<20)/58)
	store := &envFakeStore{config: func(v db.EnvironmentVersion) environments.Config {
		cfg := environments.NewConfig()
		cfg.EnvContents = envText
		cfg.SecretFiles = []environments.SecretFile{{Path: "big.txt", Contents: fileText}}
		return cfg
	}}
	a := envNew(t, store, nil, nil)
	for i := 1; i < count; i++ {
		// Through the store: a create through the API would write the list.
		if _, err := store.CreateEnvironment(t.Context(), uuid.MustParse(envTestOwnerA), fmt.Sprintf("env-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}

	run := func() *discardWriter {
		w := &discardWriter{header: http.Header{}}
		a.mux.ServeHTTP(w, coreCompatRequest(http.MethodGet, api.PathEnvironments, "", envTestOwnerA))
		return w
	}
	var w *discardWriter
	peak, allocated := envMemoryPeak(func() { w = run() })
	if w.status != http.StatusOK || w.bytes < count*(3<<20) {
		t.Fatalf("status %d, %d bytes written", w.status, w.bytes)
	}
	t.Logf("list of %d environments of 3 MiB: %d MiB written, peak heap +%d MiB, %d MiB allocated in all",
		count, w.bytes>>20, peak>>20, allocated>>20)
	// One environment is about 3 MiB of text, the JSON buffer of it a few more,
	// and the garbage collector lets the heap grow to twice what is live. Holding
	// all of them would be 60 MiB of contents and as much again of JSON.
	if limit := uint64(48 << 20); peak > limit {
		t.Fatalf("peak heap +%d MiB, want at most %d MiB: the list holds more than one environment", peak>>20, limit>>20)
	}
}

// TestEnvironmentUpdateMemory measures one PUT with the largest valid body: 1 MiB
// of variables text and 2 MiB of files and 20 scripts of 64 KiB, all of them
// newlines, which JSON writes as two bytes (about 8 MiB of body). The numbers are
// what several of them at once cost; they are logged, with a generous limit.
// BBRAFT_TEST_MEMORY=1.
func TestEnvironmentUpdateMemory(t *testing.T) {
	envMemoryGate(t)
	store := &envFakeStore{}
	a := envNew(t, store, nil, nil)
	h := envHarness{api: a, store: store, repo: func(owner, fullName string) string {
		return store.addRepo(uuid.MustParse(owner), fullName).ID.String()
	}}
	dev := h.create(t, envTestOwnerA, "dev")

	repos := make([]string, environments.MaxRepositories)
	for i := range repos {
		id := h.repo(envTestOwnerA, fmt.Sprintf("acme/r%02d", i))
		repos[i] = `{"repositoryId":"` + id + `","setupScript":"` + strings.Repeat(`\n`, environments.MaxSetupScriptBytes) + `"}`
	}
	body := `{"envContents":"` + strings.Repeat(`#\n`, environments.MaxEnvContentsBytes/2-4) + `A=1\n",` +
		`"secretFiles":[{"path":"a","contents":"` + strings.Repeat(`\n`, environments.MaxSecretFilesBytes/2) + `"},` +
		`{"path":"b","contents":"` + strings.Repeat(`\n`, environments.MaxSecretFilesBytes/2) + `"}],` +
		`"repositories":[` + strings.Join(repos, ",") + `]}`
	if len(body) > api.MaxEnvironmentBodyBytes {
		t.Fatalf("the test body is %d bytes, over the limit", len(body))
	}

	var status int
	peak, allocated := envMemoryPeak(func() {
		request := coreCompatRequest(http.MethodPut, envPath(dev.ID), body, envTestOwnerA)
		request.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		a.mux.ServeHTTP(recorder, request)
		status = recorder.Code
	})
	if status != http.StatusOK {
		t.Fatalf("status = %d", status)
	}
	t.Logf("PUT with a %d KiB body: peak heap +%d MiB, %d MiB allocated in all (the in-memory store keeps a copy of the new version, the recorder one of the answer)",
		len(body)>>10, peak>>20, allocated>>20)
	if limit := uint64(160 << 20); peak > limit {
		t.Fatalf("peak heap +%d MiB, over %d MiB", peak>>20, limit>>20)
	}
}
