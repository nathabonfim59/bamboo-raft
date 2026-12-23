package telemetry

import (
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"
)

// TestTesterOnePerAccountAndEightPerProcess: a test export that finds one of its account running, or
// the process at its limit, answers busy at once and waits for nothing; the others go on, and a slot
// is free again when its export has ended.
func TestTesterOnePerAccountAndEightPerProcess(t *testing.T) {
	clk := newClock()
	store := newFakeStore(clk.Now)
	release := make(chan struct{})
	started := make(chan struct{}, 32)
	poster := &fakePoster{}
	poster.onPost = func(string, int) { started <- struct{}{}; <-release }
	tester := NewTester(store, poster, "dev", 3)

	owner := uuid.NewV7()
	var wg sync.WaitGroup
	results := make(chan Result, 8)
	run := func(o uuid.UUID) {
		wg.Go(func() { results <- tester.Test(t.Context(), o, "https://otlp.example.com", auth()) })
	}
	run(owner)
	<-started
	// The same account again: busy, at once.
	begin := time.Now()
	if res := tester.Test(t.Context(), owner, "https://otlp.example.com", auth()); res.Class != ClassBusy || res.Accepted() || res.Message() == "" {
		t.Fatalf("second export of one account: %+v", res)
	}
	if time.Since(begin) > time.Second {
		t.Fatal("a busy answer waited")
	}
	run(uuid.NewV7())
	run(uuid.NewV7())
	<-started
	<-started
	// Three are running: a fourth account is over the limit of the process.
	if res := tester.Test(t.Context(), uuid.NewV7(), "https://otlp.example.com", auth()); res.Class != ClassBusy {
		t.Fatalf("over the limit of the process: %+v", res)
	}
	close(release)
	wg.Wait()
	close(results)
	for res := range results {
		if !res.Accepted() {
			t.Fatalf("an export that ran: %+v", res)
		}
	}
	// Free again.
	if res := tester.Test(t.Context(), owner, "https://otlp.example.com", auth()); !res.Accepted() {
		t.Fatalf("after the others ended: %+v", res)
	}
}

// TestTesterSendsTheFirstMetricsBody: the test is one metrics request with the headers it was given, to
// /v1/metrics, with the account's counts in it.
func TestTesterSendsTheFirstMetricsBody(t *testing.T) {
	clk := newClock()
	store := newFakeStore(clk.Now)
	store.snapshot = manySandboxes(2, clk.Now())
	poster := &fakePoster{script: []Result{{Class: ClassAuth, Status: 401}}}
	res := NewTester(store, poster, "dev", 0).Test(t.Context(), uuid.NewV7(), "https://otlp.example.com", auth("x-key", "k"))
	if res.Class != ClassAuth || len(poster.requests) != 1 || poster.requests[0].path != PathMetrics {
		t.Fatalf("%+v, %d requests", res, len(poster.requests))
	}
	got := map[string]string{}
	poster.requests[0].auth.Each(func(n, v string) { got[n] = v })
	if len(got) != 1 || got["x-key"] != "k" {
		t.Fatalf("headers %v", got)
	}
	if !strings.Contains(string(poster.requests[0].body), `"bbraft.sandboxes"`) {
		t.Fatalf("no counts in %s", poster.requests[0].body)
	}
}
