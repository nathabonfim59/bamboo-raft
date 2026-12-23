package agentrunner

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// TestPacer keeps calls within callsPerSecond in any second, sends urgent
// items at once and text after textEvery.
func TestPacer(t *testing.T) {
	t0 := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	var p pacer
	if !p.next().IsZero() {
		t.Fatal("a fresh pacer waits")
	}
	if got := p.sendAt(false, t0); !got.Equal(t0.Add(textEvery)) {
		t.Fatalf("text waits until %v, want %v", got, t0.Add(textEvery))
	}
	if got := p.sendAt(true, t0); !got.IsZero() {
		t.Fatalf("urgent waits until %v", got)
	}
	for i := range callsPerSecond {
		p.record(t0.Add(time.Duration(i) * 10 * time.Millisecond))
	}
	if got, want := p.next(), t0.Add(time.Second); !got.Equal(want) {
		t.Fatalf("after %d calls next = %v, want %v", callsPerSecond, got, want)
	}
	if got := p.sendAt(true, t0); !got.Equal(t0.Add(time.Second)) {
		t.Fatalf("urgent with a full window = %v", got)
	}
	p.record(t0.Add(time.Second))
	if got, want := p.next(), t0.Add(time.Second+10*time.Millisecond); !got.Equal(want) {
		t.Fatalf("sliding window next = %v, want %v", got, want)
	}
	if nextBackoff(0) != minBackoff || nextBackoff(maxBackoff) != maxBackoff || nextBackoff(time.Second) != 2*time.Second {
		t.Fatal("backoff")
	}
}

// TestSenderBatchLimits sends many items and big items in batches within
// the item and byte limits, at most 4 calls in any second, in seq order.
func TestSenderBatchLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{})
		conv := coreConv()
		var items []agentwire.Item
		for range 1300 {
			items = append(items, coreRunItem("p"))
		}
		big := strings.Repeat("x", 300<<10)
		for i := range 8 {
			ev := responseEvent(newID(), "p", conv, int64(i), &responseData{Content: big})
			items = append(items, agentwire.Item{Kind: agentwire.ItemEvent, Event: &ev})
		}
		e.r.emit(items...)
		time.Sleep(10 * time.Second)
		synctest.Wait()

		_, batches, applied := cp.snapshot()
		if len(applied) != len(items) {
			t.Fatalf("applied %d of %d items", len(applied), len(items))
		}
		for i, it := range applied {
			if i > 0 && it.Seq <= applied[i-1].Seq {
				t.Fatalf("items out of order at %d", i)
			}
		}
		for i, b := range batches {
			n, _ := b.EncodedSize()
			if len(b.Items) > agentwire.MaxItemsPerBatch || n > agentwire.MaxBatchBytes {
				t.Fatalf("batch %d: %d items, %d bytes", i, len(b.Items), n)
			}
		}
		if len(batches) < 3+8*300/960 {
			t.Fatalf("only %d batches", len(batches))
		}
		cp.mu.Lock()
		calls := slices.Clone(cp.calls)
		cp.mu.Unlock()
		for i := callsPerSecond; i < len(calls); i++ {
			if calls[i].Sub(calls[i-callsPerSecond]) < time.Second {
				t.Fatalf("calls %d to %d within %v", i-callsPerSecond, i, calls[i].Sub(calls[i-callsPerSecond]))
			}
		}
		if e.r.out.state().count != 0 {
			t.Fatal("acknowledged items are still in the outbox")
		}
	})
}

// TestSenderTextPacing sends streamed text after textEvery, and a status
// change at once.
func TestSenderTextPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{})
		conv := coreConv()
		time.Sleep(5 * time.Second) // the hello's call leaves the window
		synctest.Wait()
		start := time.Now()
		open := responseEvent("m", "p", conv, 1, &responseData{IsStreaming: true})
		e.r.emit(agentwire.Item{Kind: agentwire.ItemEvent, Event: &open}, agentwire.Item{Kind: agentwire.ItemDelta, Delta: &agentwire.Delta{
			EventID: "m", MessageID: "m", ConversationID: conv, PromptID: "p", Text: "a",
		}})
		synctest.Wait()
		if _, b, _ := cp.snapshot(); len(b) != 0 {
			t.Fatal("text went out before textEvery")
		}
		time.Sleep(textEvery)
		synctest.Wait()
		_, b, _ := cp.snapshot()
		if len(b) != 1 || time.Since(start) != textEvery {
			t.Fatalf("batches %d after %v", len(b), time.Since(start))
		}
		e.r.emit(coreRunItem("p"))
		synctest.Wait()
		if _, b, _ := cp.snapshot(); len(b) != 2 {
			t.Fatalf("a run update did not leave at once (%d batches)", len(b))
		}
	})
}

// TestSenderRehello says hello again after a 409, after the guest socket
// failed, and after an agent-made failure, and sends the items after it.
func TestSenderRehello(t *testing.T) {
	tests := []struct {
		name string
		fail int
	}{
		{"stale boot", http.StatusConflict},
		{"channel down", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cp := newFakeControlPlane()
				e := coreStart(t, cp, "", Options{})
				cp.set(func(cp *fakeControlPlane) { cp.fail = []int{tt.fail} })
				e.r.emit(coreRunItem("p"))
				coreSettle()
				coreSettle()
				_, _, applied := cp.snapshot()
				if cp.helloCount() != 2 || len(applied) != 1 {
					t.Fatalf("hellos %d, applied %d; want 2 and 1", cp.helloCount(), len(applied))
				}
			})
		})
	}
	t.Run("socket gone", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cp := newFakeControlPlane()
			dc := &downCaller{next: cp, down: true}
			e := coreStart(t, cp, "", Options{Caller: dc})
			e.r.emit(coreRunItem("p"))
			coreSettle()
			if cp.helloCount() != 0 {
				t.Fatal("a hello passed a socket that is gone")
			}
			dc.setDown(false)
			time.Sleep(maxBackoff)
			synctest.Wait()
			_, _, applied := cp.snapshot()
			if cp.helloCount() != 1 || len(applied) != 1 {
				t.Fatalf("hellos %d, applied %d after the socket came back", cp.helloCount(), len(applied))
			}
		})
	})
	t.Run("server error keeps the boot", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			cp := newFakeControlPlane()
			e := coreStart(t, cp, "", Options{})
			cp.set(func(cp *fakeControlPlane) {
				cp.fail = []int{http.StatusInternalServerError, http.StatusInternalServerError}
			})
			e.r.emit(coreRunItem("p"))
			coreSettle()
			coreSettle()
			_, _, applied := cp.snapshot()
			if cp.helloCount() != 1 || len(applied) != 1 {
				t.Fatalf("hellos %d, applied %d; want 1 and 1", cp.helloCount(), len(applied))
			}
		})
	})
}

// TestSenderStandIns replaces a refused run end and a refused event with
// stand-ins, and drops (and counts) an item whose stand-in is refused too.
func TestSenderStandIns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cp := newFakeControlPlane()
		e := coreStart(t, cp, "", Options{})
		conv := coreConv()
		cp.set(func(cp *fakeControlPlane) {
			cp.refuse = func(it agentwire.Item) bool {
				switch {
				case it.Run != nil:
					return it.Run.PromptID == "p1" && it.Run.Error != rejectedRun // only its stand-in passes
				case it.Event != nil:
					standIn := strings.Contains(string(it.Event.Data), `"dropped"`)
					return (it.Event.ID == "e-bad" && !standIn) || it.Event.ID == "e-worse"
				case it.Delta != nil:
					return it.Delta.Text == "refused"
				}
				return false
			}
		})
		ev := promptEvent("e-bad", conv, 1, "x", agentwire.PromptFinished, "")
		worse := promptEvent("e-worse", conv, 1, "y", agentwire.PromptFinished, "")
		e.r.emit(
			coreRunItem("p0"),
			agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "p1", Status: agentwire.PromptFinished, Model: "m"}},
			agentwire.Item{Kind: agentwire.ItemEvent, Event: &ev},
			agentwire.Item{Kind: agentwire.ItemDelta, Delta: &agentwire.Delta{EventID: "m", MessageID: "m", ConversationID: conv, PromptID: "p1", Text: "refused"}},
			agentwire.Item{Kind: agentwire.ItemEvent, Event: &worse},
		)
		for range 10 {
			coreSettle()
		}
		_, _, applied := cp.snapshot()
		if got := coreRuns(applied, "p1"); !slices.Equal(got, []string{"failed:" + rejectedRun}) {
			t.Fatalf("run p1 = %q, want the failed stand-in", got)
		}
		stand := coreLastEvent(applied, "e-bad")
		if stand == nil || string(stand.Data) != standInData || stand.Type != agentwire.EventPrompt || stand.Timestamp != 1 || stand.ConversationID != conv {
			t.Fatalf("event stand-in = %+v", stand)
		}
		if coreLastEvent(applied, "e-worse") != nil {
			t.Fatal("an event whose stand-in was refused arrived")
		}
		if got := e.r.snd.dropped.Load(); got != 2 {
			t.Fatalf("dropped = %d, want 2 (the delta and the refused stand-in)", got)
		}
		if e.r.out.state().count != 0 {
			t.Fatal("items left in the outbox")
		}
	})
}

// TestRestartContinues starts a runner again on the same directory: a new
// boot id, the outbox's items in the hello's range and sent after it, seqs
// going on, and the conversations listed.
func TestRestartContinues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		h := newFakeHarness(agentwire.ProviderClaude, true)
		down := &downCaller{next: newFakeControlPlane(), down: true}
		e := coreStart(t, newFakeControlPlane(), dir, Options{Harnesses: []Harness{h}, Caller: down})
		conv := coreConv()
		e.prompt("p1", conv, true, "first", agentwire.ProviderClaude)
		coreNextTurn(t, h).finish()
		synctest.Wait()
		last := e.r.out.nextSeq() - 1
		boot := e.r.bootID
		e.stop()

		cp := newFakeControlPlane()
		e2 := coreStart(t, cp, dir, Options{Harnesses: []Harness{h}})
		coreSettle()
		hellos, _, applied := cp.snapshot()
		if len(hellos) != 1 || hellos[0].BootID == boot || hellos[0].Outbox != (agentwire.OutboxRange{FirstSeq: 1, LastSeq: last}) {
			t.Fatalf("hello after restart: boot changed %v, outbox %+v (last %d)", hellos[0].BootID != boot, hellos[0].Outbox, last)
		}
		if len(hellos[0].Conversations) != 1 || hellos[0].Conversations[0].ID != conv || hellos[0].Conversations[0].Prompts != 1 {
			t.Fatalf("hello conversations = %+v", hellos[0].Conversations)
		}
		if len(applied) == 0 || applied[len(applied)-1].Seq != last {
			t.Fatalf("applied %d items", len(applied))
		}
		e2.r.emit(coreRunItem("p2"))
		coreSettle()
		_, _, applied = cp.snapshot()
		if applied[len(applied)-1].Seq != last+1 {
			t.Fatalf("seq after restart = %d, want %d", applied[len(applied)-1].Seq, last+1)
		}
		// Items the control plane has not acknowledged when the disk is
		// copied.
		cp.set(func(cp *fakeControlPlane) { cp.fail = []int{http.StatusInternalServerError} })
		e2.r.emit(coreRunItem("p-unsent"))
		synctest.Wait()
		e2.stop()

		// A copy of the disk says hello to another sandbox: the outbox goes,
		// the conversations stay.
		copyCP := newFakeControlPlane()
		copyCP.sandboxID = "bx_copy"
		e3 := coreStart(t, copyCP, dir, Options{Harnesses: []Harness{h}})
		e3.r.emit(coreRunItem("p3"))
		coreSettle()
		hellos, _, applied = copyCP.snapshot()
		if len(hellos[0].Conversations) != 1 {
			t.Fatal("the copy lost the conversations")
		}
		if len(applied) != 1 || applied[0].Run.PromptID != "p3" {
			t.Fatalf("the copy sent %d items", len(applied))
		}
	})
}

// TestServeOverSockets runs the agent server on a real loopback listener
// with the guest-call client on a unix socket: health with the token, and
// a hello that states the listener's port.
func TestServeOverSockets(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "g.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Skipf("no unix socket: %v", err)
	}
	cp := newFakeControlPlane()
	srv := &httptest.Server{Listener: ln, Config: &http.Server{Handler: cp}}
	srv.Start()
	defer srv.Close()

	r, err := New(Options{StateDir: t.TempDir(), Home: t.TempDir(), Socket: sock,
		LoadEnv: func() ([]string, error) { return nil, nil }})
	if err != nil {
		t.Fatal(err)
	}
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx, tcp) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}()

	url := "http://" + tcp.Addr().String() + agentwire.PathHealth
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set(agentwire.TokenHeader, agentwire.BearerHeader(r.token))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health: %d", resp.StatusCode)
	}
	deadline := time.Now().Add(5 * time.Second)
	for cp.helloCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	hellos, _, _ := cp.snapshot()
	if len(hellos) != 1 || hellos[0].Port != tcp.Addr().(*net.TCPAddr).Port {
		t.Fatalf("hello over the socket: %d hellos", len(hellos))
	}
}
