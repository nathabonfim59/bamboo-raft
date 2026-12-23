package agentrunner

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// fakeControlPlane is the platform's side of the two guest-call routes: it
// records hellos and batches, applies items in seq order above its
// acknowledged seq, and answers as told. It never prints a hello (the token
// is in it).
type fakeControlPlane struct {
	mu          sync.Mutex
	sandboxID   string
	acked       uint64
	maxParallel int
	bootID      string // of the last hello
	hellos      []agentwire.HelloRequest
	batches     []agentwire.EventsRequest
	applied     []agentwire.Item
	calls       []time.Time
	streaming   map[string]bool // event id: its stored data.is_streaming

	// fail holds statuses to answer the next events calls with, in order;
	// failHello the same for hellos. A status of 0 answers as the guest
	// agent does when the channel is down (503 with the code header).
	fail      []int
	failHello []int

	// refuse makes the events route answer 400 to any batch holding an
	// item it matches.
	refuse func(agentwire.Item) bool
}

func newFakeControlPlane() *fakeControlPlane {
	return &fakeControlPlane{sandboxID: "bx_coretest", maxParallel: 4, streaming: make(map[string]bool)}
}

func (cp *fakeControlPlane) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(io.LimitReader(req.Body, guestcall.MaxBody+1))
	if err != nil || len(body) > guestcall.MaxBody {
		http.Error(w, "too large", http.StatusRequestEntityTooLarge)
		return
	}
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.calls = append(cp.calls, time.Now())
	switch {
	case req.Method == http.MethodPost && req.URL.Path == agentwire.PathHello:
		if cp.failNext(&cp.failHello, w) {
			return
		}
		var h agentwire.HelloRequest
		if json.Unmarshal(body, &h) != nil || h.Validate() != nil {
			http.Error(w, "bad hello", http.StatusBadRequest)
			return
		}
		cp.hellos = append(cp.hellos, h)
		cp.bootID = h.BootID
		coreWriteJSON(w, &agentwire.HelloResponse{
			OK:          true,
			Type:        agentwire.TypeAgentHello,
			SandboxID:   cp.sandboxID,
			AckedSeq:    cp.acked,
			MaxParallel: cp.maxParallel,
		})
	case req.Method == http.MethodPost && req.URL.Path == agentwire.PathEvents:
		if cp.failNext(&cp.fail, w) {
			return
		}
		var b agentwire.EventsRequest
		if json.Unmarshal(body, &b) != nil || b.Validate() != nil {
			http.Error(w, "bad batch", http.StatusBadRequest)
			return
		}
		if b.BootID != cp.bootID {
			http.Error(w, "stale boot", http.StatusConflict)
			return
		}
		if cp.refuse != nil && slices.ContainsFunc(b.Items, cp.refuse) {
			http.Error(w, "refused", http.StatusBadRequest)
			return
		}
		if !cp.deltasFit(b.Items) {
			http.Error(w, "delta without a streaming event", http.StatusBadRequest)
			return
		}
		cp.batches = append(cp.batches, b)
		for _, it := range b.Items {
			if it.Seq > cp.acked {
				cp.applied = append(cp.applied, it)
				cp.acked = it.Seq
			}
		}
		coreWriteJSON(w, &agentwire.EventsResponse{OK: true, Type: agentwire.TypeAgentEvents, AckedSeq: cp.acked})
	default:
		http.NotFound(w, req)
	}
}

// deltasFit applies the store's rule to a batch: a delta is taken only for
// a response event whose stored data has is_streaming true. Items at or
// below the acknowledged seq are skipped, as the store skips them.
func (cp *fakeControlPlane) deltasFit(items []agentwire.Item) bool {
	streaming := maps.Clone(cp.streaming)
	for _, it := range items {
		if it.Seq <= cp.acked {
			continue
		}
		switch {
		case it.Event != nil && it.Event.Type == agentwire.EventResponse:
			var d struct {
				IsStreaming bool `json:"is_streaming"`
			}
			json.Unmarshal(it.Event.Data, &d)
			streaming[it.Event.ID] = d.IsStreaming
		case it.Delta != nil && !streaming[it.Delta.EventID]:
			return false
		}
	}
	cp.streaming = streaming
	return true
}

// failNext answers with the first status of *list, if any.
func (cp *fakeControlPlane) failNext(list *[]int, w http.ResponseWriter) bool {
	if len(*list) == 0 {
		return false
	}
	status := (*list)[0]
	*list = (*list)[1:]
	if status == 0 {
		w.Header().Set(guestcall.CodeHeader, "UNAVAILABLE")
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"code":"UNAVAILABLE","message":"no channel"}`)
		return true
	}
	http.Error(w, "failed", status)
	return true
}

func coreWriteJSON(w http.ResponseWriter, v any) {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}

// Call implements [Caller] in memory, so tests run inside a synctest bubble.
func (cp *fakeControlPlane) Call(ctx context.Context, path string, body []byte) (int, string, []byte, error) {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, guestcall.BaseURL+path, bytes.NewReader(body))
	rec := httptest.NewRecorder()
	cp.ServeHTTP(rec, req)
	return rec.Code, rec.Header().Get(guestcall.CodeHeader), rec.Body.Bytes(), nil
}

// snapshot returns copies of what the control plane holds.
func (cp *fakeControlPlane) snapshot() (hellos []agentwire.HelloRequest, batches []agentwire.EventsRequest, applied []agentwire.Item) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return slices.Clone(cp.hellos), slices.Clone(cp.batches), slices.Clone(cp.applied)
}

// helloCount is how many hellos arrived.
func (cp *fakeControlPlane) helloCount() int {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return len(cp.hellos)
}

// set changes the control plane under its lock.
func (cp *fakeControlPlane) set(f func(cp *fakeControlPlane)) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	f(cp)
}

// coreItems filters items by kind.
func coreItems(items []agentwire.Item, kind agentwire.ItemKind) []agentwire.Item {
	var out []agentwire.Item
	for _, it := range items {
		if it.Kind == kind {
			out = append(out, it)
		}
	}
	return out
}

// coreRuns lists the run updates of a prompt, as "status" or
// "status:error".
func coreRuns(items []agentwire.Item, promptID string) []string {
	var out []string
	for _, it := range coreItems(items, agentwire.ItemRun) {
		if it.Run.PromptID != promptID {
			continue
		}
		s := string(it.Run.Status)
		if it.Run.Error != "" {
			s += ":" + it.Run.Error
		}
		out = append(out, s)
	}
	return out
}

// coreLastEvent returns the last version of the event id, or nil.
func coreLastEvent(items []agentwire.Item, id string) *agentwire.SandboxEvent {
	var ev *agentwire.SandboxEvent
	for _, it := range coreItems(items, agentwire.ItemEvent) {
		if it.Event.ID == id {
			ev = it.Event
		}
	}
	return ev
}

// coreSteerModes lists the modes of the steer_result items of a steer.
func coreSteerModes(items []agentwire.Item, id string) []agentwire.SteerMode {
	var out []agentwire.SteerMode
	for _, it := range coreItems(items, agentwire.ItemSteerResult) {
		if it.SteerResult.ID == id {
			out = append(out, it.SteerResult.Mode)
		}
	}
	return out
}

// errCoreDown is what a caller returns when the socket is gone.
var errCoreDown = errors.New("connect: no such file or directory")

// downCaller fails every call while down is set, then calls through.
type downCaller struct {
	mu   sync.Mutex
	down bool
	next Caller
}

func (c *downCaller) Call(ctx context.Context, path string, body []byte) (int, string, []byte, error) {
	c.mu.Lock()
	down := c.down
	c.mu.Unlock()
	if down {
		return 0, "", nil, errCoreDown
	}
	return c.next.Call(ctx, path, body)
}

func (c *downCaller) setDown(v bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.down = v
}
