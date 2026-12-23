package agentrunner

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// Pacing of the sender.
const (
	// textEvery is how long streamed text waits to be batched.
	textEvery = 250 * time.Millisecond
	// callsPerSecond is the most guest calls the sender makes in any second.
	callsPerSecond = 4
	// minBackoff and maxBackoff bound the wait after a failed call.
	minBackoff = 250 * time.Millisecond
	maxBackoff = 30 * time.Second
	// callTimeout bounds one guest call (the guest agent gives up after
	// 35 s itself).
	callTimeout = 40 * time.Second
)

// Caller makes one guest call: a POST of body to path on the guest agent's
// socket. It returns the HTTP status and body of the answer, and code, the
// value of [guestcall.CodeHeader] when the guest agent made the answer
// itself because the call failed before the platform answered. err is a
// failure to reach the guest agent at all.
type Caller interface {
	Call(ctx context.Context, path string, body []byte) (status int, code string, resp []byte, err error)
}

// socketCaller is the [Caller] over the guest agent's unix socket.
type socketCaller struct{ client *http.Client }

// NewSocketCaller returns a [Caller] that sends guest calls to the guest
// agent's socket at path ([guestcall.DefaultSocket] when empty).
func NewSocketCaller(path string) Caller {
	return socketCaller{client: guestcall.NewClient(path)}
}

// Call implements [Caller].
func (c socketCaller) Call(ctx context.Context, path string, body []byte) (int, string, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, guestcall.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, "", nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, "", nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, guestcall.MaxBody+1))
	if err != nil {
		return 0, "", nil, err
	}
	if len(data) > guestcall.MaxBody {
		return 0, "", nil, errors.New("guest call answer over the size limit")
	}
	return resp.StatusCode, resp.Header.Get(guestcall.CodeHeader), data, nil
}

// pacer keeps the sender under [callsPerSecond]: it remembers when the last
// calls started.
type pacer struct {
	calls [callsPerSecond]time.Time
	n     int // calls made, for the ring index
}

// next is the earliest time a call may start: one second after the call
// [callsPerSecond] calls ago.
func (p *pacer) next() time.Time {
	if p.n < callsPerSecond {
		return time.Time{}
	}
	return p.calls[p.n%callsPerSecond].Add(time.Second)
}

// record notes a call that starts at t.
func (p *pacer) record(t time.Time) {
	p.calls[p.n%callsPerSecond] = t
	p.n++
}

// sendAt is when the next batch leaves: at once (within the call rate) when
// an urgent item waits, else textEvery after the first waiting text was
// seen.
func (p *pacer) sendAt(urgent bool, textSince time.Time) time.Time {
	at := p.next()
	if !urgent && textSince.Add(textEvery).After(at) {
		at = textSince.Add(textEvery)
	}
	return at
}

// nextBackoff doubles the wait after a failure, from minBackoff up to
// maxBackoff.
func nextBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return minBackoff
	}
	return min(2*d, maxBackoff)
}

// sender says hello and sends the outbox to the control plane. One
// goroutine runs it.
type sender struct {
	caller Caller
	out    *outbox
	log    *slog.Logger
	bootID string

	// hello builds the hello request (the sender fills in the outbox
	// range); welcome applies the answer.
	hello   func(ctx context.Context) agentwire.HelloRequest
	welcome func(agentwire.HelloResponse)

	// again asks for a new hello at the next chance.
	again chan struct{}

	pace pacer

	// dropped counts the items given up because the control plane refused
	// them and their stand-ins.
	dropped atomic.Uint64
}

// rehello asks the sender to say hello again.
func (s *sender) rehello() {
	select {
	case s.again <- struct{}{}:
	default:
	}
}

// errStale is an events batch the control plane refused because its boot id
// is not that of the last hello.
var errStale = errors.New("stale boot")

// run says hello, then sends batches until ctx ends.
func (s *sender) run(ctx context.Context) {
	needHello := true
	var backoff time.Duration
	var textSince time.Time // when waiting text was first seen; zero when none
	maxItems := agentwire.MaxItemsPerBatch
	for ctx.Err() == nil {
		select {
		case <-s.again:
			needHello = true
		default:
		}
		if backoff > 0 && !s.sleep(ctx, backoff, nil) {
			return
		}
		if needHello {
			if !s.sleep(ctx, time.Until(s.pace.next()), nil) {
				return
			}
			if err := s.sayHello(ctx); err != nil {
				s.log.Warn("agent hello failed", "err", err)
				backoff = nextBackoff(backoff)
				continue
			}
			needHello, backoff = false, 0
			continue
		}
		st := s.out.state()
		if st.count == 0 {
			textSince = time.Time{}
			select {
			case <-ctx.Done():
				return
			case <-s.out.notify:
			case <-s.again:
				needHello = true
			}
			continue
		}
		if textSince.IsZero() {
			textSince = time.Now()
		}
		if wait := time.Until(s.pace.sendAt(st.urgent, textSince)); wait > 0 {
			// New items may make the batch urgent: look again then.
			if !s.sleep(ctx, wait, s.out.notify) {
				return
			}
			continue
		}
		sent, err := s.sendBatch(ctx, maxItems)
		switch {
		case err == nil:
			backoff, maxItems = 0, agentwire.MaxItemsPerBatch
			textSince = time.Time{}
		case errors.Is(err, errStale):
			needHello = true
		case errors.Is(err, errRefused):
			// The control plane says the batch is wrong: find the item.
			if sent <= 1 {
				s.refuseOldest()
				maxItems = agentwire.MaxItemsPerBatch
			} else {
				maxItems = max(1, sent/2)
			}
		case errors.Is(err, errLost):
			// The guest agent or its channel failed: the control plane
			// may have lost our state meanwhile.
			s.log.Warn("agent events: guest call failed", "err", err)
			needHello, backoff = true, nextBackoff(backoff)
		default:
			s.log.Warn("agent events: batch not taken", "err", err)
			backoff = nextBackoff(backoff)
		}
	}
}

// sleep waits for d, ctx or a value on wake (nil: none). It reports false
// when ctx ended.
func (s *sender) sleep(ctx context.Context, d time.Duration, wake <-chan struct{}) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
	case <-wake:
	}
	return true
}

// Failures of a call, as the sender acts on them.
var (
	// errLost: the call did not reach the platform.
	errLost = errors.New("guest call lost")
	// errRefused: the platform refused the request as wrong (400, 413).
	errRefused = errors.New("refused as invalid")
)

// call makes one paced guest call and sorts its failure.
func (s *sender) call(ctx context.Context, path string, body []byte) ([]byte, error) {
	s.pace.record(time.Now())
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	status, code, resp, err := s.caller.Call(ctx, path, body)
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: %v", errLost, err)
	case code != "":
		return nil, fmt.Errorf("%w: %s", errLost, code)
	case status == http.StatusOK:
		return resp, nil
	case status == http.StatusConflict:
		return nil, errStale
	case status == http.StatusBadRequest, status == http.StatusRequestEntityTooLarge:
		return nil, fmt.Errorf("%w: status %d", errRefused, status)
	}
	return nil, fmt.Errorf("status %d", status)
}

// sayHello sends the hello and applies the answer.
func (s *sender) sayHello(ctx context.Context) error {
	req := s.hello(ctx)
	req.Outbox = s.out.outboxRange()
	fitHello(&req)
	if err := req.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(&req)
	if err != nil {
		return err
	}
	data, err := s.call(ctx, agentwire.PathHello, body)
	if err != nil {
		return err
	}
	var resp agentwire.HelloResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode the hello answer: %w", err)
	}
	if err := resp.Validate(); err != nil {
		return fmt.Errorf("hello answer: %w", err)
	}
	dropped, err := s.out.adopt(resp.SandboxID, resp.AckedSeq)
	if dropped {
		s.log.Info("agent outbox dropped: the disk was made for another sandbox")
	}
	if err != nil {
		return err
	}
	s.welcome(resp)
	return nil
}

// fitHello cuts the conversations of a hello until it encodes within
// [agentwire.MaxBatchBytes] (they are newest first, so the oldest go).
func fitHello(h *agentwire.HelloRequest) {
	if len(h.Conversations) > agentwire.MaxConversationsInHello {
		h.Conversations = h.Conversations[:agentwire.MaxConversationsInHello]
	}
	for len(h.Conversations) > 0 {
		n, err := h.EncodedSize()
		if err != nil || n <= agentwire.MaxBatchBytes {
			return
		}
		h.Conversations = h.Conversations[:len(h.Conversations)*3/4]
	}
}

// batchPrefix is the JSON of an events request up to its first item.
func batchPrefix(bootID string) []byte {
	id, _ := json.Marshal(bootID) // a string always encodes
	return fmt.Appendf(nil, `{"bootId":%s,"items":[`, id)
}

// batchSuffix ends an events request.
const batchSuffix = `]}`

// sendBatch sends the oldest waiting items, at most maxItems of them and
// within [agentwire.MaxBatchBytes], and applies the acknowledgement. It
// returns how many items it sent.
func (s *sender) sendBatch(ctx context.Context, maxItems int) (int, error) {
	prefix := batchPrefix(s.bootID)
	lines, err := s.out.pending(maxItems, agentwire.MaxBatchBytes-len(prefix)-len(batchSuffix))
	if err != nil {
		return 0, err
	}
	if len(lines) == 0 {
		return 0, nil
	}
	body := bytes.Join(lines, []byte(","))
	body = append(append(prefix, body...), batchSuffix...)
	data, err := s.call(ctx, agentwire.PathEvents, body)
	if err != nil {
		return len(lines), err
	}
	var resp agentwire.EventsResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return len(lines), fmt.Errorf("decode the events answer: %w", err)
	}
	if err := resp.Validate(); err != nil {
		return len(lines), fmt.Errorf("events answer: %w", err)
	}
	return len(lines), s.out.ack(resp.AckedSeq)
}

// rejectedRun is the error of a run end whose item the control plane refused.
const rejectedRun = "event rejected by the server"

// standInData is the data of an event that stands in for a refused one.
const standInData = `{"dropped":true,"reason":"too large or invalid"}`

// refuseOldest handles the oldest waiting item, which the control plane
// refused on its own, since sending it again would never succeed: a run
// update or an event is replaced by a minimal stand-in, so that no state
// change is lost; anything else, or a stand-in refused too, is dropped and
// counted.
func (s *sender) refuseOldest() {
	lines, err := s.out.pending(1, agentwire.MaxBatchBytes)
	if err != nil || len(lines) == 0 {
		return
	}
	var it agentwire.Item
	if json.Unmarshal(lines[0], &it) != nil || it.Seq == 0 {
		return
	}
	if !s.out.isStandIn(it.Seq) {
		if line, ok := standIn(&it); ok {
			s.log.Warn("agent events: the control plane refused an item; sending a stand-in", "seq", it.Seq, "kind", it.Kind)
			s.out.setStandIn(it.Seq, line)
			return
		}
	}
	s.dropped.Add(1)
	s.log.Warn("agent events: dropped an item the control plane refused", "seq", it.Seq, "kind", it.Kind)
	if err := s.out.ack(it.Seq); err != nil {
		s.log.Warn("agent outbox: ack failed", "err", err)
	}
}

// standIn returns the JSON of the stand-in of a refused item, with the same
// seq: for a run update the prompt id and status only (an end becomes
// failed, saying why); for an event its id, type, timestamp, task and
// conversation with data saying it was dropped. ok is false for any other
// kind.
func standIn(it *agentwire.Item) (line []byte, ok bool) {
	sub := agentwire.Item{Seq: it.Seq, Kind: it.Kind}
	switch {
	case it.Kind == agentwire.ItemRun && it.Run != nil:
		u := agentwire.RunUpdate{PromptID: it.Run.PromptID, Status: it.Run.Status}
		if u.Status.Done() {
			u.Status, u.Error = agentwire.PromptFailed, rejectedRun
		}
		sub.Run = &u
	case it.Kind == agentwire.ItemEvent && it.Event != nil:
		sub.Event = &agentwire.SandboxEvent{
			ID:             it.Event.ID,
			Type:           it.Event.Type,
			Timestamp:      it.Event.Timestamp,
			TaskID:         it.Event.TaskID,
			ConversationID: it.Event.ConversationID,
			Data:           jsontext.Value(standInData),
		}
	default:
		return nil, false
	}
	if sub.Validate() != nil {
		return nil, false
	}
	line, err := json.Marshal(&sub)
	return line, err == nil
}
