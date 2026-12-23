package logsink

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// part is a run of consecutive entries sent in one request.
type part struct {
	entries []item
	cost    int64  // accounted bytes of the entries
	body    []byte // encoded body, kept so a retry sends the same bytes
}

type outcome int

const (
	sentOK outcome = iota
	retryLater
	rejected
)

type result struct {
	kind       outcome
	status     int
	retryAfter time.Duration
	err        string // short description, never a URL
	excerpt    string // start of the response body for wrong-setup answers only, at most bodyExcerpt bytes
}

// Run sends queued entries until ctx ends; it is the only goroutine that
// talks to the store. After ctx ends it makes one attempt, for at most
// Config.ShutdownTimeout, to send what is still queued, then returns nil.
// Run returns an error only when it is already running.
func (s *Sink) Run(ctx context.Context) error {
	if !s.running.CompareAndSwap(false, true) {
		return errors.New("logsink: Run is already running")
	}
	defer s.running.Store(false)

	var rest []part
	for ctx.Err() == nil {
		p, ok := s.nextBatch(ctx)
		if !ok {
			break
		}
		if rest = s.deliver(ctx, []part{p}, false); len(rest) > 0 {
			break
		}
		s.reportDrops()
	}
	s.shutdown(ctx, rest)
	return nil
}

// shutdown makes one attempt at what is left: rest first, then the queue.
func (s *Sink) shutdown(ctx context.Context, rest []part) {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.shutdownTimeout)
	defer cancel()
	for fctx.Err() == nil {
		if len(rest) == 0 {
			p, ok := s.takeNow()
			if !ok {
				return
			}
			rest = []part{p}
		}
		if rest = s.deliver(fctx, rest, true); len(rest) > 0 {
			break
		}
	}
	s.requeue(rest)
}

// nextBatch waits until a batch is due (1 MiB queued, 1 s since the oldest
// entry, or a Flush) and moves it out of the queue. It reports false when ctx
// ends first.
func (s *Sink) nextBatch(ctx context.Context) (part, bool) {
	// One timer per oldest entry: a wake-up that changes nothing must not
	// arm another.
	var timer <-chan time.Time
	var timerDue time.Time
	for {
		if ctx.Err() != nil {
			return part{}, false
		}
		// A signal sent before this look at the queue is answered by it.
		select {
		case <-s.wake:
		default:
		}
		s.mu.Lock()
		if s.q.len() == 0 {
			timer = nil
		} else {
			first := s.q.front()
			due := first.pushed.Add(batchDelay)
			if s.queueBytes >= batchBytes || first.seq <= s.flushSeq || !s.now().Before(due) {
				p := s.takeLocked()
				s.mu.Unlock()
				return p, true
			}
			if timer == nil || !timerDue.Equal(due) {
				timer, timerDue = s.after(due.Sub(s.now())), due
				if !s.now().Before(due) {
					// The clock moved while the timer was being set.
					p := s.takeLocked()
					s.mu.Unlock()
					return p, true
				}
			}
		}
		s.mu.Unlock()
		select {
		case <-s.wake:
		case <-timer: // nil when the queue is empty: blocks
			timer = nil
		case <-ctx.Done():
			return part{}, false
		}
	}
}

func (s *Sink) takeNow() (part, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.q.len() == 0 {
		return part{}, false
	}
	return s.takeLocked(), true
}

// takeLocked moves up to batchBytes of entries (at least one) from the queue
// into flight. The queue must not be empty.
func (s *Sink) takeLocked() part {
	var p part
	n := 0
	for n < s.q.len() {
		c := s.q.at(n).cost
		if n > 0 && p.cost+c > batchBytes {
			break
		}
		p.cost += c
		n++
	}
	p.entries = make([]item, n)
	for i := range p.entries {
		p.entries[i] = *s.q.front()
		s.q.pop()
	}
	s.queueBytes -= p.cost
	s.inflightBytes += p.cost
	s.inflightCount += len(p.entries)
	s.inflightLow = p.entries[0].seq
	s.q.release()
	return p
}

// requeue puts unsent parts back at the front of the queue, in order.
func (s *Sink) requeue(parts []part) {
	if len(parts) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var items []item
	for _, p := range parts {
		items = append(items, p.entries...)
		s.queueBytes += p.cost
		s.inflightBytes -= p.cost + int64(len(p.body))
		s.inflightCount -= len(p.entries)
	}
	s.q.prepend(items)
	s.inflightLow = 0
	s.notifyLocked()
}

// deliver sends work in order until every part is sent or rejected. It
// returns what is left when ctx ends or, with final set, at the first
// failure that is not a rejection.
func (s *Sink) deliver(ctx context.Context, work []part, final bool) []part {
	rejects := 0 // refusals for this batch, with no success in between
	for len(work) > 0 {
		p := &work[0]
		if p.body == nil {
			body, err := encode(p.entries)
			if err != nil {
				s.logEncodeFailure(err)
				work = s.rejectOrSplit(work, result{kind: rejected, err: "encode"})
				continue
			}
			p.body = body
			s.mu.Lock()
			s.inflightBytes += int64(len(body))
			s.mu.Unlock()
		}
		res := s.post(ctx, p.body)
		switch res.kind {
		case sentOK:
			rejects = 0
			s.noteSuccess()
			work = s.resolve(work)
		case retryLater:
			if ctx.Err() != nil {
				return work
			}
			delay := s.noteFailure(res)
			if final {
				return work
			}
			select {
			case <-s.after(delay):
			case <-ctx.Done():
				return work
			}
		case rejected:
			// The store answered, so it is up.
			s.noteSuccess()
			if rejects++; rejects >= maxSplitRequests {
				// A store that refuses everything must not cost two requests
				// per entry: give up on what is left of this batch.
				work = s.rejectAll(work, res)
				continue
			}
			work = s.rejectOrSplit(work, res)
		}
	}
	return nil
}

// resolve accounts work[0] as sent and returns the rest.
func (s *Sink) resolve(work []part) []part {
	p := work[0]
	s.mu.Lock()
	s.finishLocked(p, len(work) > 1, work)
	s.sent += uint64(len(p.entries))
	s.lastSuccess = s.now()
	s.notifyLocked()
	s.mu.Unlock()
	return work[1:]
}

// finishLocked removes p's accounting from flight and moves inflightLow on.
func (s *Sink) finishLocked(p part, more bool, work []part) {
	s.inflightBytes -= p.cost + int64(len(p.body))
	s.inflightCount -= len(p.entries)
	if more {
		s.inflightLow = work[1].entries[0].seq
	} else {
		s.inflightLow = 0
	}
}

// rejectOrSplit handles a part the store refused: one entry is dropped and
// counted, more are split in half so that the bad one ends up alone.
func (s *Sink) rejectOrSplit(work []part, res result) []part {
	p := work[0]
	if len(p.entries) == 1 {
		s.mu.Lock()
		s.finishLocked(p, len(work) > 1, work)
		s.rejected++
		s.mu.Unlock()
		s.logReject(res) // before anyone waiting in Flush is woken
		s.notify()
		return work[1:]
	}
	mid := len(p.entries) / 2
	a := part{entries: p.entries[:mid:mid]}
	b := part{entries: p.entries[mid:]}
	for _, e := range a.entries {
		a.cost += e.cost
	}
	b.cost = p.cost - a.cost
	s.mu.Lock()
	s.inflightBytes -= int64(len(p.body))
	s.mu.Unlock()
	return append([]part{a, b}, work[1:]...)
}

// rejectAll drops every entry of work as rejected and logs it once.
func (s *Sink) rejectAll(work []part, res result) []part {
	var n uint64
	s.mu.Lock()
	for _, p := range work {
		s.inflightBytes -= p.cost + int64(len(p.body))
		s.inflightCount -= len(p.entries)
		n += uint64(len(p.entries))
	}
	s.inflightLow = 0
	s.rejected += n
	s.loggedReject = s.rejected // this line accounts for them
	s.mu.Unlock()
	s.log.Warn("log store refused a batch repeatedly, dropped what was left of it",
		"target", s.target, "status", res.status, "dropped_entries", n)
	s.notify()
	return nil
}

func (s *Sink) notify() {
	s.mu.Lock()
	s.notifyLocked()
	s.mu.Unlock()
}

// post sends one body and classifies the answer.
func (s *Sink) post(ctx context.Context, body []byte) result {
	rctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, s.endpoint, bytes.NewReader(body))
	if err != nil {
		return result{kind: retryLater, err: "build request"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("User-Agent", "bamboo-raft-logsink")
	if s.tenant != "" {
		req.Header.Set("X-Scope-OrgID", s.tenant)
	}
	if s.hasAuth {
		req.SetBasicAuth(s.user, s.pass)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return result{kind: retryLater, err: describeError(err)}
	}
	defer resp.Body.Close()
	head, _ := io.ReadAll(io.LimitReader(resp.Body, bodyExcerpt))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	res := result{status: resp.StatusCode}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		res.kind = sentOK
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		res.kind = retryLater
		res.retryAfter = parseRetryAfter(resp.Header.Get("Retry-After"), s.now())
	case resp.StatusCode == http.StatusBadRequest,
		resp.StatusCode == http.StatusRequestEntityTooLarge,
		resp.StatusCode == http.StatusUnprocessableEntity:
		// The store looked at the data and refused it.
		res.kind = rejected
	default:
		// Any other 4xx (401, 403, 404, 405, 408...) and any 1xx or 3xx
		// (redirects are not followed) is a wrong setup, not a bad entry:
		// keep the batch and retry, so it arrives once the operator fixes it.
		res.kind = retryLater
		// Only a wrong-setup answer (a proxy's 401, a 404 from the wrong
		// path) is worth quoting. The answers to the data itself (400, 413,
		// 422, 429 and 5xx) may quote the refused line, which can be command
		// output: for those the status is all that is logged.
		res.excerpt = printable(head)
	}
	return res
}

// parseRetryAfter reads seconds or an HTTP date; zero when absent or invalid.
// The result is capped at retryAfterMax.
func parseRetryAfter(v string, now time.Time) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	var d time.Duration
	if n, err := strconv.ParseUint(v, 10, 32); err == nil {
		d = time.Duration(n) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		d = t.Sub(now)
	}
	return min(max(d, 0), retryAfterMax)
}

// backoff returns the delay before retry number fails (1-based): 500 ms
// doubling to 30 s, with jitter between half and the full value.
func backoff(fails int) time.Duration {
	d := backoffMin
	for i := 1; i < fails && d < backoffMax; i++ {
		d *= 2
	}
	d = min(d, backoffMax)
	return d/2 + rand.N(d/2+1)
}

// describeError returns a short text for err that holds no URL.
func describeError(err error) string {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "request timed out"
	case errors.Is(err, context.Canceled):
		return "request canceled"
	}
	return printable([]byte(err.Error()))
}

// printable returns b as a short single-line text: control characters and
// invalid UTF-8 become spaces and U+FFFD.
func printable(b []byte) string {
	s := strings.ToValidUTF8(string(b), "�")
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}

// noteSuccess ends an outage and logs the recovery.
func (s *Sink) noteSuccess() {
	s.mu.Lock()
	was := s.failing
	s.failing = false
	dropped := s.dropped
	queued := s.q.len()
	s.mu.Unlock()
	if was {
		s.log.Info("log sink recovered",
			"target", s.target,
			"failed_attempts", s.failedTotal,
			"down_for", s.now().Sub(s.failSince).Round(time.Second),
			"dropped_during_outage", dropped-s.droppedAtFail,
			"queued_entries", queued)
	}
	s.fails, s.failedTotal = 0, 0
}

// noteFailure counts a failed attempt, logs it by the rules (first one, then
// at most one a minute) and returns the delay before the next attempt.
func (s *Sink) noteFailure(res result) time.Duration {
	s.fails++
	s.failedTotal++
	delay := backoff(s.fails)
	if res.retryAfter > 0 {
		delay = res.retryAfter
	}
	now := s.now()
	s.mu.Lock()
	first := !s.failing
	s.failing = true
	dropped := s.dropped
	queued := s.q.len() + s.inflightCount
	s.mu.Unlock()
	if first {
		s.failSince, s.droppedAtFail, s.lastFailLog = now, dropped, now
	} else if now.Sub(s.lastFailLog) < logEvery {
		return delay
	}
	s.lastFailLog = now
	msg := "log sink failing, retrying"
	if !first {
		msg = "log sink still failing"
	}
	s.log.Warn(msg,
		"target", s.target,
		"status", res.status,
		"error", res.err,
		"response", res.excerpt,
		"failed_attempts", s.failedTotal,
		"retry_in", delay.Round(time.Millisecond),
		"queued_entries", queued,
		"dropped_during_outage", dropped-s.droppedAtFail)
	return delay
}

// logReject logs a dropped rejected entry, at most once a minute.
func (s *Sink) logReject(res result) {
	now := s.now()
	if !s.lastRejLog.IsZero() && now.Sub(s.lastRejLog) < logEvery {
		return
	}
	s.lastRejLog = now
	s.mu.Lock()
	total := s.rejected
	since := total - s.loggedReject
	s.loggedReject = total
	s.mu.Unlock()
	s.log.Warn("log store rejected entries, dropped",
		"target", s.target,
		"status", res.status,
		"rejected_total", total,
		"since_last_log", since)
}

func (s *Sink) logEncodeFailure(err error) {
	s.log.Error("log sink could not encode a batch, splitting it", "error", err)
}

// reportDrops logs entries lost to a full queue, at most once a minute.
func (s *Sink) reportDrops() {
	s.mu.Lock()
	dropped := s.dropped
	s.mu.Unlock()
	if dropped == s.loggedDrops {
		return
	}
	now := s.now()
	if !s.lastDropLog.IsZero() && now.Sub(s.lastDropLog) < logEvery {
		return
	}
	s.lastDropLog = now
	s.log.Warn("log sink queue full, oldest entries dropped",
		"dropped_total", dropped, "since_last_log", dropped-s.loggedDrops)
	s.loggedDrops = dropped
}
