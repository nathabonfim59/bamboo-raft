package agents

// The dispatcher: the one delivery path of commands (prompt, steer, interrupt,
// install) from the control plane to the agent server inside a sandbox. It runs
// in the lifecycle role only; the api role writes command rows and never
// reaches a node.
//
// It wakes on the store's NOTIFY ([db.AgentCommandsChannel]) and on a slow
// poll, lists the sandboxes that can take a command now
// ([DispatchStore.AgentDispatchCandidates]: live, on a node, with a runner row,
// a command due), and for each one, under a per-sandbox advisory lock held on
// one connection for the whole loop, sends its pending commands in order: one
// HTTP/1.1 request per command over OpenPort{localhost:true} to the port of the
// agent server's hello, with the runner token as a bearer. The sandbox is
// checked to be live again before each command.
//
// Connections: a worker holds two of the store's pool at most (the lock's and
// one query's), so the dispatcher runs at most half the pool's size of workers
// ([DispatchStore.AgentDispatchConns]); the lifecycle role gives it a pool of
// its own, so that it never takes a connection the lifecycle's jobs wait for.
//
// The answer decides:
//
//   - 2xx: delivered (a steer's or an interrupt's answer is stored for the API);
//   - a steer's 409 with a reason: the refusal is the steer's answer, stored the
//     same way (the API turns it into 409 no_running_turn);
//   - 401: the token is not the agent server's: it started again and its hello
//     has not landed yet. The command waits for that hello (retried with
//     backoff; the hello makes it due at once) and is never failed for it;
//   - any other 4xx: failed, with the status and the agent server's code;
//   - 5xx, 429 and transport errors: retried with backoff (doubling, at most
//     [MaxDispatchBackoff]).
//
// Whether a prompt's harness has a credential is not decided here, not from
// the hello either (its answer may be a recheck old): the agent server looks
// when the run starts and fails it with the provider_not_configured message.
//
// A failed attempt holds back the commands after it: order is kept. A steer is
// claimed before it is sent ([DispatchStore.ClaimAgentSteer]) and never retried:
// the API waits at most 10 s for it, and a steer must not reach the agent
// server after its caller was told it failed.
//
// Neither the runner token nor a prompt's text or a steer's message is logged.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// Dispatcher defaults.
const (
	// DefaultDispatchPoll is the slow poll: the fallback to a lost
	// notification.
	DefaultDispatchPoll = 5 * time.Second
	// DefaultDispatchWorkers is how many sandboxes are served at once.
	DefaultDispatchWorkers = 8
	// DefaultDispatchRequestTimeout bounds one command's request, dial
	// included. The agent server answers a steer within 9 s.
	DefaultDispatchRequestTimeout = 15 * time.Second
	// MinDispatchBackoff is the first retry delay.
	MinDispatchBackoff = time.Second
	// MaxDispatchBackoff caps the retry delay.
	MaxDispatchBackoff = 30 * time.Second
	// DispatchConns is the size of the dispatcher's own connection pool in
	// the lifecycle role: two per default worker, and two to spare.
	DispatchConns = 2*DefaultDispatchWorkers + 2
	// markDeliveredFor bounds the retries of recording a delivery the agent
	// server answered: the command must not go out a second time.
	markDeliveredFor = 10 * time.Second
	// dispatchBatch is how many pending commands of a sandbox one round reads.
	dispatchBatch = 50
	// dispatchCandidates is how many sandboxes one poll lists.
	dispatchCandidates = 100
	// maxAnswerBytes bounds the answer read from the agent server.
	maxAnswerBytes = agentwire.MaxCallBody
)

// DispatchStore is what the dispatcher needs of the database. *db.Store
// implements it.
type DispatchStore interface {
	AgentDispatchCandidates(ctx context.Context, limit int) ([]db.AgentPendingSandbox, error)
	LockAgentDispatch(ctx context.Context, sandboxID string) (release func(), locked bool, err error)
	ListenAgentCommands(ctx context.Context, listening func(), changed func(sandboxID string)) error
	Sandbox(ctx context.Context, owner uuid.UUID, id string) (db.Sandbox, error)
	AgentDispatchConns() int
	AgentRedeliveryWaits(ctx context.Context, owner uuid.UUID, sandboxID string) (waits bool, expired []string, err error)
	ClaimHeldAgentPrompt(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string) (bool, error)
	PendingAgentCommands(ctx context.Context, owner uuid.UUID, sandboxID string, limit int) ([]db.AgentCommand, error)
	AgentRunnerForDelivery(ctx context.Context, owner uuid.UUID, sandboxID string) (db.AgentRunnerAccess, error)
	ClaimAgentSteer(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string) (bool, error)
	MarkAgentCommandDelivered(ctx context.Context, owner uuid.UUID, sandboxID, id, bootID string, answer jsontext.Value) (*db.AgentRunChange, error)
	MarkAgentCommandRetry(ctx context.Context, owner uuid.UUID, sandboxID, id string, next time.Time, reason string) error
	MarkAgentCommandFailed(ctx context.Context, owner uuid.UUID, sandboxID, id, reason string) (*db.AgentRunChange, error)
}

var _ DispatchStore = (*db.Store)(nil)

// PortDialer opens a connection to a port of a sandbox through its node
// (portconn.Dialer). localhost reaches a service bound to the guest's
// loopback.
type PortDialer interface {
	DialPort(ctx context.Context, nodeID, sandboxID string, port uint32, localhost bool) (net.Conn, error)
}

// DispatcherOptions configures a [Dispatcher].
type DispatcherOptions struct {
	// Store and Dial are required.
	Store DispatchStore
	Dial  PortDialer
	// Logger receives failures and deliveries; never a token or a prompt. Nil
	// discards.
	Logger *slog.Logger
	// Poll, Workers and RequestTimeout replace the defaults when positive.
	// Workers is capped at half the store's connections.
	Poll           time.Duration
	Workers        int
	RequestTimeout time.Duration
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Dispatcher delivers commands. Run it once per lifecycle role; several
// lifecycle roles share the work through the per-sandbox lock.
type Dispatcher struct {
	store   DispatchStore
	dial    PortDialer
	log     *slog.Logger
	poll    time.Duration
	workers int
	timeout time.Duration
	now     func() time.Time
	wake    chan struct{}
	mu      sync.Mutex
	queued  map[string]bool // sandboxes queued or being served
	work    chan db.AgentPendingSandbox
}

// NewDispatcher validates options.
func NewDispatcher(o DispatcherOptions) (*Dispatcher, error) {
	if o.Store == nil || o.Dial == nil {
		return nil, errors.New("agents: the dispatcher needs a store and a port dialer")
	}
	pick := func(v, def time.Duration) time.Duration {
		if v > 0 {
			return v
		}
		return def
	}
	d := &Dispatcher{
		store: o.Store, dial: o.Dial, log: o.Logger, now: o.Now,
		poll:    pick(o.Poll, DefaultDispatchPoll),
		timeout: pick(o.RequestTimeout, DefaultDispatchRequestTimeout),
		workers: o.Workers,
		wake:    make(chan struct{}, 1),
		queued:  map[string]bool{},
	}
	if d.workers <= 0 {
		d.workers = DefaultDispatchWorkers
	}
	// Each worker holds at most two connections: never more workers than
	// the pool can serve at once, or they wait on each other forever.
	d.workers = max(1, min(d.workers, o.Store.AgentDispatchConns()/2))
	d.work = make(chan db.AgentPendingSandbox, d.workers)
	if d.log == nil {
		d.log = slog.New(slog.DiscardHandler)
	}
	if d.now == nil {
		d.now = time.Now
	}
	return d, nil
}

// Wake makes the dispatcher poll now. Safe for concurrent use.
func (d *Dispatcher) Wake() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Run delivers until ctx ends, then joins its goroutines and returns nil.
func (d *Dispatcher) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	wg.Go(func() { d.listen(ctx) })
	for range d.workers {
		wg.Go(func() { d.worker(ctx) })
	}
	t := time.NewTicker(d.poll)
	defer func() {
		t.Stop()
		wg.Wait()
	}()
	for {
		d.round(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-d.wake:
		case <-t.C:
		}
	}
}

// listen keeps a LISTEN connection; every notification, and every new
// subscription (notifications may have been lost meanwhile), wakes a round.
func (d *Dispatcher) listen(ctx context.Context) {
	backoff := MinDispatchBackoff
	for ctx.Err() == nil {
		err := d.store.ListenAgentCommands(ctx, d.Wake, func(string) { d.Wake() })
		if ctx.Err() != nil {
			return
		}
		d.log.WarnContext(ctx, "agents: command notifications lost; polling meanwhile", "error", errorName(err))
		if !sleepCtx(ctx, backoff) {
			return
		}
		backoff = min(2*backoff, MaxDispatchBackoff)
	}
}

// round lists the candidates and queues each one that is not already queued.
func (d *Dispatcher) round(ctx context.Context) {
	list, err := d.store.AgentDispatchCandidates(ctx, dispatchCandidates)
	if err != nil {
		if ctx.Err() == nil {
			d.log.WarnContext(ctx, "agents: dispatch candidates not read", "error", errorName(err))
		}
		return
	}
	for _, p := range list {
		key := p.Owner.String() + "/" + p.SandboxID
		d.mu.Lock()
		busy := d.queued[key]
		if !busy {
			d.queued[key] = true
		}
		d.mu.Unlock()
		if busy {
			continue
		}
		select {
		case d.work <- p:
		case <-ctx.Done():
			return
		}
	}
}

// worker serves queued sandboxes.
func (d *Dispatcher) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case p := <-d.work:
			progressed := d.serve(ctx, p)
			d.mu.Lock()
			delete(d.queued, p.Owner.String()+"/"+p.SandboxID)
			d.mu.Unlock()
			if progressed {
				// A command queued while this one was served may have
				// been announced and skipped meanwhile: look again.
				d.Wake()
			}
		}
	}
}

// serve sends the sandbox's due commands in order under its lock. It reports
// whether a command was settled (delivered or failed).
func (d *Dispatcher) serve(ctx context.Context, p db.AgentPendingSandbox) bool {
	release, locked, err := d.store.LockAgentDispatch(ctx, p.SandboxID)
	if err != nil {
		if ctx.Err() == nil {
			d.log.WarnContext(ctx, "agents: dispatch lock failed", "sandbox", p.SandboxID, "error", errorName(err))
		}
		return false
	}
	if !locked {
		return false // another dispatcher serves it
	}
	defer release() // also on a panic: the lock goes with its connection
	settled, err := d.send(ctx, p.Owner, p.SandboxID)
	if err != nil && ctx.Err() == nil {
		d.log.WarnContext(ctx, "agents: dispatch round failed", "sandbox", p.SandboxID, "error", errorName(err))
	}
	return settled > 0
}

// send delivers the pending commands of one sandbox until one must wait, and
// returns how many it settled.
func (d *Dispatcher) send(ctx context.Context, owner uuid.UUID, sandboxID string) (int, error) {
	runner, err := d.store.AgentRunnerForDelivery(ctx, owner, sandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return 0, nil // no hello yet: it wakes the commands
	}
	if err != nil {
		// A token that does not open waits for the next hello, which
		// replaces it; nothing is attempted meanwhile.
		return 0, err
	}
	cmds, err := d.store.PendingAgentCommands(ctx, owner, sandboxID, dispatchBatch)
	if err != nil {
		return 0, err
	}
	settled := 0
	for i := range cmds {
		c := &cmds[i]
		if !c.Due {
			return settled, nil
		}
		// Live before each command: a stop accepted meanwhile holds the
		// rest back, without an attempt counted, until the next boot.
		nodeID, live, err := d.liveNode(ctx, owner, sandboxID)
		if err != nil || !live {
			return settled, err
		}
		// A prompt an earlier boot took but never started waits, and the
		// commands after it with it, until that boot's outbox is applied:
		// a run it did start must be known before the prompt goes again.
		// The batch that drains the outbox wakes the sandbox. Ones held too
		// long were just ended (settled): the list is stale, and the worker
		// looks again because something settled.
		waits, expired, err := d.store.AgentRedeliveryWaits(ctx, owner, sandboxID)
		if err != nil || waits {
			return settled, err
		}
		if len(expired) > 0 {
			d.log.InfoContext(ctx, "agents: held prompts failed, the old outbox never arrived", "sandbox", sandboxID, "prompts", len(expired))
			return settled + len(expired), nil
		}
		next, err := d.deliver(ctx, nodeID, runner, c)
		if err != nil || !next {
			return settled, err
		}
		settled++
	}
	return settled, nil
}

// liveNode returns the node of the sandbox when its VM runs (ready, idle or
// running, not deleted); live is false otherwise.
func (d *Dispatcher) liveNode(ctx context.Context, owner uuid.UUID, sandboxID string) (string, bool, error) {
	sbx, err := d.store.Sandbox(ctx, owner, sandboxID) // not a deleted one
	if errors.Is(err, db.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if sbx.NodeID == nil || (sbx.State != db.StateReady && sbx.State != db.StateIdle && sbx.State != db.StateRunning) {
		return "", false, nil
	}
	return *sbx.NodeID, true, nil
}

// outcome is what one request to the agent server gave.
type outcome struct {
	status int
	body   []byte
	// err is a transport error (no answer).
	err error
}

// deliver sends one command and records the outcome. next reports whether the
// following command may go now.
func (d *Dispatcher) deliver(ctx context.Context, nodeID string, runner db.AgentRunnerAccess, c *db.AgentCommand) (next bool, _ error) {
	owner, sandboxID, id := c.Owner, c.SandboxID, c.Command.ID
	steer := c.Command.Kind == agentwire.CommandSteer
	if steer {
		if c.DeliveredBootID != "" {
			// Claimed by an earlier round whose outcome is unknown: it may
			// have reached the agent server, so it is never sent again.
			return d.fail(ctx, c, "the steer's delivery was interrupted")
		}
		claimed, err := d.store.ClaimAgentSteer(ctx, owner, sandboxID, id, runner.BootID)
		if err != nil {
			return false, err
		}
		if !claimed {
			// Given up by the API, or too old to send: fail it if the
			// API has not (a no-op otherwise).
			return d.fail(ctx, c, "the steer was not sent within 10 seconds")
		}
	}
	if c.Command.Kind == agentwire.CommandPrompt && c.DeliveredBootID != runner.BootID {
		// Every prompt is claimed for this boot before its request, its
		// first one included: if the answer is lost and the boot ends, the
		// next boot's hello holds it behind this boot's outbox instead of
		// sending it at once (it may be running here). A held prompt, or
		// one claimed for an earlier boot, is claimed the same way, so that
		// this boot's own items about its run, which may come before the
		// delivery is recorded, are not taken for the old boot's. A refusal
		// (the old outbox is not applied, a new hello came, or the store
		// held it again) sends nothing: the next look lists again.
		claimed, err := d.store.ClaimHeldAgentPrompt(ctx, owner, sandboxID, id, runner.BootID)
		if err != nil || !claimed {
			return false, err
		}
	}
	body, err := json.Marshal(c.Command)
	if err != nil {
		return d.fail(ctx, c, "the command could not be encoded")
	}
	out := d.post(ctx, nodeID, runner, body)
	if ctx.Err() != nil && out.err != nil {
		if steer {
			// The send may have happened: never again.
			return d.fail(context.WithoutCancel(ctx), c, "the steer's delivery was interrupted")
		}
		return false, nil // the next run of the dispatcher retries
	}
	switch {
	case out.err == nil && out.status >= 200 && out.status < 300,
		out.err == nil && steer && out.status == http.StatusConflict && steerRefusal(out.body):
		answer := d.answerOf(ctx, c, out)
		err := d.markDelivered(ctx, c, runner.BootID, answer)
		if errors.Is(err, db.ErrConflict) {
			// The agent server that took it was replaced meanwhile (or
			// the API gave the steer up): the store closed a prompt;
			// a steer is given up; the rest go to the new boot.
			if steer {
				_, err = d.fail(ctx, c, "the agent server restarted during the steer")
			} else {
				err = nil
			}
			return false, err
		}
		if err != nil {
			return false, err
		}
		d.log.DebugContext(ctx, "agents: command delivered", "sandbox", sandboxID, "command", id, "kind", string(c.Command.Kind))
		return true, nil
	case out.err == nil && out.status == http.StatusUnauthorized:
		// Not the agent server's token: it started again and its hello is
		// on its way. Wait for it; the hello makes the command due.
		return d.retry(ctx, c, "the agent server refused the token (401); waiting for its next hello")
	case out.err == nil && out.status >= 400 && out.status < 500 && out.status != http.StatusTooManyRequests:
		return d.fail(ctx, c, "the agent server refused the command: "+answerSummary(out.status, out.body))
	case out.err == nil:
		return d.retry(ctx, c, "the agent server answered "+strconv.Itoa(out.status))
	default:
		return d.retry(ctx, c, "the agent server was not reached: "+errorName(out.err))
	}
}

// answerOf returns what to store of the agent server's answer: nothing for a
// prompt or an install; the JSON object for a steer or an interrupt. A 2xx
// answer to a steer that is not a steer result still means the agent server
// took the steer into the running turn: it is recorded as a native steer (the
// v1 API's "accepted into the turn that was already running"), and logged.
func (d *Dispatcher) answerOf(ctx context.Context, c *db.AgentCommand, out outcome) jsontext.Value {
	if c.Command.Kind == agentwire.CommandPrompt || c.Command.Kind == agentwire.CommandInstall {
		return nil
	}
	answer := jsontext.Value(bytes.Clone(out.body))
	valid := answer.IsValid() && answer.Compact() == nil && answer.Kind() == '{'
	if c.Command.Kind != agentwire.CommandSteer || out.status == http.StatusConflict {
		if !valid {
			return nil
		}
		return answer
	}
	var r agentwire.SteerResult
	if valid && json.Unmarshal(answer, &r) == nil && r.Mode.Valid() {
		return answer
	}
	d.log.WarnContext(ctx, "agents: the agent server took a steer with an answer that is not a steer result; recorded as native",
		"sandbox", c.SandboxID, "command", c.Command.ID, "status", out.status)
	b, err := json.Marshal(agentwire.SteerResult{ID: c.Command.ID, Mode: agentwire.SteerNative, Native: true})
	if err != nil {
		return nil
	}
	return b
}

// markDelivered records a delivery the agent server answered, retrying a
// failure of the database (not a conflict) for up to [markDeliveredFor] on a
// context of its own: the agent server has the command, so it must not stay
// pending and go out again, nor a steer be given up while it acts on it.
func (d *Dispatcher) markDelivered(ctx context.Context, c *db.AgentCommand, bootID string, answer jsontext.Value) error {
	mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markDeliveredFor)
	defer cancel()
	wait := 100 * time.Millisecond
	for {
		_, err := d.store.MarkAgentCommandDelivered(mctx, c.Owner, c.SandboxID, c.Command.ID, bootID, answer)
		if err == nil || errors.Is(err, db.ErrConflict) || errors.Is(err, db.ErrNotFound) {
			return err
		}
		d.log.WarnContext(ctx, "agents: delivery not recorded; retrying", "sandbox", c.SandboxID, "command", c.Command.ID, "error", errorName(err))
		if !sleepCtx(mctx, wait) {
			return err
		}
		wait = min(2*wait, 2*time.Second)
	}
}

// retry records a failed attempt. A steer is never retried: it fails.
func (d *Dispatcher) retry(ctx context.Context, c *db.AgentCommand, reason string) (bool, error) {
	if c.Command.Kind == agentwire.CommandSteer {
		return d.fail(ctx, c, reason)
	}
	delay := min(MinDispatchBackoff<<min(c.Attempts, 10), MaxDispatchBackoff)
	err := d.store.MarkAgentCommandRetry(ctx, c.Owner, c.SandboxID, c.Command.ID, d.now().Add(delay), reason)
	if errors.Is(err, db.ErrConflict) {
		err = nil // no longer pending: someone else decided
	}
	return false, err
}

// fail gives a command up; the next one may go.
func (d *Dispatcher) fail(ctx context.Context, c *db.AgentCommand, reason string) (bool, error) {
	if _, err := d.store.MarkAgentCommandFailed(ctx, c.Owner, c.SandboxID, c.Command.ID, reason); err != nil {
		return false, err
	}
	d.log.InfoContext(ctx, "agents: command failed", "sandbox", c.SandboxID, "command", c.Command.ID,
		"kind", string(c.Command.Kind), "reason", reason)
	return true, nil
}

// post sends one command over a fresh port connection and reads the answer.
func (d *Dispatcher) post(ctx context.Context, nodeID string, runner db.AgentRunnerAccess, body []byte) outcome {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	if runner.Port <= 0 || runner.Port > 65535 {
		return outcome{err: errors.New("agents: the hello's port is out of range")}
	}
	conn, err := d.dial.DialPort(ctx, nodeID, runner.SandboxID, uint32(runner.Port), true)
	if err != nil {
		return outcome{err: err}
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline) // the AfterFunc closes it anyway
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://127.0.0.1:"+strconv.Itoa(runner.Port)+agentwire.PathCommands, bytes.NewReader(body))
	if err != nil {
		return outcome{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(agentwire.TokenHeader, agentwire.BearerHeader(runner.Token()))
	req.Close = true
	if err := req.Write(conn); err != nil {
		return outcome{err: err}
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		return outcome{err: err}
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswerBytes+1))
	if err != nil {
		return outcome{err: err}
	}
	if len(answer) > maxAnswerBytes {
		return outcome{status: resp.StatusCode}
	}
	return outcome{status: resp.StatusCode, body: answer}
}

// steerRefusal reports whether a 409 body is a steer refusal of the protocol.
func steerRefusal(body []byte) bool {
	var r agentwire.SteerRefused
	return json.Unmarshal(body, &r) == nil && r.Reason.Valid()
}

// answerSummary describes a refusal by its status and the agent server's code,
// which is a fixed word (never a value of the command).
func answerSummary(status int, body []byte) string {
	var e struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(body, &e)
	code := e.Code
	if len(code) > 64 || !printableWord(code) {
		code = ""
	}
	if code == "" {
		return strconv.Itoa(status)
	}
	return fmt.Sprintf("%d %s", status, code)
}

// printableWord reports whether s holds only letters, digits, '_' and '-'.
func printableWord(s string) bool {
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

// errorName names an error for a log line without its text, which could hold
// a connection string or an address.
func errorName(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, db.ErrNotFound):
		return "not_found"
	case errors.Is(err, db.ErrAgentTokenUnusable):
		return "token_unusable"
	}
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		return "timeout"
	}
	return fmt.Sprintf("%T", err)
}

// sleepCtx waits d unless ctx ends first; it reports whether to go on.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
