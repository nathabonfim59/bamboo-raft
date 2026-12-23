package agentrunner

import (
	"context"
	"crypto/subtle"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Command server limits.
const (
	// maxRemembered is how many command answers the runner keeps for
	// repeated ids; the oldest go first.
	maxRemembered = 10000
	// steerTimeout bounds the delivery of a steer: the control plane gives
	// up after 10 s.
	steerTimeout = 9 * time.Second
	// interruptTimeout bounds the interrupt calls of one command.
	interruptTimeout = 5 * time.Second
)

// errorBody is the body of a refused request. It never holds a value of
// the request.
type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// commandCache remembers the answer to every command id of this boot, so a
// repeated id gets the first answer and runs nothing.
type commandCache struct {
	mu      sync.Mutex
	entries map[string]*commandEntry
	order   []string
}

// commandEntry is one command's answer; done is closed once it is known.
type commandEntry struct {
	done   chan struct{}
	status int
	body   any
}

func newCommandCache() *commandCache {
	return &commandCache{entries: make(map[string]*commandEntry)}
}

// claim returns the entry of id and whether the caller made it (and so must
// run the command and call settle).
func (c *commandCache) claim(id string) (*commandEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[id]; ok {
		return e, false
	}
	e := &commandEntry{done: make(chan struct{})}
	c.entries[id] = e
	c.order = append(c.order, id)
	if len(c.order) > maxRemembered {
		delete(c.entries, c.order[0])
		c.order = c.order[1:]
	}
	return e, true
}

// forget drops the entry of id when it is e, so that the id is claimed
// again. Whoever already waits on e still gets its answer.
func (c *commandCache) forget(id string, e *commandEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[id] == e {
		delete(c.entries, id)
		c.order = slices.DeleteFunc(c.order, func(o string) bool { return o == id })
	}
}

// settle records the answer of an entry.
func (e *commandEntry) settle(status int, body any) {
	e.status, e.body = status, body
	close(e.done)
}

// Handler returns the command server's routes: POST [agentwire.PathCommands]
// and GET [agentwire.PathHealth], both behind the runner token.
func (r *Runner) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+agentwire.PathCommands, r.authorized(r.handleCommand))
	mux.HandleFunc("GET "+agentwire.PathHealth, r.authorized(r.handleHealth))
	return mux
}

// authorized answers 401, before the body is read, to a request without
// the runner token. The comparison takes constant time, and the answer does
// not say what was wrong.
func (r *Runner) authorized(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		token, ok := agentwire.ParseBearer(req.Header.Get(agentwire.TokenHeader))
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(r.token)) != 1 {
			w.Header().Set("WWW-Authenticate", agentwire.TokenScheme)
			writeJSON(w, http.StatusUnauthorized, &errorBody{Code: "unauthorized", Message: "missing or wrong token"})
			return
		}
		next(w, req)
	}
}

// healthAnswer is [agentwire.Health] with the count of items given up in
// this boot: refused by the control plane and dropped (stand-ins included),
// or lost with an outbox segment that could not be read.
type healthAnswer struct {
	agentwire.Health
	DroppedItems uint64 `json:"droppedItems"`
}

// handleHealth answers GET [agentwire.PathHealth].
func (r *Runner) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, &healthAnswer{
		Version:      r.version,
		BootID:       r.bootID,
		DroppedItems: r.snd.dropped.Load() + r.out.lost.Load(),
	})
}

// handleCommand answers POST [agentwire.PathCommands].
func (r *Runner) handleCommand(w http.ResponseWriter, req *http.Request) {
	if r.stopping.Load() {
		writeJSON(w, http.StatusServiceUnavailable, &errorBody{Code: "unavailable", Message: "the agent server is stopping"})
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, req.Body, agentwire.MaxCallBody))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeJSON(w, http.StatusRequestEntityTooLarge, &errorBody{Code: "too_large", Message: "the command is over the size limit"})
			return
		}
		writeJSON(w, http.StatusBadRequest, &errorBody{Code: "invalid_request", Message: "the command could not be read"})
		return
	}
	var cmd agentwire.Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		// The decoder's message may quote the body: say nothing of it.
		writeJSON(w, http.StatusBadRequest, &errorBody{Code: "invalid_request", Message: "the command is not valid JSON of a command"})
		return
	}
	if err := cmd.Validate(); err != nil {
		msg := "the command is not valid"
		if fe, ok := errors.AsType[*agentwire.FieldError](err); ok {
			msg = fe.Error() // a field and a rule, never a value
		}
		writeJSON(w, http.StatusBadRequest, &errorBody{Code: "invalid_request", Message: msg})
		return
	}
	e, mine := r.cmds.claim(cmd.ID)
	if mine {
		// The command runs to its answer even if this request goes away,
		// since a repeat of the id gets the same answer.
		e.settle(r.do(context.WithoutCancel(req.Context()), &cmd))
		if e.status >= 500 {
			// A server-side failure is not the command's answer for good: a
			// retry of the id runs it again.
			r.cmds.forget(cmd.ID, e)
		}
	} else {
		select {
		case <-e.done:
		case <-req.Context().Done():
			return
		}
	}
	writeJSON(w, e.status, e.body)
}

// do runs a valid command and returns its answer.
func (r *Runner) do(ctx context.Context, cmd *agentwire.Command) (int, any) {
	switch cmd.Kind {
	case agentwire.CommandPrompt:
		r.enqueuePrompt(cmd.ID, cmd.Prompt)
		return http.StatusAccepted, &agentwire.CommandAccepted{ID: cmd.ID}
	case agentwire.CommandSteer:
		ctx, cancel := context.WithTimeout(ctx, steerTimeout)
		defer cancel()
		return r.steer(ctx, cmd.ID, cmd.Steer)
	case agentwire.CommandInterrupt:
		ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
		defer cancel()
		return http.StatusOK, r.interrupt(ctx, cmd.Interrupt.ConversationID)
	default: // install, as Validate allows no other kind
		p := cmd.Install.Provider
		env, err := r.loadEnv()
		if err != nil {
			return http.StatusServiceUnavailable, &errorBody{Code: "unavailable", Message: "the sandbox environment cannot be read"}
		}
		if r.denied(env)[p] {
			return http.StatusForbidden, &errorBody{Code: "harness_disabled", Message: harnessDisabled(p)}
		}
		r.mu.Lock()
		if runCtx := r.runCtx; runCtx != nil && !r.closing {
			r.runs.Go(func() { r.install(runCtx, p) })
		}
		r.mu.Unlock()
		return http.StatusAccepted, &agentwire.CommandAccepted{ID: cmd.ID}
	}
}

// writeJSON writes v as the JSON answer with status.
func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		status, body = http.StatusInternalServerError, []byte(`{"code":"internal","message":"the answer could not be encoded"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(append(body, '\n'))
}
