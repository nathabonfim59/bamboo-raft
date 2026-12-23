package llmmock

import (
	"cmp"
	"context"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Options configure a [Server]. The zero value is usable.
type Options struct {
	// RecordBodies keeps each model request's body in [Recorded.Body].
	// Bodies may hold the user's prompts and files, so it is off by
	// default.
	RecordBodies bool
	// OnRecord, when set, is called with every recorded request, after it
	// is stored and from the request's goroutine. It must be safe for
	// concurrent use.
	OnRecord func(Recorded)
	// Logger receives one line per request (method, path, status, model and
	// the name of the key header; never a key). Nil discards.
	Logger *slog.Logger
	// AnthropicModels are the ids the Anthropic models list returns. Empty
	// means a small built-in list.
	AnthropicModels []string
	// OpenAIModels are the ids the OpenAI models list returns. Empty means
	// a small built-in list.
	OpenAIModels []string
	// MaxBody caps a request body in bytes; 0 means 32 MiB.
	MaxBody int64
}

// Recorded is what the mock remembers about one request. It never holds a key
// value, only the name of the header that carried one.
type Recorded struct {
	// Time is when the request arrived.
	Time time.Time `json:"time"`
	// Method and Path are the request line's, with the route prefix.
	Method string `json:"method"`
	Path   string `json:"path"`
	// Family is "anthropic", "chat" or "responses" for a model call, and
	// empty for a path the mock does not serve.
	Family string `json:"family,omitempty"`
	// AuthHeader names the header that carried a key: "x-api-key" or
	// "authorization"; empty when there was none.
	AuthHeader string `json:"authHeader,omitempty"`
	// UserAgent is the User-Agent header.
	UserAgent string `json:"userAgent,omitempty"`
	// Model is the model the body names.
	Model string `json:"model,omitempty"`
	// Stream says whether the body asked for a stream.
	Stream bool `json:"stream"`
	// ToolResults is the number of tool results in the conversation.
	ToolResults int `json:"toolResults"`
	// Tools are the names of the tools the request offered.
	Tools []string `json:"tools,omitempty"`
	// Step is the index of the script step answered.
	Step int `json:"step"`
	// Status is the HTTP status answered.
	Status int `json:"status"`
	// Body is the raw request body, only with [Options.RecordBodies].
	Body string `json:"body,omitempty"`
}

// Server is a scripted mock provider. Create it with [New].
type Server struct {
	script Script
	opts   Options
	log    *slog.Logger
	mux    *http.ServeMux
	seq    atomic.Uint64

	mu  sync.Mutex
	rec []Recorded
}

// New returns a server that answers by script. Use [Server.Handler] to serve
// it.
func New(script Script, opts Options) *Server {
	s := &Server{script: script, opts: opts, log: opts.Logger}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /anthropic/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		s.serveModel(w, r, anthropicWire{})
	})
	mux.HandleFunc("POST /anthropic/v1/messages/count_tokens", s.serveCountTokens)
	mux.HandleFunc("GET /anthropic/v1/models", func(w http.ResponseWriter, r *http.Request) {
		s.serveModels(w, r, anthropicWire{})
	})
	mux.HandleFunc("POST /openai/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		s.serveModel(w, r, chatWire{})
	})
	mux.HandleFunc("POST /openai/v1/responses", func(w http.ResponseWriter, r *http.Request) {
		s.serveModel(w, r, responsesWire{})
	})
	mux.HandleFunc("GET /openai/v1/models", func(w http.ResponseWriter, r *http.Request) {
		s.serveModels(w, r, chatWire{})
	})
	mux.HandleFunc("/", s.serveUnknown)
	s.mux = mux
	return s
}

// Handler serves every route.
func (s *Server) Handler() http.Handler { return s.mux }

// Requests returns every request seen so far, oldest first.
func (s *Server) Requests() []Recorded {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Recorded, len(s.rec))
	for i, r := range s.rec {
		r.Tools = slices.Clone(r.Tools)
		out[i] = r
	}
	return out
}

// Reset forgets the recorded requests.
func (s *Server) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rec = nil
}

func (s *Server) record(rec Recorded) {
	s.mu.Lock()
	s.rec = append(s.rec, rec)
	s.mu.Unlock()
	s.log.Info("request", "method", rec.Method, "path", rec.Path, "status", rec.Status,
		"model", rec.Model, "auth", rec.AuthHeader)
	if s.opts.OnRecord != nil {
		s.opts.OnRecord(rec)
	}
}

func (s *Server) maxBody() int64 {
	if s.opts.MaxBody > 0 {
		return s.opts.MaxBody
	}
	return 32 << 20
}

// wire is one provider family's request and response format.
type wire interface {
	// name is the family name in [Recorded.Family].
	name() string
	// decode reads what the mock needs from a request body.
	decode(body []byte) (parsed, error)
	// fail answers an error in the family's shape.
	fail(w http.ResponseWriter, status int, msg string)
	// answer writes the reply, streamed or not as p says.
	answer(ctx context.Context, w http.ResponseWriter, p parsed, rp reply, id uint64)
	// models answers the models list.
	models(w http.ResponseWriter, ids []string)
}

// begin starts the record of a request.
func begin(r *http.Request, family string) Recorded {
	return Recorded{
		Time:       time.Now().UTC(),
		Method:     r.Method,
		Path:       r.URL.Path,
		Family:     family,
		AuthHeader: authHeader(r),
		UserAgent:  r.UserAgent(),
	}
}

// authHeader names the header that carries a non-empty key: x-api-key, or
// an Authorization Bearer token. The value is never kept.
func authHeader(r *http.Request) string {
	if strings.TrimSpace(r.Header.Get("X-Api-Key")) != "" {
		return "x-api-key"
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(r.Header.Get("Authorization")), " ")
	if ok && strings.EqualFold(scheme, "bearer") && strings.TrimSpace(token) != "" {
		return "authorization"
	}
	return ""
}

const missingKeyMessage = "a key is required: send x-api-key or Authorization: Bearer"

// intake checks the key, reads the body and decodes it. On a refusal it has
// already recorded and answered, and reports false.
func (s *Server) intake(w http.ResponseWriter, r *http.Request, wf wire) (rec Recorded, p parsed, ok bool) {
	rec = begin(r, wf.name())
	refuse := func(status int, msg string) {
		rec.Status = status
		s.record(rec)
		wf.fail(w, status, msg)
	}
	if rec.AuthHeader == "" {
		refuse(http.StatusUnauthorized, missingKeyMessage)
		return rec, p, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBody()))
	if err != nil {
		refuse(http.StatusRequestEntityTooLarge, "request body unreadable or too large")
		return rec, p, false
	}
	p, err = wf.decode(body)
	if err != nil {
		// The decoder's message may quote the body, which holds prompts.
		refuse(http.StatusBadRequest, "request body is not valid JSON for this API")
		return rec, p, false
	}
	rec.Model, rec.Stream, rec.ToolResults, rec.Tools = p.model, p.stream, p.toolResults, p.toolNames()
	if s.opts.RecordBodies {
		rec.Body = string(body)
	}
	return rec, p, true
}

// serveModel answers a model call of one family.
func (s *Server) serveModel(w http.ResponseWriter, r *http.Request, wf wire) {
	rec, p, ok := s.intake(w, r, wf)
	if !ok {
		return
	}
	rp := s.plan(p)
	rec.Step = rp.step
	rec.Status = cmp.Or(rp.status, http.StatusOK)
	s.record(rec)
	if !sleepCtx(r.Context(), rp.sleep) {
		return
	}
	if rp.status != 0 {
		wf.fail(w, rp.status, cmp.Or(rp.text, http.StatusText(rp.status)))
		return
	}
	wf.answer(r.Context(), w, p, rp, s.seq.Add(1))
}

// serveCountTokens answers Anthropic's count_tokens with the script's input
// token count.
func (s *Server) serveCountTokens(w http.ResponseWriter, r *http.Request) {
	rec, _, ok := s.intake(w, r, anthropicWire{})
	if !ok {
		return
	}
	rec.Status = http.StatusOK
	s.record(rec)
	writeJSON(w, http.StatusOK, obj{"input_tokens": defaultTokens().over(s.script.Usage).input})
}

// serveModels answers a models list.
func (s *Server) serveModels(w http.ResponseWriter, r *http.Request, wf wire) {
	rec := begin(r, wf.name())
	if rec.AuthHeader == "" {
		rec.Status = http.StatusUnauthorized
		s.record(rec)
		wf.fail(w, rec.Status, missingKeyMessage)
		return
	}
	rec.Status = http.StatusOK
	s.record(rec)
	ids := s.opts.OpenAIModels
	if wf.name() == "anthropic" {
		ids = s.opts.AnthropicModels
	}
	wf.models(w, ids)
}

// serveUnknown answers 404 for a path the mock does not serve and records it.
func (s *Server) serveUnknown(w http.ResponseWriter, r *http.Request) {
	rec := begin(r, "")
	rec.Status = http.StatusNotFound
	s.record(rec)
	writeJSON(w, http.StatusNotFound, obj{"error": obj{"type": "not_found", "message": "no such route: " + r.Method + " " + r.URL.Path}})
}
