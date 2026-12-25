package agentrunner

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
)

// tokenBytes is how many random bytes make the runner token.
const tokenBytes = 32

// shutdownGrace bounds the wait for commands in flight when the agent
// server stops. It is longer than the longest command (a steer, bounded by
// steerTimeout) so that one in flight gets its answer.
const shutdownGrace = 10 * time.Second

// Options configures a [Runner].
type Options struct {
	// Log receives the runner's log; nil discards it. Nothing secret, and
	// no prompt or message text, is ever logged.
	Log *slog.Logger

	// Version is the agent server's version, stated in hello and health.
	Version string

	// Addr is the address the command server listens on in [Runner.Run];
	// empty means 127.0.0.1:[agentwire.RunnerPort].
	Addr string

	// StateDir holds the outbox (outbox/) and the conversations
	// (conversations/); normally ~/.bbraft/agents.
	StateDir string

	// Home is the working directory of a turn whose prompt names none.
	Home string

	// EnvDir is the environment store ([session.DefaultDir] when empty),
	// read before every harness start. LoadEnv, when set, replaces it.
	EnvDir  string
	LoadEnv func() ([]string, error)

	// Socket is the guest agent's socket; Caller, when set, replaces it.
	Socket string
	Caller Caller

	// Harnesses are the adapters, at most one per provider.
	Harnesses []Harness

	// ParallelEnvAlias names one more variable that sets the cap on turns
	// at once, read after [ParallelEnv]; empty reads none.
	ParallelEnvAlias string

	// ProcessEnv is the agent server's own environment, whose
	// [DenyEnv] the sandbox environment cannot lift; nil is os.Environ.
	ProcessEnv func() []string

	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Runner is the agent server: the command server, the turn queue, the
// outbox and its sender, and the conversations on disk. See the package
// doc.
type Runner struct {
	log           *slog.Logger
	now           func() time.Time
	version       string
	addr          string
	home          string
	token         string
	bootID        string
	parallelAlias string
	loadEnv       func() ([]string, error)
	processEnv    func() []string
	harnesses     map[agentwire.Provider]Harness
	cfg           *configMerger
	local         *localDetector
	out           *outbox
	store         *transcripts
	snd           *sender

	port   int             // the port the command server listens on
	runCtx context.Context // the context runs get; set by Serve
	runs   sync.WaitGroup  // the runs in progress
	cmds   *commandCache   // answers by command id

	mu          sync.Mutex
	closing     bool
	convs       map[string]*convState
	waiting     []*run
	running     int
	maxParallel int
	capOverride int
	installs    map[agentwire.Provider]chan struct{}

	// installingNow holds the harnesses being installed; see
	// [Runner.installing].
	installingNow map[agentwire.Provider]bool

	// stopping is set once shutdown began: new commands are refused, as
	// they could not be carried out.
	stopping atomic.Bool

	// testHookEnding, when set (tests only), runs between the end of a run's
	// turns and its report.
	testHookEnding func(runID string)

	// skipConfigCheck, when set (tests only), takes every harness as
	// configured at the start of a run ([Runner.configuredNow]), for the
	// tests of other behavior whose environments hold no key.
	skipConfigCheck bool

	// localEvery is the period of the sign-in/config recheck (zero:
	// [localEvery]; tests set less). localSeen is the answer the last hello
	// was built with, localHelloAt when a change last asked for a hello.
	localEvery   time.Duration
	localMu      sync.Mutex
	localSeen    map[agentwire.Provider]bool
	localHelloAt time.Time

	// handoffTokens is the budget of a handoff's history, in tokens
	// (defaultHandoffTokens; tests set less).
	handoffTokens int
}

// New returns a runner with a new token and boot id, its outbox and
// conversations opened under opts.StateDir.
func New(opts Options) (*Runner, error) {
	if opts.StateDir == "" || opts.Home == "" {
		return nil, errors.New("agentrunner: StateDir and Home are required")
	}
	log := opts.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	harnesses := make(map[agentwire.Provider]Harness, len(opts.Harnesses))
	for _, h := range opts.Harnesses {
		p := h.Provider()
		if !p.Valid() {
			return nil, fmt.Errorf("agentrunner: adapter for unknown provider %q", p)
		}
		if harnesses[p] != nil {
			return nil, fmt.Errorf("agentrunner: two adapters for %s", p)
		}
		harnesses[p] = h
	}
	r := &Runner{
		log:           log,
		now:           opts.Now,
		version:       cleanLabel(opts.Version, agentwire.MaxIDLen),
		addr:          opts.Addr,
		home:          opts.Home,
		token:         newToken(),
		bootID:        uuid.NewV7().String(),
		parallelAlias: opts.ParallelEnvAlias,
		loadEnv:       opts.LoadEnv,
		processEnv:    opts.ProcessEnv,
		harnesses:     harnesses,
		cfg:           newConfigMerger(opts.Home, log),
		local:         newLocalDetector(opts.Home),
		port:          agentwire.RunnerPort,
		cmds:          newCommandCache(),
		convs:         make(map[string]*convState),
		maxParallel:   defaultMaxParallel,
		installs:      make(map[agentwire.Provider]chan struct{}),
		installingNow: make(map[agentwire.Provider]bool),
		handoffTokens: defaultHandoffTokens,
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.version == "" {
		r.version = "dev"
	}
	if r.addr == "" {
		r.addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(agentwire.RunnerPort))
	}
	if r.processEnv == nil {
		r.processEnv = os.Environ
	}
	if r.loadEnv == nil {
		r.loadEnv = storeEnv(cmp.Or(opts.EnvDir, session.DefaultDir))
	}
	var err error
	if r.out, err = openOutbox(filepath.Join(opts.StateDir, "outbox"), log); err != nil {
		return nil, err
	}
	if r.store, err = openTranscripts(filepath.Join(opts.StateDir, "conversations"), log); err != nil {
		r.out.close()
		return nil, err
	}
	caller := opts.Caller
	if caller == nil {
		caller = NewSocketCaller(opts.Socket)
	}
	r.snd = &sender{
		caller:  caller,
		out:     r.out,
		log:     log,
		bootID:  r.bootID,
		hello:   r.helloRequest,
		welcome: r.welcome,
		again:   make(chan struct{}, 1),
	}
	return r, nil
}

// newToken makes a runner token: 32 random bytes, base64url.
func newToken() string {
	b := make([]byte, tokenBytes)
	rand.Read(b) // never fails (crypto/rand)
	return base64.RawURLEncoding.EncodeToString(b)
}

// BootID is the boot id of this start of the agent server.
func (r *Runner) BootID() string { return r.bootID }

// Run listens on the configured address and serves until ctx ends; see
// [Runner.Serve].
func (r *Runner) Run(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", r.addr)
	if err != nil {
		r.close()
		return fmt.Errorf("agentrunner: listen: %w", err)
	}
	return r.Serve(ctx, ln)
}

// Serve runs the agent server on ln until ctx ends or the listener fails:
// the command server, the sender (hello, then batches) and the runs. When
// it returns, the runs have ended and their last items are in the outbox.
func (r *Runner) Serve(ctx context.Context, ln net.Listener) error {
	if a, ok := ln.Addr().(*net.TCPAddr); ok {
		r.port = a.Port
	}
	runCtx, stop := context.WithCancel(ctx)
	r.mergeConfigAll()
	sent := r.start(runCtx)
	srv := &http.Server{
		Handler:           r.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(r.log.Handler(), slog.LevelWarn),
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	var err error
	select {
	case <-ctx.Done():
	case err = <-served:
	}
	r.stopping.Store(true) // commands from now on get 503
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	srv.Shutdown(sctx)
	cancel()
	r.shutdown(stop, sent)
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return err
}

// start lets runs start under ctx and starts the sender; the channel is
// closed when the sender has stopped.
func (r *Runner) start(ctx context.Context) <-chan struct{} {
	r.mu.Lock()
	r.runCtx = ctx
	r.dispatchLocked()
	r.mu.Unlock()
	r.runs.Go(func() { r.watchLocal(ctx) })
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		r.snd.run(ctx)
	}()
	return sent
}

// shutdown starts no more runs, ends the runs in progress through stop
// (which cancels the context start was given), waits for them and the
// sender, closes the harnesses that implement [io.Closer] (their processes
// that live between turns), and closes the files.
func (r *Runner) shutdown(stop context.CancelFunc, sent <-chan struct{}) {
	r.stopping.Store(true)
	r.mu.Lock()
	r.closing = true
	r.mu.Unlock()
	stop()
	r.runs.Wait()
	<-sent
	r.closeHarnesses()
	r.close()
}

// closeHarnesses closes every adapter that implements [io.Closer], in the
// order of the providers.
func (r *Runner) closeHarnesses() {
	for _, p := range agentwire.Providers() {
		c, ok := r.harnesses[p].(io.Closer)
		if !ok {
			continue
		}
		if err := c.Close(); err != nil {
			r.log.Warn("agent server: closing a harness failed", "provider", p, "err", err)
		}
	}
}

// close closes the outbox and the conversations.
func (r *Runner) close() {
	if err := errors.Join(r.out.close(), r.store.close()); err != nil {
		r.log.Warn("agent server: closing its files failed", "err", err)
	}
}

// helloRequest builds the hello (the sender adds the outbox range).
func (r *Runner) helloRequest(ctx context.Context) agentwire.HelloRequest {
	var states []agentwire.HarnessState
	var deny, local map[agentwire.Provider]bool
	unreadable := false
	if env, err := r.loadEnv(); err != nil {
		// Which harnesses are disabled is not known: none is reported
		// installed, and none is detected.
		r.log.Warn("agent server: the environment could not be read for the hello", "err", err)
		unreadable = true
	} else {
		deny = r.denied(env)
		// LocalLogin: logged in or configured inside the sandbox. The
		// adapter's own answer (login files) and the detector's (config
		// files and key variables of env) are ORed.
		local = r.localLogins(ctx, env)
		r.setLocalSeen(local)
	}
	for _, p := range agentwire.Providers() {
		h := r.harnesses[p]
		if h == nil {
			continue
		}
		if unreadable || deny[p] {
			// Disabled: reported as not installed, and never detected.
			states = append(states, agentwire.HarnessState{Provider: p})
			continue
		}
		st := h.Detect(ctx)
		st.Provider = p
		st.LocalLogin = st.LocalLogin || local[p]
		st.Version = cleanLabel(st.Version, agentwire.MaxIDLen)
		states = append(states, st)
	}
	return agentwire.HelloRequest{
		BootID:        r.bootID,
		Version:       r.version,
		Port:          r.port,
		Token:         r.token,
		Harnesses:     states,
		Conversations: r.store.list(agentwire.MaxConversationsInHello),
	}
}

// welcome applies a hello answer: the cap on turns at once, under the
// environment's override.
func (r *Runner) welcome(resp agentwire.HelloResponse) {
	if env, err := r.loadEnv(); err == nil {
		r.setCapFromEnv(env)
		r.cfg.MergeAll(env, r.denied(env))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.maxParallel = resp.MaxParallel
	r.dispatchLocked()
}

// storeEnv returns the environment loader of a store directory: the agent
// server's own environment with the store's variables over it. A store
// that exists and cannot be used as a whole is an error.
func storeEnv(dir string) func() ([]string, error) {
	return func() ([]string, error) {
		set, err := session.Load(dir)
		if err != nil {
			return nil, err
		}
		base := os.Environ()
		if set == nil {
			return base, nil
		}
		return overlayEnv(base, set.Env), nil
	}
}

// overlayEnv returns base with vars over it: a variable of vars replaces
// the one of the same name in base.
func overlayEnv(base, vars []string) []string {
	names := make(map[string]bool, len(vars))
	for _, kv := range vars {
		name, _, _ := strings.Cut(kv, "=")
		names[name] = true
	}
	out := slices.DeleteFunc(slices.Clone(base), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return names[name]
	})
	return append(out, vars...)
}
