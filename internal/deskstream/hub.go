package deskstream

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

const (
	// MaxViewers is how many viewers share one encode.
	MaxViewers = 4
	// MinRestart is the shortest time between two encoder starts: keyframe
	// requests closer than that wait for it (or for a natural keyframe).
	MinRestart = time.Second
	// DefaultGrace is how long the encoder runs after the last viewer left,
	// so a reload does not restart it.
	DefaultGrace = 10 * time.Second
	// StatsEvery is the period of the stats message.
	StatsEvery = time.Second
	// bitrateRestartAfter is the shortest time after a start before a
	// bitrate change alone restarts the encoder.
	bitrateRestartAfter = 5 * time.Second
	// bitrateRestartRatio is the bitrate change (either way) that restarts
	// the encoder.
	bitrateRestartRatio = 1.15
	// maxEncoderFailures ends the viewers after that many encoder exits in a
	// row without a frame.
	maxEncoderFailures = 3
	// failureRetry is the wait before restarting a failed encoder.
	failureRetry = time.Second
)

// ErrFull is a join over MaxViewers.
var ErrFull = errors.New("deskstream: too many viewers")

// ErrClosed is a join to a closed hub.
var ErrClosed = errors.New("deskstream: closed")

// HubConfig configures a Hub.
type HubConfig struct {
	Source Source
	// Clock defaults to the wall clock.
	Clock Clock
	Caps  Caps
	// Size returns the display size the encode grabs.
	Size func() (width, height int)
	// MaxViewers defaults to MaxViewers.
	MaxViewers int
	// Grace defaults to DefaultGrace.
	Grace time.Duration
	Log   *slog.Logger
}

// Hub shares one encode between viewers.
type Hub struct {
	src   Source
	clock Clock
	caps  Caps
	size  func() (int, int)
	max   int
	grace time.Duration
	log   *slog.Logger

	mu         sync.Mutex
	viewers    map[*viewer]struct{}
	reserved   int // slots taken by viewers still in their handshake
	closed     bool
	running    bool
	cancel     context.CancelFunc
	gen        uint64
	cur        EncoderConfig
	lastStart  time.Time
	starts     int64
	keyPending bool
	keyReqAt   time.Time
	keyTimer   Timer
	graceTimer Timer
	statsTimer Timer
	seq        uint32
	restartMs  int64
	failures   int
	wg         sync.WaitGroup
	// exitHook, when set (tests), runs after each encoder exit is handled.
	exitHook func()
}

// NewHub returns an idle hub: the encoder starts with the first viewer.
func NewHub(cfg HubConfig) *Hub {
	h := &Hub{
		src: cfg.Source, clock: cfg.Clock, caps: cfg.Caps, size: cfg.Size,
		max: cfg.MaxViewers, grace: cfg.Grace, log: cfg.Log,
		viewers: map[*viewer]struct{}{},
	}
	if h.clock == nil {
		h.clock = realClock{}
	}
	if h.max <= 0 {
		h.max = MaxViewers
	}
	if h.grace <= 0 {
		h.grace = DefaultGrace
	}
	if h.log == nil {
		h.log = slog.New(slog.DiscardHandler)
	}
	return h
}

// reserve takes a viewer slot before the WebSocket handshake, so a full
// hub answers with an HTTP error; join or unreserve gives it back.
func (h *Hub) reserve() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return ErrClosed
	}
	if len(h.viewers)+h.reserved >= h.max {
		return ErrFull
	}
	h.reserved++
	return nil
}

// unreserve gives back a slot whose handshake failed.
func (h *Hub) unreserve() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reserved--
}

// join turns a reserved slot into a viewer, which waits for a keyframe; it
// asks for one.
func (h *Hub) join(v *viewer) error {
	h.mu.Lock()
	h.reserved--
	if h.closed {
		h.mu.Unlock()
		return ErrClosed
	}
	h.viewers[v] = struct{}{}
	if h.graceTimer != nil {
		h.graceTimer.Stop()
		h.graceTimer = nil
	}
	if h.statsTimer == nil {
		h.statsTimer = h.clock.AfterFunc(StatsEvery, h.tick)
	}
	h.requestLocked()
	h.mu.Unlock()
	return nil
}

// leave removes a viewer; the last one arms the grace timer.
func (h *Hub) leave(v *viewer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.viewers[v]; !ok {
		return
	}
	delete(h.viewers, v)
	if len(h.viewers) == 0 && !h.closed {
		if h.graceTimer != nil {
			h.graceTimer.Stop()
		}
		h.graceTimer = h.clock.AfterFunc(h.grace, h.idle)
	}
}

// idle stops the encoder when no viewer came back in the grace period.
func (h *Hub) idle() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.graceTimer = nil
	if len(h.viewers) > 0 {
		return
	}
	h.stopLocked()
}

func (h *Hub) stopLocked() {
	if h.cancel != nil {
		h.cancel()
		h.cancel = nil
	}
	h.running = false
	h.keyPending = false
	if h.keyTimer != nil {
		h.keyTimer.Stop()
		h.keyTimer = nil
	}
}

// RequestKeyframe asks for a keyframe: the encoder restarts now, or, within
// MinRestart of its last start, when that has passed, unless a keyframe
// comes first. Requests coalesce.
func (h *Hub) RequestKeyframe() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.requestLocked()
}

func (h *Hub) requestLocked() {
	if h.closed || len(h.viewers) == 0 {
		return
	}
	now := h.clock.Now()
	if !h.keyPending {
		h.keyPending = true
		h.keyReqAt = now
	}
	if !h.running {
		if h.keyTimer == nil { // not waiting to retry a failed encoder
			h.startLocked(now)
		}
		return
	}
	if wait := h.lastStart.Add(MinRestart).Sub(now); wait > 0 {
		if h.keyTimer == nil {
			h.keyTimer = h.clock.AfterFunc(wait, h.keyTimerFired)
		}
		return
	}
	h.startLocked(now)
}

func (h *Hub) keyTimerFired() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.keyTimer = nil
	if h.keyPending && !h.closed && len(h.viewers) > 0 {
		h.startLocked(h.clock.Now())
	}
}

// desiredLocked is the encode the viewers want: the highest fps any of them
// asked for and the lowest target bitrate, within the caps.
func (h *Hub) desiredLocked() EncoderConfig {
	fps, kbps := 0, h.caps.Kbps
	for v := range h.viewers {
		fps = max(fps, v.fps)
		kbps = min(kbps, int(v.target.Load()))
	}
	w, ht := h.size()
	return EncoderConfig{
		Width: w, Height: ht,
		FPS:  h.caps.ClampFPS(fps),
		Kbps: min(max(kbps, FloorKbps), h.caps.Kbps),
	}
}

// startLocked (re)starts the encoder with the desired config. The old one's
// late access units are ignored by generation.
func (h *Hub) startLocked(now time.Time) {
	if h.cancel != nil {
		h.cancel()
	}
	if h.keyTimer != nil {
		h.keyTimer.Stop()
		h.keyTimer = nil
	}
	cfg := h.desiredLocked()
	h.gen++
	gen := h.gen
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	h.running = true
	h.lastStart = now
	h.cur = cfg
	h.starts++
	h.log.Info("encoder start", "width", cfg.Width, "height", cfg.Height, "fps", cfg.FPS, "kbps", cfg.Kbps, "gen", gen)
	h.wg.Go(func() {
		err := h.src.Run(ctx, cfg, func(au AccessUnit) { h.emit(gen, au) })
		h.exited(ctx, gen, err)
		if h.exitHook != nil {
			h.exitHook()
		}
	})
}

// emit fans one access unit out to the viewers.
func (h *Hub) emit(gen uint64, au AccessUnit) {
	h.mu.Lock()
	if gen != h.gen || h.closed {
		h.mu.Unlock()
		return
	}
	now := h.clock.Now()
	h.failures = 0
	h.seq++
	f := frame{seq: h.seq, ts: now.UnixMicro(), au: &au, cfg: h.cur}
	if au.Key && h.keyPending {
		h.keyPending = false
		h.restartMs = now.Sub(h.keyReqAt).Milliseconds()
		if h.keyTimer != nil {
			h.keyTimer.Stop()
			h.keyTimer = nil
		}
	}
	vs := make([]*viewer, 0, len(h.viewers))
	for v := range h.viewers {
		vs = append(vs, v)
	}
	h.mu.Unlock()
	need := false
	for _, v := range vs {
		if v.offer(f) {
			need = true
		}
	}
	if need {
		h.RequestKeyframe()
	}
}

// exited handles the end of an encoder run.
func (h *Hub) exited(ctx context.Context, gen uint64, err error) {
	h.mu.Lock()
	if gen != h.gen || ctx.Err() != nil || h.closed {
		h.mu.Unlock()
		return // replaced or stopped on purpose
	}
	h.running = false
	h.cancel = nil
	if len(h.viewers) == 0 {
		h.mu.Unlock()
		return
	}
	h.failures++
	h.log.Error("encoder ended", "err", err, "failures", h.failures)
	if h.failures < maxEncoderFailures {
		h.keyPending = true
		h.keyReqAt = h.clock.Now()
		if h.keyTimer != nil {
			h.keyTimer.Stop()
		}
		h.keyTimer = h.clock.AfterFunc(failureRetry, h.keyTimerFired)
		h.mu.Unlock()
		return
	}
	h.failures = 0
	vs := make([]*viewer, 0, len(h.viewers))
	for v := range h.viewers {
		vs = append(vs, v)
	}
	h.mu.Unlock()
	for _, v := range vs {
		v.close(CloseInternal, "the encoder failed")
	}
}

// tick sends every viewer its stats and restarts the encoder when the
// viewers' target bitrate moved far enough from the running one.
func (h *Hub) tick() {
	h.mu.Lock()
	h.statsTimer = nil
	if h.closed || len(h.viewers) == 0 {
		h.mu.Unlock()
		return
	}
	now := h.clock.Now()
	if h.running && now.Sub(h.lastStart) >= bitrateRestartAfter {
		want := h.desiredLocked().Kbps
		if float64(want) >= float64(h.cur.Kbps)*bitrateRestartRatio ||
			float64(want)*bitrateRestartRatio <= float64(h.cur.Kbps) {
			h.startLocked(now)
		}
	}
	cur, n, rms := h.cur, len(h.viewers), h.restartMs
	vs := make([]*viewer, 0, n)
	for v := range h.viewers {
		vs = append(vs, v)
	}
	h.statsTimer = h.clock.AfterFunc(StatsEvery, h.tick)
	h.mu.Unlock()
	for _, v := range vs {
		v.queueText(v.statsFor(cur, n, rms), true)
	}
}

// Health is the streamer's state, for /__bbraft/stream/health. Numbers and
// booleans only.
type Health struct {
	Viewers    int   `json:"viewers"`
	MaxViewers int   `json:"maxViewers"`
	Encoding   bool  `json:"encoding"`
	Width      int   `json:"width"`
	Height     int   `json:"height"`
	FPS        int   `json:"fps"`
	Kbps       int   `json:"kbps"`
	CapFPS     int   `json:"capFps"`
	CapKbps    int   `json:"capKbps"`
	Starts     int64 `json:"starts"`
	RestartMs  int64 `json:"restartMs"`
}

// Health reports the hub's state.
func (h *Hub) Health() Health {
	h.mu.Lock()
	defer h.mu.Unlock()
	return Health{
		Viewers: len(h.viewers), MaxViewers: h.max, Encoding: h.running,
		Width: h.cur.Width, Height: h.cur.Height, FPS: h.cur.FPS, Kbps: h.cur.Kbps,
		CapFPS: h.caps.FPS, CapKbps: h.caps.Kbps, Starts: h.starts, RestartMs: h.restartMs,
	}
}

// Close stops the encoder and closes every viewer with 1001 (going away),
// then waits for the encoder to end.
func (h *Hub) Close() {
	h.mu.Lock()
	h.closed = true
	h.stopLocked()
	for _, t := range []Timer{h.graceTimer, h.statsTimer} {
		if t != nil {
			t.Stop()
		}
	}
	vs := make([]*viewer, 0, len(h.viewers))
	for v := range h.viewers {
		vs = append(vs, v)
	}
	h.mu.Unlock()
	for _, v := range vs {
		v.close(CloseGoingAway, "the streamer is stopping")
	}
	h.wg.Wait()
}
