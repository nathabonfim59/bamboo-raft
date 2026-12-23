package deskstream

import (
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// FrameHeaderSize is the size of the header in front of every access
	// unit (docs/desktop-stream.md, "Frames").
	FrameHeaderSize = 16
	// FrameVersion is the header's version byte.
	FrameVersion = 1
	// FlagKey marks a keyframe (an IDR access unit with SPS and PPS).
	FlagKey = 1 << 0
	// FlagDiscontinuity marks the first frame after frames were dropped for
	// this viewer.
	FlagDiscontinuity = 1 << 1

	// writeTimeout bounds one write: a viewer whose socket takes no data
	// for that long is gone.
	writeTimeout = 10 * time.Second
	// maxTextQueue bounds the text messages waiting for one viewer; the
	// oldest stats go first.
	maxTextQueue = 16
)

// frameHeader encodes the header of f.
func frameHeader(f frame) []byte {
	b := make([]byte, FrameHeaderSize)
	b[0] = FrameVersion
	if f.au.Key {
		b[1] |= FlagKey
	}
	if f.disc {
		b[1] |= FlagDiscontinuity
	}
	binary.BigEndian.PutUint32(b[4:], f.seq)
	binary.BigEndian.PutUint64(b[8:], uint64(f.ts))
	return b
}

// configMsg is sent before a keyframe whenever the stream's parameters
// changed for this viewer (a new encoder generation).
type configMsg struct {
	T      string `json:"t"`
	Codec  string `json:"codec"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	FPS    int    `json:"fps"`
	Kbps   int    `json:"kbps"`
}

// statsMsg is the per-viewer metric, once a second. It carries numbers
// only.
type statsMsg struct {
	T             string `json:"t"`
	QueueMs       int64  `json:"queueMs"`
	UnsentBytes   int64  `json:"unsentBytes"`
	RTTMs         int64  `json:"rttMs"`
	Drops         int64  `json:"drops"`
	DroppedFrames int64  `json:"droppedFrames"`
	Kbps          int    `json:"kbps"`
	TargetKbps    int    `json:"targetKbps"`
	SentKbps      int    `json:"sentKbps"`
	FPS           int    `json:"fps"`
	Viewers       int    `json:"viewers"`
	RestartMs     int64  `json:"restartMs"`
}

type pongMsg struct {
	T  string `json:"t"`
	ID uint32 `json:"id"`
}

// conn is what a viewer writes to: the WebSocket in production, a recorder
// in tests. The timeout is wall-clock time from the call: I/O deadlines
// never come from the viewer's Clock, which tests drive by hand.
type conn interface {
	writeMessage(op byte, parts [][]byte, timeout time.Duration) error
	closeWith(code int, reason string)
}

// viewer is one WebSocket client of the hub.
type viewer struct {
	c     conn
	clock Clock
	fps   int // requested, already capped
	// unsent reports the socket's unsent bytes (SIOCOUTQNSD); nil when
	// unknown.
	unsent func() int64

	target atomic.Int64 // the pacer's target bitrate, read by the hub

	mu         sync.Mutex
	p          *pacer
	texts      []textItem
	lastConfig configMsg
	closed     bool

	wake chan struct{}
	done chan struct{}
}

func newViewer(h *Hub, c conn, fps int, unsent func() int64) *viewer {
	now := h.clock.Now()
	v := &viewer{
		c: c, clock: h.clock, fps: fps, unsent: unsent,
		p:    newPacer(h.caps, now),
		wake: make(chan struct{}, 1),
		done: make(chan struct{}),
	}
	v.target.Store(int64(v.p.target))
	return v
}

func (v *viewer) signal() {
	select {
	case v.wake <- struct{}{}:
	default:
	}
}

// offer queues a frame under the backlog rule; it reports whether the
// viewer needs a keyframe.
func (v *viewer) offer(f frame) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return false
	}
	need := v.p.offer(f, v.clock.Now())
	v.target.Store(int64(v.p.target))
	v.signal()
	return need
}

// textItem is a queued text message.
type textItem struct {
	b     []byte
	stats bool
}

// queueText queues a text message; a new stats message replaces one that
// is still waiting, and a full queue loses its oldest message.
func (v *viewer) queueText(b []byte, isStats bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return
	}
	if isStats {
		if i := slices.IndexFunc(v.texts, func(t textItem) bool { return t.stats }); i >= 0 {
			v.texts[i].b = b
			return
		}
	}
	if len(v.texts) >= maxTextQueue {
		v.texts = v.texts[1:]
	}
	v.texts = append(v.texts, textItem{b: b, stats: isStats})
	v.signal()
}

// ack applies the viewer's ack.
func (v *viewer) ack(seq uint32) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.p.ack(seq, v.clock.Now())
}

// statsFor builds this viewer's stats message.
func (v *viewer) statsFor(enc EncoderConfig, viewers int, restartMs int64) []byte {
	var unsent int64
	if v.unsent != nil {
		unsent = v.unsent()
	}
	v.mu.Lock()
	now := v.clock.Now()
	m := statsMsg{
		T: "stats", QueueMs: v.p.backlog(now).Milliseconds(), UnsentBytes: unsent,
		RTTMs: v.p.lastRTT.Milliseconds(), Drops: v.p.drops, DroppedFrames: v.p.droppedFrames,
		Kbps: enc.Kbps, TargetKbps: v.p.target, SentKbps: rateKbps(v.p.writtenBytes, now),
		FPS: enc.FPS, Viewers: viewers, RestartMs: restartMs,
	}
	v.mu.Unlock()
	b, _ := json.Marshal(m)
	return b
}

// close ends the viewer with code; its handler then leaves the hub.
func (v *viewer) close(code int, reason string) {
	v.mu.Lock()
	already := v.closed
	v.closed = true
	v.mu.Unlock()
	if !already {
		close(v.done)
	}
	v.c.closeWith(code, reason)
}

// errViewerDone ends the writer.
var errViewerDone = errors.New("viewer done")

// writeLoop writes queued text messages and frames until the viewer closes
// or a write fails. Text goes first: a config message is queued with its
// keyframe, so order holds.
func (v *viewer) writeLoop() {
	for {
		select {
		case <-v.wake:
		case <-v.done:
			return
		}
		if err := v.flush(); err != nil {
			if !errors.Is(err, errViewerDone) {
				v.close(CloseGoingAway, "write failed")
			}
			return
		}
	}
}

// flush writes everything queued.
func (v *viewer) flush() error {
	for {
		v.mu.Lock()
		if v.closed {
			v.mu.Unlock()
			return errViewerDone
		}
		if len(v.texts) > 0 {
			t := v.texts[0]
			v.texts = v.texts[1:]
			v.mu.Unlock()
			if err := v.c.writeMessage(opText, [][]byte{t.b}, writeTimeout); err != nil {
				return err
			}
			continue
		}
		f, ok := v.p.next(v.clock.Now())
		if !ok {
			v.mu.Unlock()
			return nil
		}
		var cfgMsg []byte
		if f.au.Key {
			c := configMsg{T: "config", Codec: f.au.Codec, Width: f.au.Width, Height: f.au.Height, FPS: f.cfg.FPS, Kbps: f.cfg.Kbps}
			if c != v.lastConfig {
				v.lastConfig = c
				cfgMsg, _ = json.Marshal(c)
			}
		}
		v.mu.Unlock()
		if cfgMsg != nil {
			if err := v.c.writeMessage(opText, [][]byte{cfgMsg}, writeTimeout); err != nil {
				return err
			}
		}
		hdr := frameHeader(f)
		if err := v.c.writeMessage(opBinary, [][]byte{hdr, f.au.Data}, writeTimeout); err != nil {
			return err
		}
		v.mu.Lock()
		v.p.sent(f.seq, int64(len(hdr)+len(f.au.Data)), v.clock.Now())
		v.mu.Unlock()
	}
}
