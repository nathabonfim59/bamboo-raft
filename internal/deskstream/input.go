package deskstream

import (
	"encoding/json/v2"
	"time"
	"unicode"
	"unicode/utf8"
)

// Input limits (docs/desktop-stream.md, "Viewer messages").
const (
	// MaxMessage is the largest text message a viewer may send, in bytes.
	MaxMessage = 256
	// MaxRate is how many frames (messages and control frames) a viewer
	// may send per second; the burst is the same.
	MaxRate = 200
	// MaxText is the longest text of one text message, in bytes.
	MaxText = 64
	// MaxWheel bounds one wheel message's steps on each axis.
	MaxWheel = 10
	// maxHeld bounds the keys one viewer holds down at once.
	maxHeld = 16
)

// Injector applies input to the display.
type Injector interface {
	// Screen is the display's size; coordinates are clamped to it.
	Screen() (width, height int)
	Move(x, y int) error
	Button(b int, down bool) error
	Key(sym uint32, down bool) error
}

// inMsg is every field a viewer message may have; which ones a type allows
// is msgFields.
type inMsg struct {
	T      string  `json:"t"`
	Seq    *uint32 `json:"seq"`
	ID     *uint32 `json:"id"`
	X      *int64  `json:"x"`
	Y      *int64  `json:"y"`
	Button *int64  `json:"button"`
	Down   *bool   `json:"down"`
	DX     *int64  `json:"dx"`
	DY     *int64  `json:"dy"`
	Key    *string `json:"key"`
	Text   *string `json:"text"`
}

// msgFields lists, per type, the fields that must be present (true) and
// may be present (false). Any other field is a bad message.
var msgFields = map[string]map[string]bool{
	"ack":      {"seq": true},
	"keyframe": {},
	"ping":     {"id": true},
	"move":     {"x": true, "y": true},
	"button":   {"button": true, "down": true},
	"wheel":    {"dx": false, "dy": false},
	"key":      {"key": true, "down": true},
	"text":     {"text": true},
}

// present lists the optional fields of m that are set.
func (m *inMsg) present() map[string]bool {
	p := map[string]bool{}
	for name, set := range map[string]bool{
		"seq": m.Seq != nil, "id": m.ID != nil, "x": m.X != nil, "y": m.Y != nil,
		"button": m.Button != nil, "down": m.Down != nil, "dx": m.DX != nil,
		"dy": m.DY != nil, "key": m.Key != nil, "text": m.Text != nil,
	} {
		if set {
			p[name] = true
		}
	}
	return p
}

// parseMessage decodes and checks one viewer message's shape and values.
// Coordinates are not range-checked here: they are clamped when applied.
func parseMessage(b []byte) (*inMsg, error) {
	var m inMsg
	if err := json.Unmarshal(b, &m, json.RejectUnknownMembers(true)); err != nil {
		return nil, violation(CloseBadMessage, "malformed message")
	}
	allowed, ok := msgFields[m.T]
	if !ok {
		return nil, violation(CloseBadMessage, "unknown message type")
	}
	have := m.present()
	for f := range have {
		if _, ok := allowed[f]; !ok {
			return nil, violation(CloseBadMessage, "field %s is not allowed in %s", f, m.T)
		}
	}
	for f, req := range allowed {
		if req && !have[f] {
			return nil, violation(CloseBadMessage, "%s needs field %s", m.T, f)
		}
	}
	switch m.T {
	case "button":
		if *m.Button < 1 || *m.Button > 3 {
			return nil, violation(CloseOutOfRange, "button must be 1, 2 or 3")
		}
	case "wheel":
		dx, dy := deref(m.DX), deref(m.DY)
		if dx < -MaxWheel || dx > MaxWheel || dy < -MaxWheel || dy > MaxWheel {
			return nil, violation(CloseOutOfRange, "wheel steps must be within ±%d", MaxWheel)
		}
	case "key":
		if !keyNameOK(*m.Key) {
			return nil, violation(CloseKeyNotAllow, "key name has a character outside A-Z a-z 0-9 _ or is over %d bytes", maxKeyName)
		}
		if _, ok := keyAllow[*m.Key]; !ok {
			return nil, violation(CloseKeyNotAllow, "key is not in the allow-list")
		}
	case "text":
		if err := checkInputText(*m.Text); err != nil {
			return nil, err
		}
	}
	return &m, nil
}

// maxKeyName bounds a key name.
const maxKeyName = 16

// keyNameOK reports whether s looks like a keysym name: 1 to maxKeyName
// ASCII letters, digits and underscores (no control character, no space).
func keyNameOK(s string) bool {
	if s == "" || len(s) > maxKeyName {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

func deref(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// checkInputText allows at most MaxText bytes of valid UTF-8 made of
// printable characters and the plain space: no C0 or C1 control character,
// no DEL, no format or other non-printable character.
func checkInputText(s string) error {
	if s == "" || len(s) > MaxText {
		return violation(CloseBadText, "text must hold 1 to %d bytes", MaxText)
	}
	if !utf8.ValidString(s) {
		return violation(CloseBadText, "text is not valid UTF-8")
	}
	for _, r := range s {
		if r != ' ' && !unicode.IsPrint(r) {
			return violation(CloseBadText, "text holds a control or non-printable character")
		}
	}
	return nil
}

// clamp bounds v to [0, n-1].
func clamp(v int64, n int) int {
	return int(min(max(v, 0), int64(max(n-1, 0))))
}

// rateLimiter is a token bucket: MaxRate tokens, MaxRate a second.
type rateLimiter struct {
	clock  Clock
	tokens float64
	last   time.Time
}

func newRateLimiter(c Clock) *rateLimiter {
	return &rateLimiter{clock: c, tokens: MaxRate, last: c.Now()}
}

// take spends one token, or returns a violation when there is none.
func (r *rateLimiter) take() error {
	now := r.clock.Now()
	if d := now.Sub(r.last); d > 0 {
		r.tokens = min(MaxRate, r.tokens+d.Seconds()*MaxRate)
		r.last = now
	}
	if r.tokens < 1 {
		return violation(CloseRateExceeded, "over %d messages a second", MaxRate)
	}
	r.tokens--
	return nil
}

// inputState is one viewer's held keys and buttons, released when it
// leaves so nothing stays stuck down.
type inputState struct {
	inj     Injector
	keys    map[uint32]bool
	buttons map[int]bool
}

func newInputState(inj Injector) *inputState {
	return &inputState{inj: inj, keys: map[uint32]bool{}, buttons: map[int]bool{}}
}

// apply applies one checked input message. Injection errors are returned
// as plain errors (the display may be restarting), never as violations.
func (s *inputState) apply(m *inMsg) error {
	w, h := s.inj.Screen()
	switch m.T {
	case "move":
		return s.inj.Move(clamp(*m.X, w), clamp(*m.Y, h))
	case "button":
		b := int(*m.Button)
		if *m.Down {
			s.buttons[b] = true
		} else {
			delete(s.buttons, b)
		}
		return s.inj.Button(b, *m.Down)
	case "wheel":
		for _, ax := range [2]struct {
			n        int64
			neg, pos int
		}{{deref(m.DY), 4, 5}, {deref(m.DX), 6, 7}} {
			b := ax.pos
			if ax.n < 0 {
				b = ax.neg
			}
			for range min(max(ax.n, -ax.n), MaxWheel) {
				if err := s.inj.Button(b, true); err != nil {
					return err
				}
				if err := s.inj.Button(b, false); err != nil {
					return err
				}
			}
		}
	case "key":
		sym := keyAllow[*m.Key]
		if *m.Down {
			if !s.keys[sym] && len(s.keys) >= maxHeld {
				return violation(CloseOutOfRange, "more than %d keys held down", maxHeld)
			}
			s.keys[sym] = true
		} else {
			delete(s.keys, sym)
		}
		return s.inj.Key(sym, *m.Down)
	case "text":
		for _, r := range *m.Text {
			sym := runeKeysym(r)
			if err := s.inj.Key(sym, true); err != nil {
				return err
			}
			if err := s.inj.Key(sym, false); err != nil {
				return err
			}
		}
	}
	return nil
}

// release lets go of every key and button the viewer holds.
func (s *inputState) release() {
	for sym := range s.keys {
		_ = s.inj.Key(sym, false)
	}
	for b := range s.buttons {
		_ = s.inj.Button(b, false)
	}
	clear(s.keys)
	clear(s.buttons)
}
