package agentrunner

import (
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Names inside a conversation's directory.
const (
	metaName       = "meta.json"
	transcriptName = "transcript.jsonl"
)

// convMeta is a conversation's meta.json: its counters, what ran last, the
// native session id per harness and the end of its last prompt run.
type convMeta struct {
	ID                string                        `json:"id"`
	CreatedAt         time.Time                     `json:"createdAt"`
	LastPromptAt      time.Time                     `json:"lastPromptAt,omitzero"`
	Prompts           int                           `json:"prompts"`
	LastHarness       agentwire.Provider            `json:"lastHarness,omitempty"`
	LastModel         string                        `json:"lastModel,omitempty"`
	LastPromptPreview string                        `json:"lastPromptPreview,omitempty"`
	Sessions          map[agentwire.Provider]string `json:"sessions,omitempty"`
	LastTurn          *agentwire.TurnSummary        `json:"lastTurn,omitzero"`

	// LastRun is the id of the conversation's last run that started (a
	// prompt id, or the steer id of a late turn); see handoff.go.
	LastRun string `json:"lastRun,omitempty"`
	// Seen is, per harness, the session and the last turn it saw.
	Seen map[agentwire.Provider]sessionMark `json:"seen,omitempty"`
	// Handoffs are the last runs that started with a handoff, oldest
	// first, at most maxHandoffRecords.
	Handoffs []handoffRecord `json:"handoffs,omitempty"`
}

// summary is the conversation as a hello or a conversation item states it.
func (m *convMeta) summary() agentwire.ConversationSummary {
	return agentwire.ConversationSummary{
		ID:                m.ID,
		CreatedAt:         m.CreatedAt,
		LastPromptAt:      m.LastPromptAt,
		Prompts:           m.Prompts,
		LastHarness:       m.LastHarness,
		LastModel:         m.LastModel,
		LastPromptPreview: m.LastPromptPreview,
	}
}

// transcripts keeps the conversations on disk, one directory per
// conversation under its root:
//
//	<id>/meta.json          convMeta
//	<id>/transcript.jsonl   the conversation's events, one JSON line each,
//	                        in their final form
//
// The transcript is the conversation: what a harness switch hands to the
// next harness. Conversations stay when the outbox is dropped.
type transcripts struct {
	root *os.Root
	log  *slog.Logger
}

// openTranscripts opens (making it when missing) the conversations
// directory.
func openTranscripts(dir string, log *slog.Logger) (*transcripts, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("conversations: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("conversations: %w", err)
	}
	return &transcripts{root: root, log: log}, nil
}

func (t *transcripts) close() error { return t.root.Close() }

// validConvID reports whether id is a conversation id: a lowercase
// hyphenated UUID, which is also a safe directory name.
func validConvID(id string) bool {
	u, err := uuid.Parse(id)
	return err == nil && u.String() == id
}

// load reads a conversation's meta. It returns fs.ErrNotExist (wrapped) for
// a conversation that is not on disk.
func (t *transcripts) load(id string) (*convMeta, error) {
	if !validConvID(id) {
		return nil, fmt.Errorf("conversation: %w", fs.ErrNotExist)
	}
	data, err := t.root.ReadFile(id + "/" + metaName)
	if err != nil {
		return nil, fmt.Errorf("conversation: %w", err)
	}
	var m convMeta
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("conversation: decode meta: %w", err)
	}
	if m.ID != id || m.CreatedAt.IsZero() {
		return nil, errors.New("conversation: meta does not describe this conversation")
	}
	return &m, nil
}

// exists reports whether the conversation is on disk.
func (t *transcripts) exists(id string) bool {
	_, err := t.load(id)
	return err == nil
}

// create makes the conversation's directory and meta; an existing one is
// returned as it is.
func (t *transcripts) create(id string, now time.Time) (*convMeta, error) {
	if m, err := t.load(id); err == nil {
		return m, nil
	}
	if !validConvID(id) {
		return nil, errors.New("conversation: not a conversation id")
	}
	if err := t.root.Mkdir(id, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("conversation: %w", err)
	}
	m := &convMeta{ID: id, CreatedAt: now.UTC()}
	if err := t.save(m); err != nil {
		return nil, err
	}
	return m, nil
}

// save replaces the conversation's meta atomically.
func (t *transcripts) save(m *convMeta) error {
	data, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("conversation: encode meta: %w", err)
	}
	return writeFileAtomic(t.root, m.ID+"/"+metaName, data)
}

// appendEvent adds an event in its final form to the conversation's
// transcript.
func (t *transcripts) appendEvent(ev *agentwire.SandboxEvent) error {
	if !validConvID(ev.ConversationID) {
		return errors.New("transcript: event without a conversation")
	}
	line, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("transcript: encode: %w", err)
	}
	if err := appendLine(t.root, ev.ConversationID+"/"+transcriptName, line); err != nil {
		return fmt.Errorf("transcript: %w", err)
	}
	return nil
}

// appendLine appends line and a newline to the file name under root,
// making it when missing. When the file does not end in a newline (a crash
// or a full disk cut its last line short) a newline goes first, so the new
// line is not glued onto the torn one and lost with it.
func appendLine(root *os.Root, name string, line []byte) error {
	f, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	buf := make([]byte, 0, len(line)+2)
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	if size := fi.Size(); size > 0 {
		last := make([]byte, 1)
		if _, err := f.ReadAt(last, size-1); err != nil {
			f.Close()
			return err
		}
		if last[0] != '\n' {
			buf = append(buf, '\n')
		}
	}
	buf = append(append(buf, line...), '\n')
	_, werr := f.Write(buf)
	return errors.Join(werr, f.Close())
}

// list returns the conversations on disk, the most recently prompted (or
// made) first, at most limit of them. A directory that is not a readable
// conversation is skipped.
func (t *transcripts) list(limit int) []agentwire.ConversationSummary {
	entries, err := fs.ReadDir(t.root.FS(), ".")
	if err != nil {
		t.log.Warn("agent conversations: cannot list", "err", err)
		return nil
	}
	var out []agentwire.ConversationSummary
	for _, e := range entries {
		if !e.IsDir() || !validConvID(e.Name()) {
			continue
		}
		m, err := t.load(e.Name())
		if err != nil {
			continue
		}
		s := m.summary()
		if s.Validate() != nil {
			continue
		}
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b agentwire.ConversationSummary) int {
		return cmp.Or(
			latest(b).Compare(latest(a)),
			strings.Compare(b.ID, a.ID),
		)
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// latest is when a conversation was last used: its last prompt, or its
// making.
func latest(s agentwire.ConversationSummary) time.Time {
	if s.LastPromptAt.IsZero() {
		return s.CreatedAt
	}
	return s.LastPromptAt
}

// preview is the prompt preview of a conversation: the prompt on one line,
// cut to [agentwire.PreviewChars] characters, valid UTF-8 without NUL.
func preview(prompt string) string {
	s := cleanText(prompt)
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= agentwire.PreviewChars {
		return s
	}
	n := 0
	for i := range s {
		if n == agentwire.PreviewChars-1 {
			return s[:i] + "…"
		}
		n++
	}
	return s
}
