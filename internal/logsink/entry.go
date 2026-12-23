package logsink

import (
	"bytes"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Limits that keep every accepted entry inside the store's own limits (one
// bad line rejects a whole push, so nothing bad may enter a batch).
const (
	// MaxLineBytes is the longest line Push sends; longer lines are cut at
	// this size on a UTF-8 boundary. The store's own limit is 256 KiB.
	MaxLineBytes = 200 << 10
	// MaxOutputEntryBytes is the most raw output bytes OutputEntries puts in
	// one entry. Replacing invalid UTF-8 can at most double a line, so a
	// piece of this size stays under MaxLineBytes.
	MaxOutputEntryBytes = 96 << 10

	maxLabels   = 32
	maxMeta     = 32
	maxNameLen  = 128
	maxValueLen = 1024
	// itemBytes is what one queued entry costs besides its strings: the item
	// struct (128 bytes, checked by a test) and slack for the encoded form
	// (JSON punctuation, the timestamp) and allocator rounding.
	itemBytes = 128 + 48
	// pairBytes is what one label or metadata pair costs besides its strings:
	// the two string headers.
	pairBytes = 32

	// fallbackLabelName and fallbackLabelValue are used when an entry has no
	// usable label: the store needs at least one.
	fallbackLabelName  = "job"
	fallbackLabelValue = "bbraft"
)

// Entry is one log line with its labels and structured metadata.
//
// Labels name the stream: keep them few and with few values. Ids belong in
// Meta. Push repairs what the store would reject:
//   - names become valid names;
//   - invalid UTF-8 is replaced by U+FFFD;
//   - a long line, label value or metadata value is cut;
//   - an entry with no usable label (none given, or every name invalid or
//     value empty) gets job="bbraft", because the store needs at least one;
//   - a zero Time becomes the time of the push.
type Entry struct {
	// Time of the event. The store keeps microseconds.
	Time time.Time
	// Labels name the stream, for example {"service_name": "bbraft-server"}.
	Labels map[string]string
	// Meta is structured metadata, stored per line and not indexed.
	Meta map[string]string
	// Line is the log line.
	Line string
}

// kv is one sanitized name and value.
type kv struct{ k, v string }

// item is an Entry after sanitizing, in the form the queue and the encoder use.
type item struct {
	seq    uint64
	pushed time.Time // when Push accepted it, for the 1 s batch timer
	ts     int64     // Unix nanoseconds
	stream string    // identity of the sorted label set
	labels []kv      // sorted by name
	meta   []kv      // sorted by name
	line   string
	cost   int64
}

var (
	minTime = time.Unix(0, 1)
	maxTime = time.Unix(0, 1<<62)
)

// labelCache lets Push reuse the sanitized labels of consecutive entries that
// share the same label set, which is the normal case for a chunk of output.
type labelCache struct {
	raw    map[string]string
	labels []kv
	stream string
	cost   int64
}

func (c *labelCache) get(raw map[string]string) ([]kv, string, int64) {
	if c.labels != nil && maps.Equal(raw, c.raw) {
		return c.labels, c.stream, c.cost
	}
	labels := sanitizePairs(raw, maxLabels, true)
	if len(labels) == 0 {
		labels = []kv{{fallbackLabelName, fallbackLabelValue}}
	}
	var sb strings.Builder
	var cost int64
	for _, l := range labels {
		sb.WriteString(l.k)
		sb.WriteByte(0)
		sb.WriteString(l.v)
		sb.WriteByte(0xff)
		cost += int64(len(l.k) + len(l.v) + pairBytes)
	}
	c.raw = maps.Clone(raw)
	c.labels, c.stream, c.cost = labels, sb.String(), cost
	return c.labels, c.stream, c.cost
}

// normalize turns an Entry into an item. now stands for a zero or
// unrepresentable Time.
func normalize(e Entry, now time.Time, lc *labelCache) item {
	labels, stream, lcost := lc.get(e.Labels)
	meta := sanitizePairs(e.Meta, maxMeta, false)
	line := cleanString(e.Line, MaxLineBytes)
	t := e.Time
	if t.IsZero() || t.Before(minTime) || t.After(maxTime) {
		t = now
	}
	// The label set is shared between entries but counted for each, so the
	// bound holds when it is not.
	cost := int64(len(line)) + lcost + itemBytes
	for _, m := range meta {
		cost += int64(len(m.k) + len(m.v) + pairBytes)
	}
	return item{
		pushed: now,
		ts:     t.UnixNano(),
		stream: stream,
		labels: labels,
		meta:   meta,
		line:   line,
		cost:   cost,
	}
}

// sanitizePairs returns the pairs of m with valid names, valid UTF-8 values
// cut to maxValueLen, sorted by name, at most limit of them. Two names that
// become equal keep the first value (in sorted original order). When
// dropEmpty is set, empty values are left out, as the store does for labels.
func sanitizePairs(m map[string]string, limit int, dropEmpty bool) []kv {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]kv, 0, min(len(keys), limit))
	for _, k := range keys {
		v := strings.Clone(cleanString(m[k], maxValueLen)) // do not alias the caller's memory
		if dropEmpty && v == "" {
			continue
		}
		name, ok := sanitizeName(k)
		if !ok {
			continue
		}
		out = append(out, kv{name, v})
	}
	slices.SortStableFunc(out, func(a, b kv) int { return strings.Compare(a.k, b.k) })
	out = slices.CompactFunc(out, func(a, b kv) bool { return a.k == b.k })
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

// sanitizeName maps s onto [a-zA-Z_][a-zA-Z0-9_]*. It reports false when
// nothing is left.
func sanitizeName(s string) (string, bool) {
	if s == "" {
		return "", false
	}
	b := make([]byte, 0, min(len(s)+1, maxNameLen))
	for i := 0; i < len(s) && len(b) < maxNameLen; i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case c >= '0' && c <= '9':
			if len(b) == 0 {
				b = append(b, '_')
			}
		default:
			c = '_'
		}
		b = append(b, c)
	}
	return string(b), true
}

// cleanString replaces invalid UTF-8 with U+FFFD and cuts the result to at
// most limit bytes without splitting a sequence.
func cleanString(s string, limit int) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "�")
	}
	if len(s) > limit {
		// Clone: a plain slice would keep the whole original alive.
		s = strings.Clone(s[:cutPoint(s, limit)])
	}
	return s
}

// cutPoint returns the largest n <= limit at which s can be cut without
// splitting a UTF-8 sequence.
func cutPoint(s string, limit int) int {
	n := min(limit, len(s))
	for n > 0 && n < len(s) && !utf8.RuneStart(s[n]) {
		n--
	}
	return n
}

// OutputChunk is a piece of one command's output stream, as the collector
// stores it.
type OutputChunk struct {
	// Labels name the stream (see Entry).
	Labels map[string]string
	// Meta is added to every entry, for example the sandbox id.
	Meta map[string]string
	// CommandID, Stream ("stdout" or "stderr") and the offset of each line
	// become structured metadata: equal lines stay apart, a repeated chunk
	// is stored once.
	CommandID string
	Stream    string
	// Offset is the raw byte offset in the stream of Data[0].
	Offset uint64
	// Data is the raw output.
	Data []byte
	// At is the time of the chunk. A repeated chunk collapses in the store
	// only when At is the same each time; a zero At is the time of the push.
	At time.Time
}

// OutputEntries splits raw command output into entries: one per line, the
// newline dropped, lines longer than MaxOutputEntryBytes cut on a UTF-8
// boundary. Each entry carries command_id, stream and offset (the raw offset
// of its first byte) as metadata. Invalid UTF-8 is replaced when the entry is
// pushed, so the copy in the store is for reading, not byte-exact.
//
// A repeated chunk collapses in the store only with the same boundaries: a
// line cut by the end of a chunk is two entries (the second begins at its own
// offset), so the same bytes split elsewhere give different rows.
func OutputEntries(c OutputChunk) []Entry {
	var out []Entry
	pos := 0
	for pos < len(c.Data) {
		lineEnd, next := len(c.Data), len(c.Data)
		if i := bytes.IndexByte(c.Data[pos:], '\n'); i >= 0 {
			lineEnd, next = pos+i, pos+i+1
		}
		// A non-empty line is split into pieces; an empty line is one entry.
		start := pos
		for {
			end := min(lineEnd, start+MaxOutputEntryBytes)
			for back := 0; end < lineEnd && end > start && !utf8.RuneStart(c.Data[end]) && back < utf8.UTFMax-1; back++ {
				end--
			}
			out = append(out, c.entry(start, end))
			start = end
			if start >= lineEnd {
				break
			}
		}
		pos = next
	}
	return out
}

func (c OutputChunk) entry(start, end int) Entry {
	meta := maps.Clone(c.Meta)
	if meta == nil {
		meta = make(map[string]string, 3)
	}
	meta["command_id"] = c.CommandID
	meta["stream"] = c.Stream
	meta["offset"] = strconv.FormatUint(c.Offset+uint64(start), 10)
	return Entry{Time: c.At, Labels: c.Labels, Meta: meta, Line: string(c.Data[start:end])}
}
