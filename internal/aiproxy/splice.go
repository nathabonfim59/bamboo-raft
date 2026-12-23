package aiproxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"io"
	"slices"
)

// errNotObject is a body that is not exactly one JSON object.
var errNotObject = errors.New("aiproxy: the body is not one JSON object")

// member is one member of a scanned object: its name and the byte range of
// its value in the scanned input.
type member struct {
	name       string
	start, end int
}

// object is a scanned JSON object: the offsets of its braces and its
// members, in order.
type object struct {
	open, close int
	members     []member
}

// lookup returns the member of the name. Names are unique: the scan refuses
// duplicates.
func (o object) lookup(name string) (member, bool) {
	i := slices.IndexFunc(o.members, func(m member) bool { return m.name == name })
	if i < 0 {
		return member{}, false
	}
	return o.members[i], true
}

// scanObject scans b, which must be exactly one JSON object (whitespace
// around it allowed), and returns the offsets of its top-level members. It
// decodes nothing below them and changes nothing: the offsets point into b.
// Invalid JSON, invalid UTF-8, duplicate names or anything after the object
// is [errNotObject].
func scanObject(b []byte) (object, error) {
	d := jsontext.NewDecoder(bytes.NewReader(b))
	tok, err := d.ReadToken()
	if err != nil || tok.Kind() != '{' {
		return object{}, errNotObject
	}
	o := object{open: int(d.InputOffset()) - 1}
	for {
		if d.PeekKind() == '}' {
			if _, err := d.ReadToken(); err != nil {
				return object{}, errNotObject
			}
			o.close = int(d.InputOffset()) - 1
			break
		}
		tok, err := d.ReadToken()
		if err != nil || tok.Kind() != '"' {
			return object{}, errNotObject
		}
		// A Token is void after the next call of the decoder: the name is
		// taken now.
		name := tok.String()
		v, err := d.ReadValue()
		if err != nil {
			return object{}, errNotObject
		}
		end := int(d.InputOffset())
		o.members = append(o.members, member{name: name, start: end - len(v), end: end})
	}
	if _, err := d.ReadToken(); err != io.EOF {
		return object{}, errNotObject
	}
	return o, nil
}

// edit replaces b[start:end] with text; start == end inserts.
type edit struct {
	start, end int
	text       []byte
}

// applyEdits returns b with the edits made. Edits do not overlap (an insert
// may sit at the end of a replaced range); b is not changed.
func applyEdits(b []byte, edits []edit) []byte {
	slices.SortStableFunc(edits, func(x, y edit) int { return x.start - y.start })
	n := len(b)
	for _, e := range edits {
		n += len(e.text) - (e.end - e.start)
	}
	out := make([]byte, 0, n)
	at := 0
	for _, e := range edits {
		out = append(out, b[at:e.start]...)
		out = append(out, e.text...)
		at = e.end
	}
	return append(out, b[at:]...)
}

// newMember renders "name":value. name needs no escaping.
func newMember(name string, value []byte) []byte {
	m := make([]byte, 0, len(name)+len(value)+3)
	m = append(m, '"')
	m = append(m, name...)
	m = append(m, '"', ':')
	return append(m, value...)
}

// appendMembers returns the edit that adds members, in order, after the last
// member of o (just after the opening brace when o is empty): every byte of
// the object, the whitespace before the closing brace included, keeps its
// place, and the members are written as one insert so that their order is
// fixed.
func appendMembers(o object, members [][]byte) edit {
	at := o.open + 1
	if len(o.members) > 0 {
		at = o.members[len(o.members)-1].end
	}
	var text []byte
	for i, m := range members {
		if i > 0 || len(o.members) > 0 {
			text = append(text, ',')
		}
		text = append(text, m...)
	}
	return edit{start: at, end: at, text: text}
}

// spliceIncludeUsage makes stream_options.include_usage true in a streamed
// Chat Completions request: it returns the edits inside the body, and the
// member to add at the top level when stream_options is absent. It does
// nothing when the request is not a stream (stream is not literally true),
// when include_usage is already true, or when stream_options is something
// other than an object or null.
func spliceIncludeUsage(b []byte, o object) (edits []edit, add []byte) {
	stream, ok := o.lookup("stream")
	if !ok || string(b[stream.start:stream.end]) != "true" {
		return nil, nil
	}
	opts, ok := o.lookup("stream_options")
	if !ok {
		return nil, newMember("stream_options", []byte(`{"include_usage":true}`))
	}
	raw := b[opts.start:opts.end]
	if string(raw) == "null" {
		return []edit{{start: opts.start, end: opts.end, text: []byte(`{"include_usage":true}`)}}, nil
	}
	if raw[0] != '{' {
		return nil, nil // not ours to fix: the provider answers it
	}
	inner, err := scanObject(raw)
	if err != nil {
		return nil, nil
	}
	iu, ok := inner.lookup("include_usage")
	if !ok {
		e := appendMembers(inner, [][]byte{newMember("include_usage", []byte("true"))})
		e.start += opts.start
		e.end += opts.start
		return []edit{e}, nil
	}
	if string(raw[iu.start:iu.end]) == "true" {
		return nil, nil
	}
	return []edit{{start: opts.start + iu.start, end: opts.start + iu.end, text: []byte("true")}}, nil
}

// promptCacheKeyPrefix starts every prompt_cache_key the proxy makes, so that
// one is told apart from a client's own.
const promptCacheKeyPrefix = "bbr1_"

// promptCacheKey is the prompt_cache_key of a sandbox's requests: a hash of
// the sandbox id and the client's session header (empty when it sent none),
// so that one sandbox's conversations share the provider's cache routing and
// two sandboxes never do. It holds no secret and no raw id: SHA-256 under a
// fixed label, 128 bits of it in base64url.
func promptCacheKey(sandbox, session string) string {
	h := sha256.New()
	h.Write([]byte("bamboo-raft aiproxy prompt_cache_key v1\x00"))
	h.Write([]byte(sandbox))
	h.Write([]byte{0})
	h.Write([]byte(session))
	return promptCacheKeyPrefix + base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

// splicePromptCacheKey returns the member that adds prompt_cache_key, and
// nil when the request has the member (whatever its value, null included).
func splicePromptCacheKey(o object, key string) []byte {
	if _, ok := o.lookup("prompt_cache_key"); ok {
		return nil
	}
	return newMember("prompt_cache_key", []byte(`"`+key+`"`))
}

// requestModel returns the top-level model of a request body when it is a
// JSON string, and "" otherwise.
func requestModel(b []byte, o object) string {
	m, ok := o.lookup("model")
	if !ok || b[m.start] != '"' {
		return ""
	}
	v, err := jsontext.AppendUnquote(nil, b[m.start:m.end])
	if err != nil {
		return ""
	}
	return string(v)
}
