package aiproxy

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"encoding/json/v2"
	"errors"
	"io"
	"strings"

	"github.com/klauspost/compress/zstd"
)

// Bounds of the usage parsers. Past one, the parser stops and the request's
// counts are lost; the stream itself is never touched.
const (
	// maxParsedBody is the most of a non-streamed answer, or of a compressed
	// one, the parser keeps.
	maxParsedBody = 8 << 20
	// maxEventData is the most data one SSE event may carry: a Responses
	// response.completed event repeats the whole answer.
	maxEventData = 8 << 20
	// maxDecodedBody bounds a compressed answer once decoded.
	maxDecodedBody = 32 << 20
)

// counts are what a parser found: the model the response reported and the
// tokens in the proxy's mapping (Usage). nil is not reported.
type counts struct {
	model                                string
	input, output, cacheRead, cacheWrite *int64
}

// shapeParser reads one wire shape: events of a stream, or a whole body.
type shapeParser interface {
	// event reads the data of one SSE event.
	event(data []byte, c *counts) error
	// body reads a whole non-streamed answer.
	body(data []byte, c *counts) error
}

// usageParser is the copy of a response the proxy reads usage from. Write
// never fails and never panics: a parser that meets anything it cannot read
// stops for good and its counts are dropped.
type usageParser struct {
	shape  shapeParser
	stream bool
	// buffered: the parser keeps the bytes and reads them at the end (a
	// non-streamed answer, or a compressed one).
	buffered bool
	encoding string
	buf      []byte
	// line is the SSE line being read; data the current event's data.
	line, data []byte
	// cr: the last write ended in CR, whose LF may start the next.
	cr   bool
	dead bool
	c    counts
}

// newUsageParser returns the parser of a response of wire w, or nil when the
// wire shape carries no usage. stream says the response is an event stream;
// encoding is its Content-Encoding.
func newUsageParser(w wire, stream bool, encoding string) *usageParser {
	var shape shapeParser
	switch w {
	case wireMessages:
		shape = anthropicParser{}
	case wireChat:
		shape = chatParser{}
	case wireResponses:
		shape = responsesParser{}
	default:
		return nil
	}
	encoding = strings.ToLower(strings.TrimSpace(encoding))
	if encoding == "identity" {
		encoding = ""
	}
	return &usageParser{shape: shape, stream: stream, encoding: encoding, buffered: !stream || encoding != ""}
}

// Write feeds a copy of response bytes. It always reports len(p) and nil.
func (u *usageParser) Write(p []byte) (int, error) {
	if u == nil || u.dead {
		return len(p), nil
	}
	defer u.stopOnPanic()
	if u.buffered {
		if len(u.buf)+len(p) > maxParsedBody {
			u.stop()
			return len(p), nil
		}
		u.buf = append(u.buf, p...)
		return len(p), nil
	}
	u.feedSSE(p)
	return len(p), nil
}

// result returns the counts once the response ended, and false when the
// parser stopped.
func (u *usageParser) result() (c counts, ok bool) {
	if u == nil || u.dead {
		return counts{}, false
	}
	defer func() {
		if recover() != nil {
			u.stop()
			c, ok = counts{}, false
		}
	}()
	if u.buffered {
		data := u.buf
		if u.encoding != "" {
			decoded, err := decode(u.encoding, data)
			if err != nil {
				return counts{}, false
			}
			data = decoded
		}
		if u.stream {
			u.feedSSE(data)
			u.feedSSE([]byte("\n\n")) // a last event without its blank line
		} else if err := u.shape.body(data, &u.c); err != nil {
			return counts{}, false
		}
	} else {
		u.feedSSE([]byte("\n\n"))
	}
	if u.dead {
		return counts{}, false
	}
	return u.c, true
}

// stopOnPanic stops the parser after a panic in it. It must be deferred.
func (u *usageParser) stopOnPanic() {
	if recover() != nil {
		u.stop()
	}
}

// stop drops the parser's state for good.
func (u *usageParser) stop() {
	u.dead = true
	u.buf, u.line, u.data = nil, nil, nil
}

// feedSSE reads event stream bytes: lines end in LF, CRLF or CR; a data line
// adds to the event; a blank line ends it. Other fields are not needed: both
// Anthropic and Responses events carry their type in the data.
func (u *usageParser) feedSSE(p []byte) {
	if u.cr && len(p) > 0 && p[0] == '\n' {
		p = p[1:] // the LF of a CR LF split between two writes
	}
	u.cr = false
	for len(p) > 0 && !u.dead {
		i := bytes.IndexAny(p, "\r\n")
		if i < 0 {
			i = len(p)
		}
		if len(u.line)+i > maxEventData {
			u.stop()
			return
		}
		u.line = append(u.line, p[:i]...)
		if i == len(p) {
			return
		}
		if p[i] == '\r' {
			if i+1 == len(p) {
				u.cr = true
			} else if p[i+1] == '\n' {
				i++
			}
		}
		p = p[i+1:]
		u.line1(u.line)
		u.line = u.line[:0]
	}
}

// line1 reads one complete line.
func (u *usageParser) line1(line []byte) {
	if len(line) == 0 {
		if len(u.data) > 0 {
			data := u.data
			u.data = u.data[:0]
			if string(data) != "[DONE]" {
				// An event that does not read is skipped: one odd event
				// (a ping, a provider extension) loses nothing else.
				_ = u.shape.event(data, &u.c)
			}
		}
		return
	}
	rest, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok {
		return
	}
	rest, _ = bytes.CutPrefix(rest, []byte(" "))
	if len(u.data)+len(rest)+1 > maxEventData {
		u.stop()
		return
	}
	if len(u.data) > 0 {
		u.data = append(u.data, '\n')
	}
	u.data = append(u.data, rest...)
}

// decode undoes a Content-Encoding the parser reads: gzip, deflate and zstd.
// Anything else (br) is an error: the counts of that answer are lost.
func decode(encoding string, data []byte) ([]byte, error) {
	var r io.Reader
	switch encoding {
	case "gzip", "x-gzip":
		zr, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		r = zr
	case "deflate":
		// HTTP's deflate is zlib; some servers send raw deflate.
		if zr, err := zlib.NewReader(bytes.NewReader(data)); err == nil {
			r = zr
		} else {
			r = flate.NewReader(bytes.NewReader(data))
		}
	case "zstd":
		zr, err := zstd.NewReader(bytes.NewReader(data), zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxDecodedBody))
		if err != nil {
			return nil, err
		}
		defer zr.Close()
		r = zr
	default:
		return nil, errUnknownEncoding
	}
	out, err := io.ReadAll(io.LimitReader(r, maxDecodedBody+1))
	if err != nil {
		return nil, err
	}
	if len(out) > maxDecodedBody {
		return nil, errUnknownEncoding
	}
	return out, nil
}

// errUnknownEncoding is an answer the parser cannot decode.
var errUnknownEncoding = errors.New("aiproxy: an encoding the usage parser does not read")

// setCount sets *dst to v when v is reported and not negative.
func setCount(dst **int64, v *int64) {
	if v != nil && *v >= 0 {
		*dst = new(*v)
	}
}

// Anthropic Messages.

type anthropicUsage struct {
	InputTokens   *int64 `json:"input_tokens"`
	OutputTokens  *int64 `json:"output_tokens"`
	CacheCreation *int64 `json:"cache_creation_input_tokens"`
	CacheRead     *int64 `json:"cache_read_input_tokens"`
}

type anthropicMessage struct {
	Model string          `json:"model"`
	Usage *anthropicUsage `json:"usage"`
}

type anthropicEvent struct {
	Type    string            `json:"type"`
	Message *anthropicMessage `json:"message"`
	Usage   *anthropicUsage   `json:"usage"`
}

// anthropicParser reads Anthropic Messages: message_start carries the model
// and the input and cache counts; message_delta's usage is cumulative, so
// the last value of each field wins (it may restate input and cache).
type anthropicParser struct{}

func (anthropicParser) apply(u *anthropicUsage, c *counts) {
	if u == nil {
		return
	}
	setCount(&c.input, u.InputTokens)
	setCount(&c.output, u.OutputTokens)
	setCount(&c.cacheRead, u.CacheRead)
	setCount(&c.cacheWrite, u.CacheCreation)
}

func (p anthropicParser) event(data []byte, c *counts) error {
	var ev anthropicEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return err
	}
	switch ev.Type {
	case "message_start":
		if ev.Message != nil {
			if ev.Message.Model != "" {
				c.model = ev.Message.Model
			}
			p.apply(ev.Message.Usage, c)
		}
	case "message_delta":
		p.apply(ev.Usage, c)
	}
	return nil
}

func (p anthropicParser) body(data []byte, c *counts) error {
	var m anthropicMessage
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	c.model = m.Model
	p.apply(m.Usage, c)
	return nil
}

// OpenAI Chat Completions.

type chatUsage struct {
	PromptTokens        *int64 `json:"prompt_tokens"`
	CompletionTokens    *int64 `json:"completion_tokens"`
	PromptTokensDetails *struct {
		CachedTokens     *int64 `json:"cached_tokens"`
		CacheWriteTokens *int64 `json:"cache_write_tokens"`
	} `json:"prompt_tokens_details"`
	// PromptCacheHitTokens is DeepSeek's count of cached input.
	PromptCacheHitTokens *int64 `json:"prompt_cache_hit_tokens"`
}

type chatChunk struct {
	Model string     `json:"model"`
	Usage *chatUsage `json:"usage"`
}

// chatParser reads Chat Completions: the usage of the last chunk that has
// one (the extra chunk before [DONE] with include_usage), or of the body.
type chatParser struct{}

// openaiCounts maps OpenAI's counts, whose input includes the cached
// tokens, to the proxy's: input is what is left after the cache read and
// written.
func openaiCounts(prompt, output, cached, written *int64, c *counts) {
	*c = counts{model: c.model}
	setCount(&c.output, output)
	setCount(&c.cacheRead, cached)
	setCount(&c.cacheWrite, written)
	if prompt == nil || *prompt < 0 {
		return
	}
	input := *prompt
	if c.cacheRead != nil {
		input -= *c.cacheRead
	}
	if c.cacheWrite != nil {
		input -= *c.cacheWrite
	}
	c.input = new(max(input, 0))
}

func (chatParser) apply(ch chatChunk, c *counts) {
	if ch.Model != "" {
		c.model = ch.Model
	}
	u := ch.Usage
	if u == nil {
		return
	}
	var cached, written *int64
	if d := u.PromptTokensDetails; d != nil {
		cached, written = d.CachedTokens, d.CacheWriteTokens
	}
	if cached == nil {
		cached = u.PromptCacheHitTokens
	}
	openaiCounts(u.PromptTokens, u.CompletionTokens, cached, written, c)
}

func (p chatParser) event(data []byte, c *counts) error {
	var ch chatChunk
	if err := json.Unmarshal(data, &ch); err != nil {
		return err
	}
	p.apply(ch, c)
	return nil
}

func (p chatParser) body(data []byte, c *counts) error { return p.event(data, c) }

// OpenAI Responses.

type responsesUsage struct {
	InputTokens        *int64 `json:"input_tokens"`
	OutputTokens       *int64 `json:"output_tokens"`
	InputTokensDetails *struct {
		CachedTokens *int64 `json:"cached_tokens"`
	} `json:"input_tokens_details"`
}

type responsesObject struct {
	Model string          `json:"model"`
	Usage *responsesUsage `json:"usage"`
}

type responsesEvent struct {
	Type     string           `json:"type"`
	Response *responsesObject `json:"response"`
}

// responsesParser reads Responses: the usage of response.completed,
// response.incomplete or response.failed, or of the body.
type responsesParser struct{}

func (responsesParser) apply(o *responsesObject, c *counts) {
	if o == nil {
		return
	}
	if o.Model != "" {
		c.model = o.Model
	}
	u := o.Usage
	if u == nil {
		return
	}
	var cached *int64
	if d := u.InputTokensDetails; d != nil {
		cached = d.CachedTokens
	}
	openaiCounts(u.InputTokens, u.OutputTokens, cached, nil, c)
}

func (p responsesParser) event(data []byte, c *counts) error {
	var ev responsesEvent
	if err := json.Unmarshal(data, &ev); err != nil {
		return err
	}
	switch ev.Type {
	case "response.completed", "response.incomplete", "response.failed":
		p.apply(ev.Response, c)
	case "response.created", "response.in_progress":
		if ev.Response != nil && ev.Response.Model != "" {
			c.model = ev.Response.Model
		}
	}
	return nil
}

func (p responsesParser) body(data []byte, c *counts) error {
	var o responsesObject
	if err := json.Unmarshal(data, &o); err != nil {
		return err
	}
	p.apply(&o, c)
	return nil
}
