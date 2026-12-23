package computeruse

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"slices"
	"sync"
)

// JSON-RPC 2.0 error codes.
const (
	rpcParseError     = -32700
	rpcInvalidRequest = -32600
	rpcMethodNotFound = -32601
	rpcInvalidParams  = -32602
)

const (
	// maxLine is the largest message the server reads; a longer line is
	// answered with a parse error and skipped.
	maxLine = 4 << 20
	// maxInFlight bounds the requests handled at once; a client that sends
	// more waits (the reader stops reading).
	maxInFlight = 8
	// latestProtocol is the MCP revision the server speaks when the client
	// asks for one it does not know.
	latestProtocol = "2025-06-18"
)

// protocolVersions are the MCP revisions whose stdio and tools parts the
// server implements; a client asking for one of them gets it back.
var protocolVersions = []string{"2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25"}

// rpcRequest is one message from the client. A message without an id is a
// notification and is never answered.
type rpcRequest struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id,omitempty"`
	Method  *string        `json:"method"`
	Params  jsontext.Value `json:"params,omitempty"`
}

// rpcResponse is one answer. Exactly one of Result and Error is set.
type rpcResponse struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	// omitzero, not omitempty: an empty object ({} for ping) is a result
	// and must be sent; only an absent one is left out.
	Result jsontext.Value `json:"result,omitzero"`
	Error  *rpcError      `json:"error,omitzero"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// serveConn is one stdio session: the shared writer and the requests in
// flight, for cancellation.
type serveConn struct {
	srv *Server
	out io.Writer

	wmu sync.Mutex // serializes writes: one message per line

	mu       sync.Mutex
	inflight map[string]context.CancelFunc // by the id's raw JSON
}

// Serve speaks MCP on in and out until in ends (EOF: the client went away)
// or ctx is done. Requests are handled concurrently, up to a bound; tool
// calls run one at a time. It returns nil at EOF, once the requests in
// flight are answered.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	// At the end of the input the requests in flight finish and are answered
	// (each is bounded); ctx ending (a signal) cancels them.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	defer wg.Wait()
	c := &serveConn{srv: s, out: out, inflight: map[string]context.CancelFunc{}}
	slots := make(chan struct{}, maxInFlight)
	br := bufio.NewReaderSize(in, 64<<10)
	for {
		line, tooLong, err := readLine(br)
		if len(bytes.TrimSpace(line)) > 0 || tooLong {
			if tooLong {
				c.write(rpcResponse{ID: jsontext.Value("null"), Error: &rpcError{rpcParseError, "message is over 4 MiB"}})
			} else {
				select {
				case slots <- struct{}{}:
				case <-ctx.Done():
					return nil
				}
				wg.Go(func() {
					defer func() { <-slots }()
					c.handle(ctx, line)
				})
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
		if ctx.Err() != nil {
			return nil
		}
	}
}

// readLine reads one newline-terminated line (the newline dropped). A line
// over maxLine is read to its end and reported as tooLong without its bytes.
func readLine(br *bufio.Reader) (line []byte, tooLong bool, err error) {
	for {
		chunk, err := br.ReadSlice('\n')
		if !tooLong {
			if len(line)+len(chunk) > maxLine+1 {
				tooLong, line = true, nil
			} else {
				line = append(line, chunk...)
			}
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		line = bytes.TrimSuffix(bytes.TrimSuffix(line, []byte("\n")), []byte("\r"))
		return line, tooLong, err
	}
}

// write sends one message. A write error means the client is gone; the
// next read ends the session.
func (c *serveConn) write(r rpcResponse) {
	r.JSONRPC = "2.0"
	b, err := json.Marshal(r)
	if err != nil {
		b, _ = json.Marshal(rpcResponse{JSONRPC: "2.0", ID: r.ID, Error: &rpcError{-32603, "the answer could not be encoded"}})
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, _ = c.out.Write(append(b, '\n'))
}

// validID reports whether raw is a JSON-RPC id the server answers to: a
// string or a number.
func validID(raw jsontext.Value) bool {
	switch raw.Kind() {
	case '"', '0':
		return true
	}
	return false
}

// handle answers one message.
func (c *serveConn) handle(ctx context.Context, line []byte) {
	var req rpcRequest
	if err := json.Unmarshal(line, &req); err != nil {
		if jsontext.Value(line).IsValid() {
			// Valid JSON that is not a request object (a batch, a scalar).
			c.write(rpcResponse{ID: jsontext.Value("null"), Error: &rpcError{rpcInvalidRequest, "not a JSON-RPC request object"}})
			return
		}
		c.write(rpcResponse{ID: jsontext.Value("null"), Error: &rpcError{rpcParseError, "not valid JSON"}})
		return
	}
	notification := len(req.ID) == 0
	if notification {
		// Notifications are never answered, malformed or not.
		if req.Method != nil && *req.Method == "notifications/cancelled" {
			c.cancel(req.Params)
		}
		return
	}
	if !validID(req.ID) || req.JSONRPC != "2.0" || req.Method == nil {
		id := req.ID
		if !validID(id) {
			id = jsontext.Value("null")
		}
		c.write(rpcResponse{ID: id, Error: &rpcError{rpcInvalidRequest, "not a JSON-RPC 2.0 request"}})
		return
	}
	key := string(req.ID)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c.mu.Lock()
	c.inflight[key] = cancel
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.inflight, key)
		c.mu.Unlock()
	}()

	result, rerr := c.dispatch(ctx, *req.Method, req.Params)
	if rerr != nil {
		c.write(rpcResponse{ID: req.ID, Error: rerr})
		return
	}
	b, err := json.Marshal(result)
	if err != nil {
		c.write(rpcResponse{ID: req.ID, Error: &rpcError{-32603, "the result could not be encoded"}})
		return
	}
	c.write(rpcResponse{ID: req.ID, Result: b})
}

// cancel ends the request a notifications/cancelled names, if it is still
// running. Its answer is still sent (the spec allows either).
func (c *serveConn) cancel(params jsontext.Value) {
	var p struct {
		RequestID jsontext.Value `json:"requestId"`
	}
	if json.Unmarshal(params, &p) != nil || !validID(p.RequestID) {
		return
	}
	c.mu.Lock()
	cancel := c.inflight[string(p.RequestID)]
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// dispatch runs one method.
func (c *serveConn) dispatch(ctx context.Context, method string, params jsontext.Value) (any, *rpcError) {
	switch method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		_ = json.Unmarshal(params, &p)
		v := latestProtocol
		if slices.Contains(protocolVersions, p.ProtocolVersion) {
			v = p.ProtocolVersion
		}
		return map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "computer", "version": c.srv.version},
			"instructions":    serverInstructions,
		}, nil
	case "ping":
		return struct{}{}, nil
	case "tools/list":
		return map[string]any{"tools": toolList()}, nil
	case "tools/call":
		var p struct {
			Name      string         `json:"name"`
			Arguments jsontext.Value `json:"arguments"`
		}
		if err := json.Unmarshal(params, &p); err != nil || p.Name == "" {
			return nil, &rpcError{rpcInvalidParams, "tools/call needs a tool name"}
		}
		t, ok := toolByName(p.Name)
		if !ok {
			return nil, &rpcError{rpcInvalidParams, "unknown tool: " + truncate(p.Name, 64)}
		}
		return c.srv.callTool(ctx, t, p.Arguments), nil
	}
	return nil, &rpcError{rpcMethodNotFound, "method not found"}
}

// serverInstructions is what the server tells the model about itself.
const serverInstructions = "Tools for the sandbox's Linux desktop (display :0). " +
	"Every coordinate is in the space of the screenshots these tools return (get_screen_size gives its size); " +
	"take a screenshot with get_desktop_state before you point at something. " +
	"Browser tools drive Chromium over its debugging port and start it when needed."
