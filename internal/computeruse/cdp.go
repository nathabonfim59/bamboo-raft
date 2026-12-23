package computeruse

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// cdpTarget is one entry of Chromium's /json/list.
type cdpTarget struct {
	ID    string `json:"id"`
	Type  string `json:"type"`
	Title string `json:"title"`
	URL   string `json:"url"`
	WS    string `json:"webSocketDebuggerUrl"`
}

// maxCDPList bounds the /json answers.
const maxCDPList = 1 << 20

// cdpHTTP returns a client that reaches only the configured debugging
// address: no proxy, no redirect, whatever the URL says.
func (s *Server) cdpHTTP() *http.Client {
	var d net.Dialer
	addr := s.cfg.CDPAddr
	return &http.Client{
		Transport: &http.Transport{
			Proxy: nil,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return d.DialContext(ctx, "tcp", addr)
			},
			DisableCompression: true,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       5 * time.Second,
	}
}

// cdpJSON sends method to /json/<path> and decodes the answer into v.
func (s *Server) cdpJSON(ctx context.Context, method, path string, v any) error {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+s.cfg.CDPAddr+path, nil)
	if err != nil {
		return err
	}
	resp, err := s.cdpHTTP().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxCDPList+1))
	if err != nil {
		return err
	}
	if len(data) > maxCDPList {
		return errors.New("the DevTools answer is too large")
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("DevTools %s answered %d", path, resp.StatusCode)
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("DevTools %s: %w", path, err)
	}
	return nil
}

// checkDebuggerURL accepts only a DevTools WebSocket URL on the configured
// loopback address: scheme ws, host 127.0.0.1 or ::1 (an IP literal), the
// configured port, a /devtools/ path and nothing else. It returns the
// address to dial and the request path.
func checkDebuggerURL(raw, cdpAddr string) (addr, path string, err error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", "", errors.New("the DevTools WebSocket URL does not parse")
	}
	_, wantPort, _ := net.SplitHostPort(cdpAddr)
	switch {
	case u.Scheme != "ws":
		return "", "", errors.New("the DevTools WebSocket URL is not ws://")
	case u.User != nil || u.Fragment != "" || u.Opaque != "":
		return "", "", errors.New("the DevTools WebSocket URL has extra parts")
	case !isLoopbackHost(u.Hostname()):
		return "", "", errors.New("the DevTools WebSocket URL does not point at 127.0.0.1 or ::1")
	case u.Port() != wantPort:
		return "", "", errors.New("the DevTools WebSocket URL is on another port")
	case !strings.HasPrefix(u.EscapedPath(), "/devtools/"):
		return "", "", errors.New("the DevTools WebSocket URL is not a /devtools/ path")
	}
	return net.JoinHostPort(u.Hostname(), u.Port()), u.RequestURI(), nil
}

// pages lists Chromium's page targets, starting Chromium when nothing
// listens on the debugging address.
func (s *Server) pages(ctx context.Context) ([]cdpTarget, error) {
	var ts []cdpTarget
	err := s.cdpJSON(ctx, http.MethodGet, "/json/list", &ts)
	if err != nil && errors.Is(err, syscall.ECONNREFUSED) {
		if err := s.startChromium(ctx); err != nil {
			return nil, err
		}
		err = s.waitCDP(ctx, &ts)
	}
	if err != nil {
		return nil, fmt.Errorf("the debugging port of Chromium: %w", err)
	}
	var pages []cdpTarget
	for _, t := range ts {
		if t.Type == "page" {
			pages = append(pages, t)
		}
	}
	return pages, nil
}

// waitCDP polls /json/list until Chromium answers, bounded by
// cfg.BrowserWait.
func (s *Server) waitCDP(ctx context.Context, ts *[]cdpTarget) error {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.BrowserWait)
	defer cancel()
	for {
		err := s.cdpJSON(ctx, http.MethodGet, "/json/list", ts)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no debugging port from Chromium in %s", s.cfg.BrowserWait)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// startChromium starts the desktop's Chromium with the debugging port, on
// the display (started on demand), with the browser tools' profile.
// Chromium's own wrapper keeps the port on loopback.
func (s *Server) startChromium(ctx context.Context) error {
	if !s.chromiumAt.IsZero() && time.Since(s.chromiumAt) < s.cfg.BrowserWait {
		return nil // still coming up: wait for it
	}
	if err := s.ensureDisplay(ctx); err != nil {
		return err
	}
	_, port, _ := net.SplitHostPort(s.cfg.CDPAddr)
	args := []string{
		"--remote-debugging-port=" + port,
		"--user-data-dir=" + filepath.Join(s.cfg.Home, chromiumProfile),
		"--no-first-run", "--no-default-browser-check",
		"about:blank",
	}
	if _, err := s.startDetached("chromium", args); err != nil {
		return err
	}
	s.chromiumAt = time.Now()
	s.log.Info("computer: started Chromium for the browser tools")
	return nil
}

// cdpSession is one DevTools connection to a page.
type cdpSession struct {
	ws     *wsConn
	nextID int64
}

// openPage connects to Chromium's current page, opening one when there is
// none. The URL comes from /json and is checked before it is dialed.
func (s *Server) openPage(ctx context.Context) (*cdpSession, error) {
	pages, err := s.pages(ctx)
	if err != nil {
		return nil, err
	}
	var target cdpTarget
	if len(pages) > 0 {
		target = pages[0] // Chromium lists the most recently used first
	} else if err := s.cdpJSON(ctx, http.MethodPut, "/json/new?about:blank", &target); err != nil {
		return nil, fmt.Errorf("open a tab: %w", err)
	}
	addr, path, err := checkDebuggerURL(target.WS, s.cfg.CDPAddr)
	if err != nil {
		return nil, err
	}
	ws, err := wsDial(ctx, addr, path)
	if err != nil {
		return nil, fmt.Errorf("connect to the page: %w", err)
	}
	return &cdpSession{ws: ws}, nil
}

func (c *cdpSession) Close() { _ = c.ws.Close() }

// call sends one command and waits for its answer, skipping events.
func (c *cdpSession) call(ctx context.Context, method string, params any) (jsontext.Value, error) {
	c.nextID++
	id := c.nextID
	msg, err := json.Marshal(map[string]any{"id": id, "method": method, "params": params})
	if err != nil {
		return nil, err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Second)
	}
	c.ws.setDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { c.ws.setDeadline(time.Unix(1, 0)) })
	defer stop()
	if err := c.ws.writeText(msg); err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}
	for {
		data, err := c.ws.readMessage()
		if err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("%s: %w", method, ctx.Err())
			}
			return nil, fmt.Errorf("%s: %w", method, err)
		}
		var resp struct {
			ID     int64          `json:"id"`
			Result jsontext.Value `json:"result"`
			Error  *struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &resp) != nil || resp.ID != id {
			continue // an event, or an answer to an earlier command
		}
		if resp.Error != nil {
			return nil, fmt.Errorf("%s: %s", method, truncate(resp.Error.Message, 300))
		}
		return resp.Result, nil
	}
}

// eval runs a JavaScript expression in the page and decodes its value.
func (c *cdpSession) eval(ctx context.Context, expr string, v any) error {
	res, err := c.call(ctx, "Runtime.evaluate", map[string]any{
		"expression": expr, "returnByValue": true, "awaitPromise": true,
	})
	if err != nil {
		return err
	}
	var r struct {
		Result struct {
			Value jsontext.Value `json:"value"`
		} `json:"result"`
		ExceptionDetails *struct {
			Text      string `json:"text"`
			Exception *struct {
				Description string `json:"description"`
			} `json:"exception"`
		} `json:"exceptionDetails"`
	}
	if err := json.Unmarshal(res, &r); err != nil {
		return err
	}
	if e := r.ExceptionDetails; e != nil {
		msg := e.Text
		if e.Exception != nil && e.Exception.Description != "" {
			msg, _, _ = strings.Cut(e.Exception.Description, "\n")
		}
		return &toolError{"the page threw: " + truncate(msg, 300)}
	}
	if v == nil || len(r.Result.Value) == 0 {
		return nil
	}
	return json.Unmarshal(r.Result.Value, v)
}

// jsString is s as a JavaScript string literal (JSON is a subset).
func jsString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return `""`
	}
	return string(b)
}
