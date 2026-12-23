package dns

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ChallTestSrv is a [Provider] for the management API of pebble-challtestsrv.
// It is for tests and the end-to-end script only: the server it talks to has no
// authentication and serves made-up DNS.
//
// The management API can only clear every value of a name at once, so the
// record is cleared when the last outstanding cleanup for that name runs.
type ChallTestSrv struct {
	base   string
	client *http.Client

	// mu is held across requests so that a clear cannot overtake a set.
	mu sync.Mutex
	// live counts the values presented and not yet cleaned up, by name.
	live map[string]int
}

var _ Provider = (*ChallTestSrv)(nil)

// NewChallTestSrv returns a provider for the pebble-challtestsrv management API
// at base (e.g. "http://127.0.0.1:8055"). A nil client means a client with a
// 10 s timeout. It is for tests and the end-to-end script only.
func NewChallTestSrv(base string, client *http.Client) *ChallTestSrv {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	return &ChallTestSrv{
		base:   strings.TrimRight(base, "/"),
		client: client,
		live:   make(map[string]int),
	}
}

// Present adds the TXT value to fqdn.
func (c *ChallTestSrv) Present(ctx context.Context, fqdn, value string) (func(context.Context) error, error) {
	name, err := canonicalName(fqdn)
	if err != nil {
		return nil, err
	}
	host := name + "." // the server matches fully qualified names

	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.post(ctx, "/set-txt", map[string]string{"host": host, "value": value}); err != nil {
		return nil, err
	}
	c.live[host]++

	done := false // guarded by c.mu
	return func(ctx context.Context) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		if done {
			return nil
		}
		if c.live[host] == 1 {
			if err := c.post(ctx, "/clear-txt", map[string]string{"host": host}); err != nil {
				return err
			}
			delete(c.live, host)
		} else {
			c.live[host]--
		}
		done = true
		return nil
	}, nil
}

func (c *ChallTestSrv) post(ctx context.Context, path string, in map[string]string) error {
	b, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("challtestsrv: %s: encode request: %w", path, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("challtestsrv: %s: %w", path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("challtestsrv: %s: %w", path, err)
	}
	defer resp.Body.Close()
	// Drain so the connection is reused; the body carries nothing we need.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("challtestsrv: %s: unexpected HTTP status %d", path, resp.StatusCode)
	}
	return nil
}
