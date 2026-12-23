package edge

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"
)

// staticReloadInterval is how often [StaticCertificate.Run] looks for new
// files.
const staticReloadInterval = 30 * time.Second

// StaticCertificate is a certificate and key kept in two PEM files that
// something else renews. [StaticCertificate.Run] picks up replacements.
type StaticCertificate struct {
	certFile string
	keyFile  string
	logger   *slog.Logger
	interval time.Duration
	current  atomic.Pointer[tls.Certificate]

	// Owned by whoever calls reload.
	loaded  pairStamp // the files the current certificate was read from
	failure string    // the last logged reload failure
}

// pairStamp identifies a version of the two files by modification time and
// size.
type pairStamp struct {
	certModified, keyModified int64
	certSize, keySize         int64
}

// NewStaticCertificate loads the pair and fails if it cannot be served. A nil
// logger discards logs.
func NewStaticCertificate(certFile, keyFile string, logger *slog.Logger) (*StaticCertificate, error) {
	if certFile == "" || keyFile == "" {
		return nil, errors.New("edge: a certificate file and a key file are required")
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	c := &StaticCertificate{certFile: certFile, keyFile: keyFile, logger: logger, interval: staticReloadInterval}
	stamp, err := c.stat()
	if err != nil {
		return nil, err
	}
	if err := c.load(stamp); err != nil {
		return nil, err
	}
	return c, nil
}

// GetCertificate is the pair's [tls.Config.GetCertificate]: the current
// certificate, whatever name the handshake asks for.
func (c *StaticCertificate) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return c.current.Load(), nil
}

// Run reloads the pair whenever either file changes, until ctx ends. A pair
// that cannot be loaded is logged and the previous one stays in service. Run
// only returns nil.
func (c *StaticCertificate) Run(ctx context.Context) error {
	ticker := time.NewTicker(c.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			c.reload()
		}
	}
}

// reload loads the files if they changed since the current certificate was
// read. A failure is retried on every call and logged when it changes: the two
// files are rarely replaced at the same instant.
func (c *StaticCertificate) reload() {
	stamp, err := c.stat()
	if err == nil && stamp == c.loaded {
		c.failure = ""
		return
	}
	if err == nil {
		err = c.load(stamp)
	}
	switch {
	case err == nil:
		c.failure = ""
		c.logger.Info("edge: reloaded the TLS certificate", "not_after", c.current.Load().Leaf.NotAfter)
	case err.Error() != c.failure:
		c.failure = err.Error()
		c.logger.Error("edge: the new TLS certificate pair is unusable; keeping the old one", "error", err)
	}
}

func (c *StaticCertificate) stat() (pairStamp, error) {
	cert, err := os.Stat(c.certFile)
	if err != nil {
		return pairStamp{}, fmt.Errorf("edge: TLS certificate file: %w", err)
	}
	key, err := os.Stat(c.keyFile)
	if err != nil {
		return pairStamp{}, fmt.Errorf("edge: TLS key file: %w", err)
	}
	return pairStamp{
		certModified: cert.ModTime().UnixNano(), certSize: cert.Size(),
		keyModified: key.ModTime().UnixNano(), keySize: key.Size(),
	}, nil
}

// load reads the pair and serves it. stamp is taken before reading, so a file
// replaced during the read is read again.
func (c *StaticCertificate) load(stamp pairStamp) error {
	cert, err := tls.LoadX509KeyPair(c.certFile, c.keyFile)
	if err != nil {
		return fmt.Errorf("edge: load TLS pair: %w", err)
	}
	c.current.Store(&cert)
	c.loaded = stamp
	return nil
}
