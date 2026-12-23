// Command gitsrv is the private git server of the Phase 4 end-to-end script
// (deploy/dev/e2e-p4-start.sh): `git http-backend` over HTTPS, with a CA of
// its own and HTTP basic authentication by one token.
//
//	gitsrv -root DIR -listen HOST:PORT -token-file F -ca-dir DIR [-ready-file F] [-max SECONDS]
//
// The CA lives in -ca-dir (ca.pem, and ca.key readable by its owner only): it
// is made by the first start and used again by every later one, so a client
// that trusts ca.pem trusts every server of the run and nothing else. Each
// start makes a new certificate for HOST (an IP address or a name), signed by
// that CA. Every repository under -root is served, read only (git's
// upload-pack). A request whose password is not the token gets 401, whatever
// the user name. The token comes from a file only and is never printed; the
// log has the method, the path, the status and whether the request was
// authorized, one line per request.
//
// It ends when its standard input ends, after -max seconds, or on SIGTERM or
// SIGINT. It writes the address it listens on to -ready-file once it does.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/cgi"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// config is what one server needs.
type config struct {
	Root     string // the repositories
	Listen   string // HOST:PORT
	Token    []byte // the password every request must carry
	Backend  string // git-http-backend
	CADir    string // the CA's directory
	Ready    string // where the bound address goes, once listening
	MaxAlive time.Duration
}

func main() {
	var (
		cfg       config
		tokenFile string
		maxSecs   int
	)
	flag.StringVar(&cfg.Root, "root", "", "directory of the repositories")
	flag.StringVar(&cfg.Listen, "listen", "", "HOST:PORT to listen on; HOST is in the certificate")
	flag.StringVar(&tokenFile, "token-file", "", "file with the token every request must carry as its password")
	flag.StringVar(&cfg.Backend, "backend", "", "git-http-backend (default: in git --exec-path)")
	flag.StringVar(&cfg.CADir, "ca-dir", "", "directory of the CA (ca.pem, ca.key), made when it is empty")
	flag.StringVar(&cfg.Ready, "ready-file", "", "file for the address once the server listens")
	flag.IntVar(&maxSecs, "max", 3600, "seconds after which the server ends")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := setup(&cfg, tokenFile, maxSecs); err != nil {
		log.Error("gitsrv: setup", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		cancel()
	}()
	if err := serve(ctx, log, cfg); err != nil {
		log.Error("gitsrv", "err", err)
		os.Exit(1)
	}
}

// setup reads the token and finds the backend.
func setup(cfg *config, tokenFile string, maxSecs int) error {
	if cfg.Root == "" || cfg.Listen == "" || tokenFile == "" || cfg.CADir == "" {
		return errors.New("-root, -listen, -token-file and -ca-dir are required")
	}
	if maxSecs < 1 {
		return errors.New("-max must be at least 1")
	}
	cfg.MaxAlive = time.Duration(maxSecs) * time.Second
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		return fmt.Errorf("read the token file: %w", err)
	}
	cfg.Token = []byte(strings.TrimRight(string(raw), "\r\n"))
	if len(cfg.Token) == 0 {
		return errors.New("the token file is empty")
	}
	if cfg.Backend == "" {
		out, err := exec.Command("git", "--exec-path").Output()
		if err != nil {
			return fmt.Errorf("git --exec-path: %w", err)
		}
		cfg.Backend = filepath.Join(strings.TrimSpace(string(out)), "git-http-backend")
	}
	return nil
}

// serve runs the server until ctx ends or MaxAlive is over.
func serve(ctx context.Context, log *slog.Logger, cfg config) error {
	host, _, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return fmt.Errorf("-listen: %w", err)
	}
	ca, caKey, err := loadOrCreateCA(cfg.CADir)
	if err != nil {
		return err
	}
	cert, err := newCertificate(host, ca, caKey)
	if err != nil {
		return err
	}
	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	srv := &http.Server{
		Handler:           handler(log, cfg),
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(tls.NewListener(lis, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}))
	}()
	if cfg.Ready != "" {
		if err := os.WriteFile(cfg.Ready, []byte(lis.Addr().String()+"\n"), 0o644); err != nil {
			_ = srv.Close()
			return fmt.Errorf("write the ready file: %w", err)
		}
	}
	log.Info("gitsrv: listening", "addr", lis.Addr().String(), "root", cfg.Root)
	select {
	case <-ctx.Done():
	case <-time.After(cfg.MaxAlive):
		log.Info("gitsrv: time is up")
	case err := <-done:
		return err
	}
	shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shut)
}

// statusWriter keeps the status a handler answered.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

// handler checks the password and hands the request to git-http-backend.
func handler(log *slog.Logger, cfg config) http.Handler {
	backend := &cgi.Handler{
		Path:       cfg.Backend,
		Root:       "/",
		Env:        []string{"GIT_PROJECT_ROOT=" + cfg.Root, "GIT_HTTP_EXPORT_ALL=1"},
		InheritEnv: []string{"PATH", "HOME"},
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw := &statusWriter{ResponseWriter: w}
		_, password, ok := r.BasicAuth()
		authorized := ok && subtle.ConstantTimeCompare([]byte(password), cfg.Token) == 1
		if authorized {
			backend.ServeHTTP(sw, r)
		} else {
			sw.Header().Set("WWW-Authenticate", `Basic realm="git"`)
			http.Error(sw, "unauthorized", http.StatusUnauthorized)
		}
		log.Info("gitsrv: request", "method", r.Method, "path", r.URL.Path, "status", sw.status, "authorized", authorized)
	})
}

// loadOrCreateCA reads the CA of dir, or makes one valid for a day and
// writes it there.
func loadOrCreateCA(dir string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	certFile, keyFile := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "ca.key")
	certPEM, certErr := os.ReadFile(certFile)
	keyPEM, keyErr := os.ReadFile(keyFile)
	if certErr == nil && keyErr == nil {
		cb, _ := pem.Decode(certPEM)
		kb, _ := pem.Decode(keyPEM)
		if cb == nil || kb == nil {
			return nil, nil, fmt.Errorf("the CA in %s is not PEM", dir)
		}
		ca, err := x509.ParseCertificate(cb.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("the CA certificate: %w", err)
		}
		key, err := x509.ParseECPrivateKey(kb.Bytes)
		if err != nil {
			return nil, nil, fmt.Errorf("the CA key: %w", err)
		}
		return ca, key, nil
	}
	if !errors.Is(certErr, os.ErrNotExist) || !errors.Is(keyErr, os.ErrNotExist) {
		return nil, nil, fmt.Errorf("the CA in %s is half there: %w", dir, errors.Join(certErr, keyErr))
	}
	now := time.Now()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("CA key: %w", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: "bbraft e2e git CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, fmt.Errorf("CA certificate: %w", err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, fmt.Errorf("CA certificate: %w", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, fmt.Errorf("CA key: %w", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("the CA directory: %w", err)
	}
	// The key first, so that a CA file never stands without its key.
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		return nil, nil, fmt.Errorf("write the CA key: %w", err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		return nil, nil, fmt.Errorf("write the CA: %w", err)
	}
	return ca, key, nil
}

// newCertificate makes a certificate for host signed by the CA, valid for a
// day.
func newCertificate(host string, ca *x509.Certificate, caKey *ecdsa.PrivateKey) (tls.Certificate, error) {
	now := time.Now()
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("leaf key: %w", err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: host},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	if ip := net.ParseIP(host); ip != nil {
		leafTmpl.IPAddresses = []net.IP{ip}
	} else {
		leafTmpl.DNSNames = []string{host}
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("leaf certificate: %w", err)
	}
	return tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey}, nil
}
