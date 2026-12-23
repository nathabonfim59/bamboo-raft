package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// lockedBuffer is a log sink the server and the test share.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// gitsrvGit runs git in dir and fails the test on an error.
func gitsrvGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := gitsrvGitRC(t, dir, args...)
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(out)
}

func gitsrvGitRC(t *testing.T, dir string, args ...string) (string, error) {
	t.Helper()
	full := append([]string{"-C", dir, "-c", "user.name=e2e", "-c", "user.email=e2e@example.test",
		"-c", "init.defaultBranch=main"}, args...)
	cmd := exec.CommandContext(t.Context(), "git", full...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_CONFIG_NOSYSTEM=1", "HOME="+t.TempDir())
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// gitsrvStart serves a repository acme/good.git of one commit and returns the
// server's address, the CA file, the commit and the log.
func gitsrvStart(t *testing.T, token string) (addr, caFile, head string, log *lockedBuffer) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	dir := t.TempDir()
	work, root := filepath.Join(dir, "work"), filepath.Join(dir, "repos")
	for _, d := range []string{work, filepath.Join(root, "acme")} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gitsrvGit(t, work, "init")
	if err := os.WriteFile(filepath.Join(work, "README"), []byte("e2e repository\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitsrvGit(t, work, "add", "README")
	gitsrvGit(t, work, "commit", "-m", "one")
	gitsrvGit(t, filepath.Join(root, "acme"), "init", "--bare", "good.git")
	gitsrvGit(t, work, "push", filepath.Join(root, "acme", "good.git"), "main")
	head = gitsrvGit(t, work, "rev-parse", "HEAD")

	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config{Root: root, Listen: "127.0.0.1:0", CADir: filepath.Join(dir, "ca"), Ready: filepath.Join(dir, "ready")}
	if err := setup(&cfg, tokenFile, 60); err != nil {
		t.Fatal(err)
	}
	log = &lockedBuffer{}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, slogTo(log), cfg) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("serve: %v", err)
		}
	})
	for range 100 {
		if b, err := os.ReadFile(cfg.Ready); err == nil && len(b) > 0 {
			return strings.TrimSpace(string(b)), filepath.Join(cfg.CADir, "ca.pem"), head, log
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the server did not write its ready file")
	return "", "", "", nil
}

// gitsrvClone clones acme/good.git with password and returns the directory.
func gitsrvClone(t *testing.T, addr, caFile, password string) (dst, out string, err error) {
	t.Helper()
	dst = filepath.Join(t.TempDir(), "good")
	auth := "Authorization: Basic " + base64.StdEncoding.EncodeToString([]byte("x-access-token:"+password))
	out, err = gitsrvGitRC(t, filepath.Dir(dst), "-c", "http.sslCAInfo="+caFile, "-c", "http.extraHeader="+auth,
		"clone", "--branch", "main", "https://"+addr+"/acme/good.git", dst)
	return dst, out, err
}

func slogTo(w io.Writer) *slog.Logger { return slog.New(slog.NewTextHandler(w, nil)) }

// TestCloneWithTheToken: a clone with the token has the server's commit, one
// with another password is refused, and the log never holds either.
func TestCloneWithTheToken(t *testing.T) {
	const token, wrong = "gitsrv-test-token-0123456789", "gitsrv-wrong-password-9876543210"
	addr, caFile, head, log := gitsrvStart(t, token)
	dst, out, err := gitsrvClone(t, addr, caFile, token)
	if err != nil {
		t.Fatalf("clone with the token: %v: %s", err, out)
	}
	if got := gitsrvGit(t, dst, "rev-parse", "HEAD"); got != head {
		t.Errorf("the clone is at %s, want %s", got, head)
	}
	if _, out, err := gitsrvClone(t, addr, caFile, wrong); err == nil {
		t.Errorf("a clone with another password worked: %s", out)
	}
	logs := log.String()
	for _, secret := range []string{token, wrong} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log holds a password")
		}
	}
	if !strings.Contains(logs, "authorized=false") || !strings.Contains(logs, "authorized=true") {
		t.Errorf("the log does not say which requests were authorized:\n%s", logs)
	}
}

// TestOnlyItsCA: the certificate is for the address and chains to the CA the
// server wrote; a request without a password is 401.
func TestOnlyItsCA(t *testing.T) {
	addr, caFile, _, _ := gitsrvStart(t, "gitsrv-test-token-abcdefghij")
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("the CA file holds no certificate")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}, Timeout: 10 * time.Second}
	resp, err := client.Get("https://" + addr + "/acme/good.git/info/refs?service=git-upload-pack")
	if err != nil {
		t.Fatalf("a client that trusts the CA: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("without a password: %d, want 401", resp.StatusCode)
	}
	other := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: x509.NewCertPool()}}, Timeout: 10 * time.Second}
	if resp, err := other.Get("https://" + addr + "/"); err == nil {
		_ = resp.Body.Close()
		t.Error("a client without the CA trusted the server")
	}
}

// TestSetupRefuses: missing flags and an empty token file are errors.
func TestSetupRefuses(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty")
	if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		cfg   config
		token string
		max   int
	}{
		"no root":     {config{Listen: "127.0.0.1:0", CADir: "x"}, empty, 1},
		"empty token": {config{Root: "r", Listen: "127.0.0.1:0", CADir: "x", Backend: "b"}, empty, 1},
		"no max":      {config{Root: "r", Listen: "127.0.0.1:0", CADir: "x", Backend: "b"}, empty, 0},
	} {
		if err := setup(&tc.cfg, tc.token, tc.max); err == nil {
			t.Errorf("%s: setup accepted it", name)
		}
	}
}

// TestCAKeptAcrossStarts: a second start uses the CA of the first, a leaf of
// either chains to it, and its key is for its owner only.
func TestCAKeptAcrossStarts(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ca")
	ca1, key1, err := loadOrCreateCA(dir)
	if err != nil {
		t.Fatal(err)
	}
	ca2, _, err := loadOrCreateCA(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ca1.Raw, ca2.Raw) {
		t.Fatal("the second start made another CA")
	}
	st, err := os.Stat(filepath.Join(dir, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0o600 {
		t.Errorf("ca.key has mode %v, want 0600", st.Mode().Perm())
	}
	leaf, err := newCertificate("192.0.2.2", ca1, key1)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(leaf.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca2)
	if _, err := cert.Verify(x509.VerifyOptions{Roots: pool, DNSName: "192.0.2.2"}); err != nil {
		t.Errorf("the leaf does not chain to the kept CA: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "ca.key")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadOrCreateCA(dir); err == nil {
		t.Error("a CA without its key was taken or replaced")
	}
}
