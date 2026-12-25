package api_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// m4aArtifacts is the file routes over a fake node, on a real HTTP connection: a
// recorder cannot show a cut answer.
type m4aArtifacts struct {
	*fileTestEnv
	v1  *compat.Validator
	url string
}

func newM4aArtifacts(t *testing.T, watch *auth.KeyWatch) *m4aArtifacts {
	t.Helper()
	env := newFileTestEnv(t)
	mux := http.NewServeMux()
	api.RegisterFiles(mux, env.handlers)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := auth.WithIdentity(r.Context(), *fileTestIdentity())
		if watch != nil {
			ctx = auth.WithKeyWatch(ctx, watch)
		}
		mux.ServeHTTP(w, r.WithContext(ctx))
	}))
	server.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, slog.LevelError)
	server.Start()
	t.Cleanup(server.Close)
	return &m4aArtifacts{fileTestEnv: env, v1: compat.Load(t), url: server.URL}
}

// open sends a request of the artifact route with a raw query. The client gives
// up after m4aRequestLimit, with an error that says so.
func (e *m4aArtifacts) open(t *testing.T, method, query string) *http.Response {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, e.url+"/api/v1/sandboxes/"+fileTestSandboxID+"/artifacts"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: m4aRequestLimit}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, query, err)
	}
	t.Cleanup(func() { response.Body.Close() })
	return response
}

// get reads a whole answer and checks it against the v1 document unless it was
// cut.
func (e *m4aArtifacts) get(t *testing.T, path string) m4aAnswer {
	t.Helper()
	return e.query(t, "?path="+url.QueryEscape(path))
}

func (e *m4aArtifacts) query(t *testing.T, query string) m4aAnswer {
	t.Helper()
	response := e.open(t, http.MethodGet, query)
	body, err := io.ReadAll(response.Body)
	if os.IsTimeout(err) {
		t.Fatalf("GET %s did not finish within %v", query, m4aRequestLimit)
	}
	if err == nil {
		if err := e.v1.Response("artifact", response.StatusCode, response.Header, body); err != nil {
			t.Errorf("artifact %d: %v (body %.300s)", response.StatusCode, err, body)
		}
	}
	return m4aAnswer{response.StatusCode, response.Header, body, err}
}

// m4aScripted makes the node answer every read with a regular file of size
// bytes, then what send does.
func (e *m4aArtifacts) m4aScripted(size int64, send func(grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error) {
	e.node.setReadHook(func(req *nodev1.ReadFileRequest, stream grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
		if err := fileTestSendReadInfo(stream, &nodev1.FileInfo{
			Path: req.GetPath(), Name: filepath.Base(req.GetPath()),
			Type: nodev1.FileType_FILE_TYPE_REGULAR, Size: size, Mode: 0o644,
		}); err != nil {
			return err
		}
		return send(stream)
	})
}

// m4aSparse makes a file of size bytes on the sandbox's disk, of zeros that take
// no room.
func (e *m4aArtifacts) m4aSparse(t *testing.T, path string, size int64) {
	t.Helper()
	e.writeDisk(path, nil)
	if err := os.Truncate(e.disk(path), size); err != nil {
		t.Fatal(err)
	}
}

func TestM4aArtifactBytes(t *testing.T) {
	e := newM4aArtifacts(t, nil)
	binary := bytes.Repeat([]byte{0, 0xff, '\n', 'x'}, 3<<18) // 3 MiB: several messages
	e.writeDisk("/home/user/out/app.bin", binary)
	e.writeDisk("/tmp/log.txt", []byte("hello"))
	e.writeDisk("/home/user/empty", nil)
	for _, tc := range []struct {
		path, name string
		want       []byte
	}{
		{"out/app.bin", "app.bin", binary},
		{"/home/user/out/app.bin", "app.bin", binary},
		{"/tmp/log.txt", "log.txt", []byte("hello")},
		{"empty", "empty", nil},
	} {
		t.Run(tc.path, func(t *testing.T) {
			a := e.get(t, tc.path)
			if a.status != http.StatusOK || a.cut != nil {
				t.Fatalf("status = %d, cut %v, want 200: %.300s", a.status, a.cut, a.body)
			}
			if !bytes.Equal(a.body, tc.want) {
				t.Errorf("body has %d bytes, want the file's %d", len(a.body), len(tc.want))
			}
			for name, want := range map[string]string{
				"Content-Type": "application/octet-stream", "X-Content-Type-Options": "nosniff", "Cache-Control": "no-store",
			} {
				if got := a.header.Get(name); got != want {
					t.Errorf("%s = %q, want %q", name, got, want)
				}
			}
			if got := a.header.Get("Content-Disposition"); !strings.HasPrefix(got, "attachment") || !strings.Contains(got, tc.name) {
				t.Errorf("Content-Disposition = %q, want an attachment named %s", got, tc.name)
			}
		})
	}
	t.Run("HEAD", func(t *testing.T) {
		response := e.open(t, http.MethodHead, "?path=/tmp/log.txt")
		if body, err := io.ReadAll(response.Body); response.StatusCode != http.StatusOK || err != nil || len(body) != 0 {
			t.Errorf("HEAD = %d, %q, %v, want 200 and no body", response.StatusCode, body, err)
		}
	})
}

func TestM4aArtifactLimit(t *testing.T) {
	const limit = api.ArtifactLimitBytes
	e := newM4aArtifacts(t, nil)
	t.Run("exactly", func(t *testing.T) {
		e.m4aSparse(t, "/tmp/full", limit)
		if a := e.get(t, "/tmp/full"); a.status != http.StatusOK || a.cut != nil || int64(len(a.body)) != limit {
			t.Errorf("status = %d, %d bytes, cut %v, want 200 with %d", a.status, len(a.body), a.cut, limit)
		}
	})
	refused := func(t *testing.T, path string, size any) {
		t.Helper()
		a := e.get(t, path)
		if a.status != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", a.status)
		}
		code, details := m4aCode(t, a)
		if code != "file_too_large" || details["maxBytes"] != float64(limit) || details["sizeBytes"] != size {
			t.Errorf("error = %s %v, want file_too_large with maxBytes %d and sizeBytes %v", code, details, limit, size)
		}
	}
	t.Run("refused by the node", func(t *testing.T) {
		e.m4aSparse(t, "/tmp/over", limit+1)
		refused(t, "/tmp/over", float64(limit+1))
	})
	t.Run("refused after the size", func(t *testing.T) {
		e.m4aScripted(1, func(grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
			return status.Error(codes.OutOfRange, "native text")
		})
		refused(t, "/tmp/unknown", nil)
	})
	t.Run("a node that sends more", func(t *testing.T) {
		e.m4aScripted(1, func(stream grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
			chunk := make([]byte, api.FileChunkBytes)
			for range limit/api.FileChunkBytes + 1 {
				if err := fileTestSendReadData(stream, chunk); err != nil {
					return err
				}
			}
			return nil
		})
		a := e.get(t, "/tmp/grows")
		if a.cut == nil {
			t.Errorf("read past the limit without an error: status %d, %d bytes", a.status, len(a.body))
		}
		if int64(len(a.body)) > limit {
			t.Errorf("the client got %d bytes, more than the limit", len(a.body))
		}
	})
}

// TestM4aArtifactCut: a node that fails before the first byte gives an error
// envelope; after it the connection is cut, never a short file that looks whole.
func TestM4aArtifactCut(t *testing.T) {
	broken := status.Error(codes.Unavailable, "native text")
	t.Run("before the first byte", func(t *testing.T) {
		e := newM4aArtifacts(t, nil)
		e.m4aScripted(9, func(grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error { return broken })
		a := e.get(t, "/tmp/f")
		if code, _ := m4aCode(t, a); a.status != http.StatusBadGateway || code != "sandbox_direct_failed" {
			t.Errorf("answer = %d %s, want 502 sandbox_direct_failed", a.status, code)
		}
		if bytes.Contains(a.body, []byte("native text")) {
			t.Error("the node's own text reached the client")
		}
	})
	for name, end := range map[string]func(grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error{
		"the node fails": func(grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error { return broken },
		"a second info": func(stream grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
			return fileTestSendReadInfo(stream, &nodev1.FileInfo{Path: "/tmp/f", Name: "f", Type: nodev1.FileType_FILE_TYPE_REGULAR})
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newM4aArtifacts(t, nil)
			e.m4aScripted(9, func(stream grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
				if err := fileTestSendReadData(stream, []byte("part")); err != nil {
					return err
				}
				return end(stream)
			})
			if a := e.get(t, "/tmp/f"); a.status != http.StatusOK || a.cut == nil {
				t.Errorf("cut file read without an error: status %d, body %q", a.status, a.body)
			}
		})
	}
}

// TestM4aArtifactPaths: a query the route refuses never reaches the node, whose
// own refusal would give the same status.
func TestM4aArtifactPaths(t *testing.T) {
	e := newM4aArtifacts(t, nil)
	for _, tc := range []struct{ query, code string }{
		{"", "invalid_query"},
		{"?path=a&path=b", "invalid_query"},
		{"?path=a&encoding=utf8", "invalid_query"},
		{"?path=" + url.QueryEscape("../../etc/passwd"), "invalid_path"},
		{"?path=/etc/passwd", "invalid_path"},
		{"?path=/tmp/../etc/passwd", "invalid_path"},
		{"?path=a%00b", "invalid_path"},
		{"?path=" + strings.Repeat("a", 5000), "invalid_path"},
	} {
		a := e.query(t, tc.query)
		if code, _ := m4aCode(t, a); a.status != http.StatusBadRequest || code != tc.code {
			t.Errorf("%.60q = %d %s, want 400 %s", tc.query, a.status, code, tc.code)
		}
	}
	if n := e.node.count(fileTestRead); n != 0 {
		t.Errorf("a refused path reached the node (%d reads)", n)
	}
}

// TestM4aArtifactKeyRevoked: revoking the key cuts a read that is open.
func TestM4aArtifactKeyRevoked(t *testing.T) {
	revoked := make(m4aRevoked)
	e := newM4aArtifacts(t, &auth.KeyWatch{Checker: revoked, Every: time.Millisecond, Timeout: time.Second, Log: slog.New(slog.DiscardHandler)})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // before the servers end: they wait for the node
	e.m4aScripted(9, func(stream grpc.ServerStreamingServer[nodev1.ReadFileResponse]) error {
		if err := fileTestSendReadData(stream, []byte("part")); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
		case <-release:
		}
		return nil
	})
	response := e.open(t, http.MethodGet, "?path=/tmp/f")
	head := make([]byte, 4)
	if _, err := io.ReadFull(response.Body, head); response.StatusCode != http.StatusOK || err != nil || string(head) != "part" {
		t.Fatalf("read before the revocation = %d %q, %v", response.StatusCode, head, err)
	}
	close(revoked)
	ended := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(response.Body)
		ended <- err
	}()
	select {
	case err := <-ended:
		if err == nil {
			t.Error("a read of a revoked key ended like a whole one")
		}
	case <-time.After(m4aWait):
		t.Error("a read of a revoked key goes on")
	}
}
