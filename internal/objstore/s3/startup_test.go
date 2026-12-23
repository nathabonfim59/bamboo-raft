package s3

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/testport"
)

// startupStore is a store on endpoint with fast backoff and the given startup
// wait, built without network access.
func startupStore(t *testing.T, endpoint string, wait time.Duration) *Store {
	t.Helper()
	s, err := newStore(Config{
		Endpoint: endpoint, Region: fakeRegion, Bucket: fakeBucket, PathStyle: true,
		AccessKeyID: fakeAKID, SecretAccessKey: fakeSecret,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	s.retryBase = time.Millisecond
	s.startupWait = wait
	return s
}

// freeAddr returns a loopback address that nothing but t listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(testport.Reserve(t, 1)[0]))
}

// TestProbeWaitsForStoreThatComesUp covers a boot where the object store
// (Garage on a tailnet address) starts after the server: New keeps probing
// and succeeds once the store answers, instead of failing on the first
// refused connection.
func TestProbeWaitsForStoreThatComesUp(t *testing.T) {
	addr := freeAddr(t)
	s := startupStore(t, "http://"+addr, 30*time.Second)

	up := make(chan struct{})
	go func() {
		defer close(up)
		time.Sleep(300 * time.Millisecond)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			t.Errorf("listen %s: %v", addr, err)
			return
		}
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
		srv.Listener.Close()
		srv.Listener = l
		srv.Start()
		t.Cleanup(srv.Close)
	}()

	if err := s.probeBucketUntilReachable(t.Context()); err != nil {
		t.Fatalf("probe = %v, want success once the store is up", err)
	}
	<-up
}

// TestProbeGivesUpAfterStartupWait: a store that never comes up fails New
// with the connection error once the wait is over.
func TestProbeGivesUpAfterStartupWait(t *testing.T) {
	s := startupStore(t, "http://"+freeAddr(t), 200*time.Millisecond)
	start := time.Now()
	err := s.probeBucketUntilReachable(t.Context())
	if err == nil || !strings.Contains(err.Error(), "probe bucket") {
		t.Fatalf("probe = %v, want a probe bucket error", err)
	}
	if d := time.Since(start); d < 200*time.Millisecond || d > 10*time.Second {
		t.Errorf("gave up after %v, want just past the 200ms wait", d)
	}
}

// TestProbeRefusalFailsAtOnce: an answer that will not change (no bucket,
// access denied) is not waited on.
func TestProbeRefusalFailsAtOnce(t *testing.T) {
	for _, tt := range []struct {
		status int
		want   string
	}{
		{http.StatusNotFound, "does not exist"},
		{http.StatusForbidden, "access denied"},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tt.status)
		}))
		s := startupStore(t, srv.URL, time.Hour)
		start := time.Now()
		err := s.probeBucketUntilReachable(t.Context())
		srv.Close()
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("status %d: probe = %v, want %q", tt.status, err, tt.want)
		}
		if d := time.Since(start); d > 5*time.Second {
			t.Errorf("status %d: took %v, want an immediate failure", tt.status, d)
		}
	}
}

// TestProbeWaitsThroughUnavailable: a 503 while the store starts is waited
// on like a refused connection.
func TestProbeWaitsThroughUnavailable(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) <= maxAttempts+1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(srv.Close)
	s := startupStore(t, srv.URL, 30*time.Second)
	if err := s.probeBucketUntilReachable(t.Context()); err != nil {
		t.Fatalf("probe = %v, want success after the 503s", err)
	}
}
