package computeruse

import (
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// cuAgent is a stand-in guest agent socket: it answers POST /local/desktop
// with status, and with start true brings display :0 up (a listener on the
// rig's X socket) on the first request.
type cuAgent struct {
	mu       sync.Mutex
	requests []string
}

func newCUAgent(t *testing.T, r *cuRig, status int, start bool) (*cuAgent, string) {
	t.Helper()
	a := &cuAgent{}
	sock := filepath.Join(cuShortDir(t), "g.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	var xln net.Listener
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		a.mu.Lock()
		a.requests = append(a.requests, req.Method+" "+req.URL.Path)
		a.mu.Unlock()
		if start {
			once.Do(func() {
				l, err := net.Listen("unix", filepath.Join(r.xdir, "X0"))
				if err == nil {
					a.mu.Lock()
					xln = l
					a.mu.Unlock()
					go func() {
						for {
							c, err := l.Accept()
							if err != nil {
								return
							}
							c.Close()
						}
					}()
				}
			})
		}
		w.Header().Set("Content-Type", "application/json")
		if status != http.StatusOK {
			w.Header().Set(guestcall.CodeHeader, "UNIMPLEMENTED")
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"ready":false,"message":"starting"}`)
	})}
	go srv.Serve(ln)
	t.Cleanup(func() {
		srv.Close()
		a.mu.Lock()
		defer a.mu.Unlock()
		if xln != nil {
			xln.Close()
		}
	})
	return a, sock
}

func (a *cuAgent) got() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.requests...)
}

// TestDesktopOnDemand: a tool that needs the display asks the guest agent
// to start the desktop and waits for the X socket.
func TestDesktopOnDemand(t *testing.T) {
	r := newCURig(t, false)
	_, sock := newCUAgent(t, r, http.StatusOK, true)
	r.srv.cfg.GuestSocket = sock
	got := r.ok("get_screen_size", `{}`)
	if !strings.Contains(got, `"width":1568`) {
		t.Fatalf("get_screen_size %s", got)
	}
}

// TestDesktopOnDemandNoDesktop: an image without the desktop is a tool
// error saying so, at once.
func TestDesktopOnDemandNoDesktop(t *testing.T) {
	r := newCURig(t, false)
	a, sock := newCUAgent(t, r, http.StatusNotImplemented, false)
	r.srv.cfg.GuestSocket = sock
	if got := r.fails("click", `{"x":1,"y":1}`); !strings.Contains(got, "this image has no desktop") {
		t.Fatalf("error %q", got)
	}
	if got := a.got(); len(got) != 1 || got[0] != "POST "+guestcall.LocalDesktopPath {
		t.Fatalf("agent requests %q", got)
	}
	if got := r.calls(); len(got) != 0 {
		t.Fatalf("calls %q", got)
	}
}

// TestDesktopOnDemandTimeout: a desktop that never comes up is a tool
// error after the bounded wait.
func TestDesktopOnDemandTimeout(t *testing.T) {
	r := newCURig(t, false)
	_, sock := newCUAgent(t, r, http.StatusOK, false)
	r.srv.cfg.GuestSocket = sock
	r.srv.cfg.DesktopWait = 500 * time.Millisecond
	if got := r.fails("move_cursor", `{"x":1,"y":1}`); !strings.Contains(got, "did not come up") {
		t.Fatalf("error %q", got)
	}
}
