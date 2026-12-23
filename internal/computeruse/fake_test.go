package computeruse

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// The tests run the server against fake desktop tools: small sh scripts on
// the server's search path that record their argv (NUL-separated, one
// record per call) and print canned answers. The server never runs them
// through a shell; the fakes being scripts does not change that. No X
// server, Chromium or root is needed.

// cuFakes are the fake tools, by name.
var cuFakes = map[string]string{
	"xdotool": `case "$1" in
getdisplaygeometry) cat "$FAKE_DIR/geom" 2>/dev/null || echo "1920 1080" ;;
esac
exit 0`,
	"wmctrl": `case "$1" in
-l) cat "$FAKE_DIR/windows" 2>/dev/null ;;
esac
exit 0`,
	"xclip": `for a in "$@"; do
  case "$a" in
  -o) if [ -f "$FAKE_DIR/clip" ]; then cat "$FAKE_DIR/clip"; exit 0; fi
      echo "Error: target STRING not available" >&2; exit 1 ;;
  -i) cat > "$FAKE_DIR/clip"; exit 0 ;;
  esac
done
exit 0`,
	"ffmpeg": `printf '\211PNG\r\n\032\nfake-image'
exit 0`,
	"chromium": `exit 0`,
	"myapp":    `echo started > "$FAKE_DIR/myapp.ran"; exit 0`,
	// hang leaves a grandchild in its group and records its pid, then waits.
	"hang": `sleep 300 >/dev/null 2>&1 &
echo $! > "$FAKE_DIR/grandchild"
sleep 300`,
	// leave exits at once, leaving a grandchild in its group.
	"leave": `sleep 300 >/dev/null 2>&1 &
echo $! > "$FAKE_DIR/grandchild"
exit 0`,
	"fail": `echo "something broke" >&2
echo "second line" >&2
exit 3`,
}

// cuRig is a server over fake tools and a fake display.
type cuRig struct {
	t    *testing.T
	srv  *Server
	dir  string // FAKE_DIR: the fakes' state
	home string
	log  string
	xdir string // holds the display's X socket
}

// cuShortDir is a short temp directory: a unix socket path must stay under
// about 100 bytes, which t.TempDir can exceed.
func cuShortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cu")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	return dir
}

// cuDisplay serves a stand-in X socket for display :0 under dir/X0 until
// the test ends.
func cuDisplay(t *testing.T, xdir string) {
	t.Helper()
	ln, err := net.Listen("unix", filepath.Join(xdir, "X0"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
}

// newCURig returns a rig; display says whether :0 is up.
func newCURig(t *testing.T, display bool, mod ...func(*Config)) *cuRig {
	t.Helper()
	r := &cuRig{t: t, dir: t.TempDir(), home: t.TempDir()}
	bin := t.TempDir()
	for name, body := range cuFakes {
		script := "#!/bin/sh\nprintf '%s\\0' \"$(basename \"$0\")\" \"$@\" >> \"$FAKE_LOG\"\nprintf '\\036' >> \"$FAKE_LOG\"\n" + body + "\n"
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	r.log = filepath.Join(r.dir, "calls")
	xdir := cuShortDir(t)
	r.xdir = xdir
	if display {
		cuDisplay(t, xdir)
	}
	cfg := Config{
		Display:     ":0",
		Home:        r.home,
		Path:        bin,
		Env:         []string{"FAKE_LOG=" + r.log, "FAKE_DIR=" + r.dir, "PATH=/usr/bin:/bin", "DISPLAY=:9"},
		XSocketDir:  xdir,
		CDPAddr:     "127.0.0.1:1",
		DesktopWait: 3 * time.Second,
		BrowserWait: time.Second,
	}
	for _, f := range mod {
		f(&cfg)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r.srv = srv
	return r
}

// put writes one of the fakes' state files.
func (r *cuRig) put(name, content string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(content), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

// calls are the recorded calls: each is the tool's name and its argv.
func (r *cuRig) calls() [][]string {
	r.t.Helper()
	data, err := os.ReadFile(r.log)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		r.t.Fatal(err)
	}
	var out [][]string
	for rec := range bytes.SplitSeq(data, []byte{0x1e}) {
		if len(rec) == 0 {
			continue
		}
		fields := strings.Split(strings.TrimSuffix(string(rec), "\x00"), "\x00")
		out = append(out, fields)
	}
	return out
}

// actions are the recorded calls other than the geometry query.
func (r *cuRig) actions() [][]string {
	return slices.DeleteFunc(r.calls(), func(c []string) bool {
		return len(c) == 2 && c[0] == "xdotool" && c[1] == "getdisplaygeometry"
	})
}

// call runs a tool with args given as JSON text.
func (r *cuRig) call(name, args string) *toolResult {
	r.t.Helper()
	tl, ok := toolByName(name)
	if !ok {
		r.t.Fatalf("no tool %s", name)
	}
	ctx, cancel := context.WithTimeout(r.t.Context(), 30*time.Second)
	defer cancel()
	return r.srv.callTool(ctx, tl, jsontext.Value(args))
}

// ok runs a tool that must succeed and returns its first text.
func (r *cuRig) ok(name, args string) string {
	r.t.Helper()
	res := r.call(name, args)
	if res.IsError || len(res.Content) == 0 {
		r.t.Fatalf("%s %s: %+v", name, args, res)
	}
	return res.Content[0].Text
}

// fails runs a tool that must fail with a tool error and returns its text.
func (r *cuRig) fails(name, args string) string {
	r.t.Helper()
	res := r.call(name, args)
	if !res.IsError || len(res.Content) != 1 || res.Content[0].Type != "text" {
		r.t.Fatalf("%s %s: want a tool error, got %+v", name, args, res)
	}
	return res.Content[0].Text
}

// cuDecode decodes a tool's JSON text.
func cuDecode[T any](t *testing.T, text string) T {
	t.Helper()
	var v T
	if err := json.Unmarshal([]byte(text), &v); err != nil {
		t.Fatalf("decode %q: %v", text, err)
	}
	return v
}
