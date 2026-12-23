package computeruse

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestToolArgv: each tool runs the desktop tool it should, with exactly the
// argv it should (no shell, mapped coordinates). The screen is 1920x1080, so
// screenshot space is 1568x882.
func TestToolArgv(t *testing.T) {
	for _, c := range []struct {
		name, tool, args string
		want             [][]string
	}{
		{"click", "click", `{"x":784,"y":441}`, [][]string{{"xdotool", "mousemove", "960", "540", "click", "1"}}},
		{"clickmiddle", "click", `{"x":0,"y":0,"button":"middle"}`, [][]string{{"xdotool", "mousemove", "0", "0", "click", "2"}}},
		{"clickcorner", "click", `{"x":1567,"y":881}`, [][]string{{"xdotool", "mousemove", "1919", "1079", "click", "1"}}},
		{"doubleclick", "double_click", `{"x":784,"y":441}`, [][]string{{"xdotool", "mousemove", "960", "540", "click", "--repeat", "2", "--delay", "80", "1"}}},
		{"rightclick", "right_click", `{"x":784,"y":441}`, [][]string{{"xdotool", "mousemove", "960", "540", "click", "3"}}},
		{"movecursor", "move_cursor", `{"x":10,"y":20}`, [][]string{{"xdotool", "mousemove", "12", "25"}}},
		{"drag", "drag", `{"from_x":0,"from_y":0,"to_x":784,"to_y":441}`, [][]string{{"xdotool",
			"mousemove", "0", "0", "mousedown", "1", "sleep", "0.1", "mousemove", "960", "540", "sleep", "0.1", "mouseup", "1"}}},
		{"scroll", "scroll", `{"x":784,"y":441,"direction":"down","amount":5}`, [][]string{{"xdotool", "mousemove", "960", "540", "click", "--repeat", "5", "--delay", "30", "5"}}},
		{"scrolldefault", "scroll", `{"x":784,"y":441,"direction":"left"}`, [][]string{{"xdotool", "mousemove", "960", "540", "click", "--repeat", "3", "--delay", "30", "6"}}},
		{"presskey", "press_key", `{"key":"ctrl+L"}`, [][]string{{"xdotool", "key", "--repeat", "1", "--delay", "30", "--", "ctrl+L"}}},
		{"presskeyalias", "press_key", `{"key":"Enter","repeat":3}`, [][]string{{"xdotool", "key", "--repeat", "3", "--delay", "30", "--", "Return"}}},
		{"hotkey", "hotkey", `{"keys":["cmd","Shift","t"]}`, [][]string{{"xdotool", "key", "--", "super+Shift+t"}}},
		{"bringtofront", "bring_to_front", `{"window_id":"0x01E00003"}`, [][]string{{"wmctrl", "-i", "-a", "0x01e00003"}}},
		{"setwindowframe", "set_window_frame", `{"window_id":"0x1","x":784,"y":441,"width":392,"height":220}`, [][]string{
			{"wmctrl", "-i", "-r", "0x1", "-b", "remove,maximized_vert,maximized_horz"},
			{"wmctrl", "-i", "-r", "0x1", "-e", "0,960,540,480,269"},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newCURig(t, true)
			r.ok(c.tool, c.args)
			if got := r.actions(); !slices.EqualFunc(got, c.want, slices.Equal) {
				t.Fatalf("calls %q, want %q", got, c.want)
			}
		})
	}
}

// TestTypeTextNoShell: typed text is one argv string after "--", whatever it
// holds: shell syntax is not run and a leading dash is not an option.
func TestTypeTextNoShell(t *testing.T) {
	r := newCURig(t, true)
	marker := filepath.Join(r.dir, "pwned")
	text := "-rf $(touch " + marker + ") `touch " + marker + "`; touch " + marker + " 'q' \"d\" | x > y\nnext line é"
	args := fmt.Sprintf(`{"text":%s}`, jsString(text))
	res := r.call("type_text", args)
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the typed text ran as a command")
	}
	want := [][]string{{"xdotool", "type", "--delay", "12", "--", text}}
	if got := r.actions(); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("calls %q, want %q", got, want)
	}
	if res.IsError {
		t.Fatalf("type_text: %+v", res)
	}
	// Empty text types nothing.
	r2 := newCURig(t, true)
	r2.ok("type_text", `{"text":""}`)
	if got := r2.actions(); len(got) != 0 {
		t.Fatalf("empty text ran %q", got)
	}
}

// TestToolArgValidation: bad arguments are tool errors (isError, a text),
// and nothing acts on the desktop.
func TestToolArgValidation(t *testing.T) {
	long := strings.Repeat("a", maxTypeText+1)
	for _, c := range []struct{ name, tool, args, want string }{
		{"clicknoy", "click", `{"x":1}`, "required"},
		{"clickstring", "click", `{"x":"1","y":1}`, "invalid arguments"},
		{"clickunknown", "click", `{"x":1,"y":1,"z":1}`, "invalid arguments"},
		{"clickbutton", "click", `{"x":1,"y":1,"button":"thumb"}`, "button"},
		{"clicknegative", "click", `{"x":-1,"y":0}`, "outside the screenshot"},
		{"clickright", "click", `{"x":1568,"y":0}`, "outside the screenshot"},
		{"clickbelow", "click", `{"x":0,"y":882}`, "outside the screenshot"},
		{"clickarray", "click", `[1,2]`, "JSON object"},
		{"dragmissing", "drag", `{"from_x":1,"from_y":1,"to_x":1}`, "required"},
		{"dragoutside", "drag", `{"from_x":1,"from_y":1,"to_x":2000,"to_y":1}`, "outside"},
		{"scrolldirection", "scroll", `{"x":1,"y":1,"direction":"sideways"}`, "direction"},
		{"scrollzero", "scroll", `{"x":1,"y":1,"direction":"up","amount":0}`, "amount"},
		{"scrollbig", "scroll", `{"x":1,"y":1,"direction":"up","amount":51}`, "amount"},
		{"typemissing", "type_text", `{}`, "required"},
		{"typelong", "type_text", `{"text":"` + long + `"}`, "over"},
		{"typenul", "type_text", `{"text":"a\u0000b"}`, "NUL"},
		{"keyshell", "press_key", `{"key":"ctrl+$(id)"}`, "not a key name"},
		{"keyempty", "press_key", `{"key":""}`, "not a key name"},
		{"keyspace", "press_key", `{"key":"a b"}`, "not a key name"},
		{"keytoomany", "press_key", `{"key":"a+b+c+d+e+f+g"}`, "at most"},
		{"keyrepeat", "press_key", `{"key":"a","repeat":51}`, "repeat"},
		{"hotkeyempty", "hotkey", `{"keys":[]}`, "keys"},
		{"hotkeybad", "hotkey", `{"keys":["ctrl","a;b"]}`, "not a key name"},
		{"hotkeydash", "hotkey", `{"keys":["--help"]}`, "not a key name"},
		{"windowid", "bring_to_front", `{"window_id":"12"}`, "window_id"},
		{"windowidshell", "bring_to_front", `{"window_id":"0x1;id"}`, "window_id"},
		{"windowidmissing", "get_window_state", `{}`, "window_id"},
		{"frameoutside", "set_window_frame", `{"window_id":"0x1","x":1000,"y":0,"width":600,"height":10}`, "fit"},
		{"framezero", "set_window_frame", `{"window_id":"0x1","x":0,"y":0,"width":0,"height":10}`, "positive"},
		{"appdots", "launch_app", `{"app":"../bin/x"}`, "app must be"},
		{"apprelative", "launch_app", `{"app":"bin/x"}`, "app must be"},
		{"appspace", "launch_app", `{"app":"a b"}`, "app must be"},
		{"appshell", "launch_app", `{"app":"xterm;id"}`, "app must be"},
		{"appargs", "launch_app", `{"app":"myapp","args":[` + strings.Repeat(`"a",`, maxArgs) + `"a"]}`, "at most"},
		{"appargnul", "launch_app", `{"app":"myapp","args":["a\u0000"]}`, "NUL"},
		{"appmissing", "launch_app", `{"app":"nosuchapp"}`, "not installed"},
		{"killboth", "kill_app", `{"pid":5,"name":"x"}`, "exactly one"},
		{"killneither", "kill_app", `{}`, "exactly one"},
		{"killinit", "kill_app", `{"pid":1}`, "cannot be ended"},
		{"killself", "kill_app", fmt.Sprintf(`{"pid":%d}`, os.Getpid()), "cannot be ended"},
		{"killname", "kill_app", `{"name":"a/b"}`, "name must be"},
		{"navjs", "browser_navigate", `{"url":"javascript:alert(1)"}`, "http"},
		{"navfile", "browser_navigate", `{"url":"file:///etc/passwd"}`, "http"},
		{"navnohost", "browser_navigate", `{"url":"http:///x"}`, "http"},
		{"clickselector", "browser_click", `{"selector":""}`, "selector"},
		{"typeselector", "browser_type", `{"text":"a"}`, "selector"},
		{"typenotext", "browser_type", `{"selector":"#a"}`, "text"},
		{"clipmissing", "clipboard_write", `{}`, "required"},
		{"clipextra", "clipboard_read", `{"x":1}`, "invalid arguments"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newCURig(t, true)
			if got := r.fails(c.tool, c.args); !strings.Contains(got, c.want) {
				t.Fatalf("error %q, want it to mention %q", got, c.want)
			}
			if got := r.actions(); len(got) != 0 {
				t.Fatalf("a bad call acted: %q", got)
			}
		})
	}
}

// TestToolListComplete: tools/list has every tool of the brief under its
// upstream name, each with an object schema, and nothing more.
func TestToolListComplete(t *testing.T) {
	want := []string{
		"get_screen_size", "get_desktop_state", "get_window_state", "list_windows", "list_apps",
		"click", "double_click", "right_click", "drag", "scroll", "move_cursor", "type_text", "press_key", "hotkey",
		"launch_app", "kill_app", "bring_to_front", "set_window_frame",
		"browser_navigate", "browser_click", "browser_type", "get_browser_state",
		"clipboard_read", "clipboard_write",
	}
	var got []string
	for _, ti := range toolList() {
		got = append(got, ti.Name)
		s := cuDecode[map[string]any](t, string(ti.InputSchema))
		if s["type"] != "object" {
			t.Errorf("%s: schema type %v", ti.Name, s["type"])
		}
		for _, bad := range []string{"oneOf", "anyOf", "allOf"} {
			if _, ok := s[bad]; ok {
				t.Errorf("%s: top-level %s", ti.Name, bad)
			}
		}
		if ti.Description == "" {
			t.Errorf("%s: no description", ti.Name)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("tools %q, want %q", got, want)
	}
}

// TestDesktopState: a screenshot is one ffmpeg frame of the whole screen
// scaled to screenshot space, returned as a PNG image with the window list
// in screenshot coordinates.
func TestDesktopState(t *testing.T) {
	r := newCURig(t, true)
	r.put("windows", "0x01e00003  0 4242   0 0 1920 1080 host Main window\n"+
		"0x02000001 -1 77 960 540 480 270 host   spaced  title\n"+
		"garbage line\n")
	res := r.call("get_desktop_state", `{}`)
	if res.IsError || len(res.Content) != 2 {
		t.Fatalf("result %+v", res)
	}
	img := res.Content[1]
	data, err := base64.StdEncoding.DecodeString(img.Data)
	if img.Type != "image" || img.MimeType != "image/png" || err != nil || !strings.HasPrefix(string(data), "\x89PNG") {
		t.Fatalf("image %+v", img)
	}
	st := cuDecode[struct {
		Width   int      `json:"width"`
		Height  int      `json:"height"`
		Windows []window `json:"windows"`
	}](t, res.Content[0].Text)
	if st.Width != 1568 || st.Height != 882 || len(st.Windows) != 2 {
		t.Fatalf("state %+v", st)
	}
	w := st.Windows[1]
	if w.ID != "0x02000001" || w.PID != 77 || w.Title != "  spaced  title" || w.X != 784 || w.Y != 441 || w.Width != 392 || w.Height != 221 {
		t.Fatalf("window %+v", w)
	}
	var ff []string
	for _, c := range r.calls() {
		if c[0] == "ffmpeg" {
			ff = c
		}
	}
	for _, want := range [][]string{{"-f", "x11grab"}, {"-video_size", "1920x1080"}, {"-i", ":0.0+0,0"}, {"-frames:v", "1"}, {"-vf", "scale=1568:882:flags=area"}} {
		if i := slices.Index(ff, want[0]); i < 0 || i+1 >= len(ff) || ff[i+1] != want[1] {
			t.Fatalf("ffmpeg argv %q lacks %q", ff, want)
		}
	}
}

// TestWindowState: one window, cropped to the screen, at the desktop's scale.
func TestWindowState(t *testing.T) {
	r := newCURig(t, true)
	r.put("windows", "0x00a00001 0 50 -100 540 480 1000 host Half off\n")
	res := r.call("get_window_state", `{"window_id":"0xa00001"}`)
	if res.IsError || len(res.Content) != 2 {
		t.Fatalf("result %+v", res)
	}
	var ff []string
	for _, c := range r.calls() {
		if c[0] == "ffmpeg" {
			ff = c
		}
	}
	// Visible part: x 0..380, y 540..1080.
	if !slices.Contains(ff, "380x540") || !slices.Contains(ff, ":0.0+0,540") || !slices.Contains(ff, "scale=310:441:flags=area") {
		t.Fatalf("ffmpeg argv %q", ff)
	}
	if got := r.fails("get_window_state", `{"window_id":"0xbeef"}`); !strings.Contains(got, "no window") {
		t.Fatalf("missing window: %q", got)
	}
}

// TestListApps groups windows by process.
func TestListApps(t *testing.T) {
	r := newCURig(t, true)
	proc := t.TempDir()
	r.srv.cfg.ProcDir = proc
	if err := os.MkdirAll(filepath.Join(proc, "50"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(proc, "50", "comm"), []byte("xterm\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r.put("windows", "0x1 0 50 0 0 10 10 h a\n0x2 0 50 0 0 10 10 h b\n0x3 0 0 0 0 10 10 h c\n")
	got := r.ok("list_apps", `{}`)
	want := `{"apps":[{"pid":50,"name":"xterm","windows":["0x00000001","0x00000002"]}]}`
	if got != want {
		t.Fatalf("list_apps %s, want %s", got, want)
	}
}

// TestClipboard: the text goes to xclip on stdin and comes back; an empty
// clipboard reads as empty text.
func TestClipboard(t *testing.T) {
	r := newCURig(t, true)
	if got := r.ok("clipboard_read", `{}`); got != "" {
		t.Fatalf("empty clipboard read %q", got)
	}
	text := "$(id) -o 'x'\nline two"
	r.ok("clipboard_write", fmt.Sprintf(`{"text":%s}`, jsString(text)))
	if got := r.ok("clipboard_read", `{}`); got != text {
		t.Fatalf("clipboard %q, want %q", got, text)
	}
	want := [][]string{
		{"xclip", "-selection", "clipboard", "-o"},
		{"xclip", "-selection", "clipboard", "-i"},
		{"xclip", "-selection", "clipboard", "-o"},
	}
	if got := r.actions(); !slices.EqualFunc(got, want, slices.Equal) {
		t.Fatalf("calls %q", got)
	}
}

// TestLaunchAndKill: launch_app starts a detached program with its
// arguments as argv; kill_app refuses another user's or a missing process.
func TestLaunchAndKill(t *testing.T) {
	r := newCURig(t, true)
	out := cuDecode[map[string]any](t, r.ok("launch_app", `{"app":"myapp","args":["--flag","$(id)"]}`))
	if pid, _ := out["pid"].(float64); pid <= 0 {
		t.Fatalf("launch_app %v", out)
	}
	cuWait(t, "the app to run", func() bool {
		_, err := os.Stat(filepath.Join(r.dir, "myapp.ran"))
		return err == nil
	})
	want := []string{"myapp", "--flag", "$(id)"}
	if got := r.actions(); len(got) != 1 || !slices.Equal(got[0], want) {
		t.Fatalf("calls %q, want [%q]", got, want)
	}
	if got := r.fails("kill_app", `{"pid":2147483000}`); !strings.Contains(got, "no process") {
		t.Fatalf("kill missing pid: %q", got)
	}
	if got := r.fails("kill_app", `{"name":"no-such-process-name"}`); !strings.Contains(got, "no process named") {
		t.Fatalf("kill missing name: %q", got)
	}
}

// TestToolFailureText: a tool program that fails is a tool error with the
// first line of its stderr, never a crash.
func TestToolFailureText(t *testing.T) {
	r := newCURig(t, true)
	_, err := r.srv.run(t.Context(), "fail", nil, runOpts{})
	if err == nil || !strings.Contains(err.Error(), "something broke") || strings.Contains(err.Error(), "second line") {
		t.Fatalf("error %v", err)
	}
	if _, err := r.srv.run(t.Context(), "absent", nil, runOpts{}); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Fatalf("missing tool: %v", err)
	}
}

// cuWait polls ok for up to 10 s.
func cuWait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
