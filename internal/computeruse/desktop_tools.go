package computeruse

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// ---- look ----

func toolScreenSize(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	return textJSON(map[string]int{
		"width": g.SW, "height": g.SH, "screen_width": g.W, "screen_height": g.H,
	}), nil
}

func toolDesktopState(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	png, err := s.capture(ctx, 0, 0, g.W, g.H, g.SW, g.SH)
	if err != nil {
		return nil, err
	}
	state := map[string]any{"width": g.SW, "height": g.SH}
	// The window list is a bonus: a desktop without a window manager answer
	// still gets its screenshot.
	if ws, err := s.windows(ctx, g); err == nil {
		state["windows"] = ws
	}
	return append(textJSON(state), imageContent(png)), nil
}

func toolWindowState(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		WindowID *string `json:"window_id"`
	}](args)
	if err != nil {
		return nil, err
	}
	id, err := checkWindowID(a.WindowID)
	if err != nil {
		return nil, err
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	w, err := s.window(ctx, g, id)
	if err != nil {
		return nil, err
	}
	// The part of the window on the screen, in screen pixels.
	x0, y0 := max(w.sx, 0), max(w.sy, 0)
	x1, y1 := min(w.sx+w.sw, g.W), min(w.sy+w.sh, g.H)
	if x1 <= x0 || y1 <= y0 {
		return nil, &toolError{fmt.Sprintf("window %s is not on the screen", id)}
	}
	png, err := s.capture(ctx, x0, y0, x1-x0, y1-y0, g.shotLenX(x1-x0), g.shotLenY(y1-y0))
	if err != nil {
		return nil, err
	}
	state := map[string]any{
		"window": w, "image_x": g.shotX(x0), "image_y": g.shotY(y0),
		"note": "the image is the visible part of the window at the desktop screenshot's scale; (image_x, image_y) is its top-left corner in screenshot space",
	}
	return append(textJSON(state), imageContent(png)), nil
}

func toolListWindows(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	ws, err := s.windows(ctx, g)
	if err != nil {
		return nil, err
	}
	return textJSON(map[string]any{"windows": ws}), nil
}

func toolListApps(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	ws, err := s.windows(ctx, g)
	if err != nil {
		return nil, err
	}
	type app struct {
		PID     int      `json:"pid"`
		Name    string   `json:"name"`
		Windows []string `json:"windows"`
	}
	apps := []*app{}
	byPID := map[int]*app{}
	for _, w := range ws {
		if w.PID <= 0 {
			continue
		}
		a := byPID[w.PID]
		if a == nil {
			a = &app{PID: w.PID, Name: s.procName(w.PID)}
			byPID[w.PID] = a
			apps = append(apps, a)
		}
		a.Windows = append(a.Windows, w.ID)
	}
	return textJSON(map[string]any{"apps": apps}), nil
}

// window is one top-level window, as wmctrl reports it.
type window struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	PID    int    `json:"pid"`
	X      int    `json:"x"`
	Y      int    `json:"y"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	// The frame in screen pixels.
	sx, sy, sw, sh int
}

// wmctrlLineRe is one line of `wmctrl -l -p -G`: id, desktop, pid, x, y,
// width, height, client machine, title.
var wmctrlLineRe = regexp.MustCompile(`^(0x[0-9a-fA-F]+)\s+(-?\d+)\s+(\d+)\s+(-?\d+)\s+(-?\d+)\s+(\d+)\s+(\d+)\s+(\S+)(?: (.*))?$`)

// parseWindows reads `wmctrl -l -p -G`; lines it cannot read are skipped.
func parseWindows(out []byte, g geom) []window {
	ws := []window{}
	for line := range strings.Lines(string(out)) {
		m := wmctrlLineRe.FindStringSubmatch(strings.TrimRight(line, "\r\n"))
		if m == nil {
			continue
		}
		n := make([]int, 5)
		ok := true
		for i, f := range m[3:8] {
			v, err := strconv.Atoi(f)
			if err != nil {
				ok = false
				break
			}
			n[i] = v
		}
		if !ok {
			continue
		}
		id, err := strconv.ParseUint(m[1][2:], 16, 32)
		if err != nil {
			continue
		}
		ws = append(ws, window{
			ID: fmt.Sprintf("0x%08x", id), Title: strings.ToValidUTF8(m[9], "\uFFFD"), PID: n[0],
			X: g.shotX(n[1]), Y: g.shotY(n[2]), Width: g.shotLenX(n[3]), Height: g.shotLenY(n[4]),
			sx: n[1], sy: n[2], sw: n[3], sh: n[4],
		})
	}
	return ws
}

// windows lists the top-level windows.
func (s *Server) windows(ctx context.Context, g geom) ([]window, error) {
	out, err := s.run(ctx, "wmctrl", []string{"-l", "-p", "-G"}, runOpts{timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	return parseWindows(out, g), nil
}

// window finds one window by id.
func (s *Server) window(ctx context.Context, g geom, id string) (window, error) {
	want, _ := strconv.ParseUint(id[2:], 16, 32)
	ws, err := s.windows(ctx, g)
	if err != nil {
		return window{}, err
	}
	for _, w := range ws {
		if v, _ := strconv.ParseUint(w.ID[2:], 16, 32); v == want {
			return w, nil
		}
	}
	return window{}, &toolError{fmt.Sprintf("no window %s (see list_windows)", id)}
}

// procName is a process's name, or "" when it cannot be read.
func (s *Server) procName(pid int) string {
	b, err := os.ReadFile(filepath.Join(s.cfg.ProcDir, strconv.Itoa(pid), "comm"))
	if err != nil {
		return ""
	}
	return strings.ToValidUTF8(strings.TrimSpace(string(b)), "\uFFFD")
}

// procOwner is the uid owning a process, or -1.
func (s *Server) procOwner(pid int) int {
	fi, err := os.Stat(filepath.Join(s.cfg.ProcDir, strconv.Itoa(pid)))
	if err != nil {
		return -1
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return -1
	}
	return int(st.Uid)
}

// ---- point and type ----

// xdo runs xdotool with args.
func (s *Server) xdo(ctx context.Context, timeout time.Duration, args ...string) error {
	_, err := s.run(ctx, "xdotool", args, runOpts{timeout: timeout, maxOut: 64 << 10})
	return err
}

// pointArgs are the arguments of the tools that take one point.
type pointArgs struct {
	X *int `json:"x"`
	Y *int `json:"y"`
}

// screenPoint decodes and maps the point of a tool's arguments.
func (s *Server) screenPoint(ctx context.Context, x, y *int) (string, string, error) {
	if x == nil || y == nil {
		return "", "", badArg("x and y are required")
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return "", "", err
	}
	sx, sy, err := g.point(*x, *y)
	if err != nil {
		return "", "", &toolError{err.Error()}
	}
	return strconv.Itoa(sx), strconv.Itoa(sy), nil
}

func toolClick(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		X      *int   `json:"x"`
		Y      *int   `json:"y"`
		Button string `json:"button"`
	}](args)
	if err != nil {
		return nil, err
	}
	button := map[string]string{"": "1", "left": "1", "middle": "2", "right": "3"}[a.Button]
	if button == "" {
		return nil, badArg("button must be left, middle or right")
	}
	x, y, err := s.screenPoint(ctx, a.X, a.Y)
	if err != nil {
		return nil, err
	}
	return done(s.xdo(ctx, 5*time.Second, "mousemove", x, y, "click", button))
}

func toolDoubleClick(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[pointArgs](args)
	if err != nil {
		return nil, err
	}
	x, y, err := s.screenPoint(ctx, a.X, a.Y)
	if err != nil {
		return nil, err
	}
	return done(s.xdo(ctx, 5*time.Second, "mousemove", x, y, "click", "--repeat", "2", "--delay", "80", "1"))
}

func toolRightClick(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[pointArgs](args)
	if err != nil {
		return nil, err
	}
	x, y, err := s.screenPoint(ctx, a.X, a.Y)
	if err != nil {
		return nil, err
	}
	return done(s.xdo(ctx, 5*time.Second, "mousemove", x, y, "click", "3"))
}

func toolMoveCursor(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[pointArgs](args)
	if err != nil {
		return nil, err
	}
	x, y, err := s.screenPoint(ctx, a.X, a.Y)
	if err != nil {
		return nil, err
	}
	return done(s.xdo(ctx, 5*time.Second, "mousemove", x, y))
}

func toolDrag(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		FromX *int `json:"from_x"`
		FromY *int `json:"from_y"`
		ToX   *int `json:"to_x"`
		ToY   *int `json:"to_y"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.FromX == nil || a.FromY == nil || a.ToX == nil || a.ToY == nil {
		return nil, badArg("from_x, from_y, to_x and to_y are required")
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	x1, y1, err := g.point(*a.FromX, *a.FromY)
	if err != nil {
		return nil, &toolError{err.Error()}
	}
	x2, y2, err := g.point(*a.ToX, *a.ToY)
	if err != nil {
		return nil, &toolError{err.Error()}
	}
	return done(s.xdo(ctx, 10*time.Second,
		"mousemove", strconv.Itoa(x1), strconv.Itoa(y1), "mousedown", "1", "sleep", "0.1",
		"mousemove", strconv.Itoa(x2), strconv.Itoa(y2), "sleep", "0.1", "mouseup", "1"))
}

func toolScroll(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		X         *int   `json:"x"`
		Y         *int   `json:"y"`
		Direction string `json:"direction"`
		Amount    *int   `json:"amount"`
	}](args)
	if err != nil {
		return nil, err
	}
	button := map[string]string{"up": "4", "down": "5", "left": "6", "right": "7"}[a.Direction]
	if button == "" {
		return nil, badArg("direction must be up, down, left or right")
	}
	amount := 3
	if a.Amount != nil {
		amount = *a.Amount
	}
	if amount < 1 || amount > maxScroll {
		return nil, badArg("amount must be between 1 and %d", maxScroll)
	}
	x, y, err := s.screenPoint(ctx, a.X, a.Y)
	if err != nil {
		return nil, err
	}
	return done(s.xdo(ctx, 10*time.Second, "mousemove", x, y, "click", "--repeat", strconv.Itoa(amount), "--delay", "30", button))
}

func toolTypeText(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Text *string `json:"text"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.Text == nil {
		return nil, badArg("text is required")
	}
	if err := checkText("text", *a.Text, maxTypeText); err != nil {
		return nil, err
	}
	if *a.Text == "" {
		return done(nil)
	}
	// 12 ms a character, plus room: 8 KiB of text fits in about 2 minutes.
	timeout := 10*time.Second + time.Duration(len(*a.Text))*15*time.Millisecond
	// The text is one argv string after "--": never parsed by a shell, and
	// never read as an option even when it starts with a dash.
	return done(s.xdo(ctx, timeout, "type", "--delay", "12", "--", *a.Text))
}

func toolPressKey(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Key    *string `json:"key"`
		Repeat *int    `json:"repeat"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.Key == nil {
		return nil, badArg("key is required")
	}
	combo, err := keyCombo(*a.Key)
	if err != nil {
		return nil, err
	}
	repeat := 1
	if a.Repeat != nil {
		repeat = *a.Repeat
	}
	if repeat < 1 || repeat > 50 {
		return nil, badArg("repeat must be between 1 and 50")
	}
	return done(s.xdo(ctx, 10*time.Second, "key", "--repeat", strconv.Itoa(repeat), "--delay", "30", "--", combo))
}

func toolHotkey(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Keys []string `json:"keys"`
	}](args)
	if err != nil {
		return nil, err
	}
	if len(a.Keys) == 0 || len(a.Keys) > maxKeys {
		return nil, badArg("keys must hold 1 to %d key names", maxKeys)
	}
	parts := make([]string, len(a.Keys))
	for i, k := range a.Keys {
		if parts[i], err = keysym(k); err != nil {
			return nil, err
		}
	}
	return done(s.xdo(ctx, 5*time.Second, "key", "--", strings.Join(parts, "+")))
}

// done is the result of a tool that only acts.
func done(err error) ([]content, error) {
	if err != nil {
		return nil, err
	}
	return []content{{Type: "text", Text: "ok"}}, nil
}

// ---- apps and windows ----

func toolLaunchApp(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		App  *string  `json:"app"`
		Args []string `json:"args"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.App == nil {
		return nil, badArg("app is required")
	}
	app := *a.App
	if !appNameRe.MatchString(app) && !(filepath.IsAbs(app) && filepath.Clean(app) == app && checkText("app", app, 4096) == nil) {
		return nil, badArg("app must be a command name on PATH or an absolute path")
	}
	if len(a.Args) > maxArgs {
		return nil, badArg("at most %d arguments", maxArgs)
	}
	for _, arg := range a.Args {
		if err := checkText("an argument", arg, maxArgLen); err != nil {
			return nil, err
		}
	}
	pid, err := s.startDetached(app, a.Args)
	if err != nil {
		return nil, &toolError{err.Error()}
	}
	return textJSON(map[string]any{"pid": pid, "app": app}), nil
}

func toolKillApp(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		PID  *int    `json:"pid"`
		Name *string `json:"name"`
	}](args)
	if err != nil {
		return nil, err
	}
	if (a.PID == nil) == (a.Name == nil) {
		return nil, badArg("give exactly one of pid and name")
	}
	var pids []int
	if a.PID != nil {
		pid := *a.PID
		if pid <= 1 || pid == os.Getpid() {
			return nil, badArg("pid %d cannot be ended", pid)
		}
		if s.procOwner(pid) != s.uid {
			return nil, &toolError{fmt.Sprintf("no process %d of this user", pid)}
		}
		pids = []int{pid}
	} else {
		name := *a.Name
		if !appNameRe.MatchString(name) {
			return nil, badArg("name must be a process name such as chromium")
		}
		pids = s.procsNamed(name)
		if len(pids) == 0 {
			return nil, &toolError{fmt.Sprintf("no process named %s of this user", name)}
		}
	}
	var ended []int
	for _, pid := range pids {
		if err := syscall.Kill(pid, syscall.SIGTERM); err == nil {
			ended = append(ended, pid)
		}
	}
	if len(ended) == 0 {
		return nil, &toolError{"the process could not be signaled"}
	}
	return textJSON(map[string]any{"signaled": ended}), nil
}

// procsNamed lists this user's processes whose name is name, except the
// server itself.
func (s *Server) procsNamed(name string) []int {
	entries, err := os.ReadDir(s.cfg.ProcDir)
	if err != nil {
		return nil
	}
	var pids []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 1 || pid == os.Getpid() {
			continue
		}
		if s.procName(pid) == name && s.procOwner(pid) == s.uid {
			pids = append(pids, pid)
		}
	}
	slices.Sort(pids)
	return pids
}

func toolBringToFront(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		WindowID *string `json:"window_id"`
	}](args)
	if err != nil {
		return nil, err
	}
	id, err := checkWindowID(a.WindowID)
	if err != nil {
		return nil, err
	}
	_, err = s.run(ctx, "wmctrl", []string{"-i", "-a", id}, runOpts{timeout: 5 * time.Second})
	return done(err)
}

func toolSetWindowFrame(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		WindowID *string `json:"window_id"`
		X        *int    `json:"x"`
		Y        *int    `json:"y"`
		Width    *int    `json:"width"`
		Height   *int    `json:"height"`
	}](args)
	if err != nil {
		return nil, err
	}
	id, err := checkWindowID(a.WindowID)
	if err != nil {
		return nil, err
	}
	if a.X == nil || a.Y == nil || a.Width == nil || a.Height == nil {
		return nil, badArg("x, y, width and height are required")
	}
	g, err := s.geometry(ctx)
	if err != nil {
		return nil, err
	}
	x, y, err := g.point(*a.X, *a.Y)
	if err != nil {
		return nil, &toolError{err.Error()}
	}
	if *a.Width < 1 || *a.Height < 1 || *a.X+*a.Width > g.SW || *a.Y+*a.Height > g.SH {
		return nil, badArg("the frame must have a positive size and fit in the screenshot (%dx%d)", g.SW, g.SH)
	}
	w, h := g.screenLenX(*a.Width), g.screenLenY(*a.Height)
	// A maximized window ignores a new frame.
	if _, err := s.run(ctx, "wmctrl", []string{"-i", "-r", id, "-b", "remove,maximized_vert,maximized_horz"}, runOpts{timeout: 5 * time.Second}); err != nil {
		return nil, err
	}
	frame := fmt.Sprintf("0,%d,%d,%d,%d", x, y, w, h)
	_, err = s.run(ctx, "wmctrl", []string{"-i", "-r", id, "-e", frame}, runOpts{timeout: 5 * time.Second})
	return done(err)
}

// ---- clipboard ----

func toolClipboardRead(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	if _, err := decodeArgs[struct{}](args); err != nil {
		return nil, err
	}
	out, err := s.run(ctx, "xclip", []string{"-selection", "clipboard", "-o"}, runOpts{timeout: 5 * time.Second, maxOut: maxClipboard})
	if err != nil {
		// xclip fails when the clipboard holds nothing (or no text).
		if strings.Contains(err.Error(), "target") && strings.Contains(err.Error(), "not available") {
			return []content{{Type: "text", Text: ""}}, nil
		}
		return nil, err
	}
	return []content{{Type: "text", Text: string(bytes.ToValidUTF8(out, []byte("\uFFFD")))}}, nil
}

func toolClipboardWrite(ctx context.Context, s *Server, args jsontext.Value) ([]content, error) {
	a, err := decodeArgs[struct {
		Text *string `json:"text"`
	}](args)
	if err != nil {
		return nil, err
	}
	if a.Text == nil {
		return nil, badArg("text is required")
	}
	if err := checkText("text", *a.Text, maxClipboard); err != nil {
		return nil, err
	}
	// The text goes on stdin. xclip forks a child that serves the selection
	// until another client takes it: its group is left alone.
	_, err = s.run(ctx, "xclip", []string{"-selection", "clipboard", "-i"}, runOpts{
		stdin: []byte(*a.Text), timeout: 5 * time.Second, keepGroup: true,
	})
	return done(err)
}
