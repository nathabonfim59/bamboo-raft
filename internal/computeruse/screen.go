package computeruse

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// MaxShotSide is the longest side of a screenshot, in pixels: a larger
// screen is scaled down to it, and every coordinate is in that space.
const MaxShotSide = 1568

// geom maps between the screen (W x H) and screenshot space (SW x SH). SW
// and SH are never larger than W and H: the screen is only scaled down.
type geom struct {
	W, H   int // the screen
	SW, SH int // the screenshot
}

// newGeom returns the mapping for a screen of w x h pixels.
func newGeom(w, h int) geom {
	g := geom{W: w, H: h, SW: w, SH: h}
	long := max(w, h)
	if long > MaxShotSide {
		g.SW = max((w*MaxShotSide+long/2)/long, 1)
		g.SH = max((h*MaxShotSide+long/2)/long, 1)
	}
	return g
}

// toScreen maps a screenshot pixel to the screen pixel under its center.
// Pixel centers make the round trip exact: shotX(screenX(x)) == x for every
// x in [0, SW), and the same for y.
func toScreen(x, shot, screen int) int { return ((2*x + 1) * screen) / (2 * shot) }

// screenX and screenY map screenshot coordinates to the screen.
func (g geom) screenX(x int) int { return toScreen(x, g.SW, g.W) }
func (g geom) screenY(y int) int { return toScreen(y, g.SH, g.H) }

// shotX and shotY map a screen pixel to the screenshot pixel under its
// center. A coordinate off the screen (a window partly outside it) maps by
// the same rule, rounding down.
func (g geom) shotX(x int) int { return floorDiv((2*x+1)*g.SW, 2*g.W) }
func (g geom) shotY(y int) int { return floorDiv((2*y+1)*g.SH, 2*g.H) }

// screenLen* and shotLen* map a length (a width or a height), rounded, at
// least 1.
func (g geom) screenLenX(l int) int { return max((l*g.W+g.SW/2)/g.SW, 1) }
func (g geom) screenLenY(l int) int { return max((l*g.H+g.SH/2)/g.SH, 1) }
func (g geom) shotLenX(l int) int   { return max((l*g.SW+g.W/2)/g.W, 1) }
func (g geom) shotLenY(l int) int   { return max((l*g.SH+g.H/2)/g.H, 1) }

func floorDiv(a, b int) int {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}

// point checks a screenshot coordinate and maps it to the screen.
func (g geom) point(x, y int) (int, int, error) {
	if x < 0 || x >= g.SW || y < 0 || y >= g.SH {
		return 0, 0, fmt.Errorf("(%d, %d) is outside the screenshot (%dx%d): coordinates are in screenshot space", x, y, g.SW, g.SH)
	}
	return g.screenX(x), g.screenY(y), nil
}

// geometry asks the display for its size.
func (s *Server) geometry(ctx context.Context) (geom, error) {
	out, err := s.run(ctx, "xdotool", []string{"getdisplaygeometry"}, runOpts{timeout: 5 * time.Second, maxOut: 256})
	if err != nil {
		return geom{}, err
	}
	f := strings.Fields(string(out))
	if len(f) != 2 {
		return geom{}, fmt.Errorf("xdotool getdisplaygeometry: unexpected answer")
	}
	w, err1 := strconv.Atoi(f[0])
	h, err2 := strconv.Atoi(f[1])
	if err1 != nil || err2 != nil || w < 1 || h < 1 || w > 16384 || h > 16384 {
		return geom{}, fmt.Errorf("xdotool getdisplaygeometry: unexpected answer")
	}
	return newGeom(w, h), nil
}

// pngMagic starts every PNG file.
var pngMagic = []byte("\x89PNG\r\n\x1a\n")

// maxShotBytes bounds one screenshot.
const maxShotBytes = 32 << 20

// capture grabs the screen rectangle (x, y, w, h), in screen pixels and
// inside the screen, as one PNG frame scaled to sw x sh.
func (s *Server) capture(ctx context.Context, x, y, w, h, sw, sh int) ([]byte, error) {
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "x11grab", "-draw_mouse", "1",
		"-video_size", fmt.Sprintf("%dx%d", w, h),
		"-i", fmt.Sprintf("%s.0+%d,%d", s.display, x, y),
		"-frames:v", "1",
	}
	if sw != w || sh != h {
		args = append(args, "-vf", fmt.Sprintf("scale=%d:%d:flags=area", sw, sh))
	}
	args = append(args, "-f", "image2pipe", "-c:v", "png", "-")
	out, err := s.run(ctx, "ffmpeg", args, runOpts{timeout: 15 * time.Second, maxOut: maxShotBytes})
	if err != nil {
		return nil, err
	}
	if !bytes.HasPrefix(out, pngMagic) {
		return nil, fmt.Errorf("ffmpeg did not write a PNG image")
	}
	return out, nil
}
