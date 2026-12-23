package computeruse

import "testing"

// TestScaleRoundTrip: for every screenshot coordinate, the screen pixel it
// maps to maps back to it, and stays on the screen; the screenshot's long
// side is at most MaxShotSide and keeps the aspect ratio.
func TestScaleRoundTrip(t *testing.T) {
	for _, c := range []struct {
		name         string
		w, h, sw, sh int
	}{
		{"fullhd", 1920, 1080, 1568, 882},
		{"small", 1280, 800, 1280, 800},
		{"exact", 1568, 1000, 1568, 1000},
		{"oneover", 1569, 1000, 1568, 999},
		{"uhd", 3840, 2160, 1568, 882},
		{"portrait", 1080, 1920, 882, 1568},
		{"thin", 4000, 3, 1568, 1},
		{"tiny", 1, 1, 1, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := newGeom(c.w, c.h)
			if g.SW != c.sw || g.SH != c.sh {
				t.Fatalf("screenshot %dx%d, want %dx%d", g.SW, g.SH, c.sw, c.sh)
			}
			for x := range g.SW {
				sx := g.screenX(x)
				if sx < 0 || sx >= g.W {
					t.Fatalf("x %d maps off the screen to %d", x, sx)
				}
				if back := g.shotX(sx); back != x {
					t.Fatalf("x %d -> screen %d -> %d", x, sx, back)
				}
			}
			for y := range g.SH {
				sy := g.screenY(y)
				if sy < 0 || sy >= g.H {
					t.Fatalf("y %d maps off the screen to %d", y, sy)
				}
				if back := g.shotY(sy); back != y {
					t.Fatalf("y %d -> screen %d -> %d", y, sy, back)
				}
			}
			// Every screen pixel lands in the screenshot, monotonically.
			prev := 0
			for x := range g.W {
				s := g.shotX(x)
				if s < prev || s >= g.SW {
					t.Fatalf("screen x %d -> %d (previous %d)", x, s, prev)
				}
				prev = s
			}
		})
	}
}

// TestScalePoint: the edges of screenshot space are accepted, one past is
// not.
func TestScalePoint(t *testing.T) {
	g := newGeom(1920, 1080)
	for _, c := range []struct {
		x, y   int
		ok     bool
		sx, sy int
	}{
		{0, 0, true, 0, 0},
		{1567, 881, true, 1919, 1079},
		{784, 441, true, 960, 540},
		{1568, 0, false, 0, 0},
		{0, 882, false, 0, 0},
		{-1, 0, false, 0, 0},
	} {
		sx, sy, err := g.point(c.x, c.y)
		if (err == nil) != c.ok || (c.ok && (sx != c.sx || sy != c.sy)) {
			t.Errorf("point(%d, %d) = %d, %d, %v", c.x, c.y, sx, sy, err)
		}
	}
	// Negative screen coordinates (a window partly off the screen) map by
	// the same rule, rounding down.
	if got := g.shotX(-100); got != -82 {
		t.Errorf("shotX(-100) = %d, want -82", got)
	}
}
