package deskstream

import (
	"slices"
	"strings"
	"testing"
)

// TestCapsRule: two vCPUs or fewer stream 30 fps at 5 Mbps, more 60 fps at
// 8 Mbps; a query lowers the rate and never raises it over the cap.
func TestCapsRule(t *testing.T) {
	for _, tc := range []struct {
		ncpu int
		want Caps
	}{
		{1, Caps{30, 5000}},
		{2, Caps{30, 5000}},
		{3, Caps{60, 8000}},
		{4, Caps{60, 8000}},
		{16, Caps{60, 8000}},
	} {
		if got := CapsFor(tc.ncpu); got != tc.want {
			t.Errorf("CapsFor(%d) = %+v, want %+v", tc.ncpu, got, tc.want)
		}
	}
	for _, tc := range []struct {
		caps Caps
		q    int
		want int
	}{
		{Caps{30, 5000}, 0, 30},
		{Caps{30, 5000}, 15, 15},
		{Caps{30, 5000}, 60, 30},
		{Caps{60, 8000}, 60, 60},
		{Caps{60, 8000}, 1000, 60},
		{Caps{60, 8000}, 1, 1},
		{Caps{60, 8000}, -5, 60},
	} {
		if got := tc.caps.ClampFPS(tc.q); got != tc.want {
			t.Errorf("%+v.ClampFPS(%d) = %d, want %d", tc.caps, tc.q, got, tc.want)
		}
	}
}

// TestFFmpegArgs: the encoder is baseline, constant bitrate, zerolatency,
// with an access unit delimiter per frame, FLV on stdout, and the GOP is
// two seconds; the vector holds no shell.
func TestFFmpegArgs(t *testing.T) {
	f := &FFmpeg{Display: ":0"}
	args := f.Args(EncoderConfig{Width: 1920, Height: 1080, FPS: 30, Kbps: 5000})
	joined := " " + strings.Join(args, " ") + " "
	for _, want := range []string{
		" -f x11grab ", " -framerate 30 ", " -video_size 1920x1080 ", " -i :0 ",
		" -c:v libx264 ", " -preset ultrafast ", " -tune zerolatency ", " -profile:v baseline ",
		" -g 60 ", " -keyint_min 60 ", " -b:v 5000k ", " -minrate 5000k ", " -maxrate 5000k ",
		" -x264-params nal-hrd=cbr:force-cfr=1:aud=1 ", " -flush_packets 1 ", " -f flv pipe:1 ",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("ffmpeg arguments lack %q: %s", want, joined)
		}
	}
	if slices.ContainsFunc(args, func(a string) bool { return a == "sh" || a == "-c" || strings.ContainsAny(a, ";|&$`") }) {
		t.Errorf("ffmpeg arguments look like a shell: %q", args)
	}
}
