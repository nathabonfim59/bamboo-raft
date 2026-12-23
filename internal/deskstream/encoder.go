package deskstream

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

// Caps is the most the encoder may do on this machine.
type Caps struct {
	FPS  int
	Kbps int
}

// The caps rule (docs/desktop-stream.md, "Caps"), from the M6 spike: one
// 1080p30 encode costs about a third of a core and 1080p60 about three
// quarters, so a machine of two vCPUs or fewer streams 30 fps at 5 Mbps and
// a larger one 60 fps at 8 Mbps. Both at the screen's native size.
const (
	smallMaxCPUs  = 2
	smallCapFPS   = 30
	smallCapKbps  = 5000
	largeCapFPS   = 60
	largeCapKbps  = 8000
	minFPS        = 1
	gopSeconds    = 2
	floorKbps     = 800
	stderrLines   = 20
	stderrLineMax = 300
)

// CapsFor returns the caps of a machine with ncpu CPUs.
func CapsFor(ncpu int) Caps {
	if ncpu <= smallMaxCPUs {
		return Caps{FPS: smallCapFPS, Kbps: smallCapKbps}
	}
	return Caps{FPS: largeCapFPS, Kbps: largeCapKbps}
}

// ClampFPS applies a viewer's fps query to the caps: it may lower the rate,
// never raise it. Zero means no query (the cap).
func (c Caps) ClampFPS(q int) int {
	if q <= 0 {
		return c.FPS
	}
	return min(max(q, minFPS), c.FPS)
}

// EncoderConfig is one encode.
type EncoderConfig struct {
	Width, Height int
	FPS           int
	Kbps          int
}

// Source produces access units for one encode: Run encodes with cfg and
// calls emit for each access unit, in order, until ctx ends (it then returns
// ctx's error or nil) or the encode fails. Every Run starts with a keyframe.
type Source interface {
	Run(ctx context.Context, cfg EncoderConfig, emit func(AccessUnit)) error
}

// FFmpeg is the Source that runs ffmpeg: x11grab of the display into libx264
// (ultrafast, zerolatency, baseline, constant bitrate, an access unit
// delimiter per frame), muxed as FLV on its stdout, which ReadFLV frames.
type FFmpeg struct {
	// Path is the ffmpeg binary; empty is "ffmpeg" on PATH.
	Path string
	// Display is the X display to grab, such as ":0".
	Display string
	// Log receives ffmpeg's warnings (bounded).
	Log *slog.Logger
}

// Args is ffmpeg's argument vector for cfg (without the program name).
func (f *FFmpeg) Args(cfg EncoderConfig) []string {
	k := strconv.Itoa(cfg.Kbps) + "k"
	gop := strconv.Itoa(gopSeconds * cfg.FPS)
	return []string{
		"-nostdin", "-hide_banner", "-nostats", "-loglevel", "warning",
		"-f", "x11grab", "-draw_mouse", "1", "-framerate", strconv.Itoa(cfg.FPS),
		"-video_size", fmt.Sprintf("%dx%d", cfg.Width, cfg.Height), "-i", f.Display,
		"-an", "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
		"-profile:v", "baseline", "-pix_fmt", "yuv420p", "-bf", "0",
		"-g", gop, "-keyint_min", gop, "-sc_threshold", "0",
		"-b:v", k, "-minrate", k, "-maxrate", k, "-bufsize", strconv.Itoa(max(cfg.Kbps/2, 1)) + "k",
		"-x264-params", "nal-hrd=cbr:force-cfr=1:aud=1",
		"-flush_packets", "1", "-flvflags", "no_duration_filesize", "-f", "flv", "pipe:1",
	}
}

// Run starts ffmpeg from an argument vector (never a shell) in its own
// process group, which is killed when ctx ends.
func (f *FFmpeg) Run(ctx context.Context, cfg EncoderConfig, emit func(AccessUnit)) error {
	if cfg.Width <= 0 || cfg.Height <= 0 || cfg.FPS <= 0 || cfg.Kbps <= 0 {
		return fmt.Errorf("ffmpeg: bad config %+v", cfg)
	}
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, cmp.Or(f.Path, "ffmpeg"), f.Args(cfg)...)
	cmd.Env = append(os.Environ(), "DISPLAY="+f.Display)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 2 * time.Second
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("ffmpeg: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return fmt.Errorf("ffmpeg: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("ffmpeg: start: %w", err)
	}
	go logLines(f.Log, stderr)
	rerr := ReadFLV(stdout, cfg.Width, cfg.Height, emit)
	// A reader error leaves ffmpeg writing into a pipe nobody reads: end it.
	cancel()
	werr := cmd.Wait()
	if parent.Err() != nil {
		return nil // stopped on purpose: the reader saw the pipe close
	}
	if rerr != nil {
		return fmt.Errorf("ffmpeg: %w", rerr)
	}
	if werr != nil {
		return fmt.Errorf("ffmpeg: %w", werr)
	}
	return errors.New("ffmpeg: ended")
}

// logLines logs at most stderrLines lines of r, each cut to stderrLineMax
// bytes, and discards the rest.
func logLines(log *slog.Logger, r io.Reader) {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 4096), 64<<10)
	n := 0
	for s.Scan() {
		if n < stderrLines && log != nil {
			line := s.Text()
			if len(line) > stderrLineMax {
				line = line[:stderrLineMax]
			}
			log.Warn("ffmpeg", "line", line)
		}
		n++
	}
	_, _ = io.Copy(io.Discard, r)
}
