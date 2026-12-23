package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/deskstream"
	"github.com/nathabonfim59/bamboo-raft/internal/version"
)

// desktopStreamConfig is the parsed command line of `desktop stream`.
type desktopStreamConfig struct {
	addr    string
	display string
	ffmpeg  string
}

// desktopStreamMain implements the subcommand
//
//	bbraft-guest desktop stream [-desktop.stream-addr ADDR] [-desktop.display :N] [-desktop.ffmpeg PATH]
//
// the desktop video streamer (package deskstream) that the
// bbraft-desktop-stream unit runs as the sandbox user with the desktop. It
// listens on guest loopback only and never touches the guest agent.
func desktopStreamMain(args []string, stderr io.Writer) int {
	cfg, err := parseDesktopStreamFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest desktop stream:", err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("starting the desktop stream", "version", version.Version, "display", cfg.display)
	err = deskstream.Run(ctx, cfg.addr, deskstream.Options{Display: cfg.display, FFmpeg: cfg.ffmpeg, Log: log})
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest desktop stream:", err)
		return 1
	}
	return 0
}

// parseDesktopStreamFlags reads the flags, with the BBRAFT_* fallback for
// the ones the command line did not set.
func parseDesktopStreamFlags(args []string, out io.Writer) (*desktopStreamConfig, error) {
	fs := flag.NewFlagSet("bbraft-guest desktop stream", flag.ContinueOnError)
	fs.SetOutput(out)
	var c desktopStreamConfig
	fs.StringVar(&c.addr, "desktop.stream-addr", deskstream.DefaultAddr,
		"listen address, a loopback IP and port (env BBRAFT_DESKTOP_STREAM_ADDR)")
	fs.StringVar(&c.display, "desktop.display", ":0",
		"the X display to stream and send input to (env BBRAFT_DESKTOP_DISPLAY)")
	fs.StringVar(&c.ffmpeg, "desktop.ffmpeg", "ffmpeg",
		"the ffmpeg binary (env BBRAFT_DESKTOP_FFMPEG)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	explicit := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })
	for name, dst := range map[string]*string{
		"desktop.stream-addr": &c.addr,
		"desktop.display":     &c.display,
		"desktop.ffmpeg":      &c.ffmpeg,
	} {
		if !explicit[name] {
			*dst = envString(name, *dst)
		}
	}
	return &c, nil
}
