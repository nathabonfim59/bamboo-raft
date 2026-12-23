package main

import (
	"io"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/deskstream"
)

// TestDesktopStreamFlags: the environment fills what the command line
// leaves out; a flag wins over its variable.
func TestDesktopStreamFlags(t *testing.T) {
	t.Setenv("BBRAFT_DESKTOP_DISPLAY", ":1")
	t.Setenv("BBRAFT_DESKTOP_STREAM_ADDR", "127.0.0.1:9")
	c, err := parseDesktopStreamFlags([]string{"-desktop.stream-addr", "127.0.0.1:7000"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != "127.0.0.1:7000" || c.display != ":1" || c.ffmpeg != "ffmpeg" {
		t.Fatalf("config %+v", *c)
	}
	if _, err := parseDesktopStreamFlags([]string{"extra"}, io.Discard); err == nil {
		t.Fatal("an extra argument was accepted")
	}
}

// TestDesktopStreamDefaultAddr: without flags or environment the streamer
// listens on the loopback port.
func TestDesktopStreamDefaultAddr(t *testing.T) {
	c, err := parseDesktopStreamFlags(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.addr != deskstream.DefaultAddr || c.display != ":0" {
		t.Fatalf("config %+v", *c)
	}
}
