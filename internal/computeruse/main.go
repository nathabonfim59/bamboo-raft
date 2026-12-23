package computeruse

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
)

// Main runs `bbraft-guest mcp computer` on stdin and stdout and returns the
// exit code. It refuses to run as root: the server acts as the user who
// started it. Diagnostics go to stderr, which harnesses show or log.
func Main(args []string, stdin io.Reader, stdout, stderr io.Writer, version string) int {
	if len(args) > 0 {
		fmt.Fprintln(stderr, "usage: bbraft-guest mcp computer (an MCP server on stdio; no arguments)")
		return 2
	}
	if os.Geteuid() == 0 {
		fmt.Fprintln(stderr, "bbraft-guest mcp computer: refusing to run as root; run it as the desktop's user")
		return 1
	}
	home, err := os.UserHomeDir()
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest mcp computer: no home directory:", err)
		return 1
	}
	log := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	srv, err := New(Config{
		Display:     os.Getenv("DISPLAY"),
		Home:        home,
		GuestSocket: guestcall.DefaultSocket,
		Version:     version,
		Log:         log,
	})
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest mcp computer:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// A signal closes stdin, which ends the read Serve is blocked in.
	if c, ok := stdin.(io.Closer); ok {
		defer context.AfterFunc(ctx, func() { _ = c.Close() })()
	}
	if err := srv.Serve(ctx, stdin, stdout); err != nil && ctx.Err() == nil {
		fmt.Fprintln(stderr, "bbraft-guest mcp computer:", err)
		return 1
	}
	return 0
}
