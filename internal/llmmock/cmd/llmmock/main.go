// Command llmmock serves the scripted mock LLM provider of package llmmock on
// its own, so a test machine can point real agent harnesses at it.
//
//	llmmock -addr 127.0.0.1:0 -script script.json -record requests.jsonl
//
// The first line on stdout is the listening address (host:port). The server
// runs until SIGINT or SIGTERM. With -record, one JSON line per request is
// appended to the file: the fields of llmmock.Recorded (never a key value),
// plus the raw request body only when -record-bodies is given. Flags fall back
// to BBRAFT_LLMMOCK_ADDR, BBRAFT_LLMMOCK_SCRIPT and BBRAFT_LLMMOCK_RECORD.
//
// Point a harness at it with ANTHROPIC_BASE_URL=http://<addr>/anthropic or
// OPENAI_BASE_URL=http://<addr>/openai/v1 and any non-empty key. The script
// format is described in package llmmock. It is test tooling: the Makefile's
// build target does not ship it.
package main

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/llmmock"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "llmmock:", err)
		os.Exit(1)
	}
}

// run serves until ctx ends. It writes the listening address to stdout
// before it accepts a request.
func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("llmmock", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", cmp.Or(os.Getenv("BBRAFT_LLMMOCK_ADDR"), "127.0.0.1:0"), "address to listen on")
	scriptPath := fs.String("script", os.Getenv("BBRAFT_LLMMOCK_SCRIPT"), "script JSON file (default: answer \"ok\")")
	recordPath := fs.String("record", os.Getenv("BBRAFT_LLMMOCK_RECORD"), "append one JSON line per request to this file")
	recordBodies := fs.Bool("record-bodies", false, "include the raw request body in each record line")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	var script llmmock.Script
	if *scriptPath != "" {
		var err error
		if script, err = llmmock.LoadScript(*scriptPath); err != nil {
			return err
		}
	}
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	opts := llmmock.Options{RecordBodies: *recordBodies, Logger: logger}
	if *recordPath != "" {
		f, err := os.OpenFile(*recordPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("open record file: %w", err)
		}
		defer f.Close()
		var mu sync.Mutex
		opts.OnRecord = func(rec llmmock.Recorded) {
			line, err := json.Marshal(rec)
			if err != nil {
				logger.Error("encode record", "err", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if _, err := f.Write(append(line, '\n')); err != nil {
				logger.Error("write record", "err", err)
			}
		}
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintln(stdout, ln.Addr().String()); err != nil {
		_ = ln.Close()
		return err
	}
	srv := &http.Server{
		Handler:           llmmock.New(script, opts).Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		_ = srv.Close() // streams still open after the grace period
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
