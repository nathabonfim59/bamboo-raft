package guest_test

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// procPlant puts something that is not a log at path.
var procPlant = map[string]func(t *testing.T, path string) error{
	"Fifo":      func(_ *testing.T, path string) error { return syscall.Mkfifo(path, 0o644) },
	"Directory": func(_ *testing.T, path string) error { return os.Mkdir(path, 0o755) },
	"Symlink": func(t *testing.T, path string) error {
		target := filepath.Join(t.TempDir(), "target")
		if err := os.WriteFile(target, []byte("not the log"), 0o644); err != nil {
			return err
		}
		return os.Symlink(target, path)
	},
	"Socket": func(_ *testing.T, path string) error {
		// Bound by a short relative name: a socket path is short.
		fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
		if err != nil {
			return err
		}
		defer syscall.Close(fd)
		dir, err := os.Open(filepath.Dir(path))
		if err != nil {
			return err
		}
		defer dir.Close()
		return syscall.Bind(fd, &syscall.SockaddrUnix{Name: "/proc/self/fd/" + strconv.Itoa(int(dir.Fd())) + "/" + filepath.Base(path)})
	},
}

// TestProcessReplacedLogReadsEmpty: whatever a sandbox puts in the place of a
// log reads as an empty log, in GetProcess and in AttachProcess, without
// blocking on it or following it. The other log and the process's end are
// still served.
func TestProcessReplacedLogReadsEmpty(t *testing.T) {
	for name, plant := range procPlant {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			h := newProcHarness(t, base, nil)
			const id = 270
			h.start(t, id, "echo out; echo err >&2; exit 3", nil)
			h.waitState(t, id, nodev1.ProcessState_PROCESS_STATE_EXITED)
			log := filepath.Join(base, "home/user/.bbraft/processes/270.log")
			if err := os.Remove(log); err != nil {
				t.Fatal(err)
			}
			if err := plant(t, log); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			for _, offset := range []*int64{nil, new(int64(4))} {
				out, err := h.c.GetProcess(ctx, &guestv1.GetProcessRequest{ProcessId: id, StdoutOffset: offset})
				if err != nil {
					t.Fatalf("GetProcess: %v", err)
				}
				if len(out.Stdout) != 0 || out.StdoutOffset != 0 || out.Process.StdoutSize != 0 || string(out.Stderr) != "err\n" {
					t.Errorf("GetProcess = %v, want an empty stdout", out)
				}
			}

			st, err := h.c.AttachProcess(ctx, &guestv1.AttachProcessRequest{ProcessId: id, StdoutOffset: 4})
			if err != nil {
				t.Fatal(err)
			}
			var stderr []byte
			for {
				ev, err := st.Recv()
				if err != nil {
					t.Fatalf("AttachProcess: %v", err)
				}
				if a := ev.GetAttached(); a != nil && a.StdoutOffset != 0 {
					t.Errorf("attached at %d of an empty log", a.StdoutOffset)
				}
				if ev.GetStdout() != nil {
					t.Errorf("stdout %q of an empty log", ev.GetStdout().Data)
				}
				stderr = append(stderr, ev.GetStderr().GetData()...)
				if ev.GetExit() != nil {
					if ev.GetExit().Exit.GetExitCode() != 3 {
						t.Errorf("exit = %v", ev.GetExit())
					}
					break
				}
			}
			if !bytes.Equal(stderr, []byte("err\n")) {
				t.Errorf("stderr %q", stderr)
			}
		})
	}
}

// procIdleStream is an attached caller that keeps nothing.
type procIdleStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *procIdleStream) Context() context.Context        { return s.ctx }
func (s *procIdleStream) Send(*nodev1.ProcessEvent) error { return nil }

// BenchmarkProcessAttachIdle is what attached streams of a process that
// writes nothing cost per look at its logs (one every 50 ms). Streams0 is the
// process alone, whose supervisor looks at /proc.
func BenchmarkProcessAttachIdle(b *testing.B) {
	for _, streams := range []int{0, 10} {
		b.Run("Streams"+strconv.Itoa(streams), func(b *testing.B) { procBenchIdle(b, streams) })
	}
}

func procBenchIdle(b *testing.B, streams int) {
	base := b.TempDir()
	home, tmp := filepath.Join(base, "home"), filepath.Join(base, "tmp")
	for _, d := range []string{home, tmp} {
		if err := os.Mkdir(d, 0o755); err != nil {
			b.Fatal(err)
		}
	}
	svc, err := guest.New(guest.Config{
		Log: slog.New(slog.DiscardHandler), Version: "test", UID: os.Getuid(), GID: os.Getgid(),
		NoSetGroups: true, HomeRoot: home, TmpRoot: tmp, Freezer: &fakeFreezer{},
	})
	if err != nil {
		b.Fatal(err)
	}
	p, err := svc.StartProcess(b.Context(), &guestv1.StartProcessRequest{ProcessId: 1, Command: "echo up; exec sleep 120"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { syscall.Kill(-int(p.GetPid()), syscall.SIGKILL) })
	ctx, cancel := context.WithCancel(b.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for range streams {
		wg.Go(func() {
			_ = svc.AttachProcess(&guestv1.AttachProcessRequest{ProcessId: 1}, &procIdleStream{ctx: ctx})
		})
	}
	time.Sleep(300 * time.Millisecond) // past the process's only output
	b.ReportAllocs()
	for b.Loop() {
		time.Sleep(50 * time.Millisecond)
	}
}
