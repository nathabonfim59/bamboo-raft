package main

import (
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestParseStatHead(t *testing.T) {
	cases := []struct {
		name, raw, comm string
		ppid            int
		ok              bool
	}{
		{"plain", "612 (bbraft-guest) S 1 612 612 0 -1 4194560", "bbraft-guest", 1, true},
		{"comm with spaces and parens", "9 (a) b (c)) R 77 9", "a) b (c)", 77, true},
		{"no parens", "612 bbraft S 1", "", 0, false},
		{"short", "612 (x) S", "", 0, false},
		{"bad ppid", "612 (x) S z", "", 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			comm, ppid, ok := parseStatHead(tc.raw)
			if comm != tc.comm || ppid != tc.ppid || ok != tc.ok {
				t.Fatalf("got %q %d %v, want %q %d %v", comm, ppid, ok, tc.comm, tc.ppid, tc.ok)
			}
		})
	}
}

func TestStatLine(t *testing.T) {
	raw := "612 (bbraft-guest) S 1 612 612 0 -1 4194560 100 0 0 0 55 66 0 0 20 0 9 0 1234 1 2"
	if got, want := statLine(raw), "(bbraft-guest) state=S utime=55 stime=66"; got != want {
		t.Fatalf("statLine = %q, want %q", got, want)
	}
	for _, bad := range []string{"", "612 x S", "612 (x) S 1"} {
		if got := statLine(bad); got != "stat unreadable" && got != "stat short" {
			t.Fatalf("statLine(%q) = %q", bad, got)
		}
	}
}

func TestKmsgText(t *testing.T) {
	cases := map[string]string{
		"6,100,5000,-;task:fr state:D\n SUBSYSTEM=x\n DEVICE=y\n": "task:fr state:D\n",
		"4,1,2,-;a;b\n": "a;b\n",
		"no header\n":   "",
		"":              "",
	}
	for in, want := range cases {
		if got := kmsgText([]byte(in)); got != want {
			t.Errorf("kmsgText(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestPickAgent(t *testing.T) {
	const (
		name     = "bbraft-guest"
		unit     = "0::/system.slice/bbraft-guest.service"
		agent    = unit + "/agent\n" // where the agent moves itself
		commands = unit + "/commands\n"
		server   = "0::/system.slice/bbraft-agent-server.service\n"
		desktop  = "0::/system.slice/bbraft-desktop-stream.service\n"
	)
	cases := []struct {
		name  string
		procs []procInfo
		want  int
		fail  string // substring of the error
	}{
		{"the agent alone", []procInfo{{612, 1, name, agent}}, 612, ""},
		{"an agent that could not move itself", []procInfo{{612, 1, name, unit + "\n"}}, 612, ""},
		// /proc lists "1042" before "612": the file helper is the same binary,
		// a child of the agent, and must not be taken for it.
		{"file helper listed first", []procInfo{{1042, 612, name, agent}, {612, 1, name, agent}}, 612, ""},
		{"file helper only", []procInfo{{1042, 612, name, agent}}, 0, "no "},
		{"nothing", []procInfo{{5, 1, "sshd", ""}}, 0, "no "},
		{"two in the unit", []procInfo{{612, 1, name, agent}, {700, 1, name, agent}}, 0, "more than one"},
		// Three units of the image run the binary, all children of pid 1.
		{"three units", []procInfo{{473, 1, name, server}, {474, 1, name, agent}, {480, 1, name, desktop}}, 474, ""},
		{"the other units only", []procInfo{{473, 1, name, server}, {480, 1, name, desktop}}, 0, "no "},
		{"a user's process left to init", []procInfo{{474, 1, name, agent}, {900, 1, name, commands}}, 474, ""},
		{"cgroup unreadable", []procInfo{{474, 1, name, "(no such process)\n"}}, 0, "no "},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pickAgent(tc.procs, name, "bbraft-guest.service")
			if tc.fail != "" {
				if err == nil || !strings.Contains(err.Error(), tc.fail) {
					t.Fatalf("pickAgent = %d, %v; want an error with %q", got, err, tc.fail)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("pickAgent = %d, %v; want %d", got, err, tc.want)
			}
		})
	}
}

func TestParseSend(t *testing.T) {
	got, err := parseSend("send 4294967295 24 262144 700")
	want := sendArgs{port: 4294967295, conns: 24, bytes: 262144, delay: 700 * time.Millisecond}
	if err != nil || got != want {
		t.Fatalf("parseSend = %+v, %v; want %+v", got, err, want)
	}
	for _, bad := range []string{
		"", "send", "send 1 2 3", "send 1 2 3 4 5", "sent 1 2 3 4",
		"send 0 1 1 1", "send 1 0 1 1", "send 1 1 0 1", "send 1 1 1 0",
		"send 4294967296 1 1 1", "send 1 65 1 1", "send 1 1 1048577 1", "send 1 1 1 10001",
		"send -1 1 1 1", "send x 1 1 1",
	} {
		if got, err := parseSend(bad); err == nil {
			t.Errorf("parseSend(%q) = %+v, want an error", bad, got)
		}
	}
}

// TestDrainKmsgEnds shows that a log that never stops growing does not hold the
// command lock for ever, with or without a time limit.
func TestDrainKmsgEnds(t *testing.T) {
	for _, limit := range []time.Duration{0, 300 * time.Millisecond} {
		var stop atomic.Bool
		t.Cleanup(func() { stop.Store(true) })
		endless := func(buf []byte) (int, error) {
			if stop.Load() {
				return 0, unix.EAGAIN
			}
			return copy(buf, "6,1,1,-;line\n"), nil
		}
		done := make(chan string, 1)
		go func() { done <- drainKmsg(endless, limit, time.Sleep) }()
		select {
		case out := <-done:
			if out == "" {
				t.Errorf("limit %v: nothing read", limit)
			}
		case <-time.After(5 * time.Second):
			stop.Store(true)
			t.Fatalf("limit %v: drainKmsg still reading after 5s of an endless log", limit)
		}
	}
}

func TestDrainKmsgQuietAndErrors(t *testing.T) {
	recs := []string{"6,1,1,-;one\n", "6,2,1,-;two\n"}
	i := 0
	read := func(buf []byte) (int, error) {
		if i < len(recs) {
			i++
			return copy(buf, recs[i-1]), nil
		}
		return 0, unix.EAGAIN
	}
	if got := drainKmsg(read, 0, func(time.Duration) {}); got != "one\ntwo\n" {
		t.Fatalf("limit 0 = %q", got)
	}
	failing := func([]byte) (int, error) { return 0, unix.EINVAL }
	if got := drainKmsg(failing, time.Second, func(time.Duration) {}); !strings.HasPrefix(got, "kmsg: ") {
		t.Fatalf("an error is not reported: %q", got)
	}
}

func TestWriteAll(t *testing.T) {
	far := time.Now().Add(time.Minute)
	noSleep := func(time.Duration) {}
	// Short writes, EINTR and EAGAIN in between: everything arrives, in order.
	var got []byte
	step := 0
	write := func(p []byte) (int, error) {
		step++
		switch step % 4 {
		case 1:
			return -1, unix.EINTR // as unix.Write answers
		case 2:
			return -1, unix.EAGAIN
		}
		n := min(3, len(p))
		got = append(got, p[:n]...)
		return n, nil
	}
	if err := writeAll(write, []byte("0123456789abcdef"), far, noSleep); err != nil || string(got) != "0123456789abcdef" {
		t.Fatalf("writeAll = %v, wrote %q", err, got)
	}
	// A console that never takes a byte ends at the deadline.
	stuck := func([]byte) (int, error) { return 0, unix.EAGAIN }
	start := time.Now()
	if err := writeAll(stuck, []byte("x"), time.Now().Add(100*time.Millisecond), time.Sleep); err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("a stuck console: err %v after %v", err, time.Since(start))
	}
	// Another error is returned at once; a write of nothing is no progress.
	if err := writeAll(func([]byte) (int, error) { return 0, unix.EIO }, []byte("x"), far, noSleep); !errors.Is(err, unix.EIO) {
		t.Fatalf("EIO: %v", err)
	}
	if err := writeAll(func([]byte) (int, error) { return 0, nil }, []byte("x"), far, noSleep); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("no progress: %v", err)
	}
}
