package outjournal

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

func TestOpenOptions(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*Options)
		ok   bool
	}{
		{"default share", func(*Options) {}, true},
		{"share equal to all", func(o *Options) { o.MaxSandboxBytes = o.MaxBytes }, true},
		{"share above all", func(o *Options) { o.MaxSandboxBytes = o.MaxBytes + 1 }, false},
		{"share too small", func(o *Options) { o.MaxSandboxBytes = MinSandboxBytes - 1 }, false},
		{"no bound", func(o *Options) { o.MaxBytes = 0 }, false},
		{"no boot id", func(o *Options) { o.BootID = "" }, false},
		{"no logger", func(o *Options) { o.Log = nil }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := testOptions(t.TempDir())
			tc.set(&opts)
			s, err := Open(opts)
			if (err == nil) != tc.ok {
				t.Fatalf("Open = %v, want ok %v", err, tc.ok)
			}
			if err == nil {
				mustClose(t, s)
			}
		})
	}
}

func TestHostileIDs(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, testOptions(dir))
	defer mustClose(t, s)
	for _, id := range []string{"", ".", "..", "a/b", "../x", "a.b", "a\x00b", "ü", strings.Repeat("a", 65), ".drop-x"} {
		if _, err := s.Create(Spec{Sandbox: sbA, Command: id}); !errors.Is(err, ErrBadID) {
			t.Errorf("Create(command %q) = %v, want ErrBadID", id, err)
		}
		if _, err := s.Read(sbA, id, Stdout, 0, 1); !errors.Is(err, ErrBadID) {
			t.Errorf("Read(command %q) = %v, want ErrBadID", id, err)
		}
	}
	for _, id := range []string{"", "..", "bx_", "bx_aaaaaaa/", "../aaaaaaaa", "bx_AAAAAAAA"} {
		if _, err := s.Create(Spec{Sandbox: id, Command: "c"}); !errors.Is(err, ErrBadID) {
			t.Errorf("Create(sandbox %q) = %v, want ErrBadID", id, err)
		}
		if _, err := s.Erase(t.Context(), id); !errors.Is(err, ErrBadID) {
			t.Errorf("Erase(%q) = %v, want ErrBadID", id, err)
		}
	}
	mustCreate(t, s, Spec{Command: strings.Repeat("Az09_-", 10) + "abcd"}).Abandon()
	if entries, err := os.ReadDir(filepath.Dir(dir)); err != nil || len(entries) != 1 {
		t.Errorf("entries beside the store: %v, %v", entries, err)
	}
}

func TestModesAndMeta(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "output")
	s := mustOpen(t, testOptions(dir))
	defer mustClose(t, s)
	j := mustCreate(t, s, Spec{ProcessID: 7, TextSum: [32]byte{1, 2}})
	j.Append(Stdout, []byte("x"))
	j.Ack(1, 0, false)
	n := 0
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		n++
		want := fs.FileMode(0o600)
		if d.IsDir() {
			want = 0o700
		}
		if fi.Mode().Perm() != want {
			t.Errorf("%s has mode %o, want %o", path, fi.Mode().Perm(), want)
		}
		return nil
	})
	if err != nil || n != 6 { // output, sandbox, command, meta.json, state, segment
		t.Errorf("walked %d entries, %v; want 6", n, err)
	}
	if _, err := s.Create(j.Spec()); !errors.Is(err, ErrExists) {
		t.Errorf("same command again: %v, want ErrExists", err)
	}
	if _, err := s.Create(Spec{Sandbox: sbA, Command: "c2", ProcessID: 7}); !errors.Is(err, ErrExists) {
		t.Errorf("same process again: %v, want ErrExists", err)
	}
	if got, ok := s.ByProcess(sbA, 7); !ok || got != j {
		t.Errorf("ByProcess(7) = %v, %v", got, ok)
	}
	if _, ok := s.ByProcess(sbA, 0); ok {
		t.Error("ByProcess(0) found an Exec")
	}
}

// TestGapRules: what does not fit becomes a gap, kept bytes never change.
func TestGapRules(t *testing.T) {
	a := func(s string) func(*Journal) { return func(j *Journal) { j.Append(Stdout, []byte(s)) } }
	gap := func(to int64) func(*Journal) { return func(j *Journal) { j.Gap(Stdout, to) } }
	for _, tc := range []struct {
		name      string
		cap       uint64
		steps     []func(*Journal)
		want      []span
		truncated bool
	}{
		{"nothing", 0, nil, nil, false},
		{"plain", 0, []func(*Journal){a("ab"), a(""), a("cd")}, []span{{0, 4, "abcd"}}, false},
		{"gap first", 0, []func(*Journal){gap(3), a("ab")}, []span{{0, 3, ""}, {3, 5, "ab"}}, true},
		{"gaps join", 0, []func(*Journal){a("a"), gap(3), gap(2), gap(9), a("b")}, []span{{0, 1, "a"}, {1, 9, ""}, {9, 10, "b"}}, true},
		{"gap at the end", 0, []func(*Journal){a("a"), gap(5)}, []span{{0, 1, "a"}, {1, 5, ""}}, true},
		{"gap backwards", 0, []func(*Journal){a("abc"), gap(3), gap(1)}, []span{{0, 3, "abc"}}, false},
		{"at the cap", 3, []func(*Journal){a("abc")}, []span{{0, 3, "abc"}}, false},
		{"over the cap", 3, []func(*Journal){a("ab"), a("cd"), a("ef")}, []span{{0, 3, "abc"}, {3, 6, ""}}, true},
		{"gap over the cap", 3, []func(*Journal){a("a"), gap(8), a("b")}, []span{{0, 1, "a"}, {1, 9, ""}}, true},
		{"cut", 0, []func(*Journal){a("a"), func(j *Journal) { j.CutStream(Stdout) }, a("b"), gap(9)}, []span{{0, 1, "a"}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				s := mustOpen(t, testOptions(dir))
				j := mustCreate(t, s, Spec{MaxStreamBytes: tc.cap})
				j.Start(time.Now())
				for _, step := range tc.steps {
					step(j)
				}
				if !j.Finish(exited) {
					t.Fatal("Finish lost")
				}
				synctest.Wait()
				check := func(when string) {
					t.Helper()
					j := mustGet(t, s, sbA, "c1")
					for _, limit := range []int{1, 2, 100} {
						if got := readAll(t, s, sbA, "c1", Stdout, 0, limit); !slices.Equal(got, tc.want) {
							t.Errorf("%s: Read = %v, want %v", when, got, tc.want)
						}
						if got := collect(t, j, Stdout, 0, limit); !slices.Equal(got, tc.want) {
							t.Errorf("%s: Next = %v, want %v", when, got, tc.want)
						}
					}
					st := j.Status()
					if st.End == nil || st.End.Truncated != tc.truncated || st.End.GetExit().GetExitCode() != 3 ||
						st.End.StdoutBytes != j.End(Stdout) || st.Synced[0] != j.End(Stdout) {
						t.Errorf("%s: status %+v, want truncated %v", when, st, tc.truncated)
					}
				}
				check("before")
				mustClose(t, s)
				s = mustOpen(t, testOptions(dir))
				synctest.Wait()
				check("after a reopen")
				mustClose(t, s)
			})
		})
	}
}

// TestSeqAndTime: the number and time of a write belong to its offsets for
// ever, also in its middle, after a split and after a reopen.
func TestSeqAndTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		s := mustOpen(t, opts)
		j := mustCreate(t, s, Spec{MaxStreamBytes: 400 << 10})
		type write struct {
			stream Stream
			from   int64
			n      int
			at     time.Time
		}
		var writes []write
		for i, n := range []int{1, 5, 200 << 10, 3, 70 << 10, 64 << 10, 2, 300 << 10, 1} {
			time.Sleep(7 * time.Millisecond)
			w := write{Stream(i % 2), j.End(Stream(i % 2)), n, time.Now()}
			j.Append(w.stream, pattern(uint64(i), n))
			writes = append(writes, w)
		}
		check := func() {
			t.Helper()
			j := mustGet(t, s, sbA, "c1")
			for i, w := range writes {
				for _, off := range []int64{w.from, w.from + 1, w.from + int64(w.n/2), w.from + int64(w.n) - 1} {
					if off >= w.from+int64(w.n) || off >= 400<<10 {
						continue
					}
					p, ok, err := j.Next(w.stream, off, 10)
					if err != nil || !ok || p.Seq != uint64(i+1) || p.At.UnixMilli() != w.at.UnixMilli() {
						t.Errorf("write %d at %d: seq %d at %v, %v %v; want seq %d at %v", i, off, p.Seq, p.At, ok, err, i+1, w.at)
					}
				}
			}
		}
		settle()
		check()
		mustClose(t, s)
		s = mustOpen(t, opts)
		settle()
		check()
		// Numbers go on where they were.
		j = mustGet(t, s, sbA, "c1")
		writes = append(writes, write{Stderr, j.End(Stderr), 4, time.Now()})
		j.Append(Stderr, []byte("more"))
		settle()
		check()
		mustClose(t, s)
	})
}

// TestOnlySyncedIsOffered: Read sees a write at once, the collector only
// after its sync, and is told.
func TestOnlySyncedIsOffered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := mustOpen(t, testOptions(t.TempDir()))
		defer mustClose(t, s)
		w := s.Watch()
		defer w.Close()
		j := mustCreate(t, s, Spec{})
		j.Start(time.Now())
		j.Append(Stdout, []byte("hello"))
		if got := readAll(t, s, sbA, "c1", Stdout, 0, 9); len(got) != 1 || got[0].data != "hello" {
			t.Fatalf("Read = %v", got)
		}
		if _, ok, err := j.Next(Stdout, 0, 9); ok || err != nil {
			t.Errorf("Next before the sync: %v, %v", ok, err)
		}
		if st := j.Status(); !st.Started.IsZero() || st.Synced[0] != 0 || len(w.Take()) != 0 {
			t.Errorf("before the sync: %+v", st)
		}
		select {
		case <-w.C():
		case <-time.After(2 * syncEvery):
			t.Fatal("no news")
		}
		if got := w.Take(); len(got) != 1 || got[0] != j {
			t.Errorf("Take = %v", got)
		}
		if p, ok, err := j.Next(Stdout, 0, 9); !ok || err != nil || string(p.Data) != "hello" {
			t.Errorf("Next = %+v, %v, %v", p, ok, err)
		}
		// Nothing happens: no news.
		settle()
		if got := w.Take(); len(got) != 0 {
			t.Errorf("news without a change: %v", got)
		}
		// The end is synced at once, without waiting for the tick.
		at := time.Now()
		j.Finish(exited)
		<-w.C()
		if time.Since(at) != 0 || j.Status().End == nil {
			t.Errorf("end after %v: %+v", time.Since(at), j.Status())
		}
		// A new watch begins with what is there; an ack and a drop are news.
		w2 := s.Watch()
		defer w2.Close()
		if got := w2.Take(); len(got) != 1 {
			t.Errorf("a new watch has %v", got)
		}
		w.Take()
		j.Ack(5, 0, true)
		if got := w.Take(); len(got) != 1 || !got[0].Status().Dropped {
			t.Errorf("after the drop: %v", got)
		}
	})
}

func TestAckRules(t *testing.T) {
	type ack struct {
		out, err int64
		finished bool
	}
	for _, tc := range []struct {
		name    string
		finish  bool
		acks    []ack
		want    [2]int64
		dropped bool
	}{
		{"inside a chunk", false, []ack{{3, 0, false}}, [2]int64{3, 0}, false},
		{"never backwards", false, []ack{{5, 2, false}, {3, 1, false}}, [2]int64{5, 2}, false},
		{"inside a gap", false, []ack{{12, 0, false}}, [2]int64{12, 0}, false},
		{"above the end", false, []ack{{1 << 50, 1 << 50, false}}, [2]int64{25, 4}, false},
		{"negative", false, []ack{{-5, -1, false}}, [2]int64{0, 0}, false},
		{"finished while it runs", false, []ack{{25, 4, true}}, [2]int64{25, 4}, false},
		{"finished below the ends", true, []ack{{25, 3, true}}, [2]int64{25, 3}, false},
		{"finished", true, []ack{{25, 4, true}}, [2]int64{25, 4}, true},
		{"finished after the offsets", true, []ack{{25, 4, false}, {0, 0, true}}, [2]int64{25, 4}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				s := mustOpen(t, testOptions(dir))
				j := mustCreate(t, s, Spec{})
				j.Append(Stdout, []byte("0123456789"))
				j.Gap(Stdout, 20)
				j.Append(Stdout, []byte("klmno"))
				j.Append(Stderr, []byte("errs"))
				if tc.finish {
					j.Finish(exited)
				}
				settle()
				for _, a := range tc.acks {
					j.Ack(a.out, a.err, a.finished)
				}
				if st := j.Status(); st.Acked != tc.want || st.Dropped != tc.dropped {
					t.Errorf("status %+v, want acked %v, dropped %v", st, tc.want, tc.dropped)
				}
				mustClose(t, s)
				s = mustOpen(t, testOptions(dir))
				defer mustClose(t, s)
				if j, ok := s.Get(sbA, "c1"); ok == tc.dropped {
					t.Errorf("after a reopen: there %v, want dropped %v", ok, tc.dropped)
				} else if ok && j.acked != tc.want {
					t.Errorf("after a reopen: acked %v, want %v", j.acked, tc.want)
				}
			})
		})
	}
}

// TestReleaseAndWait: acknowledged output frees the disk, also the file that
// is being written, and a waiting follower goes on. Released bytes are gone.
func TestReleaseAndWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		opts := testOptions(dir)
		opts.MaxBytes, opts.MaxSandboxBytes = 4<<20, 256<<10
		s := mustOpen(t, opts)
		j := mustCreate(t, s, Spec{ProcessID: 1})
		log := pattern(1, 3<<20)
		var collected []byte
		for off := 0; off < len(log); {
			n, capped := j.Offer(Stdout, log[off:])
			if capped || int64(off+n) != j.End(Stdout) {
				t.Fatalf("Offer = %d, %v at %d of %d", n, capped, off, j.End(Stdout))
			}
			off += n
			if off == len(log) {
				break
			}
			if n, _ := j.Offer(Stdout, log[off:]); n != 0 {
				t.Fatalf("a second Offer kept %d", n)
			}
			if n, _ := j.Room(Stdout); n != 0 {
				t.Fatalf("Room = %d after Offer stopped", n)
			}
			if got := s.Bytes(); got > 256<<10+journalCost {
				t.Fatalf("%d bytes on the disk", got)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			if err := j.WaitRoom(ctx); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("WaitRoom without an ack = %v", err)
			}
			cancel()
			for _, sp := range collect(t, j, Stdout, int64(len(collected)), 256<<10) {
				collected = append(collected, sp.data...)
			}
			done := make(chan error, 1)
			go func() { done <- j.WaitRoom(t.Context()) }()
			synctest.Wait()
			j.Ack(int64(len(collected)), 0, false)
			synctest.Wait()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatalf("WaitRoom hangs at %d with everything acknowledged", off)
			}
		}
		if j.Finish(exited); j.Status().Acked[0] == 0 {
			t.Error("nothing acknowledged")
		}
		synctest.Wait()
		for _, sp := range collect(t, j, Stdout, int64(len(collected)), 256<<10) {
			collected = append(collected, sp.data...)
		}
		if !bytes.Equal(collected, log) {
			t.Errorf("collected %d bytes that differ from the %d of the log", len(collected), len(log))
		}
		if _, err := s.Read(sbA, "c1", Stdout, 0, 10); !errors.Is(err, ErrNotFound) {
			t.Errorf("Read of released bytes = %v, want ErrNotFound", err)
		}
		if err := j.WaitRoom(t.Context()); !errors.Is(err, ErrEnded) {
			t.Errorf("WaitRoom after the end = %v", err)
		}
		j.Ack(int64(len(log)), 0, true)
		synctest.Wait()
		if entries, err := os.ReadDir(dir); s.Bytes() != 0 || err != nil || len(entries) != 0 {
			t.Errorf("%d bytes and %v left, %v", s.Bytes(), entries, err)
		}
		mustClose(t, s)
	})
}

// TestWaitRoomOpenGap: an Exec went over the bound, so its stream has an
// open gap that nobody can acknowledge. All kept bytes acknowledged must be
// enough.
func TestWaitRoomOpenGap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes, opts.MaxSandboxBytes = MinSandboxBytes, MinSandboxBytes
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, pattern(1, 1<<20))
		settle()
		got := collect(t, j, Stdout, 0, 1<<20)
		if len(got) != 1 || got[0].to >= MinSandboxBytes+block || j.End(Stdout) != 1<<20 {
			t.Fatalf("kept %s of %d", describe(got), j.End(Stdout))
		}
		other := mustCreate(t, s, Spec{Command: "c2"})
		other.Append(Stdout, pattern(2, 1<<20))
		done := make(chan error, 2)
		go func() { done <- j.WaitRoom(t.Context()) }()
		go func() { done <- other.WaitRoom(t.Context()) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitRoom did not wait")
		}
		j.Ack(got[0].to, 0, false)
		synctest.Wait()
		if len(done) != 2 {
			t.Fatalf("%d of 2 WaitRooms woke", len(done))
		}
		j.Append(Stdout, []byte("tail"))
		settle()
		want := []span{{got[0].to, 1 << 20, ""}, {1 << 20, 1<<20 + 4, "tail"}}
		if got := collect(t, j, Stdout, got[0].to, 100); !slices.Equal(got, want) {
			t.Errorf("after the gap: %s", describe(got))
		}
	})
}

// TestActiveFilesHoldTheRoom: the bound is taken by files that are still
// being written, one per command, and everything in them is acknowledged.
func TestActiveFilesHoldTheRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 512<<10 // 64 KiB segments, 8 journals
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		var journals []*Journal
		for i := range 8 {
			j := mustCreate(t, s, Spec{Command: "c" + string(rune('a'+i))})
			journals = append(journals, j)
			j.Append(Stdout, pattern(uint64(i), 60<<10))
			if len(j.segs) != 1 {
				t.Fatalf("%d segments", len(j.segs))
			}
		}
		last := journals[7]
		for n := 1; n > 0; {
			n, _ = last.Offer(Stderr, make([]byte, 5000))
		}
		settle()
		done := make(chan error, 1)
		go func() { done <- last.WaitRoom(t.Context()) }()
		synctest.Wait()
		if len(done) != 0 {
			t.Fatal("WaitRoom did not wait")
		}
		for _, j := range journals[:7] {
			j.Ack(1<<40, 1<<40, false)
		}
		synctest.Wait()
		if len(done) != 1 {
			t.Error("WaitRoom hangs though the idle commands' output is acknowledged")
		}
		if got := s.Bytes(); got > 8*journalCost+200<<10 {
			t.Errorf("%d bytes still taken", got)
		}
	})
}

// TestCapped: at MaxStreamBytes Offer says so and WaitRoom does not block.
func TestCapped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := mustOpen(t, testOptions(t.TempDir()))
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{MaxStreamBytes: 10})
		if n, capped := j.Offer(Stdout, []byte("0123")); n != 4 || capped {
			t.Errorf("Offer = %d, %v", n, capped)
		}
		if n, capped := j.Room(Stdout); n != 6 || !capped {
			t.Errorf("Room = %d, %v", n, capped)
		}
		if n, capped := j.Offer(Stdout, []byte("456789ab")); n != 6 || !capped {
			t.Errorf("Offer over the cap = %d, %v", n, capped)
		}
		if n, capped := j.Offer(Stdout, []byte("ab")); n != 0 || !capped || j.End(Stdout) != 10 {
			t.Errorf("Offer at the cap = %d, %v; end %d", n, capped, j.End(Stdout))
		}
		if err := j.WaitRoom(t.Context()); err != nil {
			t.Errorf("WaitRoom at the cap = %v", err)
		}
		if n, capped := j.Offer(Stderr, []byte("x")); n != 1 || capped {
			t.Errorf("the other stream: %d, %v", n, capped)
		}
	})
}

// TestNoisySandbox: a sandbox at its bound hurts only itself.
func TestNoisySandbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes = 2 << 20 // 512 KiB each
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		noisy := mustCreate(t, s, Spec{Sandbox: sbA, ProcessID: 1})
		exec := mustCreate(t, s, Spec{Sandbox: sbA, Command: "exec"})
		quiet := mustCreate(t, s, Spec{Sandbox: sbB, ProcessID: 1})
		log := pattern(1, 4<<20)
		off := 0
		for {
			n, _ := noisy.Offer(Stdout, log[off:off+10000])
			if off += n; n < 10000 {
				break
			}
		}
		exec.Append(Stdout, pattern(3, 100<<10)) // a gap, in its own output
		wrote := pattern(2, 300<<10)
		for i := 0; i < len(wrote); i += 1000 {
			p := wrote[i:min(i+1000, len(wrote))]
			if n, _ := quiet.Offer(Stdout, p); n != len(p) {
				t.Fatalf("the quiet sandbox was refused at %d", i)
			}
			if err := quiet.WaitRoom(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if n := checkSpans(t, readAll(t, s, sbB, "c1", Stdout, 0, 1<<20), wrote); n != len(wrote) {
			t.Errorf("the quiet sandbox kept %d of %d", n, len(wrote))
		}
		if got := readAll(t, s, sbA, "exec", Stdout, 0, 1<<20); got[len(got)-1].data != "" {
			t.Errorf("the noisy sandbox's Exec kept everything: %s", describe(got))
		}
		waited := make(chan error, 1)
		go func() { waited <- noisy.WaitRoom(t.Context()) }()
		settle()
		waiting := maps.Clone(s.waiters)
		// The quiet one frees room that the noisy one can't use.
		quiet.Ack(int64(len(wrote)), 0, false)
		settle()
		if !maps.Equal(waiting, s.waiters) {
			t.Error("the noisy sandbox was woken to look again")
		}
		if len(waited) != 0 {
			t.Fatal("the noisy sandbox woke for another one's room")
		}
		noisy.Ack(int64(off), 0, false)
		settle()
		if len(waited) != 1 || <-waited != nil {
			t.Fatal("the noisy sandbox did not wake")
		}
		if n, _ := noisy.Offer(Stdout, log[off:off+10000]); n != 10000 {
			t.Errorf("after the acks it kept %d", n)
		}
	})
}

// TestStoreBound: together the sandboxes stay below MaxBytes, and room freed
// by one wakes another.
func TestStoreBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes, opts.MaxSandboxBytes = 512<<10, 512<<10
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		a := mustCreate(t, s, Spec{Sandbox: sbA})
		b := mustCreate(t, s, Spec{Sandbox: sbB})
		a.Append(Stdout, pattern(1, 1<<20))
		if n, _ := b.Offer(Stdout, pattern(2, 8<<10)); n >= block {
			t.Errorf("kept %d bytes over the store's bound", n)
		}
		if got := s.Bytes(); got > 512<<10+2*journalCost {
			t.Errorf("%d bytes on the disk", got)
		}
		done := make(chan error, 1)
		go func() { done <- b.WaitRoom(t.Context()) }()
		settle()
		a.Ack(1<<20, 0, false)
		synctest.Wait()
		if len(done) != 1 {
			t.Error("the other sandbox did not wake")
		}
	})
}

// TestManyJournals: the number of journals has its own ceiling, per sandbox
// and for the store, and below it a command at the bound still runs.
func TestManyJournals(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 512<<10
		s := mustOpen(t, opts)
		defer mustClose(t, s)
		fill := mustCreate(t, s, Spec{Command: "fill"})
		fill.Append(Stdout, pattern(1, 1<<20))
		created := []*Journal{fill}
		for i := range 100 {
			j, err := s.Create(Spec{Sandbox: sbA, Command: "c" + string(rune('A'+i%26)) + strings.Repeat("x", i/26)})
			if errors.Is(err, ErrFull) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			created = append(created, j)
			j.Append(Stdout, pattern(uint64(i), 10000))
			if !j.Finish(exited) {
				t.Fatal("Finish failed at the bound")
			}
		}
		if len(created) != 512/4/16 {
			t.Errorf("%d journals until ErrFull, want %d", len(created), 512/4/16)
		}
		settle()
		for _, j := range created[1:] {
			st := j.Status()
			if st.End == nil || !st.End.Truncated || st.End.StdoutBytes != 10000 {
				t.Errorf("a command at the bound: %+v", st)
			}
		}
		quiet := mustCreate(t, s, Spec{Sandbox: sbB})
		quiet.Append(Stdout, []byte("fine"))
		if got := readAll(t, s, sbB, "c1", Stdout, 0, 10); len(got) != 1 || got[0].data != "fine" {
			t.Errorf("the quiet sandbox has %v", got)
		}
		// The store's own ceiling: 16 journals; 9 are there.
		n := 0
		for _, sb := range []string{"bx_cccccccc", "bx_dddddddd", "bx_eeeeeeee"} {
			for i := range 4 {
				if _, err := s.Create(Spec{Sandbox: sb, Command: "c" + string(rune('a'+i))}); err == nil {
					n++
				} else if !errors.Is(err, ErrFull) {
					t.Fatal(err)
				}
			}
		}
		if n != 7 {
			t.Errorf("%d more journals until the store is full, want 7", n)
		}
		// Collected ones make room.
		last := created[len(created)-1]
		last.Ack(1<<40, 1<<40, true)
		synctest.Wait()
		mustCreate(t, s, Spec{Command: "again"})
	})
}

func TestFinishRace(t *testing.T) {
	s := mustOpen(t, testOptions(t.TempDir()))
	defer mustClose(t, s)
	for range 50 {
		j := mustCreate(t, s, Spec{})
		var wins atomic.Int32
		var winner atomic.Int64
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				if j.Finish(End{Status: nodev1.CommandStatus_COMMAND_STATUS_KILLED, At: time.UnixMilli(int64(i + 1))}) {
					wins.Add(1)
					winner.Store(int64(i + 1))
				}
			})
		}
		wg.Wait()
		if wins.Load() != 1 || j.ended.FinishedAtUnixMs != winner.Load() {
			t.Fatalf("%d winners; %d recorded, %d won", wins.Load(), j.ended.FinishedAtUnixMs, winner.Load())
		}
		j.Append(Stdout, []byte("late"))
		if j.End(Stdout) != 0 {
			t.Fatal("output after the end")
		}
		j.Ack(0, 0, true)
		if _, ok := s.Get(sbA, "c1"); ok {
			t.Fatal("still there")
		}
	}
}

func TestAbandonAndDiscard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s := mustOpen(t, testOptions(dir))
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		if _, err := s.Read(sbA, "c1", Stdout, 0, 1); !errors.Is(err, ErrUnstarted) {
			t.Errorf("Read of an unstarted journal = %v, want ErrUnstarted", err)
		}
		j.Abandon()
		if _, err := s.Read(sbA, "c1", Stdout, 0, 1); !errors.Is(err, ErrNotFound) {
			t.Errorf("Read of an abandoned journal = %v, want ErrNotFound", err)
		}
		j = mustCreate(t, s, Spec{}) // the id is free at once
		j.Append(Stdout, []byte("old"))
		j.Abandon() // it started
		if _, ok := s.Get(sbA, "c1"); !ok {
			t.Fatal("Abandon dropped a started command")
		}
		j.Discard()
		next := mustCreate(t, s, Spec{})
		next.Append(Stdout, []byte("new"))
		j.Append(Stdout, []byte("old"))
		j.CutStream(Stdout)
		j.Ack(3, 0, true)
		j.Discard()
		if j.Finish(exited) {
			t.Error("Finish won on a dropped journal")
		}
		settle()
		if got := readAll(t, s, sbA, "c1", Stdout, 0, 10); len(got) != 1 || got[0].data != "new" {
			t.Errorf("the next command has %v", got)
		}
		next.Discard()
		settle()
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 || s.Bytes() != 0 || len(s.sandboxes) != 0 {
			t.Errorf("left: %v, %v, %d bytes, %d sandboxes", entries, err, s.Bytes(), len(s.sandboxes))
		}
	})
}

// TestWriteErrors: a failed write costs its bytes and nothing else; the end
// is recorded once the disk works again.
func TestWriteErrors(t *testing.T) {
	for _, torn := range []int{0, 1, headerLen - 1, headerLen, headerLen + 3, 1000} {
		synctest.Test(t, func(t *testing.T) {
			dir := t.TempDir()
			fsys := newFaultFS(t, dir)
			var log syncBuffer
			opts := testOptions(dir)
			opts.Log = slog.New(slog.NewTextHandler(&log, nil))
			s, err := open(opts, fsys)
			if err != nil {
				t.Fatal(err)
			}
			j := mustCreate(t, s, Spec{})
			j.Append(Stdout, []byte("before"))
			settle()
			fsys.setFault(func(op, name string) (int, error) {
				if op == "write" || op == "create" {
					return torn, errInjected
				}
				return 0, nil
			})
			j.Append(Stdout, []byte("PLANTED-OUTPUT"))
			j.Append(Stdout, []byte("lost"))
			if n, capped := j.Offer(Stderr, []byte("kept later")); n != 0 || capped {
				t.Errorf("Offer on a full disk = %d, %v", n, capped)
			}
			waited := make(chan error, 1)
			go func() { waited <- j.WaitRoom(t.Context()) }()
			settle()
			if len(waited) != 0 {
				t.Error("WaitRoom returned with the disk failing")
			}
			fsys.setFault(nil)
			settle()
			if len(waited) != 1 {
				t.Fatal("WaitRoom still waits")
			}
			if n, _ := j.Offer(Stderr, []byte("kept later")); n != 10 {
				t.Errorf("Offer after the repair = %d", n)
			}
			j.Append(Stdout, []byte("after"))
			// And once more with the end.
			fsys.setFault(func(op, _ string) (int, error) {
				if op == "write" || op == "create" {
					return torn, errInjected
				}
				return 0, nil
			})
			if !j.Finish(exited) {
				t.Error("Finish lost")
			}
			settle()
			if j.Status().End != nil {
				t.Error("an end that is nowhere on the disk is offered")
			}
			fsys.setFault(nil)
			settle()
			want := []span{{0, 6, "before"}, {6, 24, ""}, {24, 29, "after"}}
			for range 2 {
				j := mustGet(t, s, sbA, "c1")
				if got := collect(t, j, Stdout, 0, 100); !slices.Equal(got, want) {
					t.Errorf("torn %d: collected %v, want %v", torn, got, want)
				}
				if got := collect(t, j, Stderr, 0, 100); len(got) != 1 || got[0].data != "kept later" {
					t.Errorf("torn %d: stderr %v", torn, got)
				}
				if st := j.Status(); st.End == nil || !st.End.Truncated || st.End.StdoutBytes != 29 {
					t.Errorf("torn %d: %+v", torn, st)
				}
				mustClose(t, s)
				s = mustOpen(t, testOptions(dir))
				settle()
			}
			mustClose(t, s)
			if l := log.String(); !strings.Contains(l, "injected") || strings.Contains(l, "PLANTED") {
				t.Errorf("log: %s", l)
			}
		})
	}
}

// TestSyncErrors: after a failed sync the unsynced part is a gap for ever,
// even if the next sync succeeds, and is never offered as data.
func TestSyncErrors(t *testing.T) {
	for _, tc := range []struct {
		name  string
		match string // of the path whose sync fails
		size  int
		base  bool // something was synced before
	}{
		{"segment", ".seg", 10, true},
		{"first segment", ".seg", 10, false},
		{"several segments", ".seg", 100 << 10, true},
		{"directory", "c1", 100 << 10, true},
		{"meta", metaName, 10, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				fsys := newFaultFS(t, dir)
				var log syncBuffer
				opts := testOptions(dir)
				opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10 // 32 KiB segments
				opts.Log = slog.New(slog.NewTextHandler(&log, nil))
				s, err := open(opts, fsys)
				if err != nil {
					t.Fatal(err)
				}
				j := mustCreate(t, s, Spec{})
				base := ""
				if tc.base {
					base = "base"
					j.Append(Stdout, []byte(base))
					settle()
				}
				failed := false
				fsys.setFault(func(op, name string) (int, error) {
					if op == "sync" && strings.HasSuffix(name, tc.match) && !failed {
						failed = true
						return 0, errInjected
					}
					return 0, nil
				})
				j.Append(Stdout, pattern(1, tc.size))
				settle()
				if !failed {
					t.Fatal("the fault did not fire")
				}
				if got := collect(t, j, Stdout, 0, 100); describe(got) != describe(readAll(t, s, sbA, "c1", Stdout, 0, 100)) && len(got) > 1 {
					t.Errorf("collected %s", describe(got))
				}
				j.Append(Stdout, []byte("after"))
				settle()
				wrote := append([]byte(base), pattern(1, tc.size)...)
				from, to := int64(len(base)), int64(len(wrote))
				if tc.match == "c1" {
					// The first segment needs no directory sync any more.
					from = 32<<10 - headLen - 2*headerLen
				}
				var want []span
				if tc.base {
					want = append(want, span{0, from, string(wrote[:from])})
				}
				want = append(want, span{from, to, ""}, span{to, to + 5, "after"})
				for _, boot := range []string{"", "boot-1", "boot-2"} {
					if boot != "" {
						opts.BootID = boot
						s = mustOpen(t, opts)
						settle()
					}
					j := mustGet(t, s, sbA, "c1")
					if got := collect(t, j, Stdout, 0, 100<<10); !slices.Equal(got, want) {
						t.Errorf("boot %q: collected %s, want %s", boot, describe(got), describe(want))
					}
					if got := readAll(t, s, sbA, "c1", Stdout, 0, 100<<10); !slices.Equal(got, want) {
						t.Errorf("boot %q: read %s, want %s", boot, describe(got), describe(want))
					}
					if n := len(segFiles(t, dir, sbA, "c1")); n > 3 {
						t.Errorf("boot %q: %d segment files, void ones stay", boot, n)
					}
					mustClose(t, s)
				}
				if !strings.Contains(log.String(), "level=ERROR") {
					t.Error("no error line")
				}
			})
		})
	}
}

// TestSyncAfterEnd: the end itself is not offered when its sync failed, and
// then says that output is missing.
func TestSyncAfterEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		fsys := newFaultFS(t, dir)
		s, err := open(testOptions(dir), fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, []byte("output"))
		n := 0
		fsys.setFault(func(op, name string) (int, error) {
			if op == "sync" && strings.HasSuffix(name, ".seg") {
				if j.syncEnd {
					t.Error("the end counts as synced")
				}
				if n++; n == 1 {
					return 0, errInjected
				}
			}
			return 0, nil
		})
		j.Finish(exited)
		settle()
		st := j.Status()
		if st.End == nil || !st.End.Truncated || st.End.StdoutBytes != 6 {
			t.Fatalf("status %+v", st)
		}
		if got, want := collect(t, j, Stdout, 0, 10), []span{{0, 6, ""}}; !slices.Equal(got, want) {
			t.Errorf("collected %v, want %v", got, want)
		}
	})
}

// TestAppendDuringSync: a sync that hangs blocks no writer.
func TestAppendDuringSync(t *testing.T) {
	dir := t.TempDir()
	fsys := newFaultFS(t, dir)
	s, err := open(testOptions(dir), fsys)
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	slow := &slowFS{faultFS: fsys, entered: entered, release: release}
	s.fs = slow // before any journal exists
	j := mustCreate(t, s, Spec{})
	j.Append(Stdout, []byte("first"))
	<-entered
	for range 3000 { // rolls too
		j.Append(Stdout, make([]byte, 10000))
	}
	if st := j.Status(); st.Synced[0] != 0 {
		t.Errorf("synced %d while the sync hangs", st.Synced[0])
	}
	if r, err := s.Read(sbA, "c1", Stdout, 0, 5); err != nil || string(r.Data) != "first" {
		t.Errorf("Read = %q, %v", r.Data, err)
	}
	if _, err := s.Create(Spec{Sandbox: sbA, Command: "c2"}); err != nil {
		t.Error(err)
	}
	close(release)
	mustClose(t, s)
}

// slowFS stops in the first sync until it is released.
type slowFS struct {
	*faultFS
	once             sync.Once
	entered, release chan struct{}
}

type slowFile struct {
	file
	fs *slowFS
}

func (f *slowFS) create(name string) (file, error) {
	fl, err := f.faultFS.create(name)
	if err != nil {
		return nil, err
	}
	return &slowFile{fl, f}, nil
}

func (f *slowFile) Sync() error {
	f.fs.once.Do(func() {
		close(f.fs.entered)
		<-f.fs.release
	})
	return f.file.Sync()
}

func TestErase(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		opts := testOptions(dir)
		s := mustOpen(t, opts)
		for _, c := range []string{"bad", "good", "ended"} {
			j := mustCreate(t, s, Spec{Command: c})
			j.Append(Stdout, pattern(1, 20000))
			if c != "good" {
				j.Finish(exited)
			}
		}
		keep := mustCreate(t, s, Spec{Sandbox: sbB})
		keep.Append(Stdout, []byte("mine"))
		mustClose(t, s)

		// One journal gets unreadable: it is moved aside and still counts.
		if err := os.WriteFile(filepath.Join(dir, sbA, "bad", metaName), []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		s = mustOpen(t, opts)
		settle()
		aside, err := filepath.Glob(filepath.Join(dir, sbA, damagedPrefix+"bad.*"))
		if err != nil || len(aside) != 1 {
			t.Fatalf("moved aside: %v, %v", aside, err)
		}
		if _, ok := s.Get(sbA, "bad"); ok {
			t.Error("the unreadable journal is served")
		}
		if got := s.sandboxes[sbA]; got.used < 20000 || got.meta != 2*journalCost {
			t.Errorf("sandbox uses %d + %d", got.used, got.meta)
		}

		// What can't be removed is in the count.
		fsys := newFaultFS(t, dir)
		fsys.setFault(func(op, name string) (int, error) {
			if op == "removeAll" && strings.Contains(name, damagedPrefix) {
				return 0, errInjected
			}
			return 0, nil
		})
		real := s.fs
		s.fs = fsys
		left, err := s.Erase(t.Context(), sbA)
		if err != nil || left != 5 { // sandbox, copy, meta.json, state, segment
			t.Errorf("Erase = %d, %v; want 5 left", left, err)
		}
		if got := s.sandboxes[sbA]; got == nil || got.used == 0 {
			t.Error("what is left does not count")
		}
		s.fs = real
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := s.Erase(ctx, sbA); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled Erase = %v", err)
		}
		for range 2 { // idempotent
			if left, err := s.Erase(t.Context(), sbA); err != nil || left != 0 {
				t.Errorf("Erase = %d, %v", left, err)
			}
		}
		if _, err := os.Stat(filepath.Join(dir, sbA)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the directory is there: %v", err)
		}
		settle()
		if s.sandboxes[sbA] != nil || len(s.trash) != 0 {
			t.Error("the store still knows the sandbox")
		}
		if got := readAll(t, s, sbB, "c1", Stdout, 0, 10); len(got) != 1 || got[0].data != "mine" {
			t.Errorf("the other sandbox has %v", got)
		}
		mustCreate(t, s, Spec{Command: "good"}) // usable again
		mustClose(t, s)
	})
}

// TestDamagedLater: a record that goes bad after Open becomes a gap at once,
// logged once, the same for every reader and after a reopen, even if the disk
// gives the right bytes back. The rest is collected as usual.
func TestDamagedLater(t *testing.T) {
	for _, tc := range []struct {
		name    string
		segment int // -1 is the last
		ended   bool
	}{
		{"middle, ended", 1, true},
		{"middle, running", 1, false},
		{"first, ended", 0, true},
		{"last, ended", -1, true},
		{"last, running", -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				var log syncBuffer
				opts := testOptions(dir)
				opts.MaxBytes, opts.MaxSandboxBytes = 1<<20, 256<<10
				opts.Log = slog.New(slog.NewTextHandler(&log, nil))
				s := mustOpen(t, opts)
				j := mustCreate(t, s, Spec{})
				wrote := [2][]byte{pattern(1, 100<<10), pattern(2, 10<<10)}
				for i := range 100 {
					j.Append(Stdout, wrote[0][i<<10:(i+1)<<10])
					j.Append(Stderr, wrote[1][i*100:(i+1)*100])
				}
				wrote[1] = wrote[1][:10000]
				if tc.ended {
					j.Finish(exited)
				}
				settle()
				w := s.Watch()
				defer w.Close()
				files := segFiles(t, dir, sbA, "c1")
				path := files[(tc.segment+len(files))%len(files)]
				good, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				bad := bytes.Clone(good)
				bad[len(bad)/2] ^= 4
				if err := os.WriteFile(path, bad, 0o600); err != nil {
					t.Fatal(err)
				}
				var want [2][]span
				check := func(when string) {
					t.Helper()
					j := mustGet(t, s, sbA, "c1")
					for stream := range Stream(2) {
						got := collect(t, j, stream, 0, 10000)
						checkSpans(t, got, wrote[stream])
						gaps := 0
						for _, sp := range got {
							if sp.data == "" {
								gaps++
							}
						}
						if gaps != 1 || got[len(got)-1].to != int64(len(wrote[stream])) {
							t.Errorf("%s: stream %d: %s", when, stream, describe(got))
						}
						if want[stream] == nil {
							want[stream] = got
						}
						if !slices.Equal(got, want[stream]) {
							t.Errorf("%s: stream %d: %s, before %s", when, stream, describe(got), describe(want[stream]))
						}
						if got := readAll(t, s, sbA, "c1", stream, 0, 7000); !slices.Equal(got, want[stream]) {
							t.Errorf("%s: stream %d read: %s, want %s", when, stream, describe(got), describe(want[stream]))
						}
					}
					if st := j.Status(); (st.End != nil) != tc.ended || tc.ended && !st.End.Truncated {
						t.Errorf("%s: %+v", when, st)
					}
				}
				for stream := range Stream(2) { // finds it
					for off := int64(0); ; {
						p, ok, err := j.Next(stream, off, 10000)
						if err != nil {
							t.Fatal(err)
						}
						if !ok {
							break
						}
						off = p.To
					}
				}
				w.Take()
				settle()
				check("at once")
				if n := strings.Count(log.String(), "level=ERROR"); n != 1 {
					t.Errorf("logged %d times: %s", n, log.String())
				}
				if f, err := os.ReadFile(path); err != nil || len(f) >= len(good) {
					t.Errorf("the damaged part is still there: %d bytes, %v", len(f), err)
				}
				for _, boot := range []string{"boot-1", "boot-2"} {
					if boot == "boot-2" && !tc.ended {
						break // it would end as LOST
					}
					mustClose(t, s)
					opts.BootID = boot
					s = mustOpen(t, opts)
					settle()
					check("reopened in " + boot)
				}
				// The gap survives the acknowledgement of what is before it.
				j = mustGet(t, s, sbA, "c1")
				gap := want[0][slices.IndexFunc(want[0], func(sp span) bool { return sp.data == "" })]
				j.Ack(gap.from, int64(len(wrote[1])), false)
				settle()
				if p, ok, err := j.Next(Stdout, gap.from, 10); err != nil || !ok || p.To != gap.to || len(p.Data) != 0 {
					t.Errorf("the gap after an ack up to it: %+v, %v, %v", p, ok, err)
				}
				mustClose(t, s)
			})
		})
	}
}

// TestReadErrors: a read that fails says nothing about the output.
func TestReadErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		fsys := newFaultFS(t, dir)
		s, err := open(testOptions(dir), fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, []byte("output"))
		settle()
		fsys.setFault(func(op, _ string) (int, error) {
			if op == "read" {
				return 0, errInjected
			}
			return 0, nil
		})
		for range 3 {
			if _, ok, err := j.Next(Stdout, 0, 10); ok || !errors.Is(err, errInjected) {
				t.Errorf("Next = %v, %v", ok, err)
			}
			if _, err := s.Read(sbA, "c1", Stdout, 0, 10); !errors.Is(err, errInjected) {
				t.Errorf("Read = %v", err)
			}
		}
		fsys.setFault(nil)
		if got := collect(t, j, Stdout, 0, 10); len(got) != 1 || got[0].data != "output" {
			t.Errorf("afterwards: %v", got)
		}
	})
}

// TestBadReadOnce: a read that gives a wrong byte once is read again, and
// nothing is given up.
func TestBadReadOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		fsys := newFaultFS(t, dir)
		s, err := open(testOptions(dir), fsys)
		if err != nil {
			t.Fatal(err)
		}
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		j.Append(Stdout, []byte("output"))
		settle()
		flips := 0
		fsys.mu.Lock()
		fsys.flip = func(string) bool { flips++; return flips == 1 }
		fsys.mu.Unlock()
		if p, ok, err := j.Next(Stdout, 0, 10); err != nil || !ok || string(p.Data) != "output" || flips != 2 {
			t.Errorf("Next = %+v, %v, %v after %d reads", p, ok, err, flips)
		}
		if j.truncated {
			t.Error("the command is truncated")
		}
	})
}

// TestHostileEnd: what the guest says about an exit can't spoil the record.
func TestHostileEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts := testOptions(t.TempDir())
		s := mustOpen(t, opts)
		j := mustCreate(t, s, Spec{})
		j.Finish(End{Status: nodev1.CommandStatus_COMMAND_STATUS_EXITED, Exit: &nodev1.ExecEvent_Exit{Signal: "SIG\xff" + strings.Repeat("ü", 100000)}})
		mustClose(t, s)
		s = mustOpen(t, opts)
		defer mustClose(t, s)
		synctest.Wait()
		if st := mustGet(t, s, sbA, "c1").Status(); st.End == nil || len(st.End.Exit.Signal) > maxSignal || !strings.HasPrefix(st.End.Exit.Signal, "SIGü") {
			t.Errorf("end %v", st.End)
		}
	})
}

// TestManyEntries: the index grows with the disk space, not with the writes,
// and a sparse stream is found in it.
func TestManyEntries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := mustOpen(t, testOptions(t.TempDir()))
		defer mustClose(t, s)
		j := mustCreate(t, s, Spec{})
		var errs []byte
		for i := range 200000 {
			j.Append(Stdout, []byte{byte(i)})
			if i%30000 == 7 {
				errs = append(errs, byte(i/30000))
				j.Append(Stderr, errs[len(errs)-1:])
			}
		}
		marks, size := 0, int64(0)
		for _, seg := range j.segs {
			marks += len(seg.marks)
			size += seg.size
		}
		if int64(marks) > size/markEvery || marks == 0 {
			t.Errorf("%d index entries for %d bytes of segments", marks, size)
		}
		if got := readAll(t, s, sbA, "c1", Stderr, 0, 1); len(got) != 1 || got[0].data != string(errs) {
			t.Errorf("stderr = %v", got)
		}
		for _, off := range []int64{0, 1, 99999, 199999} {
			if r, err := s.Read(sbA, "c1", Stdout, off, 3); err != nil || r.Data[0] != byte(off) {
				t.Errorf("Read(%d) = %v, %v", off, r.Data, err)
			}
		}
	})
}

// TestConcurrent runs everything against everything, for the race detector,
// and checks that no wrong byte comes out.
func TestConcurrent(t *testing.T) {
	opts := testOptions(t.TempDir())
	opts.MaxBytes, opts.MaxSandboxBytes = 2<<20, 512<<10
	s := mustOpen(t, opts)
	wrote := [2][]byte{pattern(1, 300<<10), pattern(2, 300<<10)}
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	check := func(stream Stream, from int64, data []byte) {
		if !bytes.Equal(wrote[stream][from:from+int64(len(data))], data) {
			t.Errorf("wrong bytes at %d", from)
		}
	}
	for c := range 6 {
		sandbox, command := []string{sbA, sbB}[c%2], "c"+string(rune('0'+c))
		j := mustCreate(t, s, Spec{Sandbox: sandbox, Command: command, ProcessID: uint32(c)})
		j.Start(time.Now())
		for stream := range Stream(2) {
			wg.Go(func() {
				w := wrote[stream]
				for off := int(j.End(stream)); off < len(w); {
					p := w[off:min(off+1+off%5000, len(w))]
					if c%3 == 0 {
						j.Append(stream, p)
						off += len(p)
						continue
					}
					n, capped := j.Offer(stream, p)
					if off += n; capped || n < len(p) && j.WaitRoom(ctx) != nil {
						return
					}
				}
			})
			wg.Go(func() {
				for off := int64(0); ; {
					r, err := s.Read(sandbox, command, stream, off, 7000)
					if err != nil || ctx.Err() != nil {
						if errors.Is(err, ErrNotFound) && !j.Ended() {
							off = j.Status().Acked[stream]
							continue
						}
						return
					}
					check(stream, r.Offset, r.Data)
					off = r.Offset + int64(len(r.Data))
					if r.Done {
						return
					}
				}
			})
		}
		switch c {
		case 4:
			wg.Go(func() { time.Sleep(5 * time.Millisecond); j.Discard() })
		case 5:
			wg.Go(func() {
				time.Sleep(8 * time.Millisecond)
				if n, err := s.Erase(t.Context(), sandbox); n != 0 || err != nil {
					t.Errorf("Erase = %d, %v", n, err)
				}
			})
		default:
			wg.Go(func() { time.Sleep(20 * time.Millisecond); j.Finish(exited) })
		}
	}
	w := s.Watch()
	wg.Go(func() {
		defer w.Close()
		for {
			select {
			case <-w.C():
			case <-ctx.Done():
				return
			}
			for _, j := range w.Take() {
				st := j.Status()
				for stream := range Stream(2) {
					for off := st.Acked[stream]; ; {
						p, ok, err := j.Next(stream, off, 50000)
						if err != nil || !ok {
							if err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrClosed) {
								t.Error(err)
							}
							break
						}
						check(stream, p.From, p.Data)
						st.Acked[stream], off = p.To, p.To
					}
				}
				j.Ack(st.Acked[0], st.Acked[1], st.End != nil)
			}
		}
	})
	time.Sleep(40 * time.Millisecond)
	if err := s.Close(); err != nil {
		t.Error(err)
	}
	cancel()
	wg.Wait()
	if n := len(s.waiters); n != 0 {
		t.Errorf("%d waiters left", n)
	}
}
